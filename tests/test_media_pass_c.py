"""Pass C (Z07): media pipeline gaps — FFprobe outputs, full ID3 parity,
relative M3U8 resolution, deliberate bitrate overrides and no-false-success.

Everything here runs against the real FFmpeg/FFprobe binaries and real
Mutagen ID3 reads; only the remote stream is synthetic. No skips allowed.
"""
import io
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from mutagen.id3 import ID3
from mutagen.mp3 import MP3

from zotify.api import Album, Artist, Episode, ParentStack, Playlist, Query, Track
from zotify.config import Config, Zotify
from zotify.const import (ALBUM, ALBUMARTIST, ARTIST, ARTWORK, COMPILATION,
                          DISCNUMBER, EXPORT_M3U8, LYRICS_TO_FILE,
                          LYRICS_TO_METADATA, M3U8_REL_PATHS,
                          OPTIMIZED_DOWNLOADING, RETRY_ATTEMPTS,
                          SKIP_PREVIOUSLY_DOWNLOADED, TRACKNUMBER, TOTALDISCS,
                          TOTALTRACKS, TRANSCODE_BITRATE, TRACKTITLE, URI,
                          YEAR)
from zotify.metadata import M3U8, SongArchive, Tagger

PNG_1PX = bytes.fromhex(
    '89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4'
    '890000000d49444154789c626001000000ffff03000006000557bfabd40000000049454e44ae426082')


@pytest.fixture
def synthetic_stream_bytes(tmp_path, monkeypatch):
    """Real FFmpeg OGG source; only Track.fetch_stream is replaced."""
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.fail('FFmpeg and FFprobe are required for the Pass C media tests (no skips)')
    encoders = subprocess.run(['ffmpeg', '-hide_banner', '-encoders'],
                              check=True, capture_output=True, text=True).stdout
    names = {parts[1] for line in encoders.splitlines()
             if len(parts := line.split()) >= 2}
    if 'libvorbis' in names:
        encoder_args = ['-c:a', 'libvorbis']
    elif 'vorbis' in names:
        encoder_args = ['-ac', '2', '-c:a', 'vorbis', '-strict', '-2']
    else:
        pytest.fail('FFmpeg has no supported Vorbis encoder (no skips)')
    source = tmp_path / 'synthetic-tone.ogg'
    subprocess.run(['ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                    '-i', 'sine=frequency=440:duration=0.15', *encoder_args, str(source)],
                   check=True, capture_output=True)
    audio = source.read_bytes()
    calls = []

    class FixtureStream:
        size = len(audio)

        def __init__(self):
            self.buffer = io.BytesIO(audio)

        def stream(self):
            return self.buffer

    def fetch(_track):
        calls.append(_track.id)
        return FixtureStream()

    monkeypatch.setattr(Track, 'fetch_stream', fetch)
    Config.Values.update({LYRICS_TO_FILE: False, LYRICS_TO_METADATA: False,
                          EXPORT_M3U8: True})
    return calls


def tagged_track(album_total_tracks=7, album_total_discs=2, disc_number=1,
                 track_number=3, genres=('Synthpop',), album_art=True):
    """Track + full Album graph; returns (track, ParentStack, album)."""
    track = Track('track:' + '1' * 22)
    track.name, track.is_playable = 'Pass C Title', True
    track.duration_ms, track.isrc = 1000, 'TESTC0000001'
    track.artists = [Artist('artist:' + '2' * 22), Artist('artist:' + '3' * 22)]
    track.artists[0].name, track.artists[1].name = 'First Artist', 'Featured Artist'
    track.track_number, track.disc_number = track_number, disc_number
    track.genres = list(genres)
    album = Album('album:' + '5' * 22)
    album.name = 'Pass C Album'
    album.artists = [Artist('artist:' + '6' * 22)]
    album.artists[0].name = 'Album Artist'
    album.year = '2021'
    album.release_date = '2021-05-04'
    album.total_tracks, album.total_discs = album_total_tracks, album_total_discs
    album.compilation = False
    if album_art:
        album._image = PNG_1PX
    album.tracks.append(track)  # alias of _main_items
    album.adopt(track)
    playlist = Playlist('playlist:' + '4' * 22)
    playlist.name = 'Playlist'
    playlist.tracks_or_eps.append(track)
    playlist.adopt(track)
    track.album = album
    return track, ParentStack([playlist, track]), album


def read_id3(path):
    return ID3(str(path))


def frame_signature(frame):
    if frame is None:
        return None
    if isinstance(frame, (bytes, bytearray)):
        return bytes(frame)
    text = getattr(frame, 'text', None)
    data = getattr(frame, 'data', None)
    return (text, data)


def frame_text(frame):
    if frame is None:
        return None
    if isinstance(frame, (bytes, bytearray)):
        return bytes(frame)
    return getattr(frame, 'text', None)


def frames_signature(id3):
    return {key: frame_signature(frame) for key, frame in id3.items()}


# --- FFprobe outputs (real ffprobe through the production helper) ----------

@pytest.mark.parametrize('encoded', ['ogg', 'mp3'])
def test_ffprobe_helper_reads_real_encoder_outputs(synthetic_stream_bytes, tmp_path, encoded):
    src = tmp_path / f'tone.{encoded}'
    if encoded == 'mp3':
        subprocess.run(['ffmpeg', '-hide_banner', '-loglevel', 'error', '-i',
                        str(tmp_path / 'synthetic-tone.ogg'), '-c:a', 'libmp3lame', str(src)],
                       check=True, capture_output=True)
    else:
        shutil.copyfile(tmp_path / 'synthetic-tone.ogg', src)
    probe = Track('track:' + '9' * 22)
    assert probe.get_audio_codec(src) == ('vorbis' if encoded == 'ogg' else 'mp3')
    assert 0.1 < probe.get_audio_duration(src) < 0.5
    # Independent ffprobe cross-check of the same facts.
    out = subprocess.run(['ffprobe', '-hide_banner', '-loglevel', 'error',
                          '-show_entries', 'stream=codec_name:format=duration',
                          '-of', 'default=nw=1', str(src)],
                         check=True, capture_output=True, text=True).stdout
    assert f'codec_name={"vorbis" if encoded == "ogg" else "mp3"}' in out
    assert 'duration=0.1' in out


# --- Deliberate bitrate overrides reach the real encoder --------------------

@pytest.mark.parametrize('bitrate', ['128k', '96k'])
def test_deliberate_bitrate_override_reaches_real_mp3_encoder(
        synthetic_stream_bytes, monkeypatch, bitrate):
    Config.Values.update({TRANSCODE_BITRATE: bitrate})
    track, stack, _ = tagged_track()
    track.download(stack)
    path = Path(track.output_path(stack))
    assert path.suffix == '.mp3' and path.is_file()
    actual = MP3(path).info.bitrate
    assert actual == pytest.approx(int(bitrate.removesuffix('k')) * 1000, rel=0.02)
    assert synthetic_stream_bytes == [track.id]


# --- Full ID3 tagging parity against the metadata graph ---------------------

def test_mp3_tags_cover_title_artists_album_and_totals_with_artwork(
        synthetic_stream_bytes):
    track, stack, album = tagged_track()
    track.download(stack)
    path = Path(track.output_path(stack))
    id3 = read_id3(path)

    assert frame_text(id3.get('TIT2')) == ['Pass C Title']
    assert frame_text(id3.get('TPE1')) == ['First Artist, Featured Artist']
    assert frame_text(id3.get('TALB')) == ['Pass C Album']
    assert frame_text(id3.get('TPE2')) == ['Album Artist']
    # On MP3 the reliable YEAR tag ('2021') lands in TDOR; the album's DATE
    # custom tag is only mapped for MP4, so it does not overwrite it here.
    # Baseline and upstream behave identically. (TDOR text is ID3TimeStamp.)
    assert [str(v) for v in (id3.get('TDOR').text or [])] == ['2021']
    assert frame_text(id3.get('TRCK')) == [f'{track.track_number}/{album.total_tracks}']
    assert frame_text(id3.get('TPOS')) == [f'{track.disc_number}/{album.total_discs}']
    assert frame_text(id3.get('TCON')) == ['Synthpop']
    # Custom fork fields survive as TXXX with the fork's key prefix.
    trackid = id3.get('TXXX:TRACKID')
    assert trackid is not None and trackid.text == [track.id]
    uri_tag = id3.get('TXXX:URI')
    assert uri_tag is not None and uri_tag.text == [track.uri]
    # Artwork supplied on the album is embedded (APIC), not dropped.
    pics = id3.getall('APIC') or []
    assert pics and any(p.data == PNG_1PX for p in pics)
    # Production Tagger agrees with the independent Mutagen read.
    # NOTE: matches_metadata() returns True when mismatches EXIST (inverted
    # by contract: VerifyLibrary treats False as "no updates required").
    assert not Tagger(path).matches_metadata(track)


def test_totals_disabled_writes_bare_track_and_disc_numbers(synthetic_stream_bytes):
    from zotify.const import MD_DISC_TRACK_TOTALS
    Config.Values[MD_DISC_TRACK_TOTALS] = False
    track, stack, _ = tagged_track()
    track.download(stack)
    path = Path(track.output_path(stack))
    id3 = read_id3(path)
    # write_audio_tags bypasses music_tag's "X/Y" formatting for bare numbers.
    assert frame_text(id3.get('TRCK')) == [str(track.track_number)]
    assert frame_text(id3.get('TPOS')) == [str(track.disc_number)]


def test_tagging_is_additive_and_idempotent_across_two_writes(synthetic_stream_bytes):
    track, stack, _ = tagged_track()
    track.download(stack)
    path = Path(track.output_path(stack))
    first = read_id3(path)
    before = frames_signature(first)
    track.write_audio_tags(path)  # explicit second write
    second = read_id3(path)
    after = frames_signature(second)
    assert before == after  # no duplicates, no truncation, no removal
    # Inverted contract (inherited from baseline): False means "no mismatches".
    assert not Tagger(path).matches_metadata(track)


# --- Relative M3U8 entries resolve on disk ----------------------------------

@pytest.mark.parametrize('optimized', [False, True])
def test_relative_m3u8_entries_resolve_to_physical_copies(
        synthetic_stream_bytes, track_graph, optimized):
    Config.Values.update({OPTIMIZED_DOWNLOADING: optimized, M3U8_REL_PATHS: True})
    track, stack = track_graph(artist='Rel Artist', title='Rel Title')
    second = Playlist('playlist:' + '6' * 22)
    second.name = 'Second Playlist'
    second.tracks_or_eps.append(track)
    second.adopt(track)
    query = Query('offline-fixture')
    query.requested_objs = [[stack[0], second]]
    query.download()
    playlists = sorted(Path(Config.get_root_path()).rglob('*.m3u8'))
    assert len(playlists) == 2
    for m3u8_path in playlists:
        refs = [line for line in m3u8_path.read_text().splitlines()
                if line and not line.startswith('#')]
        assert refs, f'empty playlist {m3u8_path}'
        for ref in refs:
            resolved = (m3u8_path.parent / ref)
            assert resolved.is_file(), f'unresolved relative entry {ref}'
            assert MP3(resolved).info.length > 0


def test_m3u8_fetch_songs_skips_two_header_lines():
    import tempfile
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / 'x.m3u8'
        p.write_text('#EXTM3U\n\n#EXTINF:1, A\nA.mp3\n\n#EXTINF:1, B\nB.mp3\n')
        assert M3U8.fetch_songs(p)[0] == '#EXTINF:1, A\n'


# --- No false success on failure --------------------------------------------

@pytest.mark.parametrize('optimized', [False, True])
def test_stream_read_failure_archives_nothing_and_keeps_no_output(
        synthetic_stream_bytes, track_graph, monkeypatch, optimized):
    Config.Values.update({OPTIMIZED_DOWNLOADING: optimized,
                          RETRY_ATTEMPTS: 0})  # fail fast, no reconnect sleeps
    track, stack = track_graph()

    class BrokenStream:
        size = 1024

        def stream(self):
            def read(_n):
                raise OSError('synthetic stream read failure')
            return self

    monkeypatch.setattr(Track, 'fetch_stream', lambda _t: BrokenStream())
    track.download(stack)
    root = Path(Config.get_root_path())
    assert not track._downloaded
    assert not track._real_filepaths
    assert not list(root.rglob('*.mp3'))
    assert not list(root.rglob('*.ogg'))
    assert not SongArchive().ids()
    assert not list(root.rglob('.song_ids'))
    # The failed temp file is the retained source; nothing else exists.
    tmps = list(root.rglob('*.tmp'))
    assert len(tmps) <= 1


@pytest.mark.parametrize('optimized', [False, True])
def test_clone_from_missing_source_does_not_report_success(
        synthetic_stream_bytes, track_graph, optimized):
    Config.Values[OPTIMIZED_DOWNLOADING] = optimized
    track, stack = track_graph()
    ghost = Path(Config.get_root_path()) / 'Playlist' / 'Ghost Artist - Ghost.mp3'
    track._real_filepaths[ParentStack([stack[0], track])] = ghost
    assert not track.clone_file(stack)
    assert not ghost.exists()
    assert not track._downloaded
    assert not SongArchive().ids()
    assert not SongArchive(ghost.parent).ids() if ghost.parent.exists() else True


@pytest.mark.parametrize('optimized', [False, True])
def test_mp3_conversion_failure_retains_source_without_success(
        synthetic_stream_bytes, track_graph, monkeypatch, optimized):
    Config.Values[OPTIMIZED_DOWNLOADING] = optimized
    track, stack = track_graph()
    monkeypatch.setattr(track, 'convert_audio_format', lambda *_a, **_k: None)
    track.download(stack)
    root = Path(Config.get_root_path())
    assert not track._downloaded
    assert not track._real_filepaths
    assert not SongArchive().ids()
    assert not list(root.rglob('*.mp3'))
    assert not list(root.rglob('*.ogg'))
    assert list(root.rglob('*.tmp')), 'failed MP3 conversion must retain the source temp file'


# --- Physical copies: independent membership across sessions ----------------

@pytest.mark.parametrize('optimized', [False, True])
def test_two_playlists_two_independent_physical_copies(
        synthetic_stream_bytes, track_graph, optimized):
    Config.Values[OPTIMIZED_DOWNLOADING] = optimized
    track, stack = track_graph(artist='Copy Artist', title='Copy Title')
    second = Playlist('playlist:' + '6' * 22)
    second.name = 'Second Playlist'
    second.tracks_or_eps.append(track)
    second.adopt(track)
    query = Query('offline-fixture')
    query.requested_objs = [[stack[0], second]]
    query.download()
    files = sorted(Path(Config.get_root_path()).rglob('*.mp3'))
    assert len(files) == 2
    assert {p.parent.name for p in files} == {'Playlist', 'Second Playlist'}
    assert files[0].read_bytes() == files[1].read_bytes()
    # Each playlist keeps its own membership even though one copy was cloned.
    assert synthetic_stream_bytes == [track.id]
    for path in files:
        assert SongArchive(path.parent).obj_in_archive(track, required_suffix='.mp3') == path
    assert SongArchive().obj_in_archive(track, required_suffix='.mp3') in files


def test_dry_run_produces_no_copies_and_no_archive_rows(
        synthetic_stream_bytes, track_graph):
    from zotify.const import TEST_MODE
    Config.Values.update({OPTIMIZED_DOWNLOADING: True, TEST_MODE: True})
    track, stack = track_graph()
    source = Path(track.output_path(stack))
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(b'prior-session-source')
    SongArchive().add_obj(track, source)
    second = Playlist('playlist:' + '6' * 22)
    second.name = 'Second Playlist'
    second.tracks_or_eps.append(track)
    second.adopt(track)
    query = Query('offline-fixture')
    query.requested_objs = [[stack[0], second]]
    query.download()
    assert not (Path(Config.get_root_path()) / 'Second Playlist').exists()
    assert not synthetic_stream_bytes
    assert source.read_bytes() == b'prior-session-source'
    # Dry run must not add new archive rows for the new playlist.
    assert SongArchive().ids().count(track.id) == 1