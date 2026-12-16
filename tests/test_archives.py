from pathlib import Path
from unittest.mock import Mock

import pytest

from zotify.api import Artist, Episode, ParentStack, Playlist, Query, Show, Track
from zotify.config import Config
from zotify.const import (DISABLE_DIRECTORY_ARCHIVES, DISABLE_SONG_ARCHIVE,
                          OPTIMIZED_DOWNLOADING, SKIP_BY_ISRC, SKIP_EXISTING,
                          SKIP_PREVIOUSLY_DOWNLOADED)
from zotify.metadata import SongArchive


def test_directory_archive_writes_five_manager_fields(track_graph):
    track, stack = track_graph(artist='First Artist', title='Song')
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    archive = SongArchive(path.parent)
    archive.add_obj(track, path)
    row = Path(archive.path).read_text(encoding='utf-8').rstrip('\n').split('\t')
    assert len(row) == 5
    assert row[0] == track.id
    assert row[1]
    assert row[2:4] == ['First Artist', 'Song']
    assert row[4] == 'First Artist - Song.mp3'


def test_reusing_archive_instance_appends_instead_of_truncating(track_graph):
    track, stack = track_graph()
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    archive = SongArchive(path.parent)
    archive.add_obj(track, path)
    track2, _ = track_graph(title='Second', track_id='5' * 22)
    archive.add_obj(track2, path.with_name('Artist - Second.mp3'))
    assert archive.ids() == [track.id, track2.id]


def test_global_archive_retains_upstream_isrc(track_graph):
    track, stack = track_graph()
    path = track.output_path(stack)
    archive = SongArchive()
    archive.add_obj(track, path)
    row = Path(archive.path).read_text(encoding='utf-8').rstrip('\n').split('\t')
    assert len(row) == 6
    assert row[4] == str(path)
    assert row[5] == track.isrc


def test_tsv_metadata_cannot_add_columns_or_rows(track_graph):
    track, stack = track_graph(artist='First\tArtist', title='Title\r\nNew line')
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    archive = SongArchive(path.parent)
    archive.add_obj(track, path)
    lines = Path(archive.path).read_text(encoding='utf-8').splitlines()
    assert len(lines) == 1
    fields = lines[0].split('\t')
    assert len(fields) == 5
    assert fields[2:4] == ['First Artist', 'Title  New line']


def test_legacy_parser_preserves_whitespace_in_last_field(tmp_path):
    archive = SongArchive(tmp_path)
    entry = archive._parse_entry_str('id\tdate\tArtist\tTitle\t Artist - Title.mp3 \n')
    assert entry[archive.ITEM_PATH] == Path(' Artist - Title.mp3 ')


def test_missing_archived_file_does_not_skip_download(track_graph):
    track, stack = track_graph()
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    SongArchive(path.parent).add_obj(track, path)
    assert not track.check_skippable(stack)
    assert not track._real_filepaths


def test_empty_archived_file_does_not_skip_download(track_graph):
    track, stack = track_graph()
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    SongArchive(path.parent).add_obj(track, path)
    assert not track.check_skippable(stack)


def test_existing_archived_file_skips_download(track_graph):
    track, stack = track_graph()
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'fixture-audio')
    SongArchive(path.parent).add_obj(track, path)
    assert track.check_skippable(stack)
    assert track._real_filepaths[stack] == path


@pytest.mark.parametrize('optimized', [False, True])
@pytest.mark.parametrize('artist,title,track_id,filename', [
    ('will.i.am', '#thatPOWER', '01TuObJVd7owWchVRuQbQw',
     'will.i.am - _thatPOWER.mp3'),
    ('David Guetta', "Who's That Chick? (feat. Rihanna)", '6qUSs4FDzZUdAhY6JDIJfa',
     "David Guetta - Who's That Chick_ (feat. Rihanna).mp3"),
    ('Kesha', 'Blah Blah Blah (feat. 3OH!3)', '7lWUJpax919G4JdaFEVmCy',
     'Kesha - Blah Blah Blah (feat. 3OH_3).mp3'),
])
def test_manager_repaired_archive_reuses_punctuation_track_without_prompt(
        track_graph, manager_modules, monkeypatch, optimized,
        artist, title, track_id, filename):
    _, manager_archive, _ = manager_modules
    Config.Values.update({OPTIMIZED_DOWNLOADING: optimized,
                          SKIP_EXISTING: True,
                          DISABLE_DIRECTORY_ARCHIVES: False,
                          SKIP_PREVIOUSLY_DOWNLOADED: False})
    track, stack = track_graph(artist=artist, title=title, track_id=track_id,
                               playlist='girl music (música gay)')
    path = Path(track.output_path(stack))
    assert path.name == filename
    path.parent.mkdir(parents=True, exist_ok=True)
    original = b'existing audio fixture; do not download or overwrite'
    path.write_bytes(original)
    assert SongArchive(path.parent).obj_in_archive(track) is None

    entries = [{'id': track_id, 'artist': artist, 'title': title}]
    assert manager_archive.reconcile_song_ids_flip_ids(str(path.parent), entries) == (1, 0, 0)
    assert SongArchive(path.parent).obj_in_archive(track) == path
    prompt = Mock(side_effect=AssertionError('A recognized track must not prompt'))
    stream = Mock(side_effect=AssertionError('An existing track must not fetch audio'))
    monkeypatch.setattr('zotify.api.request_suffixed_download_approval', prompt)
    monkeypatch.setattr(track, 'fetch_stream', stream)

    track.download(stack)
    assert track._real_filepaths[stack] == path
    assert path.read_bytes() == original
    assert set(path.parent.glob('*.mp3')) == {path}
    prompt.assert_not_called()
    stream.assert_not_called()
    assert manager_archive.reconcile_song_ids_flip_ids(str(path.parent), entries) == (0, 0, 0)
    track.download(stack)
    prompt.assert_not_called()
    stream.assert_not_called()


def test_archive_reads_legacy_five_and_upstream_six_fields(tmp_path):
    archive = SongArchive(tmp_path)
    Path(archive.path).write_text('old\tdate\tArtist\tTitle\tArtist - Title.mp3\n'
                            'new\tdate\tArtist\tTitle2\tArtist - Title2.mp3\tISRC\n', encoding='utf-8')
    assert archive.ids() == ['old', 'new']
    assert archive.isrcs() == ['', 'ISRC']
    assert archive.paths() == [tmp_path / 'Artist - Title.mp3', tmp_path / 'Artist - Title2.mp3']


def test_global_archive_append_across_instances_preserves_significant_spaces(track_graph):
    track, stack = track_graph(artist='  Padded  Artist ', title='  Padded  Title ')
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    first = SongArchive()
    first.add_obj(track, path)
    # A second instance over the same archive must append, never truncate.
    second = SongArchive()
    second.add_obj(track, path)
    lines = Path(second.path).read_text(encoding='utf-8').splitlines()
    assert len(lines) == 2
    fields = lines[0].split('\t')
    assert fields[2] == '  Padded  Artist '
    assert fields[3] == '  Padded  Title '


def test_directory_archive_rejects_wrong_format_sources_and_finds_valid_duplicates(tmp_path):
    archive_path = tmp_path / '.song_ids'
    archive_path.write_text(
        'stale\t2020-01-01 00:00:00\tGone Artist\tGone Title\n'  # wrong format: 4 fields
        'valid\t2020-01-01 00:00:00\tReal Artist\tReal Title\tReal Artist - Real Title.mp3\n'
        'dup\t2021-01-01 00:00:00\tDup Artist\tDup Title\tDup Artist - Dup Title.mp3\n'
        'dup\t2021-06-01 00:00:00\tDup Artist\tDup Title\tDup Artist - Dup Title.mp3\n',
        encoding='utf-8')
    archive = SongArchive(tmp_path)
    # Wrong-format rows yield empty path/ISRC fields, never exceptions; a
    # missing file does not match; later valid duplicates survive intact.
    assert archive.ids() == ['stale', 'valid', 'dup', 'dup']
    assert archive.paths() == [None, tmp_path / 'Real Artist - Real Title.mp3',
                               tmp_path / 'Dup Artist - Dup Title.mp3',
                               tmp_path / 'Dup Artist - Dup Title.mp3']
    assert archive.isrcs() == ['', '', '', '']
    ghost = Mock(id='valid')
    assert archive.obj_in_archive(ghost) is None  # referenced file absent
    (tmp_path / 'Real Artist - Real Title.mp3').write_bytes(b'audio')
    assert archive.obj_in_archive(ghost) == tmp_path / 'Real Artist - Real Title.mp3'


def test_archive_disabled_by_config_writes_nothing(tmp_path, track_graph):
    Config.Values.update({DISABLE_SONG_ARCHIVE: True, DISABLE_DIRECTORY_ARCHIVES: True})
    track, stack = track_graph()
    path = track.output_path(stack)
    path.parent.mkdir(parents=True, exist_ok=True)
    SongArchive().add_obj(track, path)
    SongArchive(path.parent).add_obj(track, path)
    assert not Path(SongArchive().path).exists()
    assert not (path.parent / '.song_ids').exists()


def test_episode_global_archive_uses_publisher_as_author(tmp_path):
    show = Show('show:' + '5' * 22)
    show.name, show.publisher = 'Podcast Name', 'Publish House'
    episode = Episode('episode:' + '6' * 22)
    episode.name = 'Episode Title'
    episode.show = show
    path = tmp_path / 'Episode Title.copy'
    archive = SongArchive()
    archive.add_obj(episode, path)
    fields = Path(archive.path).read_text(encoding='utf-8').rstrip('\n').split('\t')
    assert len(fields) == 6
    assert fields[2] == 'Publish House'
    assert fields[3] == 'Podcast Name - Episode Title'  # Episode.__str__ = show - name
    assert fields[4] == str(path)
    assert fields[5] == ''  # episodes carry no ISRC


def test_obj_in_archive_ignores_optional_isrc_unless_configured(track_graph):
    Config.Values.update({SKIP_BY_ISRC: False})
    track, stack = track_graph()
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'audio-fixture')  # obj_in_archive requires content
    archive = SongArchive()
    archive.add_obj(track, path)
    assert archive.obj_in_archive(track) == path
    # A different track sharing no ID must not match on ISRC when the
    # optional behavior is disabled.
    other = Track('track:' + '9' * 22)
    other.name, other.isrc = 'Other', track.isrc
    assert archive.obj_in_archive(other) is None
    Config.Values.update({SKIP_BY_ISRC: True})
    assert archive.obj_in_archive(other) == path


def test_update_refreshes_known_row_and_preserves_path_and_timestamp(track_graph):
    track, stack = track_graph(artist='Old Name', title='Old Title')
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'audio-fixture')
    archive = SongArchive(path.parent)
    archive.add_obj(track, path)
    old_line = Path(archive.path).read_text(encoding='utf-8')
    ts = old_line.split('\t')[1]
    # A Query that does not know the track leaves every row untouched.
    archive.update(Query('update-fixture'), 'track')
    assert Path(archive.path).read_text(encoding='utf-8') == old_line
    # Register the same ID with corrected display metadata; the explicit
    # update must rewrite artist/title but keep ID, path and timestamp.
    corrected = Track('track:' + track.id)
    corrected.name = 'Corrected Title'
    corrected.artists = [Artist('artist:' + '2' * 22)]
    corrected.artists[0].name = 'Corrected Artist'
    corrected.isrc = 'TEST00000001'
    query = Query('update-fixture')
    query.adopt(corrected)
    archive.update(query, 'track')
    lines = Path(archive.path).read_text(encoding='utf-8').splitlines()
    assert len(lines) == 1
    fields = lines[0].split('\t')
    assert len(fields) == 5
    assert fields[0] == track.id
    assert fields[1] == ts
    assert fields[4] == 'Old Name - Old Title.mp3'  # path untouched


def test_update_leaves_stale_id_rows_for_manager_repair(track_graph):
    track, stack = track_graph(artist='Old Name', title='Old Title', track_id='1' * 22)
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    # A row with an ID the query no longer knows must survive untouched;
    # stale-ID repair belongs to the manager, not to zotify's update().
    # The file exists so any accidental rewrite stays byte-comparable.
    sid = path.parent / '.song_ids'
    sid.write_text('stale-id\t2020-01-01 00:00:00\tOld Name\tOld Title\t'
                   'Old Name - Old Title.mp3\n', encoding='utf-8')
    query = Query('update-fixture')
    SongArchive(path.parent).update(query, 'track')
    assert sid.read_text(encoding='utf-8') == (
        'stale-id\t2020-01-01 00:00:00\tOld Name\tOld Title\tOld Name - Old Title.mp3\n')


def test_manager_flip_followed_by_zotify_download_keeps_one_file(
        track_graph, manager_modules, monkeypatch):
    """Stale-ID .song_ids flipped by the manager must not double-download."""
    _, manager_archive, _ = manager_modules
    Config.Values.update({OPTIMIZED_DOWNLOADING: False,
                          SKIP_EXISTING: True,
                          DISABLE_DIRECTORY_ARCHIVES: False,
                          SKIP_PREVIOUSLY_DOWNLOADED: False})
    track, stack = track_graph(artist='Flip Artist', title='Flip Title', track_id='1' * 22)
    path = Path(track.output_path(stack))
    path.parent.mkdir(parents=True, exist_ok=True)
    original = b'existing fixture audio; never overwritten'
    path.write_bytes(original)
    sid = path.parent / '.song_ids'
    sid.write_text('stale-id\t2020-01-01 00:00:00\tFlip Artist\tFlip Title\t'
                   'Flip Artist - Flip Title.mp3\n', encoding='utf-8')
    # The manager flips the stale row ID to the track's CURRENT ID.
    entries = [{'id': track.id, 'artist': 'Flip Artist', 'title': 'Flip Title'}]
    assert manager_archive.reconcile_song_ids_flip_ids(str(path.parent), entries) == (0, 1, 0)
    archive = SongArchive(path.parent)
    assert archive.ids() == [track.id]
    # Zotify now recognizes the track through the repaired archive: skip, no
    # prompt, no numbered copy, original bytes intact.
    prompt = Mock(side_effect=AssertionError('A flipped row must not prompt'))
    stream = Mock(side_effect=AssertionError('A flipped row must not fetch audio'))
    monkeypatch.setattr('zotify.api.request_suffixed_download_approval', prompt)
    monkeypatch.setattr(track, 'fetch_stream', stream)
    assert track.check_skippable(stack)
    prompt.assert_not_called()
    stream.assert_not_called()
    assert path.read_bytes() == original
    assert set(path.parent.glob('*.mp3')) == {path}
    assert archive.ids() == [track.id]  # append did not truncate or duplicate
