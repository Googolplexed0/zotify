"""Pass D (Z08): upstream benefits without regressions.

Covers metadata regularization (Libre album type, relinking), bounded retry
with exact request counts on the real Zotify.invoke_* code paths, bulk-fetch
batching, pagination with preserved sequential progress index and URI,
totals-only scaling, and full-query CLI integration through the real
download/tag/archive pipeline with mocked HTTP. Simulated interruptions must
not duplicate files or archive effects. No skips allowed.
"""
import io
import json as jsonlib
import shutil
import subprocess
from argparse import Namespace
from base64 import b64encode
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from librespot.core import ApiClient
from librespot.proto.Metadata_pb2 import Album as ProtoAlbum

import zotify.config as zc
from zotify.api import (Album, Content, ParentStack, Playlist, Query, Track)
from zotify.config import Config, LoginHandler, Zotify
from zotify.const import (ALBUM, ALBUM_TYPE, ALTERNATIVE, API_CLIENT_ID,
                          API_CLIENT_LEGACY, BULK_WAIT_TIME, DISC,
                          DOWNLOAD_FORMAT, ESCALATING_DELAY, EXPORT_M3U8,
                          FETCH_DELAY, FETCH_TIMEOUT, FILE, GENRE, GID, LABEL,
                          LYRICS_TO_FILE, LYRICS_TO_METADATA,
                          MD_DISC_TRACK_TOTALS, MD_SAVE_GENRES, NAME,
                          OPTIMIZED_DOWNLOADING, RELEASE_DATE, RESTRICTION,
                          RETRY_ATTEMPTS, RETRY_DELAY, TOTAL_TRACKS, TYPE,
                          URI)
from zotify.metadata import regularize_libre_md, SongArchive

FAKE_GID = b'\x11' * 16
FAKE_GID_B64 = b64encode(FAKE_GID).decode()
ALBUM_ID = '00000000000000000000jU'          # round-trips through librespot base62
PLAYLIST_ID = 'plfixture' + '0' * 13          # 22 alphanumerics: Query.bulk_regex_urls contract


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def pass_d_config(monkeypatch):
    """Deterministic zero-delay config + silenced terminal output (all tests)."""
    monkeypatch.setattr(Zotify, 'TOTAL_API_CALLS', 0)
    monkeypatch.setattr(Zotify, 'SESSION', None)
    monkeypatch.setattr(Zotify, 'LEGACY_API_ENDOINTS', True)
    Config.Values.update({
        RETRY_ATTEMPTS: 0, RETRY_DELAY: 0.0, ESCALATING_DELAY: False,
        FETCH_DELAY: 0.0, FETCH_TIMEOUT: 0.0, BULK_WAIT_TIME: 0.0,
        LYRICS_TO_FILE: False, LYRICS_TO_METADATA: False,
        MD_SAVE_GENRES: False, MD_DISC_TRACK_TOTALS: True,
        DOWNLOAD_FORMAT: 'mp3',
    })
    monkeypatch.setattr('zotify.termoutput.tqdm.write', lambda *a, **k: None)


@pytest.fixture
def http_mock(monkeypatch):
    """Replace the single real HTTP entry point (requests.get) with a recorder.

    state['handler'] is set per test: (url, kwargs) -> requests.Response.
    """
    calls = []
    state = {'handler': None}

    def fake_get(url, **kwargs):
        calls.append((url, kwargs))
        return state['handler'](url, kwargs)

    monkeypatch.setattr(LoginHandler, 'choose_token', classmethod(lambda cls, force=False: 'faketoken'))
    monkeypatch.setattr(zc, 'r_get', fake_get)
    return calls, state


def response_of(status, body=b'', headers=None):
    resp = requests.Response()
    resp.status_code = status
    resp._content = body
    if headers:
        resp.headers.update(headers)
    return resp


def fake_libre_session(api_obj):
    return SimpleNamespace(api=lambda: api_obj)


# --------------------------------------------------------------------------
# Metadata regularization: album type and relinking
# --------------------------------------------------------------------------

def test_regularize_lowercases_album_type_on_track_and_album():
    track_resp = {URI: 'spotify:track:t1', NAME: 'T',
                  ALBUM: {URI: 'spotify:album:a1', NAME: 'A', TYPE: 'COMPILATION'}}
    regularize_libre_md(Track, track_resp, 'spotify:track:t1')
    assert track_resp[ALBUM][ALBUM_TYPE] == 'compilation'
    assert track_resp[URI] == ':spotify:track:t1'
    assert track_resp[TYPE] == 'track'

    album_resp = {URI: 'spotify:album:a2', NAME: 'B', TYPE: 'ALBUM'}
    regularize_libre_md(Album, album_resp, 'spotify:album:a2')
    assert album_resp[ALBUM_TYPE] == 'album'
    assert album_resp[TYPE] == 'album'


def test_regularize_relinks_restricted_playlist_to_longest_file_alt():
    resp = {URI: 'spotify:playlist:p1', NAME: 'P',
            RESTRICTION: {'reason': 'string'},
            ALTERNATIVE: [
                {GID: FAKE_GID_B64, FILE: 'short', URI: 'spotify:playlist:altshort'},
                {GID: FAKE_GID_B64, FILE: 'a-much-longer-file-id', URI: 'spotify:playlist:altlong'},
            ]}
    regularize_libre_md(Playlist, resp, 'spotify:playlist:p1')
    # Longest file id wins; relinked URI carries the base62 id; restriction dropped.
    assert resp[FILE] == 'a-much-longer-file-id'
    assert resp[URI] == f':playlist:{Zotify.gid_to_id(FAKE_GID_B64)}'
    assert resp[GID] == FAKE_GID
    assert RESTRICTION not in resp and ALTERNATIVE not in resp


def test_regularize_leaves_unrelinkable_playlist_untouched():
    resp = {URI: 'spotify:playlist:p1', NAME: 'P',
            RESTRICTION: {'reason': 'string'},
            ALTERNATIVE: [{'uri': 'spotify:playlist:nogid'}]}
    regularize_libre_md(Playlist, resp, 'spotify:playlist:p1')
    assert resp[URI] == ':spotify:playlist:p1'
    assert RESTRICTION in resp and ALTERNATIVE in resp


def test_parse_metadata_maps_disc_entries_to_track_numbers_and_types():
    album = Album('album:' + ALBUM_ID)
    album.parse_metadata(None, {
        URI: 'spotify:album:' + ALBUM_ID, TYPE: 'album', NAME: 'Parsed Album',
        TOTAL_TRACKS: 3, LABEL: 'Parsed Label', RELEASE_DATE: '2021-05-04',
        DISC: [{'number': 1, 'track': [{'uri': 'spotify:track:t1', 'name': 'One'},
                                        {'uri': 'spotify:track:t2', 'name': 'Two'}]},
               {'number': 2, 'track': [{'uri': 'spotify:track:t3', 'name': 'Three'}]}],
    })
    assert album.total_tracks == 3
    assert album.total_discs == 2
    assert album.label == 'Parsed Label'
    assert all(isinstance(t, Track) for t in album.tracks)
    assert [t.name for t in album.tracks] == ['One', 'Two', 'Three']
    assert [t.disc_number for t in album.tracks] == [1, 1, 2]
    # Track numbering is per disc: disc 1 has tracks 1-2, disc 2 restarts at 1.
    assert [t.track_number for t in album.tracks] == [1, 2, 1]
    assert [t.uri for t in album.tracks] == ['track:t1', 'track:t2', 'track:t3']


# --------------------------------------------------------------------------
# Libre metadata fetch: real MessageToDict, real retry accounting
# --------------------------------------------------------------------------

def test_invoke_libre_md_success_counts_one_api_call_and_keeps_gid_bytes():
    proto = ProtoAlbum()
    proto.gid = FAKE_GID
    proto.name = 'Libre Album'
    attempts = []

    class FakeApi:
        def get_metadata_4_album(self, content_id):
            attempts.append(content_id)
            return proto

    Zotify.SESSION = fake_libre_session(FakeApi())
    Zotify.TOTAL_API_CALLS = 0
    resp = Zotify.invoke_libre_md(Album, 'album:' + ALBUM_ID)
    assert resp[NAME] == 'Libre Album'
    assert resp[GID] == FAKE_GID  # stored as raw bytes, not the base64 string
    assert len(attempts) == 1
    assert Zotify.TOTAL_API_CALLS == 1


def test_invoke_libre_md_bounded_retry_exhausts_exactly_configured_attempts():
    Config.Values[RETRY_ATTEMPTS] = 2
    attempts = []

    class FailingApi:
        def get_metadata_4_album(self, content_id):
            attempts.append(content_id)
            raise ApiClient.StatusCodeException(response_of(500))

    Zotify.SESSION = fake_libre_session(FailingApi())
    Zotify.TOTAL_API_CALLS = 0
    assert Zotify.invoke_libre_md(Album, 'album:' + ALBUM_ID) == {}
    assert len(attempts) == 3  # initial attempt + 2 retries, no more
    assert Zotify.TOTAL_API_CALLS == 3


def test_invoke_libre_md_recovers_after_transient_failure():
    Config.Values[RETRY_ATTEMPTS] = 2
    proto = ProtoAlbum()
    proto.gid = FAKE_GID
    proto.name = 'Recovered Album'
    attempts = []

    class FlakyApi:
        def get_metadata_4_album(self, content_id):
            attempts.append(content_id)
            if len(attempts) == 1:
                raise ApiClient.StatusCodeException(response_of(503))
            return proto

    Zotify.SESSION = fake_libre_session(FlakyApi())
    Zotify.TOTAL_API_CALLS = 0
    resp = Zotify.invoke_libre_md(Album, 'album:' + ALBUM_ID)
    assert resp[NAME] == 'Recovered Album'
    assert len(attempts) == 2
    assert Zotify.TOTAL_API_CALLS == 2


# --------------------------------------------------------------------------
# Bulk fetching: batching, request counts, sequential progress
# --------------------------------------------------------------------------

def test_fetch_uris_metadata_legacy_bulk_batches_and_counts_requests(http_mock):
    calls, state = http_mock
    Config.Values.update({API_CLIENT_ID: 'fake-client-id', API_CLIENT_LEGACY: True})

    def tracks_handler(url, kwargs):
        ids = url.split('ids=')[-1].split('%2c')
        return response_of(200, ('{"tracks": [%s]}' % ','.join(
            '{"uri": "spotify:track:%s", "name": "T%s"}' % (i, i) for i in ids)).encode())

    state['handler'] = tracks_handler
    Zotify.TOTAL_API_CALLS = 0
    uris = [f'track:{i}' for i in 'abcdefghij']  # 10 ids
    resps = Content.fetch_uris_metadata(uris, Track)
    # Track bulk limit is 100 -> one batched request for 10 ids.
    assert len(calls) == 1
    assert len(resps) == 10
    assert Zotify.TOTAL_API_CALLS == 1

    def albums_handler(url, kwargs):
        ids = url.split('ids=')[-1].split('%2c')
        return response_of(200, ('{"albums": [%s]}' % ','.join(
            '{"uri": "spotify:album:%s", "name": "A"}' % i for i in ids)).encode())

    state['handler'] = albums_handler
    calls.clear()
    Zotify.TOTAL_API_CALLS = 0
    Content.fetch_uris_metadata([f'album:{i}' for i in range(45)], Album)
    # Album bulk limit is 20 -> ceil(45/20) == 3 requests.
    assert len(calls) == 3
    assert Zotify.TOTAL_API_CALLS == 3


def test_fetch_uris_metadata_per_uri_fallback_keeps_sequential_progress_index(http_mock, monkeypatch):
    calls, state = http_mock
    monkeypatch.setattr(Config, 'permit_legacy_api', classmethod(lambda cls: False))
    monkeypatch.setattr(Config, 'permit_client_api', classmethod(lambda cls: True))
    monkeypatch.setattr(Zotify, 'ALLOW_LIBRE_BULK', False)

    uris = [f'album:{i}' for i in range(3)]

    def handler(url, kwargs):
        index = url.rsplit('/', 1)[-1].split('?')[0]
        return response_of(200, ('{"uri": "spotify:album:%s", "name": "A%s"}' % (index, index)).encode())

    state['handler'] = handler
    descriptions = []

    class RecordingLoader:
        def __init__(self, desc, **kwargs):
            # Record every value desc is ever assigned: the production loop
            # rewrites it per URI to show sequential progress.
            self.descs = []
            self._desc = desc
            descriptions.append(self)

        @property
        def desc(self):
            return self._desc

        @desc.setter
        def desc(self, value):
            self._desc = value
            self.descs.append(value)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr('zotify.api.Loader', RecordingLoader)
    Zotify.TOTAL_API_CALLS = 0
    resps = Content.fetch_uris_metadata(uris, Album)
    assert [r[NAME] for r in resps] == ['A0', 'A1', 'A2']
    assert len(calls) == 3
    assert Zotify.TOTAL_API_CALLS == 3
    # Sequential progress index and URI appear in each per-URI loader update.
    assert len(descriptions) == 1
    updates = descriptions[0].descs
    for index, (update, uri) in enumerate(zip(updates, uris), 1):
        assert f'[{index}/3]' in update
        assert uri in update


def test_fetch_uris_metadata_forbidden_bulk_endpoint_stops_without_retry_storm(http_mock):
    calls, state = http_mock
    Config.Values.update({API_CLIENT_ID: 'fake-client-id', API_CLIENT_LEGACY: True,
                          RETRY_ATTEMPTS: 3})
    state['handler'] = lambda url, kwargs: response_of(403, b'{"error":{"message":"forbidden"}}')
    Zotify.LEGACY_API_ENDOINTS = True
    try:
        Zotify.TOTAL_API_CALLS = 0
        # Forbidden bulk endpoint returns immediately (no retry storm); legacy is
        # disabled; the per-URI fallback gets one bounded 403 each and the
        # metadata fetch fails loudly instead of looping.
        with pytest.raises(ValueError, match='No Metadata Fetched'):
            Content.fetch_uris_metadata(['track:onlyone'], Track)
        assert len(calls) == 2  # 1 bulk + 1 per-URI fallback, nothing more
        assert Zotify.LEGACY_API_ENDOINTS is False
    finally:
        Zotify.LEGACY_API_ENDOINTS = True


# --------------------------------------------------------------------------
# invoke_url bounded retry and timeout behavior
# --------------------------------------------------------------------------

def test_invoke_url_retries_429_with_retry_after_and_counts_requests(http_mock):
    calls, state = http_mock
    Config.Values.update({API_CLIENT_ID: 'fake-client-id', RETRY_ATTEMPTS: 2})

    def handler(url, kwargs):
        if len(calls) == 1:
            return response_of(429, b'{"error":{"message":"rate limited"}}', {'retry-after': '0'})
        return response_of(200, b'{"name": "recovered"}')

    state['handler'] = handler
    Zotify.TOTAL_API_CALLS = 0
    assert Zotify.invoke_url('https://example.invalid/x') == {NAME: 'recovered'}
    assert len(calls) == 2
    assert Zotify.TOTAL_API_CALLS == 2


def test_invoke_url_timeout_is_bounded_and_never_raises(http_mock):
    calls, state = http_mock
    Config.Values.update({API_CLIENT_ID: 'fake-client-id', RETRY_ATTEMPTS: 1})

    def handler(url, kwargs):
        raise requests.exceptions.Timeout('synthetic timeout')

    state['handler'] = handler
    Zotify.TOTAL_API_CALLS = 0
    assert Zotify.invoke_url('https://example.invalid/x') == {}
    # Timeout is swallowed inside get_request and surfaces as an empty response:
    # exactly retries+1 attempts, each counted, and no exception escapes.
    assert len(calls) == 2
    assert Zotify.TOTAL_API_CALLS == 2


def test_invoke_url_nextable_follows_next_page_and_preserves_uri_order(http_mock):
    calls, state = http_mock
    Config.Values.update({API_CLIENT_ID: 'fake-client-id'})
    page_one = {'items': [{'uri': 'spotify:track:a'}, {'uri': 'spotify:track:b'}],
                'next': 'https://example.invalid/page2'}
    page_two = {'items': [{'uri': 'spotify:track:c'}], 'next': None}

    def handler(url, kwargs):
        return response_of(200, jsonlib.dumps(page_one if 'page2' not in url else page_two).encode())

    state['handler'] = handler
    Zotify.TOTAL_API_CALLS = 0
    items = Zotify.invoke_url_nextable('https://example.invalid/page1')
    assert [i[URI] for i in items] == ['spotify:track:a', 'spotify:track:b', 'spotify:track:c']
    assert len(calls) == 2
    assert Zotify.TOTAL_API_CALLS == 2


# --------------------------------------------------------------------------
# Retry configuration scaling
# --------------------------------------------------------------------------

def test_retry_delay_escalates_exponentially_when_configured():
    Config.Values.update({RETRY_DELAY: 1.0, ESCALATING_DELAY: True})
    assert Config.get_retry_delay(0) == 1.0
    assert Config.get_retry_delay(1) == 2.0
    assert Config.get_retry_delay(3) == 8.0
    Config.Values.update({RETRY_DELAY: 1.0, ESCALATING_DELAY: False})
    assert Config.get_retry_delay(3) == 1.0
    Config.Values[RETRY_DELAY] = -5.0
    assert Config.get_retry_delay(0) == 0.0
    Config.Values[RETRY_DELAY] = 5.0


def test_negative_retry_attempts_clamp_to_single_attempt():
    Config.Values[RETRY_ATTEMPTS] = -3
    assert Config.get_retry_attempts() == 0
    Config.Values[RETRY_ATTEMPTS] = 0


# --------------------------------------------------------------------------
# CLI integration: real pipeline, mocked HTTP, no duplicate effects
# --------------------------------------------------------------------------

@pytest.fixture
def synthetic_audio(tmp_path):
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.fail('FFmpeg and FFprobe are required for Pass D integration (no skips)')
    source = tmp_path / 'synthetic-tone.ogg'
    encoders = subprocess.run(['ffmpeg', '-hide_banner', '-encoders'],
                              check=True, capture_output=True, text=True).stdout
    # Some macOS builds ship only FFmpeg's native stereo Vorbis encoder.
    codec = (['-c:a', 'libvorbis'] if 'libvorbis' in encoders else
             ['-ac', '2', '-c:a', 'vorbis', '-strict', '-2'])
    subprocess.run(['ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                    '-i', 'sine=frequency=440:duration=0.15', *codec, str(source)],
                   check=True, capture_output=True)
    return source.read_bytes()


def playlist_item(track_id, track_name):
    return {'item': {'uri': f'spotify:track:{track_id}', 'type': 'track', 'name': track_name,
                     'duration_ms': 150, 'is_playable': True,
                     'artists': [{'uri': 'spotify:artist:art1', 'type': 'artist',
                                  'name': 'Fixture Artist'}],
                     'album': {'uri': f'spotify:album:{ALBUM_ID}', 'name': 'Fixture Album',
                               'album_type': 'album', 'total_tracks': 2}},
            'added_at': None, 'added_by': None, 'is_local': False}


PLAYLIST_ITEMS = [playlist_item('tracka', 'Track A'), playlist_item('trackb', 'Track B')]


def install_cli_backend(http_mock, synthetic_audio, monkeypatch):
    """Wire the mocked web API + synthetic audio stream onto the real pipeline.

    Everything downstream (Query parsing, metadata parsing, FFmpeg transcode,
    Mutagen tagging, SongArchive writes) is real production code.
    """
    calls, state = http_mock
    stream_calls = []

    class FixtureStream:
        size = len(synthetic_audio)

        def __init__(self):
            self.buffer = io.BytesIO(synthetic_audio)
            self.eof_reads = 0

        def stream(self):
            if self.buffer.tell() == self.size:
                self.eof_reads += 1
                if self.eof_reads > 10:
                    pytest.fail('synthetic stream still being read after EOF')
            return self.buffer

    def fetch_stream(content, **kw):
        stream_calls.append(content.id)
        return FixtureStream()

    monkeypatch.setattr(Zotify, 'get_content_stream', fetch_stream)
    Config.Values.update({API_CLIENT_ID: 'fake-client-id', API_CLIENT_LEGACY: True,
                          OPTIMIZED_DOWNLOADING: True, EXPORT_M3U8: True})

    album_meta = {'uri': f'spotify:album:{ALBUM_ID}', 'name': 'Fixture Album',
                  'total_tracks': 2, 'type': 'album'}

    def handler(url, kwargs):
        if '/playlists/' in url and '/items' in url:      # playlist items page
            return response_of(200, jsonlib.dumps({'items': PLAYLIST_ITEMS, 'next': None}).encode())
        if '/playlists/' in url:                          # playlist metadata
            return response_of(200, jsonlib.dumps({
                'uri': f'spotify:playlist:{PLAYLIST_ID}', 'name': 'Pass D Playlist',
                'type': 'playlist'}).encode())
        if '/albums' in url and 'ids=' in url:            # totals-only bulk album fetch
            return response_of(200, jsonlib.dumps({'albums': [album_meta]}).encode())
        if '/albums' in url:                              # per-URI album metadata
            return response_of(200, jsonlib.dumps(album_meta).encode())
        raise AssertionError(f'unexpected HTTP request: {url}')

    state['handler'] = handler
    return stream_calls


def run_cli_query(monkeypatch, urls='spotify:playlist:' + PLAYLIST_ID, file_of_urls=None):
    """Drive app.perform_query exactly like the CLI; return the Query it built."""
    from zotify import app

    made = []
    real_init = Query.__init__

    def spy_init(self, timestamp):
        real_init(self, timestamp)
        made.append(self)

    monkeypatch.setattr(Query, '__init__', spy_init)
    args = Namespace(urls=urls, file_of_urls=file_of_urls, verify_library=False,
                     liked_songs=False, user_playlists=False, followed_artists=False,
                     followed_albums=False, search=None)
    app.perform_query(args)
    assert len(made) == 1, 'CLI must build exactly one Query'
    return made[0]


def test_cli_url_mode_downloads_each_file_once_and_archives_once(
        http_mock, synthetic_audio, monkeypatch):
    stream_calls = install_cli_backend(http_mock, synthetic_audio, monkeypatch)
    query = run_cli_query(monkeypatch)
    assert query.parsed_request[0] == ['playlist:' + PLAYLIST_ID]

    root = Path(Config.get_root_path())
    files = sorted(root.rglob('*.mp3'))
    assert len(files) == 2, f'expected exactly 2 MP3s, got {[str(f) for f in files]}'
    assert {f.name for f in files} == {'Fixture Artist - Track A.mp3',
                                       'Fixture Artist - Track B.mp3'}
    # One stream fetch per track: no duplicate downloads.
    assert sorted(stream_calls) == ['tracka', 'trackb']
    # Global archive: exactly one row per track, no duplicates.
    assert sorted(SongArchive().ids()) == ['tracka', 'trackb']
    # Directory archives agree with the global rows.
    for f in files:
        assert SongArchive(f.parent).ids()
    tracks = {t.id: t for t in query.ALL_NODES.values() if isinstance(t, Track)}
    assert tracks['tracka']._downloaded and tracks['trackb']._downloaded
    # Real ID3 tags landed on the physical files.
    from mutagen.id3 import ID3
    for f in files:
        assert ID3(str(f)).get('TIT2') is not None


def test_cli_file_of_urls_mode_runs_the_same_query(http_mock, synthetic_audio, monkeypatch, tmp_path):
    stream_calls = install_cli_backend(http_mock, synthetic_audio, monkeypatch)
    url_file = tmp_path / 'urls.txt'
    url_file.write_text('spotify:playlist:' + PLAYLIST_ID + '\n')
    query = run_cli_query(monkeypatch, urls=None, file_of_urls=str(url_file))
    assert query.parsed_request[0] == ['playlist:' + PLAYLIST_ID]
    assert len(list(Path(Config.get_root_path()).rglob('*.mp3'))) == 2
    assert sorted(stream_calls) == ['tracka', 'trackb']


def test_totals_only_requests_scale_with_albums_not_tracks(http_mock, synthetic_audio, monkeypatch):
    install_cli_backend(http_mock, synthetic_audio, monkeypatch)
    # Parse metadata only (no download), then observe the enrichment requests.
    query = Query('pass-d-totals')
    query.request('spotify:playlist:' + PLAYLIST_ID)
    query.parse_query_metadata(query.fetch_query_metadata())

    tracks = [t for t in query.ALL_NODES if isinstance(t, Track)]
    assert len(tracks) == 2 and tracks[0].album is tracks[1].album
    shared = tracks[0].album
    assert shared is not None and shared.total_tracks == 2
    # Complete playlist metadata needs no fetch; missing totals need one.
    album_requests = []
    track_requests = []
    real_fetch = Content.fetch_uris_metadata

    def spy_fetch(cls, uris, ContClass, **kwargs):
        if ContClass is Album:
            album_requests.append(list(uris))
        elif ContClass is Track:
            track_requests.append(list(uris))
        return real_fetch(uris, ContClass, **kwargs)

    monkeypatch.setattr(Content, 'fetch_uris_metadata', classmethod(spy_fetch))
    query.conditional_metadata()
    assert album_requests == [] and track_requests == []
    shared.total_tracks = None
    query.conditional_metadata()
    assert shared.total_tracks == 2
    # One totals request for the single shared album — never a per-track fetch.
    assert album_requests == [['album:' + ALBUM_ID]]
    assert track_requests == []


def test_simulated_interruption_creates_no_duplicate_files_or_archive_rows(
        http_mock, synthetic_audio, monkeypatch):
    install_cli_backend(http_mock, synthetic_audio, monkeypatch)
    original_fetch = Zotify.get_content_stream
    seen = []

    def interrupting(content, **kw):
        seen.append(content.id)
        if len(seen) == 2:
            raise KeyboardInterrupt('simulated interruption on second track')
        return original_fetch(content, **kw)

    monkeypatch.setattr(Zotify, 'get_content_stream', interrupting)
    # Query.download() handles KeyboardInterrupt as a clean user cancel (no re-raise).
    query = run_cli_query(monkeypatch)

    root = Path(Config.get_root_path())
    files = sorted(root.rglob('*.mp3'))
    tmps = list(root.rglob('*.tmp'))
    # The interrupted track leaves at most its temp file; no partial final file.
    assert len(files) == 1
    assert len(tmps) <= 1
    # Archive holds exactly the completed track — no duplicate or phantom row.
    ids = SongArchive().ids()
    assert len(ids) == 1
    assert len(ids) == len(set(ids))
    tracks = {t.id: t for t in query.ALL_NODES.values() if isinstance(t, Track)}
    completed = [tid for tid, t in tracks.items() if t._downloaded]
    assert len(completed) == 1
    assert ids == completed


def test_local_and_unavailable_entries_skip_before_metadata_work(monkeypatch):
    query = Query('pass-d-local-skip')
    local = Track('local:Artist:Album:Song:180')
    local.is_playable = True
    unavailable = Track('track:unavailable-passd')
    unavailable.is_playable = False
    playlist = Playlist('playlist:passd')
    playlist.tracks_or_eps.extend([local, unavailable])
    for t in (local, unavailable):
        playlist.adopt(t)
    query.requested_objs = [[playlist]]

    # Local URI skips before any output-path or archive work.
    def no_output(*a, **k):
        raise AssertionError('local track must not expand an output path')

    monkeypatch.setattr(local, 'output_path', no_output)
    assert local.check_skippable(ParentStack([playlist, local]))

    # Missing album metadata would trigger requests if either track leaked through.
    local.album = Album('album:local-only')
    unavailable.album = Album('album:unavailable-only')
    assert local.album.needs_metadata() and unavailable.album.needs_metadata()
    fetches = []
    real_fetch = Content.fetch_uris_metadata

    def spy(cls, uris, ContClass, **kwargs):
        fetches.append((list(uris), ContClass))
        return real_fetch(uris, ContClass, **kwargs)

    monkeypatch.setattr(Content, 'fetch_uris_metadata', classmethod(spy))
    query.conditional_metadata()
    assert fetches == [], 'neither track nor its album should be requested'