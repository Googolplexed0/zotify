"""Z08b: bounded stream-read reconnect regression (offline, synthetic only).

Exercises the real Track.fetch_stream_content retry loop (zotify/api.py):
a transient read failure must call Zotify.reconnect() exactly once per retry,
the download then completes from a fresh finite stream, reconnects stay
within the configured bound, exactly one valid MP3 is produced, and each
archive (global + directory) holds exactly one row for the track.

The retry loop re-reads the SAME stream object handed to
fetch_stream_content, so the fixture models the reconnect contract the way
librespot does it: the Streamer resolves its chunks through the (re)connected
session, so the persistent per-stream BytesIO is rewound when Zotify.reconnect()
fires. Buffers are persistent — never recreated between reads (the Z08 hang).
No skips allowed.
"""
import io
import shutil
import subprocess
from pathlib import Path

import pytest
from mutagen.mp3 import MP3

from zotify.api import Track
from zotify.config import Config, LoginHandler, Zotify
from zotify.const import (BULK_WAIT_TIME, CHUNK_SIZE, DOWNLOAD_FORMAT,
                          ESCALATING_DELAY, LYRICS_TO_FILE,
                          LYRICS_TO_METADATA, OPTIMIZED_DOWNLOADING,
                          RETRY_ATTEMPTS, RETRY_DELAY, TRANSCODE_BITRATE)
from zotify.metadata import SongArchive


@pytest.fixture
def synthetic_mp3(tmp_path):
    """Real FFmpeg MP3 bytes; only the remote stream is synthetic."""
    if not shutil.which('ffmpeg') or not shutil.which('ffprobe'):
        pytest.fail('FFmpeg and FFprobe are required for the reconnect tests (no skips)')
    source = tmp_path / 'reconnect-tone.mp3'
    subprocess.run(['ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                    '-i', 'sine=frequency=440:duration=0.15', '-c:a', 'libmp3lame',
                    str(source)], check=True, capture_output=True)
    return source.read_bytes()


@pytest.fixture
def reconnect_harness(synthetic_mp3, monkeypatch):
    """Flaky-then-finite fetch_stream_content rig with reconnect spies.

    fetch_stream hands out exactly one stream whose buffer is a persistent
    BytesIO. The first read delivers audio, the second raises a transient
    OSError; Zotify.reconnect() (which the production loop calls before each
    retry) rewinds the same buffer — the fresh finite access point — so the
    retry re-reads it from zero to a clean EOF.

    state counters:
      reconnects       — Zotify.reconnect calls (the loop boundary)
      login_reconnects — the underlying LoginHandler.login5_reconnect chain
      streams          — stream objects handed out by fetch_stream
      rewinds          — reconnect-driven buffer rewinds
    """
    Config.Values.update({
        DOWNLOAD_FORMAT: 'mp3', LYRICS_TO_FILE: False, LYRICS_TO_METADATA: False,
        RETRY_ATTEMPTS: 2, RETRY_DELAY: 0.0, ESCALATING_DELAY: False,
        BULK_WAIT_TIME: 0.0, OPTIMIZED_DOWNLOADING: False,
        CHUNK_SIZE: 4096, TRANSCODE_BITRATE: 'auto',
    })
    monkeypatch.setattr('zotify.termoutput.tqdm.write', lambda *a, **k: None)

    class PersistentFlakyBuffer:
        """The object stream() returns: persistent BytesIO behind a read()
        wrapper that raises once (the transient failure), then serves the
        full finite payload to a clean EOF. Never recreated between reads."""
        def __init__(self, audio):
            self.buffer = io.BytesIO(audio)
            self.reads = 0
            self.rewound = False

        def read(self, n=-1):
            self.reads += 1
            if self.reads == 2:
                raise OSError('Z08B transient stream read failure')
            return self.buffer.read(n)

        def reconnect(self):
            # Fresh finite access point: same persistent buffer, rewound.
            self.buffer.seek(0)
            self.rewound = True

    class ReconnectAwareStream:
        size = len(synthetic_mp3)

        def __init__(self):
            self.payload = PersistentFlakyBuffer(synthetic_mp3)

        def stream(self):
            return self.payload

    state = {'reconnects': 0, 'login_reconnects': 0,
             'streams': [], 'rewinds': 0}
    harness = ReconnectAwareStream()

    def fetch_stream(_track):
        state['streams'].append(harness)
        return harness

    def fake_reconnect():
        state['reconnects'] += 1
        state['rewinds'] += 1
        harness.payload.reconnect()

    def fake_login5_reconnect():
        state['login_reconnects'] += 1
        return 'Z08B-RECONNECTED-SESSION'

    monkeypatch.setattr(Track, 'fetch_stream', fetch_stream)
    # Keep the real Zotify.reconnect chain; spy at the session boundary.
    # The fake re-arms the persistent stream buffer (fresh finite access
    # point) so the retry re-reads it to a clean EOF.
    def spy_login5_reconnect():
        fake_reconnect()
        return fake_login5_reconnect()

    monkeypatch.setattr(LoginHandler, 'login5_reconnect',
                        classmethod(lambda cls: spy_login5_reconnect()))
    monkeypatch.setattr(Zotify, 'SESSION', None)  # restored after the test
    state['harness'] = harness
    return state


def archive_rows(path: Path):
    return [line for line in path.read_text().splitlines() if line.strip()]


# --- Transient failure then fresh finite stream: bounded, single result -----

@pytest.mark.parametrize('attempts', [1, 2])
def test_transient_read_failure_reconnects_once_and_archives_exactly_one(
        reconnect_harness, track_graph, monkeypatch, attempts):
    Config.Values[RETRY_ATTEMPTS] = attempts
    track, stack = track_graph(artist='Reconnect Artist', title='Reconnect Title')
    track.duration_ms = 150  # realistic rate-limiter pacing only
    track.download(stack)

    harness = reconnect_harness['harness']
    # Exactly one reconnect per transient failure; the loop stops on success.
    assert reconnect_harness['reconnects'] == 1
    assert reconnect_harness['login_reconnects'] == 1
    assert reconnect_harness['rewinds'] == 1
    # Bounded: never exceeds the configured retry budget.
    assert reconnect_harness['reconnects'] <= attempts
    # fetch_stream is called once; the retry re-reads the same stream object.
    assert len(reconnect_harness['streams']) == 1
    assert harness.payload.rewound, 'reconnect must re-arm the persistent stream buffer'

    root = Path(Config.get_root_path())
    mp3s = sorted(root.rglob('*.mp3'))
    assert len(mp3s) == 1, f'exactly one MP3 expected, got {mp3s}'
    mp3 = mp3s[0]
    assert mp3.parent.name == 'Playlist'
    info = MP3(mp3).info
    assert info.length > 0 and info.bitrate > 0  # valid, playable MP3
    assert track._downloaded
    assert not list(root.rglob('*.tmp')), 'failed temp file must be cleaned up'

    global_archive = Path(Config.get_song_archive_location())
    dir_archive = mp3.parent / '.song_ids'
    global_rows, dir_rows = archive_rows(global_archive), archive_rows(dir_archive)
    assert len(global_rows) == 1, f'global archive must hold exactly one row: {global_rows}'
    g_fields = global_rows[0].split('\t')
    assert len(g_fields) == 6 and g_fields[0] == track.id  # six fields incl. ISRC
    assert len(dir_rows) == 1, f'directory archive must hold exactly one row: {dir_rows}'
    d_fields = dir_rows[0].split('\t')
    assert len(d_fields) == 5 and d_fields[0] == track.id  # five fields, rel path last
    assert d_fields[-1].endswith('.mp3')
    assert SongArchive().ids() == [track.id]
    assert SongArchive(mp3.parent).ids() == [track.id]
    assert SongArchive().obj_in_archive(track, required_suffix='.mp3') == mp3
    assert SongArchive(mp3.parent).obj_in_archive(track, required_suffix='.mp3') == mp3


# --- Exhausted retries: bounded reconnect count, nothing archived -----------

@pytest.mark.parametrize('attempts', [0, 1, 3])
def test_persistent_read_failure_reconnects_bounded_then_gives_up(
        reconnect_harness, track_graph, monkeypatch, attempts):
    Config.Values[RETRY_ATTEMPTS] = attempts
    track, stack = track_graph(artist='Reconnect Artist', title='Reconnect Title')

    class AlwaysBroken:
        size = 1024

        def stream(self):
            def read(_n):
                raise OSError('Z08B persistent stream read failure')
            return self

    broken = AlwaysBroken()

    def fetch_broken(_track):
        reconnect_harness['streams'].append(broken)
        return broken

    monkeypatch.setattr(Track, 'fetch_stream', fetch_broken)
    track.download(stack)

    # Exactly one reconnect per retry, never more; zero when unconfigured.
    # The spy lives on LoginHandler.login5_reconnect; each production-loop
    # retry passes through the real Zotify.reconnect once.
    assert reconnect_harness['login_reconnects'] == attempts
    assert reconnect_harness['reconnects'] == attempts
    assert len(reconnect_harness['streams']) == 1  # retry reuses the same stream

    root = Path(Config.get_root_path())
    assert not track._downloaded
    assert not list(root.rglob('*.mp3'))
    assert not SongArchive().ids()
    assert not list(root.rglob('.song_ids'))
    assert not list(root.rglob('*.tmp'))