"""Z05 Pass A — config resolution and path parity.

Every assertion compares RESOLVED paths inside temporary homes
(monkeypatched HOME), never raw config strings, and drives the real
Config.load() code with synthetic CLI args. Offline only: conftest blocks
socket connections; no real credentials, no network.
"""
from argparse import Namespace
from pathlib import Path

import pytest

from zotify.api import Album, Artist, Content, Episode, HierarchicalNode, LikedSong, ParentStack, Playlist, Track
from zotify.config import CONFIG_VALUES, Config
from zotify.const import (
    CONFIG_FILE, CREDENTIALS_LOCATION, DEBUG, OUTPUT, OUTPUT_ALBUM,
    OUTPUT_PLAYLIST_EXT, ROOT_PATH, ROOT_PODCAST_PATH, SONG_ARCHIVE_LOCATION,
    TEST_MODE, TYPE, DEFAULT,
)


def cli_args(**overrides) -> Namespace:
    """Synthetic CLI namespace: unset values behave like absent flags."""
    base = {'config_location': None, 'update_config': False, 'update_archive': False,
            'verify_library': False, DEBUG.lower(): False, TEST_MODE.lower(): False}
    base.update({k.lower(): v for k, v in overrides.items()})
    return Namespace(**base)


def fresh_values() -> dict:
    from zotify.utils import safe_typecast
    return {key: safe_typecast(spec, DEFAULT, spec[TYPE])
            for key, spec in CONFIG_VALUES.items()}


@pytest.fixture
def fresh_home(tmp_path, monkeypatch):
    """A temporary HOME with default system paths resolved against it."""
    fake_home = tmp_path / 'home'
    fake_home.mkdir()
    monkeypatch.setenv('HOME', str(fake_home))
    monkeypatch.setattr('zotify.config.system', lambda: 'Darwin')
    monkeypatch.setattr(Config, 'Values', fresh_values())
    return fake_home


def resolve(key: str) -> Path:
    getter = {
        ROOT_PATH: Config.get_root_path,
        ROOT_PODCAST_PATH: Config.get_root_podcast_path,
        CREDENTIALS_LOCATION: Config.get_credentials_location,
        SONG_ARCHIVE_LOCATION: Config.get_song_archive_location,
    }[key]
    return Path(getter()).resolve()


@pytest.fixture
def episode_graph(tmp_path, monkeypatch):
    from zotify.api import Show
    podcast_root = tmp_path / 'podcasts'
    podcast_root.mkdir()
    Config.Values[ROOT_PODCAST_PATH] = str(podcast_root)
    monkeypatch.setattr(Episode, '_path_root', Config.get_root_podcast_path())

    def make(show_name):
        show = Show('show:' + '5' * 22)
        show.name = show_name
        episode = Episode('episode:' + '6' * 22)
        episode.name, episode.show = 'Episode Title', show
        show.adopt(episode)
        return episode, ParentStack([show, episode])
    return make


# ---------------------------------------------------------------- golden layouts

def test_default_golden_paths_for_all_query_types(track_graph):
    """Playlists, albums and liked songs all resolve to flat
    `{first artist} - {title}.mp3` layouts under the temp library root."""
    root = Path(Config.get_root_path()).resolve()

    # Playlist: `{playlist}/{first artist} - {song_name}.mp3`, no extra nesting
    track, stack = track_graph(artist='Ada', title='Wonder', playlist='My/Playlist#')
    assert track.output_path(stack).resolve() == root / 'My_Playlist_/Ada - Wonder.mp3'

    # Album: `{album}/{artist} - {song_name}.mp3`
    album = Album('album:' + '7' * 22)
    album.name = 'Rhythm'
    album_track = Track('track:' + '8' * 22)
    album_track.name = 'Beat'
    album_track.artists = [Artist('artist:' + '9' * 22)]
    album_track.artists[0].name = 'Ada'
    album_track.album = album
    album.tracks.append(album_track)
    album.adopt(album_track)
    assert album_track.output_path(ParentStack([album, album_track])).resolve() \
        == root / 'Rhythm/Ada - Beat.mp3'

    # Liked songs: rendered through the renderer, flat under 'Liked Songs/'
    liked = LikedSong('2026-01-01 00:00:00')
    liked_track = Track('track:' + 'a' * 22)
    liked_track.name = 'Wonder'
    liked_track.artists = [Artist('artist:' + 'b' * 22)]
    liked_track.artists[0].name = 'Ada'
    liked._main_items.append(liked_track)
    assert liked_track.output_path(ParentStack([liked, liked_track])).resolve() \
        == root / 'Liked Songs/Ada - Wonder.mp3'

    # Singles default template stays flat at root level
    assert Config.get_output('Query') == '{artist} - {song_name}'


def test_explicit_cli_templates_override_defaults(track_graph):
    with Config.temporary_config(OUTPUT, 'Explicit/{song_name}', str):
        track, stack = track_graph(artist='Ada', title='Wonder')
        assert track.output_path(stack) == Path(Config.get_root_path()) / 'Explicit/Wonder.mp3'
    with Config.temporary_config(OUTPUT_ALBUM, 'Alt/{artist}_{song_name}', str):
        assert Config.get_output('Album') == 'Alt/{artist}_{song_name}'
    with Config.temporary_config(OUTPUT_PLAYLIST_EXT, 'PL/{song_name}', str):
        track, stack = track_graph(playlist='Mix')
        assert track.output_path(stack) == Path(Config.get_root_path()) / 'PL/Title.mp3'


def test_podcast_episode_falls_back_inside_podcast_root(episode_graph):
    episode, stack = episode_graph('..')
    podcast_root = Path(Config.get_root_podcast_path()).resolve()
    path = Path(episode.output_path(stack)).resolve()
    assert path == podcast_root / f'{episode.id}.{episode._ext}'
    assert path.is_relative_to(podcast_root)


# ------------------------------------------------- tilde / dot-relative / ~ handling

def test_tilde_home_resolves_in_temporary_home(fresh_home):
    Config.load(cli_args())
    assert resolve(ROOT_PATH) == (fresh_home / 'Music/Zotify Music').resolve()
    assert Path(Config.get_root_podcast_path()).resolve() == (fresh_home / 'Music/Zotify Podcasts').resolve()

    Config.Values[ROOT_PATH] = '~/Music/Custom'
    assert resolve(ROOT_PATH) == (fresh_home / 'Music/Custom').resolve()


def test_dot_relative_settings_stay_under_root(fresh_home):
    Config.load(cli_args())
    root = resolve(ROOT_PATH)

    # A dot-relative archive FILE setting resolves under root. Because a
    # dotfile has no suffix, ensure_path_is_file appends the default name.
    Config.Values[SONG_ARCHIVE_LOCATION] = '.song_archive'
    assert resolve(SONG_ARCHIVE_LOCATION) == (root / '.song_archive/.song_archive').resolve()
    # A dot-relative DIRECTORY setting gets the default filename inside it.
    Config.Values[SONG_ARCHIVE_LOCATION] = '.archive-dir'
    assert resolve(SONG_ARCHIVE_LOCATION) == (root / '.archive-dir/.song_archive').resolve()

    Config.Values[CREDENTIALS_LOCATION] = '.creds'
    assert resolve(CREDENTIALS_LOCATION) == (root / '.creds/credentials.json').resolve()

    from zotify.const import API_CREDENTIALS_LOCATION
    Config.Values[API_CREDENTIALS_LOCATION] = '.apicreds'
    assert Path(Config.get_api_credentials_location()).resolve() \
        == (root / '.apicreds/api_credentials.json').resolve()


def test_absolute_and_missing_path_settings_resolve_without_moving(tmp_path, fresh_home):
    Config.load(cli_args())

    elsewhere = tmp_path / 'elsewhere'
    Config.Values[ROOT_PATH] = str(elsewhere)
    assert resolve(ROOT_PATH) == elsewhere.resolve()
    # missing dirs are created on access; nothing is relocated, no config rewrite
    assert elsewhere.is_dir()

    missing_creds = tmp_path / 'creds-dir'
    Config.Values[CREDENTIALS_LOCATION] = str(missing_creds)
    assert resolve(CREDENTIALS_LOCATION) == (missing_creds / 'credentials.json').resolve()


def test_explicit_file_settings_are_used_verbatim(tmp_path, fresh_home):
    Config.load(cli_args())

    suffixless = tmp_path / 'my-archive'  # no suffix: treated as directory + default name
    Config.Values[SONG_ARCHIVE_LOCATION] = str(suffixless)
    assert resolve(SONG_ARCHIVE_LOCATION) == (suffixless / '.song_archive').resolve()

    named_file = tmp_path / 'custom.json'
    Config.Values[CREDENTIALS_LOCATION] = str(named_file)
    assert resolve(CREDENTIALS_LOCATION) == named_file.resolve()


# ------------------------------------------------------------- system default locations

def test_dynamic_defaults_land_in_system_config_dir(fresh_home):
    sysdir = fresh_home / 'Library/Application Support/Zotify'
    Config.load(cli_args())
    assert (sysdir / CONFIG_FILE).is_file()  # load() already created the dir + file
    assert resolve(CREDENTIALS_LOCATION) == (sysdir / 'credentials.json').resolve()
    from zotify.const import API_CREDENTIALS_LOCATION
    assert Path(Config.get_api_credentials_location()).resolve() == (sysdir / 'api_credentials.json').resolve()
    assert resolve(SONG_ARCHIVE_LOCATION) == (sysdir / '.song_archive').resolve()


def test_cli_config_location_selects_file_and_cli_overrides_win(tmp_path, fresh_home):
    cfg_dir = tmp_path / 'cli-cfg'
    cfg_dir.mkdir()
    (cfg_dir / CONFIG_FILE).write_text(
        '{"OUTPUT_PLAYLIST_EXT": "{playlist}/{song_name}",'
        f' "ROOT_PATH": "{tmp_path / "from-file-root"}"}}',
        encoding='utf-8')
    Config.load(cli_args(config_location=str(cfg_dir)))
    assert Config.get_output('Playlist') == '{playlist}/{song_name}'
    assert resolve(ROOT_PATH) == (tmp_path / 'from-file-root').resolve()

    # CLI overrides file values — compared as resolved paths, not raw strings
    cli_root = tmp_path / 'cli-root'
    Config.load(cli_args(config_location=str(cfg_dir),
                         root_path=str(cli_root),
                         output_playlist_ext='{playlist}/{song_name}'))
    assert resolve(ROOT_PATH) == cli_root.resolve()
    assert resolve(ROOT_PATH) != (tmp_path / 'from-file-root').resolve()


def test_fresh_config_file_is_created_and_never_rewritten(fresh_home):
    sysdir = fresh_home / 'Library/Application Support/Zotify'
    Config.load(cli_args())
    created = sysdir / CONFIG_FILE
    assert created.is_file()
    before = created.read_bytes()
    # A second run with no flags must not rewrite the user's config.
    Config.load(cli_args())
    assert created.read_bytes() == before


def test_debug_and_update_config_write_separate_files(fresh_home):
    sysdir = fresh_home / 'Library/Application Support/Zotify'
    Config.load(cli_args(update_config=True))
    assert (sysdir / CONFIG_FILE).is_file()
    config_before = (sysdir / CONFIG_FILE).read_bytes()
    Config.load(cli_args(debug=True))
    assert (sysdir / 'config_DEBUG.json').is_file()
    assert (sysdir / CONFIG_FILE).read_bytes() == config_before  # no silent rewrite


# ------------------------------------------------------------ renderer parity extras

def test_renderer_sanitizes_assembled_component_once(track_graph):
    """A title containing template-like braces must not re-expand, and the
    assembled component is sanitized exactly once."""
    track, stack = track_graph(artist='Ada', title='{song_name} #1')
    path = track.output_path(stack)
    # Single substitution pass: the title's braces stay literal; '#' -> '_' once.
    assert path.name == 'Ada - {song_name} _1.mp3'
    assert path.parent == Path(Config.get_root_path()) / 'Playlist'


def test_reserved_names_case_insensitive_matches_manager(track_graph):
    """Reserved-device substitution applies at a component start, is
    case-insensitive, and stops before an extension — byte-identical to the
    manager's sanitize_filename (verified against manager/utils.py)."""
    for reserved in ('CON', 'aux', 'NUL', 'com9', 'LPT3', 'PRN'):
        # A path component that IS the reserved name (playlist dir) -> replaced.
        track, stack = track_graph(artist='Ada', title='Wonder', playlist=reserved)
        path = track.output_path(stack)
        assert path.parent.name == '_', reserved
        # A component that is the reserved name plus an extension ->
        # only the name part replaced.
        track, stack = track_graph(artist='Ada', title='Wonder', playlist=f'{reserved}.radio')
        assert track.output_path(stack).parent.name == '_.radio', reserved
        # Reserved words embedded mid-component or with trailing non-extension
        # text are left untouched (manager parity).
        for kept in (f'My {reserved} Song', f'{reserved} - Wonder', f'{reserved}cast'):
            track, stack = track_graph(artist='Ada', title=kept)
            assert track.output_path(stack).name == f'Ada - {kept}.mp3', kept


def test_id_fallback_stays_inside_root(track_graph):
    root = Path(Config.get_root_path()).resolve()
    track, stack = track_graph()
    with pytest.MonkeyPatch.context() as mp:
        def boom(*args, **kwargs):
            raise ValueError('forced')
        mp.setattr(Track, 'fill_output_template', boom)
        path = track.output_path(stack)
    assert path == root / f'{track.id}.mp3'
    assert path.is_relative_to(root)