"""Pass D (Z08c): .zmd export/import relationship regression.

Offline roundtrip through the real MetadataIO paths: a synthetic playlist
is parsed with the production code (the client-API ITEMS page -> unwrap
copies added_at/added_by onto the item dicts -> from_resp keys them by the
relative playlist), exported with to_zmd over ALL_NODES (like Query.
conditional_metadata does), then imported with from_zmd into a fresh
hierarchy. Playlist membership, added_at/added_by relations and
parent/child links must survive. Synthetic fixtures only, no network,
no skips, no production edits.
"""
from base64 import b64encode
from datetime import datetime, timezone

from zotify.api import Album, HierarchicalNode, Playlist, Query, User
from zotify.config import Config, Zotify
from zotify.const import (ADDED_AT, ADDED_BY, ARTISTS, EXPORT_ZMD_LOCATION,
                          IMPORT_ZMD_LOCATION, IS_LOCAL, ITEM, ITEMS, NAME,
                          TOTAL, TRACKS, TYPE, URI, USER, ZMD_ENTRIES)
from zotify.metadata import MetadataIO


def _gid(index: int) -> str:
    """Synthetic 16-byte GID, base64 encoded like real API payloads."""
    return b64encode(index.to_bytes(16, 'big')).decode('ascii')


def _rid(index: int) -> str:
    return Zotify.gid_to_id(_gid(index))


# Node URIs are the internal 'type:id' form; parse_relatives strips the
# leading 'spotify:' segment from API response URIs, so responses use it.
PLAYLIST_URI = f'playlist:{_rid(1)}'
ALBUM_URI = f'album:{_rid(2)}'
TRACK_ALPHA_URI = f'track:{_rid(10)}'
TRACK_BETA_URI = f'track:{_rid(11)}'
# Canonical internal form the parser's ensure_user_resp produces.
USER_URI = f':{USER}:z08cuser'


def _resp_uri(kind: str, index: int) -> str:
    return f'spotify:{kind}:{_rid(index)}'


# Playlist.unwrap copies wrapper ADDED_AT verbatim; the real client API
# sends it in ISO-8601 UTC form, which is what must roundtrip unchanged.
ADDED_UTC_ALPHA = '2023-11-14T22:13:20Z'
ADDED_UTC_BETA = '2023-11-14T22:28:20Z'


def playlist_items_response():
    """Synthetic playlist response: ITEMS page in the real wrapper shape
    {item: {...}, added_at: <iso utc>, added_by: {...}|None, is_local: bool}.
    Items carry spotify-prefixed uri/type/name exactly like a real client-API
    items page, so ensure_uri keeps them and tracks are not local."""
    return {
        URI: _resp_uri('playlist', 1), TYPE: 'playlist', NAME: 'Z08c Road Trip',
        'owner': {URI: f'spotify:{USER_URI}', TYPE: USER, NAME: 'z08cuser'},
        ITEMS: {
            ITEMS: [
                {ITEM: {URI: _resp_uri('track', 10), TYPE: 'track',
                        NAME: 'Alpha Song'},
                 ADDED_AT: ADDED_UTC_ALPHA,
                 ADDED_BY: {URI: f'spotify:{USER_URI}', TYPE: USER, NAME: 'z08cuser'},
                 IS_LOCAL: False},
                {ITEM: {URI: _resp_uri('track', 11), TYPE: 'track',
                        NAME: 'Beta Song'},
                 ADDED_AT: ADDED_UTC_BETA,
                 ADDED_BY: None,
                 IS_LOCAL: False},
            ],
            TOTAL: 2,
        },
    }


def build_graph(monkeypatch, query=None):
    """Synthetic graph via the real parse path (unwrap -> from_resp)."""
    # added_by owner lookups would hit the network; keep them synthetic.
    monkeypatch.setattr(User, 'fetch_display_name',
                        classmethod(lambda cls, username: username))

    playlist = Playlist(PLAYLIST_URI)
    playlist.parse_metadata(None, playlist_items_response())
    if query is not None:
        query.requested_objs = [[playlist]]

    album = Album(ALBUM_URI)
    album.parse_metadata(None, {URI: _resp_uri('album', 2), TYPE: 'album',
                                NAME: 'Z08c Album',
                                ARTISTS: [{URI: _resp_uri('artist', 3),
                                           TYPE: 'artist', NAME: 'Z08c Artist'}]})
    track_alpha = playlist.tracks_or_eps[0]
    track_alpha.album = album
    playlist.adopt(album)
    album.adopt(track_alpha)
    # Album.tracks aliases Album._main_items; populate through the real
    # parse path so the tracks list is a serialized attribute too
    album.parse_metadata(None, {URI: _resp_uri('album', 2), TYPE: 'album',
                                TRACKS: {ITEMS: [{URI: _resp_uri('track', 10),
                                                  TYPE: 'track', NAME: 'Alpha Song'}]}})
    return playlist, album


def roundtrip(playlist, album, tmp_path, query=None):
    """Export ALL_NODES through a real Query, import into a fresh hierarchy."""
    (tmp_path / 'export').mkdir(parents=True, exist_ok=True)
    Config.Values.update({
        EXPORT_ZMD_LOCATION: str(tmp_path / 'export'),
        IMPORT_ZMD_LOCATION: str(tmp_path / 'export'),
    })

    # Query.__init__ resets ALL_NODES, so the Query must exist before the
    # graph is built; build_graph registers it in requested_objs.
    if query is None:
        query = Query('20261216-000000')
    # The real CLI exports the whole node registry (conditional_metadata
    # calls to_zmd(self.id, self.ALL_NODES)); Users/Albums must be included
    # so link targets exist for relinking on import.
    MetadataIO.to_zmd('20261216-000000',
                      set(HierarchicalNode.ALL_NODES.values()) | {query})
    zmd_path = tmp_path / 'export' / '20261216-000000.zmd'
    assert zmd_path.is_file(), 'to_zmd must write the timestamped .zmd file'

    # Import into the same live registry, like the real CLI:
    # handle_zmd_prefetch -> from_zmd runs against the Query's registry.
    MetadataIO.from_zmd()
    imported = Playlist.get_if_exists(PLAYLIST_URI)
    assert imported is not None, 'playlist must be re-instantiated from .zmd'
    assert imported is not playlist
    return imported


def test_roundtrip_preserves_membership_and_order(tmp_path, monkeypatch):
    query = Query('20261216-000000')  # before graph: Query resets ALL_NODES
    playlist, album = build_graph(monkeypatch, query)
    before = [str(t) for t in playlist.tracks_or_eps]
    imported = roundtrip(playlist, album, tmp_path, query)

    assert [str(t) for t in imported.tracks_or_eps] == before
    assert [t.name for t in imported.tracks_or_eps] == ['Alpha Song', 'Beta Song']
    assert imported.length == 2

    # parent/child edges survive the link roundtrip
    for track in imported.tracks_or_eps:
        assert imported in track.parents
    assert set(imported.tracks_or_eps) <= imported.children
    assert Album.get_if_exists(ALBUM_URI) in imported.children


def test_roundtrip_preserves_added_at_per_playlist(tmp_path, monkeypatch):
    query = Query('20261216-000000')
    playlist, album = build_graph(monkeypatch, query)
    imported = roundtrip(playlist, album, tmp_path, query)

    for orig, new in zip(playlist.tracks_or_eps, imported.tracks_or_eps):
        assert orig.added_at[playlist] == new.added_at[imported]
    alpha_new, beta_new = imported.tracks_or_eps
    assert alpha_new.added_at[imported] == ADDED_UTC_ALPHA
    assert beta_new.added_at[imported] == ADDED_UTC_BETA


def test_roundtrip_preserves_added_by_user_relation(tmp_path, monkeypatch):
    query = Query('20261216-000000')
    playlist, album = build_graph(monkeypatch, query)
    imported = roundtrip(playlist, album, tmp_path, query)

    # tracks_or_eps is a set-backed structure; compare by identity/uri
    alpha_new = next(t for t in imported.tracks_or_eps if t.uri == TRACK_ALPHA_URI)
    beta_new = next(t for t in imported.tracks_or_eps if t.uri == TRACK_BETA_URI)
    alpha_by = alpha_new.added_by.get(imported)
    assert isinstance(alpha_by, User), 'added_by must be re-linked to a User node'
    assert alpha_by.uri == USER_URI
    assert beta_new.added_by.get(imported) is None
    # the User node itself is restored and reachable
    assert User.get_if_exists(USER_URI) is alpha_by


def test_roundtrip_preserves_track_album_relationship(tmp_path, monkeypatch):
    query = Query('20261216-000000')
    playlist, album = build_graph(monkeypatch, query)
    imported = roundtrip(playlist, album, tmp_path, query)

    new_album = Album.get_if_exists(ALBUM_URI)
    assert new_album is not None
    alpha_new = next(t for t in imported.tracks_or_eps if t.uri == TRACK_ALPHA_URI)
    assert alpha_new.album is new_album
    assert new_album in alpha_new.parents
    assert new_album.tracks == [alpha_new]


def test_exported_file_serializes_links(tmp_path, monkeypatch):
    """The .zmd file itself: V1 links for every relationship, no raw objects."""
    import json
    query = Query('20261216-000000')
    playlist, album = build_graph(monkeypatch, query)
    roundtrip(playlist, album, tmp_path, query)
    raw = json.loads((tmp_path / 'export' / '20261216-000000.zmd').read_text())

    assert raw['ZMD_VERSION'] == 1
    entries = raw[ZMD_ENTRIES]
    pl_link = f'<Playlist@{PLAYLIST_URI}>'
    assert pl_link in entries
    pl_entry = entries[pl_link]
    assert pl_entry[NAME] == 'Z08c Road Trip'

    alpha = pl_entry['tracks_or_eps'][0]
    # tracks are serialized as links, not embedded objects
    assert alpha == f'<Track@{TRACK_ALPHA_URI}>'
    track_entry = entries[alpha]
    # relationship attributes are links, not embedded objects
    assert track_entry['album'] == f'<Album@{ALBUM_URI}>'
    added_by = track_entry[ADDED_BY]
    assert isinstance(added_by, dict)
    assert added_by[pl_link] == f'<User@{USER_URI}>'
    # the Album's tracks list serializes as links too
    album_entry = entries[f'<Album@{ALBUM_URI}>']
    assert album_entry['tracks'] == [f'<Track@{TRACK_ALPHA_URI}>']
    # URI is skipped by design (SKIP_ATTRS); links carry identity instead
    assert URI not in track_entry


def test_second_export_merges_without_losing_entries(tmp_path, monkeypatch):
    playlist, album = build_graph(monkeypatch)
    roundtrip(playlist, album, tmp_path)
    zmd_path = tmp_path / 'export' / '20261216-000000.zmd'

    # a second, different playlist exported to the same timestamped file
    import json
    second = Playlist(f'playlist:{_rid(4)}')
    second.name = 'Z08c Second'
    MetadataIO.to_zmd('20261216-000000', {second})

    entries = json.loads(zmd_path.read_text())[ZMD_ENTRIES]
    first_link = f'<Playlist@{PLAYLIST_URI}>'
    second_link = f'<Playlist@playlist:{_rid(4)}>'
    assert first_link in entries, 'merge must not truncate earlier entries'
    assert second_link in entries
    assert entries[first_link]['tracks_or_eps'] == \
           [f'<Track@{TRACK_ALPHA_URI}>', f'<Track@{TRACK_BETA_URI}>']
