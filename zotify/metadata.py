from base64 import b64encode, b64decode
from music_tag import AudioFile, load_file
from music_tag.file import TAG_MAP_ENTRY, MetadataItem
from music_tag.mp4 import freeform_set
from mutagen.id3 import TXXX

from zotify.api import *


def regularize_libre_md(content_type: type[Content], resp: dict[str, str | list[dict] | dict], uri: str) -> None:
    if content_type is Track:
        if resp.get(ALBUM):         resp[ALBUM][ALBUM_TYPE] = str.lower(resp[ALBUM].pop(TYPE, ALBUM))
    elif content_type is Album:
        if resp.get(TYPE):          resp[ALBUM_TYPE]        = str.lower(resp.pop(TYPE))
    elif content_type is Playlist:
        if resp.get(ATTRIBUTES):    resp.update(resp.pop(ATTRIBUTES))
    resp.update({URI: ":" + uri, TYPE: content_type.type_attr})
    if resp.get(RESTRICTION) and resp.get(ALTERNATIVE): # handle relinking
        real_alts: list[dict] = [alt for alt in resp[ALTERNATIVE] if alt.get(GID) and alt.get(FILE)]
        if not real_alts: return
        resp.update(max(real_alts, key=lambda a: len(a[FILE])))
        resp.update({URI: f":{content_type.type_attr}:{Zotify.gid_to_id(resp[GID])}",
                     GID: Zotify.gid_to_bytes(resp[GID])})
        del resp[RESTRICTION]; del resp[ALTERNATIVE]


class MetadataIO:
    PARSE_AS_STR        = {ADDED_AT, ALBUM_TYPE, CONSUMPTION_ORDER, DESCRIPTION, DISPLAY_NAME,
                           EXTERNAL_URL, ID, ITEM_ID, LABEL, NAME, PUBLISHER, RELEASE_DATE, REVISION, SNAPSHOT_ID,}
    PARSE_AS_INT        = {DISC_NUMBER, LENGTH, POPULARITY, TIMESTAMP, TOTAL_EPISODES, TOTAL_TRACKS,}
    PARSE_AS_BOOL       = {COLLABORATIVE, DELETED_BY_OWNER, EXPLICIT, IS_EXTERNALLY_HOSTED, IS_LOCAL, IS_PLAYABLE, PUBLIC,}
    
    def from_resp(self, obj: Content, relative: Content | None, resp: dict) -> dict[str]:
        for attr in self.PARSE_AS_STR:
            setattr(self, attr, safe_typecast(resp, attr, str))
        for attr in self.PARSE_AS_INT:
            setattr(self, attr, safe_typecast(resp, attr, int))
        for attr in self.PARSE_AS_BOOL:
            setattr(self, attr, safe_typecast(resp, attr, bool))
        self.external_urls          : dict              = resp.get(EXTERNAL_URLS)
        self.gid                    : bytes             = resp.get(GID)
        # self.lyrics               : list[str]         = resp.get(LYRICS)
        
        def ensure_uri(item: dict | None, type_attr_and_ind: str):
            if item is None: return
            gid: bytes | None = item.get(GID);  uri: str | None = item.get(URI)
            name:  str | None = item.get(NAME); typ: str | None = item.get(TYPE)
            
            # handle missing TYPE
            if not typ: 
                if uri and (uri_type := set(uri.split(":")) & {cls.type_attr for cls in ITEM_BULK_FETCH}):
                    item[TYPE] = uri_type.pop()
                else: 
                    item[TYPE] = type_attr_and_ind.lower().strip("0123456789")
            
            # handle METADATA_PREFETCH
            if gid and not uri:
                uri = f":{item[TYPE]}:{Zotify.gid_to_id(gid)}"
            
            # handle local files
            if not name: name = f"noname-{uuid4()}"
            if not uri:  uri = f":local:{type_attr_and_ind.lower()}:{name}:::"
            item[URI] = uri
        
        def ensure_user_resp(username: str | None) -> dict | None:
            if not username: return None
            return {URI         : f":{USER}:{username}",
                    TYPE        : USER,
                    DISPLAY_NAME: User.fetch_display_name(username)}
        
        activity_period             : list[dict]        = resp.get(ACTIVITY_PERIOD)
        if activity_period:
            periods = {k: v for period in activity_period for k, v in period.items()}
            self.start_year         : str               = safe_typecast(periods, START_YEAR, str)
            self.end_year           : str               = safe_typecast(periods, END_YEAR, str)
        
        added_by                    : dict              = resp.get(ADDED_BY)
        if added_by:
            self.added_by           : User              = obj.parse_relatives([added_by], User, make_parent=True)[0]
        
        album                       : dict              = resp.get(ALBUM)
        if isinstance(obj, Track) and isinstance(relative, Album):
            self.album              : Album             = relative
        elif album:
            ensure_uri(album, ALBUM)
            parent = isinstance(obj, Track)
            self.album              : Album             = obj.parse_relatives([album], Album, make_parent=parent)[0]
        
        album_group                 : list[dict] | str  = resp.get(ALBUM_GROUP)
        if album_group:
            if isinstance(obj, Artist):
                album_entries = [a[ALBUM][0] for a in album_group if a.get(ALBUM)]
                for a in album_entries:                 ensure_uri(a, ALBUM)
                self.albums         : list[Album]       = obj.parse_relatives(album_entries, Album)
            elif isinstance(obj, Album):
                self.album_group    : str               = safe_typecast(resp, ALBUM_GROUP, str)
        
        appears_on                  : list[dict]        = resp.get(APPEARS_ON_GROUP)
        if appears_on:
            appears_entries = [a[ALBUM][0] for a in appears_on if a.get(ALBUM)]
            for a in appears_entries:                   ensure_uri(a, ALBUM)
            self.appears_on         : list[Album]       = obj.parse_relatives(appears_entries, Album)
        
        artist                      : list[dict]        = resp.get(ARTIST)
        artists                     : list[dict]        = resp.get(ARTISTS)
        if artist or artists:
            artists = artist if artist else artists
            parent = isinstance(obj, (Track, Album))
            for i, a in enumerate(artists):             ensure_uri(a, ARTIST + str(i+1))
            self.artists            : list[Artist]      = obj.parse_relatives(artists, Artist, make_parent=parent)
        
        audio                       : list[dict]        = resp.get(AUDIO)
        files                       : list[dict]        = resp.get(FILE)
        if audio or files:
            files = files if files is not None else audio
            if files:
                self.is_playable = True
                self.file_ids = files
        
        biography                   : list[dict]        = resp.get(BIOGRAPHY)
        if biography:
            self.biography          : str               = safe_typecast(biography[0], TEXT, str)
        
        self.compilation            : bool              = self.album_type == COMPILATION if self.album_type else None
        
        contents                    : dict              = resp.get(CONTENTS) 
        if contents:
            items                   : list[dict]        = contents.get(ITEMS)
            if items:
                for i, item in enumerate(items):
                    attr: dict = item.pop(ATTRIBUTES, None)
                    if attr is None: continue
                    ensure_uri(item, TRACK + str(i+1))
                    item[ADDED_AT] = timestamp_utc(attr.get(TIMESTAMP))
                    item[ADDED_BY] = ensure_user_resp(attr.get(ADDED_BY))
                    item[ITEM_ID] = attr.get(ITEM_ID)
                self.tracks_or_eps = obj.parse_relatives(items, (Track, Episode))
                if contents.get(TRUNCATED):
                    Printer.hashtaged(PrintChannel.WARNING, f'PLAYLIST {self.name} MISSING FINAL {self.length - len(items)} ITEMS\n' +
                                                             'NOT RECOVERABLE WITHOUT A OAUTH API DEVELOPER CLIENT')
        
        cover_group                 : dict              = resp.get(COVER_GROUP)
        images                      : list[dict]        = resp.get(IMAGES)
        if cover_group or images:
            covers = images if images else cover_group.get(IMAGE, [])
            largest_cover           : dict              = max(covers, key=lambda img: safe_typecast(img, WIDTH, int),
                                                              default={URL: None, FILE_ID: None})
            if largest_cover.get(FILE_ID):
                largest_cover[URL] = IMAGE_URL_PREFIX + Zotify.file_id_to_hex_id(safe_typecast(largest_cover, FILE_ID, str))
            self.image_url          : str               = safe_typecast(largest_cover, URL, str)
        
        date                        : dict              = resp.get(DATE)
        if date and not self.release_date:
            self.release_date       : str               = "-".join(str(v) for v in date.values())
        
        discs                       : list[dict]        = resp.get(DISC)
        if discs:
            track_entries           : list[dict]        = []
            for disc in discs:
                for i, t in enumerate(disc.get(TRACK, [])):
                    ensure_uri(t, TRACK + str(i+1))
                    t[DISC_NUMBER]  = safe_typecast(disc, NUMBER, int)
                    t[TRACK_NUMBER] = i + 1
                track_entries.extend(disc.get(TRACK, []))
            # assume DISC contains all tracks...
            resp.update({TRACKS: {ITEMS: track_entries, NEXT: None, TOTAL: len(track_entries)}})
            if not self.total_tracks: self.total_tracks = len(track_entries)
        
        duration                    : int               = resp.get(DURATION)
        duration_ms                 : int               = resp.get(DURATION_MS)
        if duration or duration_ms:
            self.duration_ms        : int               = safe_typecast(resp, DURATION if duration else DURATION_MS, int)
        
        episodes                    : dict              = resp.get(EPISODES)
        if episodes:
            items                   : list[dict]        = episodes.get(ITEMS)
            if items:
                for i, e in enumerate(items):           ensure_uri(e, EPISODE + str(i+1))
                self.episodes       : list[Episode]     = obj.parse_relatives(items, Episode)
        
        external_id                 : list[dict]        = resp.get(EXTERNAL_ID)
        external_ids                : dict              = resp.get(EXTERNAL_IDS)
        if external_id or external_ids:
            if external_id:
                external_ids = {eid.get(TYPE): eid.get(ID) for eid in external_id}
            self.ean                : str               = safe_typecast(external_ids, EAN, str)
            self.isrc               : str               = safe_typecast(external_ids, ISRC, str)
            self.upc                : str               = safe_typecast(external_ids, UPC, str)
        
        followers                   : dict              = resp.get(FOLLOWERS)
        if followers:
            self.followers          : int               = safe_typecast(followers, TOTAL, int)
        
        genre                       : list[str]         = resp.get(GENRE)
        genres                      : list[str]         = resp.get(GENRES)
        if genre is not None or genres is not None:     # accept empty list
            self.genres             : list[str]         = sorted(genre if genre is not None else genres)
        
        number                      : int               = resp.get(NUMBER)
        track_number                : int               = resp.get(TRACK_NUMBER)
        if number or track_number and isinstance(obj, Track):
            self.track_number       : int               = safe_typecast(resp, NUMBER if number else TRACK_NUMBER, int) 
        
        owner_username              : str               = resp.get(OWNER_USERNAME)
        if owner_username:
            resp[OWNER]                                 = ensure_user_resp(owner_username)
        
        owner                       : dict              = resp.get(OWNER)
        if owner:
            self.owner              : User              = obj.parse_relatives([owner], User, make_parent=True)[0]
            self.owner.name                             = self.owner.display_name
        
        playlist_items              : dict              = resp.get(ITEMS)
        if playlist_items and isinstance(obj, Playlist):
            self.length             : int               = playlist_items.get(TOTAL)
            items                   : list[dict]        = playlist_items.get(ITEMS)
            if items:
                tracks_eps_empty = obj.unwrap(items)
                for i, t_or_e in enumerate(tracks_eps_empty):
                    ensure_uri(t_or_e, TRACK + str(obj.ccount()+i+1))
                self.tracks_or_eps = obj.parse_relatives(tracks_eps_empty, (Track, Episode))
                if not any(self.tracks_or_eps):
                    Printer.hashtaged(PrintChannel.WARNING,
                                        f'PLAYLIST "{self.name}" ({obj.uri})\n' +
                                        '[Playlist.Items.Items] METADATA ENTIRELY ABSENT\n' +
                                        'RECOMMENDED TO SET CONFIG "API_CLIENT_LEGACY = False"')
            else: # should never be called
                Printer.hashtaged(PrintChannel.WARNING,
                                    f'PLAYLIST "{self.name}" ({obj.uri})\n' +
                                    'HAS [Playlist.Items] BUT NO [Playlist.Items.Items]\n' +
                                    'RECOMMENDED TO SET CONFIG "API_CLIENT_LEGACY = False"')
        
        publish_time                : dict[str, int]    = resp.get(PUBLISH_TIME)
        if publish_time:
            dt = datetime(safe_typecast(publish_time, YEAR,     int),
                          safe_typecast(publish_time, MONTH,    int),
                          safe_typecast(publish_time, DAY,      int),
                          safe_typecast(publish_time, HOUR,     int, 0),
                          safe_typecast(publish_time, MINUTE,   int, 0),
                          safe_typecast(publish_time, SECOND,   int, 0))
            self.publish_time = dt_to_str(dt)
            self.release_date = dt_to_str(dt.date())
        
        restrictions                : dict[str, str]    = resp.get(RESTRICTIONS)
        if restrictions:
            self.restricted_reason  : str               = safe_typecast(restrictions, REASON, str)
        
        show                        : dict              = resp.get(SHOW)
        if isinstance(obj, Episode) and isinstance(relative, Show):
            self.show               : Show              = relative
        elif show:
            ensure_uri(show, SHOW)
            parent = isinstance(obj, Episode)
            self.show               : Show              = obj.parse_relatives([show], Show, make_parent=parent)[0]
        
        singles                     : list[dict]        = resp.get(SINGLE_GROUP)
        if singles:
            single_entries = [a[ALBUM][0] for a in singles if a.get(ALBUM)]
            for a in single_entries:                    ensure_uri(a, ALBUM)
            self.singles            : list[Album]       = obj.parse_relatives(single_entries, Album)
        
        timestamp                   : str               = resp.get(TIMESTAMP)
        if timestamp:
            self.timestamp          : str               = timestamp_utc(safe_typecast(resp, TIMESTAMP, str))
        
        top_tracks                  : list[dict]        = resp.get(TOP_TRACK)
        if top_tracks:
            track_entries = top_tracks[0].get(TRACK)
            if track_entries:
                for i, t in enumerate(track_entries):   ensure_uri(t, TRACK + str(i+1))
                self.top_tracks     : list[Track]       = obj.parse_relatives(track_entries, Track)
        
        tracks                      : dict              = resp.get(TRACKS)
        if tracks and isinstance(obj, Album):
            items                   : list[dict]        = tracks.get(ITEMS)
            if items:
                for i, t in enumerate(items): ensure_uri(t, TRACK + str(obj.ccount()+i+1))
                self.tracks: list[Track] = obj.parse_relatives(items, Track)
            self._needs_expansion = not items or tracks.get(NEXT) is not None
            if not self._needs_expansion:
                # set in Album.grab_more_children() later if album incomplete
                if self.total_tracks is None:
                    self.total_tracks = len(items)
                self.total_discs = safe_typecast(items[-1], DISC_NUMBER, int)
                self.duration_ms = sum(int(t.duration_ms) if t.duration_ms else 0 for t in self.tracks)

        
        self.year                   : str               = self.release_date.split('-')[0] if self.release_date else None
        
        if isinstance(obj, Artist):
            self.all_albums = getattr(self, ALBUMS, []) + getattr(self, SINGLES, []) + getattr(self, APPEARS_ON, [])
        
        return self.__dict__.items()
    
    EXPORT_QUERY: bool = True
    BYTES_HEADER = "</bytes/>"
    SET_ATTRS = {"parents", "children"}
    SKIP_ATTRS = {"ALL_NODES", URI}
    PARSING: dict[str, int | str | dict] = None
    ZMD_V1 = {ZMD_VERSION: 1,
              ZMD_LINK: "<{__class__}@{uri}>",
              ZMD_ENTRIES: {}}
    LATEST_ZMD = ZMD_V1
    
    @classmethod
    def _set_zmd_version(cls, zmd: dict) -> dict[str, int | str | list | dict]:
        # fallback to ZMD_V1 if unsure
        cls.PARSING = getattr(cls, f"ZMD_V{zmd.get(ZMD_VERSION, 1)}", cls.ZMD_V1)
        return cls.PARSING
    
    @classmethod
    def _to_link(cls, obj: Content) -> str:
        match cls.PARSING[ZMD_VERSION]:
            case 1:
                return cls.ZMD_V1[ZMD_LINK].format(__class__=obj.__class__.__name__, uri=obj.uri)
    
    @classmethod
    def _from_link(cls, link: str) -> tuple[str, str] | tuple[None, None]:
        match cls.PARSING[ZMD_VERSION]:
            case 1:
                pattern = cls.ZMD_V1[ZMD_LINK]
                if link[0] == pattern[0] and link[-1] == pattern[-1] and "@" in link:
                    return link[1:-1].split("@")
        return None, None
    
    @classmethod
    def _deref(cls, obj: dict | bytes | list | set | Content | str | bool) -> dict | list | str:
        def skip_item(k, v) -> bool:
            return (not v) or (k in cls.SKIP_ATTRS) \
            or (isinstance(k, str) and k[0] == "_") \
            or (k == ID and v == obj.get(URI, "").split(":")[-1])
        
        if   isinstance(obj, dict):         return {cls._deref(k): cls._deref(v) for k, v in obj.items() if not skip_item(k, v)}
        elif isinstance(obj, bytes):        return cls.BYTES_HEADER + b64encode(obj).decode('ascii')
        elif isinstance(obj, (list, set)):  return [cls._deref(i) for i in obj]
        elif isinstance(obj, Content):      return cls._to_link(obj)
        else:                               return obj
    
    @classmethod
    def _reref(cls, obj: dict | list | str | bool, dests: dict[str, Content]) -> dict | list | bytes | Content | str | bool:
        if   isinstance(obj, dict):         return {cls._reref(k, dests): set(cls._reref(v, dests)) if k in cls.SET_ATTRS
                                                                         else cls._reref(v, dests) for k, v in obj.items()}
        elif isinstance(obj, str) and obj.startswith(cls.BYTES_HEADER):
                                            return b64decode(obj.removeprefix(cls.BYTES_HEADER).encode('ascii'))
        elif isinstance(obj, list):         return [cls._reref(i, dests) for i in obj]
        elif isinstance(obj, str):          return dests.get(obj, obj)
        else:                               return obj
    
    @classmethod
    def _instantiate_zmd(cls, zmd: dict):
        cls._set_zmd_version(zmd)
        zmd_entries: dict[str, dict] = zmd.get(ZMD_ENTRIES)
        if not zmd_entries: return
        
        dests: dict[str, Content] = {} # must be created before relinking to handle arbitrary references
        for obj_link in zmd_entries:
            classname, uri = cls._from_link(obj_link)
            if classname and uri and classname in globals():
                cont_type: type[Content] = globals()[classname]
                if cont_type is Query: continue
                dests[obj_link] = cont_type(uri) # intrinsically adds to ALL_NODES
        
        for obj_link, md in zmd_entries.items():
            if obj_link not in dests: continue
            obj = dests[obj_link]
            for k, v in cls._reref(md, dests).items():
                if isinstance(obj, Container) and getattr(obj, k, None) is obj._main_items:
                    obj._main_items[:] = v # handle _main_items aliasing
                else: 
                    setattr(obj, k, v)
        cls.PARSING = None
    
    @classmethod
    def from_zmd(cls):
        import_path = Zotify.CONFIG.get_zmd_import_location()
        if not Path(import_path).exists():  return
        elif Path(import_path).is_dir():    zmd_files = Path(import_path).rglob("*.zmd")
        else:                               zmd_files = (import_path,)
        
        zmds = []
        for zmdf in zmd_files:
            if not file_has_content(zmdf): continue
            zmds.append(safe_json_load(zmdf))
        if not zmds: return
        
        with Loader(f"Importing ZMD file(s)"):
            for zmd in zmds: cls._instantiate_zmd(zmd) # to ALL_NODES
    
    @classmethod
    def to_zmd(cls, timestamp: str, cont: set[Content]):
        zmd_dir_or_file = Zotify.CONFIG.get_zmd_export_location()
        if zmd_dir_or_file.stem == ".zmd": pathlike_open_safe(zmd_dir_or_file, "x") # default to file if ambiguous
        zmd_path = ensure_path_is_file(Path(zmd_dir_or_file), timestamp + ".zmd")
        
        cls.PARSING = cls.LATEST_ZMD
        zmd = {**cls.PARSING}
        if file_has_content(zmd_path):
            zmd.update(safe_json_load(zmd_path))
            cls._set_zmd_version(zmd)
        
        if cls.EXPORT_QUERY:
            qs = {c for c in cont if isinstance(c, Query) and any(c.requested_objs)}
            zmd[ZMD_ENTRIES].update({cls._to_link(q): {"requested_objs": cls._deref(q.requested_objs)} for q in qs})
        entries = {cls._to_link(c): cls._deref(c.__dict__) for c in cont if not isinstance(c, Query)}
        zmd[ZMD_ENTRIES].update(entries)
        safe_json_dump(zmd_path, zmd)
        cls.PARSING = None


class Tagger:
    def __init__(self, path: PurePath):
        self.path = path
        self.file_tags: AudioFile = load_file(path)
    
    @classmethod
    def _content_to_tags(cls, obj: Content | None) -> tuple[dict[str], dict[str], dict[str]]:
        reliable_tags, optional_tags, custom_tags = {}, {}, {}
        if isinstance(obj, Track):
            reliable_tags = {
                TRACKTITLE:     obj.name,
                DISCNUMBER:     obj.disc_number,
                TRACKNUMBER:    obj.track_number,
                ARTIST:         obj.artist_names(),
                GENRE:          obj.genre_names(),
                ISRC:           obj.isrc,
            }
            optional_tags = {
                LYRICS:         "".join(obj.lyrics) if Zotify.CONFIG.get_lyrics_to_metadata() and obj.lyrics else None
            }
            custom_tags = { 
                TRACKID:        obj.id,
                URI:            obj.uri,
                EAN:            obj.ean,
                UPC:            obj.upc,
            }
            rt, ot, ct = cls._content_to_tags(obj.album)
            for k, v in rt.items():
                if k in {ALBUM, ALBUMARTIST, YEAR, ARTWORK}: reliable_tags.update({k: v})
                elif k == COMPILATION and v: reliable_tags.update({k: v})
            for k, v in ot.items():
                if k in {TOTALTRACKS, TOTALDISCS}: optional_tags.update({k: v})
        elif isinstance(obj, Album):
            reliable_tags = {
                ALBUM:          obj.name,
                ALBUMARTIST:    obj.artist_names(),
                COMPILATION:    obj.compilation,
                YEAR:           obj.year,
                ARTWORK:        obj.get_image(),
            }
            optional_tags = {
                TOTALTRACKS:    obj.total_tracks if Zotify.CONFIG.get_disc_track_totals() else None,
                TOTALDISCS:     obj.total_discs if Zotify.CONFIG.get_disc_track_totals() else None,
            }
            custom_tags = {
                LABEL:          obj.label,
                DATE:           obj.release_date
            }
        return reliable_tags, optional_tags, custom_tags
    
    def _write_tag_raw(self, norm_key, key, md_val, appendable: bool = False):
        self.file_tags.set_raw(norm_key, key, md_val, appendable)
        self.file_tags.save()
    
    def _custom_mp3_tag(self, tag: str, md_val):
        vallist = md_val if isinstance(md_val, list) else [md_val]
        self.file_tags.mfile.tags.add(TXXX(encoding=3, desc=tag.upper(), text=vallist))
    
    def _custom_m4a_tag(self, tag: str, md_val):
        atomic_tag = M4A_CUSTOM_TAG_PREFIX + tag
        vallist = md_val if isinstance(md_val, list) else [md_val]
        freeform_set(self.file_tags, atomic_tag, type('tag', (object,), {'values': vallist})())
    
    def _custom_ogg_tag(self, tag: str, md_val):
        self.file_tags.tag_map[tag] = TAG_MAP_ENTRY(getter=tag, setter=tag, type=type(md_val))
        self.file_tags[tag] = md_val
    
    def _set_custom(self, tag: str, md_val):
        if self.path.suffix.lower() == ".mp3":      self._custom_mp3_tag(tag, md_val)
        elif self.path.suffix.lower() == ".m4a":    self._custom_m4a_tag(tag, md_val)
        else:                                       self._custom_ogg_tag(tag, md_val)
    
    def write_tags(self, obj: Content):
        """ Writing tags will never remove existing tags, only add or update them """
        reliable_tags, optional_tags, custom_tags = self._content_to_tags(obj)
        for tag, md_val in reliable_tags.items():
            if md_val is None: continue
            self.file_tags[tag] = md_val
        for tag, md_val in optional_tags.items():
            if md_val is None: continue
            self.file_tags[tag] = md_val
        for tag, md_val in custom_tags.items():
            if md_val is None: continue
            self._set_custom(tag, md_val)
        self.file_tags.save()
        return self
    
    def _get_raw(self, tag) -> list | None:
        tag_obj = self.file_tags.mfile.tags.get(tag)
        if not tag_obj:                     return None
        elif MP3_CUSTOM_TAG_PREFIX in tag:  return tag_obj.text
        elif M4A_CUSTOM_TAG_PREFIX in tag:  return [v.decode() for v in tag_obj]
        else:                               return tag_obj
    
    @staticmethod
    def _match_tag(on_file, md_val) -> bool:
        # on_file_is_falsy = not Zotify.CONFIG.get_strict_library_verify() or not bool(on_file)
        if md_val is None:
            return True
        elif isinstance(md_val, bool):
            return md_val == bool(on_file)
        elif isinstance(md_val, int):
            return md_val == int(on_file)
        else:
            return str(md_val) == str(on_file)
    
    def _match_tag_group(self, tag_group: dict[str]) -> dict[str]:
        mismatches = {}
        for tag, md_val in tag_group.items():
            try:    mditem = self.file_tags.get(tag)
            except: mditem = self._get_raw(tag)
            if not mditem:
                mismatches[tag] = False if md_val is None else f' Missing from File, Metadata: "{md_val}"'
                continue
            if not isinstance(mditem, MetadataItem):    on_file = mditem if isinstance(md_val, list) else mditem[0]
            elif isinstance(md_val, list):              on_file = mditem.values
            elif isinstance(md_val, bytes):             on_file = mditem.val.data
            else:                                       on_file = mditem.val
            mismatches[tag] = False if self._match_tag(on_file, md_val) else f' on File: "{on_file}", in Metadata: "{md_val}"'
        return mismatches
    
    def matches_metadata(self, obj: Content) -> bool:
        reliable_tags, optional_tags, custom_tags = self._content_to_tags(obj)
        
        reliable_misses = False
        for k, v in self._match_tag_group(reliable_tags).items():
            if v: Printer.hashtaged(PrintChannel.DEBUG, k.upper() + v); reliable_misses = True
        
        strict_misses = reliable_misses
        for k, v in self._match_tag_group(optional_tags).items():
            if v: Printer.hashtaged(PrintChannel.DEBUG, k.upper() + v); strict_misses = True
        
        custom_keys = [k for k in custom_tags]
        if self.path.suffix.lower() == ".mp3":
            custom_tags = {MP3_CUSTOM_TAG_PREFIX + k.upper(): v for k, v in custom_tags.items()}
        elif self.path.suffix.lower() == ".m4a":
            custom_tags = {M4A_CUSTOM_TAG_PREFIX + k: v for k, v in custom_tags.items()}
        for k, v in zip(custom_keys, self._match_tag_group(custom_tags).values()):
            if v: Printer.hashtaged(PrintChannel.DEBUG, k.upper() + v); strict_misses = True
        
        return strict_misses if Zotify.CONFIG.get_strict_library_verify() else reliable_misses


class SongArchive:
    UPDATE_GLOBAL: bool = Zotify.CONFIG.get_update_archive()
    ITEM_ID = "item_id"
    DL_TIMESTAMP = "dl_timestamp"
    AUTHOR_NAME = "author_name"
    ITEM_NAME = "item_name"
    ITEM_PATH = "item_path"
    ISRC_CODE = "isrc_code"
    OPTIONAL_FIELDS = {ISRC_CODE}
    # The manager treats the entire fifth field as the MP3 path. Keep ISRC
    # in the upstream global archive, never as a sixth .song_ids column.
    DIRECTORY_FIELDS = (ITEM_ID, DL_TIMESTAMP, AUTHOR_NAME, ITEM_NAME, ITEM_PATH)
    ARCHIVE_FORMAT = {
        ITEM_ID:        "",
        DL_TIMESTAMP:   "",
        AUTHOR_NAME:    "",
        ITEM_NAME:      "",
        ITEM_PATH:      "", # only filename if from legacy archive
        ISRC_CODE:      "",
    }
    
    def __init__(self, dir_path: PurePath | None = None):
        self._global = dir_path is None
        self.path: PurePath = Zotify.CONFIG.get_song_archive_location() if self._global else dir_path / LOCAL_SONG_ARCHIVE
        self.disabled = Zotify.CONFIG.get_no_song_archive() if self._global else Zotify.CONFIG.get_no_dir_archives()
        self.mode = 'a' if file_has_content(self.path) else 'w'
    
    def _obj_to_entry(self, obj: DLContent, item_path: PurePath, timestamp: str = None) -> dict[str, str | PurePath]:
        entry = self.ARCHIVE_FORMAT.copy()
        entry.update({self.ITEM_ID:         obj.id,
                      self.DL_TIMESTAMP:    timestamp if timestamp else now(),
                      self.ITEM_PATH:       item_path if self._global else try_rel_path(item_path, self.path.parent)})
        if isinstance(obj, Track):
            if obj.artists and obj.artists[0].name: entry[self.AUTHOR_NAME] = obj.artists[0].name
            if obj.name:                            entry[self.ITEM_NAME]   = obj.name
            if obj.isrc:                            entry[self.ISRC_CODE]   = obj.isrc
        elif isinstance(obj, Episode):
            if obj.show and obj.show.publisher:     entry[self.AUTHOR_NAME] = obj.show.publisher
            if obj.name:                            entry[self.ITEM_NAME]   = str(obj)
        return entry
    
    def _add_entries(self, mode: str, entries: list[dict[str, str | PurePath]]) -> None:
        fields = self.ARCHIVE_FORMAT if self._global else self.DIRECTORY_FIELDS
        def tsv_value(value):
            return str(value).replace('\t', ' ').replace('\r', ' ').replace('\n', ' ')
        with pathlike_open_safe(self.path, mode) as file:
            file.writelines("\t".join(tsv_value(entry.get(key, '')) for key in fields) + "\n" for entry in entries)
        self.mode = 'a'
    
    def add_obj(self, obj: DLContent, item_path: PurePath) -> None:
        if self.disabled: return
        self._add_entries(self.mode, [self._obj_to_entry(obj, item_path)])
    
    def update(self, query: Query, item_prefix: str) -> None:
        if self.disabled or not file_has_content(self.path): return
        entries = [self._parse_entry_str(entry_str) for entry_str in self._read_entry_strs()]
        for entry in entries:
            obj = query.get_if_exists(f"{item_prefix}:{entry[self.ITEM_ID]}")
            if not obj: continue
            entry.update(self._obj_to_entry(obj, entry[self.ITEM_PATH], entry[self.DL_TIMESTAMP]))
        self._add_entries('w', entries)
    
    def _parse_entry_str(self, entry_str: str) -> dict[str, str | PurePath]:
        entry = self.ARCHIVE_FORMAT.copy()
        entry.update(zip(self.ARCHIVE_FORMAT.keys(), entry_str.rstrip('\r\n').split('\t')))
        if entry.get(self.ITEM_PATH): entry[self.ITEM_PATH] = PurePath(entry[self.ITEM_PATH])
        return entry
    
    def _upgrade_legacy_archive(self, entries: list[dict[str, str | PurePath]]) -> None:
        """ Attempt to match a legacy archive's filename to a full path """
        
        def find_artist_names(artists: list[str] | str) -> list[str]:
            if Zotify.CONFIG.get_artist_delimiter() == "": return artists
            return artists.split(Zotify.CONFIG.get_artist_delimiter())
        
        rewrite_legacy = False
        for entry in entries:
            if entry[self.ITEM_PATH].is_absolute(): continue
            
            rewrite_legacy = True
            for glob_path in Path(Zotify.CONFIG.get_root_path()).rglob(str(entry[self.ITEM_PATH])):
                file_tags = Tagger(glob_path).file_tags
                if file_tags.get(TRACKID)                       == entry[self.ITEM_ID] \
                or find_artist_names(file_tags.get(ARTIST))[0]  == entry[self.AUTHOR_NAME] \
                or file_tags.get(TRACKTITLE)                    == entry[self.ITEM_NAME]:
                    entry[self.ITEM_PATH] = PurePath(glob_path)
                    break
        
        if rewrite_legacy: self._add_entries('w', entries)
    
    def _read_entry_strs(self) -> list[str] | list[dict[str, str | PurePath]]:
        """ Return list of tab-delimted entries in archive file, upgrading legacy archives if necessary """
        if self.disabled or not file_has_content(self.path):
            return []
        with pathlike_open_safe(self.path, 'r') as f:
            entries = f.readlines()
        if self._global and SongArchive.UPDATE_GLOBAL:
            SongArchive.UPDATE_GLOBAL = False
            self._upgrade_legacy_archive([self._parse_entry_str(entry_str) for entry_str in entries])
            entries = self._read_entry_strs()
        return entries
    
    def _get_all_of_type(self, archive_key: str) -> list[str]:
        archive_key_index = list(self.ARCHIVE_FORMAT.keys()).index(archive_key)
        return [e.rstrip('\r\n').split('\t')[archive_key_index] if e.count("\t") >= archive_key_index else ""
                for e in self._read_entry_strs()]
    def ids(self)           -> list[str]: return self._get_all_of_type(self.ITEM_ID)
    def isrcs(self)         -> list[str]: return self._get_all_of_type(self.ISRC_CODE)
    def paths(self)         -> list[PurePath]:
        path_strs = self._get_all_of_type(self.ITEM_PATH)
        if not self._global:
            path_strs = [(p if PurePath(p).is_absolute() else str(self.path.parent / p)) if p else None for p in path_strs]
        return [PurePath(p) if p else None for p in path_strs]
    
    def obj_in_archive(self, obj: DLContent, *, required_suffix: str | None = None) -> PurePath | None:
        paths = self.paths()
        ids = self.ids()
        isrcs = self.isrcs() if Zotify.CONFIG.get_skip_by_isrc() and isinstance(obj, Track) and obj.isrc else []
        for index, path in enumerate(paths):
            if not path: continue
            if required_suffix is not None and path.suffix.lower() != required_suffix.lower(): continue
            if not file_has_content(path): continue
            if ids[index] == obj.id:
                log_str = f"ID: {obj.id}"
            elif isrcs and isrcs[index] == obj.isrc:
                log_str = f"ISRC: {obj.isrc}"
            else:
                continue
            Printer.logger(f'Found {obj.clsn} {log_str} in archive ("{self.path}") at line {index}')
            return path
        return None


class M3U8:
    def __init__(self, cont_paths: list[PurePath | None], cont_type: type[Content], parent_cont: Container | Query):
        self.cont_type = cont_type
        self.name = self.cont_type.uppers if isinstance(parent_cont, Query) else f'"{parent_cont.name}"'
        dir = Zotify.CONFIG.get_m3u8_location() if Zotify.CONFIG.get_m3u8_location() else self.dynamic_dir(cont_paths)
        self.path: PurePath = ensure_path_is_file(dir, f"{self.fill_output_template(parent_cont)}.m3u8") if dir else None
        self.disabled = not (Zotify.CONFIG.get_export_m3u8() and self.path)
    
    def fill_output_template(self, parent_cont: Container | Query) -> str:
        output_template = Zotify.CONFIG.get_m3u8_filename()
        if not output_template or isinstance(parent_cont, Query):
            return Content.fix_filename(f"{parent_cont.id}_{self.cont_type.lowers}")
        
        repl_dict: dict[str, str] = {}
        def update_repl(md_val, *replstrs: str):
            repl_dict.update(zip(replstrs, [md_val]*len(replstrs)))
        
        update_repl(self.cont_type,                     "{content_type}")
        update_repl(parent_cont.id,                     "{id}")
        update_repl(parent_cont.name,                   "{name}")
        
        if isinstance(parent_cont, Playlist):
            if parent_cont.owner:
                update_repl(parent_cont.owner.id,       "{owner_id}")
                update_repl(parent_cont.owner.name,     "{owner_name}")
            update_repl(parent_cont.snapshot_id,        "{snapshot_id}")
        
        for replstr, md_val in repl_dict.items():
            output_template = output_template.replace(replstr, Content.fix_filename(md_val)) 
        
        return output_template
    
    def dynamic_dir(self, cont_paths: list[PurePath | None]) -> PurePath | None:
        paths = {path for path in cont_paths if isinstance(path, PurePath) and path.is_relative_to(self.cont_type._path_root)}
        return get_common_dir(paths) if any(paths) else None
    
    @staticmethod
    def fetch_songs(m3u8_path: PurePath) -> list[str]:
        if not file_has_content(m3u8_path):
            return []
        with pathlike_open_safe(m3u8_path, 'r') as file:
            linesraw = file.readlines()[2:]
            # songsgrouped = [] # group by song and path
            # for i in range(len(linesraw)//3):
            #     songsgrouped.append(linesraw[3*i:3*i+3])
        return linesraw
    
    @staticmethod
    def find_sync_point(paths: list[PurePath | None], m3u8_entry_path: str) -> int | None:
        for i, path in enumerate(paths):
            Printer.logger(f"{path} == {m3u8_entry_path}")
            if str(path) == m3u8_entry_path:
                return i
            elif str(path) in m3u8_entry_path:
                Printer.hashtaged(PrintChannel.WARNING, 'TRACK FILEPATH WITHIN LIKED SONG M3U8 ENTRY\n' +
                                                        'M3U8 MAY NOT PLAY/LINK TO FILES CORRECTLY\n' +
                                                        'POSSIBLY FROM NON-UPDATED SONG ARCHIVE FILE\n' +
                                                        "(CONSIDER RUNNING --update-archive)")
                return i
            elif m3u8_entry_path in str(path):
                Printer.hashtaged(PrintChannel.WARNING, 'LIKED SONG M3U8 ENTRY WITHIN TRACK FILEPATH\n' +
                                                        'M3U8 MAY NOT PLAY/LINK TO FILES CORRECTLY\n' +
                                                        'POSSIBLY FROM M3U8 USING RELATIVE PATHS\n' +
                                                        '(CONSIDER USING FULL PATHS FOR LIKED SONGS M3U8)')
                return i
    
    def write(self, dlcs: list[DLContent | None], cont_paths: list[PurePath | None]):
        if self.disabled:
            Printer.hashtaged(PrintChannel.WARNING, f'SKIPPING M3U8 CREATION FOR {self.name}\n' +
                                                     'NO CONTENT WITH VALID FILEPATHS FOUND')
            return
        elif Zotify.CONFIG.get_m3u8_relative_paths():
            cont_paths = [try_rel_path(p, self.path.parent) for p in cont_paths]
        
        missing_name = f"{self.cont_type.clsn}"
        if isinstance(self.cont_type, Container): missing_name += f" {self.cont_type.anycont}"
        
        with pathlike_open_safe(self.path, 'w') as file:
            file.write("#EXTM3U\n\n")
            for i, dlc, path in zip(range(len(dlcs)), dlcs, cont_paths):
                file.write(f"#EXTINF:{dlc.duration_ms // 1000}, {dlc}\n" if dlc else f"# Missing {missing_name} {i+1}\n")
                file.write(f"{path}\n\n" if path else "# None\n\n")
        
        Printer.hashtaged(PrintChannel.MANDATORY, f'M3U8 CREATED FOR {self.name}\n' +
                                                  f'SAVED TO: {self.cont_type.rel_path(self.path)}')
    
    def append(self, append_strs: list[str]):
        if self.disabled or not file_has_content(self.path) or not append_strs:
            return
        with pathlike_open_safe(self.path, 'a') as file:
            file.writelines(append_strs)
