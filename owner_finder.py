"""
owner_finder.py — find which player just pulled a tracked card
==============================================================
Used by track4.py. Given a card_catalog_id + rarity that just went up in the
pool, searches players' Luminabot collections for the freshly pulled copy.

How it stays fast (see the notes in the chat for the reasoning):
  1. user_id.csv is loaded ONCE into memory (reloaded only if the file's mtime changes).
  2. A player's collection is sorted newest-first, so a brand-new pull is on
     page 1. We only fetch more pages while the *entire* page is still fresh
     (e.g. a 10-pull), never blindly.
  3. Every page we fetch is indexed. If a player pulled 10 cards at once,
     finding the first one lets the other 9 be resolved with ZERO requests.
  4. Players seen with recent activity (and recent matches) are searched FIRST.
  5. Bounded concurrency + a global requests/sec gate that backs off on 429
     and slowly recovers. Never 15,039 requests at once.
  6. Each copy (userCardId) is attributed at most once -> no duplicate or
     mis-attributed announcements.
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import heapq
import json
import os
import re
import tempfile
import threading
import time
from typing import Awaitable, Callable
from urllib.parse import urlencode

import aiohttp

# ── Settings ──────────────────────────────────────────────────────────────────
BASE_DIR           = os.path.dirname(os.path.abspath(__file__))
USER_CSV_PATH      = os.path.join(BASE_DIR, "user_id.csv")
COLLECTION_URL     = "https://luminabot.net/api/players/{user_id}/collection"
INVENTORY_URL      = "https://luminabot.net/api/players/{user_id}/inventory"
PROFILE_URL        = "https://luminabot.net/api/players/{user_id}/profile"
BANNERS_URL        = "https://luminabot.net/api/banners"
FRAMES_CATALOG_URL = "https://luminabot.net/api/frames"
AUCTIONS_URL       = "https://luminabot.net/api/auctions"
CARD_AUCTIONS_URL  = "https://luminabot.net/api/cards/auctions"

COLLECTION_PAGE_SIZE = 20    # the site's own front end uses 20
MAX_PAGES_PER_PLAYER = 3     # only used while a whole page is still "fresh"

SCAN_CONCURRENCY = 12        # max in-flight collection requests (steady, non-bursting)
HOST_MAX_RPS     = 15.0      # shared host-wide ceiling across monitor + hoard + frame
SCAN_MAX_RPS     = 14.0      # standalone default ceiling for OwnerFinder
SCAN_MIN_RPS     = 4.0       # floor after repeated 429s
REQUEST_TIMEOUT  = 8         # seconds per request
REQUEST_RETRIES  = 2

# track4.py waits this long for an owner before sending the plain message
# (the owner is then added by EDITING that message if found later).
# The tracking alert is time-sensitive. Send it immediately and edit in the
# owner later, instead of holding the subscriber's notification for a scan.
OWNER_WAIT_SECONDS       = 0.25
# A full directory scan is about ten minutes at the conservative shared rate.
# It runs in the background after the alert is posted, then edits that alert.
OWNER_SEARCH_MAX_SECONDS = 12 * 60.0
OWNER_MAX_REPORTED       = 3      # cap when the pool jumps by many at once
OWNER_GRACE_SECONDS      = 0.75   # after the 1st match, collect other in-flight matches

# "Just pulled" = the copy's inventoryTs is within this many seconds before the
# detection. Without this, the first player who merely OWNS the card would match.
REQUIRE_FRESH        = True
FRESH_WINDOW_SECONDS = 180

ACTIVE_WINDOW_SECONDS = 1800   # players seen pulling within 30 min go first
INDEX_TTL_SECONDS     = 900
HOT_LIST_SIZE         = 500
FORBIDDEN_ABORT_AFTER = 25     # this many NON-private 403s in a row => treat as a site-wide block
PRIVATE_USERS_PATH    = os.path.join(BASE_DIR, "private_users.txt")   # players with private profiles; never re-requested
HOARD_CACHE_DIR       = os.path.join(BASE_DIR, "hoard_cache")
HOARD_CACHE_TTL       = 6 * 60 * 60
HOARD_FULL_RESCAN_TTL = 72 * 60 * 60
FRAME_CACHE_DIR       = os.path.join(BASE_DIR, "frame_cache")
FRAME_CACHE_TTL       = 6 * 60 * 60
FRAME_FULL_RESCAN_TTL = 72 * 60 * 60
KNOWN_FRAMES_PATH     = os.path.join(BASE_DIR, "known_frames.json")
# ─────────────────────────────────────────────────────────────────────────────


# ── Banners ───────────────────────────────────────────────────────────────────
# Synced live from GET /api/banners on startup and hourly; fallback seed below.
# Leaving the banner blank = no banner filter = permanent AND every limited banner.
# Selecting "Limited" sends bannerType=limited (all limited banners combined).
PERMANENT_BANNER    = "Permanent"
LIMITED_ONLY_BANNER = "Limited"
LIMITED_BANNERS: list[str] = [
    "Winter 2026",
    "Halloween x Animals 2026",
    "Monochroma 2026",
    "Group 2026",
    "Wedding x Flowers 2026",
    "Summer 2026",
    "Duo 2026",
    "Angels x Demons 2026",
    "Maid x Butler 2026",
    "Valentine's 2026",
    "Music 2026",
    "Chibi 2026",
    "Winter 2025",
    "Wedding 2025",
    "Halloween 2025",
    "Monochroma 2025",
    "Summer 2025",
    "Duo 2025",
    "Easter 2025",
    "Maid x Butler 2025",
    "Valentine's 2025",
    "Winter 2024",
]
BANNERS: list[str] = [PERMANENT_BANNER, LIMITED_ONLY_BANNER, *LIMITED_BANNERS]


def update_banners(names: list[str]) -> int:
    """Merge live banner names from GET /api/banners into LIMITED_BANNERS & BANNERS."""
    cleaned: list[str] = []
    seen: set[str] = {PERMANENT_BANNER.casefold(), LIMITED_ONLY_BANNER.casefold()}
    for name in names:
        if not isinstance(name, str):
            continue
        b = name.strip()
        if not b or b.casefold() in seen:
            continue
        seen.add(b.casefold())
        cleaned.append(b)
    if not cleaned:
        return 0
    # Preserve any previously known banner not yet in cleaned at the tail
    for old in LIMITED_BANNERS:
        if old.casefold() not in seen:
            seen.add(old.casefold())
            cleaned.append(old)
    before = {b.casefold() for b in LIMITED_BANNERS}
    added = sum(1 for b in cleaned if b.casefold() not in before)
    LIMITED_BANNERS[:] = cleaned
    BANNERS[:] = [PERMANENT_BANNER, LIMITED_ONLY_BANNER, *LIMITED_BANNERS]
    return added


def banner_choices(current: str = "", limit: int = 25) -> list[str]:
    """Autocomplete suggestions for the banner input (Discord allows max 25).
    Names that START with the typed text come first, then names that contain it."""
    q = (current or "").strip().casefold()
    if not q:
        return BANNERS[:limit]
    starts = [b for b in BANNERS if b.casefold().startswith(q)]
    contains = [b for b in BANNERS if q in b.casefold() and b not in starts]
    return (starts + contains)[:limit]


def normalize_banner(value) -> str:
    """Return the exact banner name, 'Limited' (all limited banners via bannerType=limited),
    or '' for blank/ALL/ANY (= search every banner)."""
    v = (value or "").strip()
    if not v or v.upper() in ("ALL", "ANY"):
        return ""
    if v.casefold() in ("limited", "all limited", "limited only"):
        return LIMITED_ONLY_BANNER
    for b in BANNERS:
        if b.casefold() == v.casefold():
            return b
    matches = banner_choices(v)
    if len(matches) == 1:
        return matches[0]
    return v


def normalize_image_number(value) -> str:
    """Return the image number as a clean digit string, or "" for blank/ALL/ANY.
    Accepts 10, "10", "#10". Raises ValueError for anything else."""
    v = "" if value is None else str(value).strip().lstrip("#").strip()
    if not v or v.upper() in ("ALL", "ANY"):
        return ""
    if not v.isdigit():
        raise ValueError(f"Image number must be a whole number, got {value!r}")
    return str(int(v))


def extract_retry_after(headers=None, data=None) -> float:
    """Extract cooldown seconds from HTTP Retry-After header or JSON retryAfter field."""
    raw = None
    if headers is not None:
        try:
            raw = headers.get("Retry-After")
        except Exception:
            raw = None
    if raw is None and isinstance(data, dict):
        raw = data.get("retryAfter")
    return _retry_after(raw)


class PriorityRateGate:
    """Two-lane priority token bucket shared across all luminabot.net requests.
    priority=0 (high: /monitor, /find) always jumps ahead of priority=1 (background:
    /hoard, /frame, sync). On HTTP 429, pauses ALL lanes for retryAfter seconds, cuts
    rps by 25% at most once per second, and recovers multiplicatively after successes."""

    def __init__(self, rps: float = HOST_MAX_RPS):
        self.max_rps = float(rps)
        self.rps = float(rps)
        self._next = 0.0
        self._ok = 0
        self._last_cut = 0.0
        self._seq = 0
        self._queue: list[tuple[int, int, asyncio.Future]] = []
        self._drain_task: asyncio.Task | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self.high_served = 0
        self.bg_served = 0
        self.penalties = 0

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._loop = loop
            self._queue = []
            self._drain_task = None
            self._next = 0.0
        return loop

    async def _drain(self) -> None:
        while self._queue:
            now = time.monotonic()
            delay = self._next - now
            if delay > 0:
                await asyncio.sleep(delay)
                continue
            prio, _seq, fut = heapq.heappop(self._queue)
            if fut.cancelled() or fut.done():
                continue
            self._next = max(time.monotonic(), self._next) + 1.0 / self.rps
            if prio == 0:
                self.high_served += 1
            else:
                self.bg_served += 1
            fut.set_result(None)

    async def wait(self, priority: int = 1) -> None:
        loop = self._ensure_loop()
        fut: asyncio.Future = loop.create_future()
        self._seq += 1
        heapq.heappush(self._queue, (int(priority), self._seq, fut))
        if self._drain_task is None or self._drain_task.done():
            self._drain_task = loop.create_task(self._drain())
        await fut

    def penalize(self, seconds: float) -> None:
        now = time.monotonic()
        wait_s = _retry_after(seconds)
        self._next = max(self._next, now + wait_s)
        self._ok = 0
        self.penalties += 1
        if now - self._last_cut >= 1.0:
            old_rps = self.rps
            self.rps = max(SCAN_MIN_RPS, self.rps * 0.75)
            self._last_cut = now
            print(f"⚠️  Luminabot rate limit (pause {wait_s:.1f}s): reducing shared rate {old_rps:.1f} → {self.rps:.1f} req/s")

    def success(self) -> None:
        self._ok += 1
        if self._ok >= 15 and self.rps < self.max_rps:
            self.rps = min(self.max_rps, self.rps * 1.15)
            self._ok = 0


# Backward-compatible alias for track5.py and existing tests
_RateGate = PriorityRateGate


def _unwrap(data) -> tuple[list, int, int] | None:
    """Accept {"cards": [...], "pagination": {...}} or a bare list."""
    if isinstance(data, list):
        return data, 1, len(data)
    if isinstance(data, dict) and isinstance(data.get("cards"), list):
        pag = data.get("pagination") or {}
        try:
            total_pages = int(pag.get("totalPages", 1))
        except (TypeError, ValueError):
            total_pages = 1
        try:
            total_count = int(pag.get("totalCount", len(data["cards"])))
        except (TypeError, ValueError):
            total_count = len(data["cards"])
        return data["cards"], total_pages, total_count
    return None


def _ts_seconds(value) -> float | None:
    """inventoryTs is epoch milliseconds."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v / 1000.0 if v > 1e11 else v


def _retry_after(value) -> float:
    try:
        return min(max(float(value), 0.5), 30.0)
    except (TypeError, ValueError):
        return 2.0


def collection_url(user_id: str, *, page: int = 1, page_size: int = COLLECTION_PAGE_SIZE,
                   rarity: str = "", series: str = "", character: str = "", banner: str = "",
                   image_number: str = "", card_code: str = "", trade_tag: str = "",
                   frame_search: str = "") -> str:
    """Build the collection API URL with exact verified Luminabot query parameters."""
    params: dict[str, str | int] = {"page": page, "pageSize": page_size}
    if rarity:
        params["rarity"] = rarity
    if series:
        params["seriesSearch"] = series
    if character:
        params["characterSearch"] = character
    if banner:
        if banner.casefold() == LIMITED_ONLY_BANNER.casefold():
            params["bannerType"] = "limited"
        else:
            params["banner"] = banner
    if card_code:
        params["cardCode"] = str(card_code)
    elif image_number:
        params["imageNumber"] = image_number
    if trade_tag in ("ft", "nft"):
        params["tradeTag"] = trade_tag
    if frame_search:
        params["frame"] = "1"
        params["frameSearch"] = frame_search
    return f"{COLLECTION_URL.format(user_id=user_id)}?{urlencode(params)}"


def hoard_cache_filename(character: str, series: str, rarity: str = "", banner: str = "",
                         image_number: str = "", trade_tag: str = "") -> str:
    """Stable, filesystem-safe cache key for one exact search."""
    r_part = rarity.strip().upper() if rarity and rarity.strip().upper() not in ("ALL", "ANY") else "ALL"
    b_part = normalize_banner(banner) or "ALL"
    raw = f"{character.strip()}_{series.strip()}_{r_part}_{b_part}"
    img = normalize_image_number(image_number)
    if img:                      # only added when set, so old cache names stay valid
        raw += f"_IMG{img}"
    if trade_tag in ("ft", "nft"):
        raw += f"_{trade_tag.upper()}"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("_") or "search"
    return f"hoard_{safe}.json"


KNOWN_FRAMES: set[str] = {
    "101EXE (Gift)", "Amor (Gift)", "Ancient Ruins (Gift)", "Apple", "Apple Orange",
    "Aqualis Blue", "Aqualis Sunset", "Aqualis Teal", "Aqualis Twilight", "Aqualis White",
    "Ascension (Gift)", "Autumn Bloom Black", "Autumn Bloom Green", "Autumn Bloom Teal",
    "Autumn Bloom Twilight", "Autumn Bloom White", "Baron (Gift)", "Blood (Gift)",
    "Blood Negative", "Bloodbriar Lavender", "Butterfly (Gift)", "Calla (Gift)",
    "Calla Emerald", "Calla Pink", "Calla Scarlet", "Celestial (Gift)", "Chocolates (Gift)",
    "Church (Gift)", "Cocoa (Gift)", "Coffin (Gift)", "Coffin Green", "Cookie (Gift)",
    "Crystalis Purple", "Cupid (Gift)", "Curtain (Gift)", "Cybersigil (Gift)",
    "Cybersigil Emerald", "Cybersigil Red", "Devil (Gift)", "Dewdrop (Gift)",
    "Duality (Gift)", "Empyrean (Gift)", "Enma Cottoncandy", "Enma Orange", "Enma Scarlet",
    "Enma White", "Equilibrium (Gift)", "Everbloom (Gift)", "Fangs Blue", "Fangs Emerald",
    "Fangs Negative", "Fire Temple Midnight", "Froggy Black", "Froggy Fuchsia",
    "Froggy Green Orange", "Fruits Blue", "Fruits Orange", "Fruits Pink", "Fruits Purple",
    "Fruits Red", "Fruits Yellow", "Garden Rose Blood", "Garden Rose Glitch",
    "Garden Rose Iridescent", "Garden Rose Scarlet", "Garden Rose White", "Harbinger (Gift)",
    "Hawaii (Gift)", "Haze (Gift)", "Heavens Feel (Gift)", "Hydrangea (Gift)",
    "Iridium (Gift)", "Kitty (Gift)", "Kitty Emerald", "Kitty Yellow", "Laces (Gift)",
    "Lacrimosa Red", "Lilith (Gift)", "Livestream (Gift)", "Lotus (Gift)", "Lovesick (Gift)",
    "Lumiphone (Gift)", "Magick (Gift)", "Magick Black Red", "Manga Green", "Manga Red",
    "Mariposa (Gift)", "Mortifera (Gift)", "Music Scarlet", "Navigation (Gift)",
    "Neon Rainbow", "Neon Scarlet", "Ocean Rainbow", "Ocean Scarlet", "Odette (Gift)",
    "Ornate Scarlet", "Palm Quire (Gift)", "Planetary (Gift)", "Poppies (Gift)",
    "Postal Stamp (Gift)", "Prismatic", "Prismatic White", "Pumpkin (Gift)", "Puppy (Gift)",
    "Queen of Hearts (Gift)", "Queen of Hearts Black Gold", "Queen of Hearts Scarlet",
    "Romance Black", "Rosen Lauren Black", "Rosen Lauren Grey", "Rosen Lauren Scarlet",
    "Sakura Grace Black", "Secret Wings (Gift)", "Secret Wings Red", "Secret Wings Scarlet",
    "Secret Wings White", "Selene (Gift)", "Seraphim (Gift)", "Serenity Iridescent",
    "Siren (Gift)", "Siren Fuchsia", "Siren Teal", "Spirit (Gift)", "Stargaze Black",
    "Stargaze Blue", "Stargaze Iridescent", "Stargaze White", "Starshell (Gift)",
    "Stellar (Gift)", "Stellar Emerald", "Stellar Green", "Stellar Scarlet",
    "Strawberry Bliss (Gift)", "Summer Treats (Gift)", "Sweetie (Gift)", "System Emerald",
    "Teatime (Gift)", "Thunder Beige", "Thunder Black Purple", "Thunder Fuchsia",
    "Thunder White", "Ticket (Gift)", "Toploader (Gift)", "Trick Or Treat (Gift)",
    "Trigger White", "Tropical (Gift)", "Tsuki (Gift)", "Tsuki Black", "Tsuki Iridescent",
    "Tsuki Orange", "Wanted", "Wanted Black", "Wanted White", "Wedding Black",
    "Wedding Blood", "Wisteria", "Wisteria (Gift)", "Wisteria Black", "Wisteria Gold",
    "Wisteria Iridescent", "Wisteria Pink", "Xoxo Iridescent", "Zafkiel", "Zafkiel Iridescent",
    "Zafkiel Yellow", "Zenith (Gift)"
}


def parse_frame_targets(frame_query: str) -> list[str]:
    """Split comma-separated frame names and clean them up."""
    parts = [p.strip() for p in frame_query.split(",") if p.strip()]
    cleaned = []
    seen = set()
    for p in parts:
        c = p[2:].strip() if p.lower().startswith("f:") else p
        if c.lower() not in seen:
            seen.add(c.lower())
            cleaned.append(c)
    return cleaned


def frame_cache_filename(frames: list[str], source: str = "inventory") -> str:
    """Stable, filesystem-safe cache key for a frame search."""
    normalized = sorted(f.strip().lower() for f in frames if f.strip())
    raw = "_".join(normalized) or "all_frames"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("_")
    if len(safe) > 100:
        h = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:10]
        safe = f"{safe[:90]}_{h}"
    suffix = "_equipped" if source == "equipped" else ""
    return f"frame_{safe}{suffix}.json"


def _atomic_json_write(path: str, data: dict) -> None:
    directory = os.path.dirname(os.path.abspath(path)) or "."
    os.makedirs(directory, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(prefix=".hoard-", suffix=".json", dir=directory, text=True)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, path)
    except Exception:
        try:
            os.unlink(temp_path)
        except OSError:
            pass
        raise


def load_known_frames(path: str = KNOWN_FRAMES_PATH) -> int:
    """Merge persisted frame names discovered during earlier /frame scans into KNOWN_FRAMES."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return 0
    items = data.get("frames", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
    added = 0
    for item in items:
        if isinstance(item, str) and item.strip() and item.strip() not in KNOWN_FRAMES:
            KNOWN_FRAMES.add(item.strip())
            added += 1
    return added


def save_known_frames(path: str = KNOWN_FRAMES_PATH) -> None:
    """Persist KNOWN_FRAMES atomically so newly discovered frames survive restarts."""
    try:
        _atomic_json_write(path, {"frames": sorted(KNOWN_FRAMES)})
    except OSError as exc:
        print(f"⚠️  Failed to save {path}: {exc!r}")


load_known_frames()


class OwnerFinder:
    def __init__(self, get_session: Callable[[], Awaitable[aiohttp.ClientSession]],
                 csv_path: str = USER_CSV_PATH,
                 rate_gate: PriorityRateGate | None = None):
        self._get_session = get_session
        self._csv_path = csv_path
        self._csv_lock = threading.Lock()
        self._names: dict[str, str] = {}      # user_id -> username
        self._order: list[str] = []           # CSV order
        self._mtime: float | None = None
        self._gate = rate_gate if rate_gate is not None else PriorityRateGate(SCAN_MAX_RPS)
        self._hot: dict[str, float] = {}      # user_id -> last activity (epoch s)
        self._active_players: dict[str, float] = {}  # user_id -> last seen active (auctions/pulls)
        self._recent: dict[int, list[dict]] = {}  # catalog id -> fresh copies seen
        self._claimed: dict[str, float] = {}  # userCardId -> time attributed
        self._private: set[str] = self._load_private()   # profiles that answered "private"
        self._forbidden_run = 0               # consecutive NON-private 403s (site-wide block detector)
        self._blocked = False

    def register_active_players(self, pairs: list[tuple[str, str]], persist: bool = True) -> int:
        """Mark players recently seen on auctions/Discord pulls as active, and optionally
        append newly discovered Discord IDs to user_id.csv. Returns count of newly added IDs."""
        self.load_users()
        now = time.time()
        new_rows: list[tuple[str, str]] = []
        for username, uid in pairs:
            uid_clean = str(uid or "").strip()
            if not uid_clean.isdigit():
                continue
            name_clean = (str(username or "").strip() or "unknown")
            self._active_players[uid_clean] = now
            self._touch(uid_clean, now)
            if uid_clean not in self._names:
                self._names[uid_clean] = name_clean
                self._order.append(uid_clean)
                new_rows.append((name_clean, uid_clean))
        if len(self._active_players) > 5000:
            keep = sorted(self._active_players.items(), key=lambda kv: -kv[1])[:3000]
            self._active_players = dict(keep)
        if new_rows and persist:
            with self._csv_lock:
                try:
                    exists = os.path.exists(self._csv_path)
                    needs_nl = False
                    if exists:
                        with open(self._csv_path, "rb") as f:
                            f.seek(0, os.SEEK_END)
                            if f.tell() > 0:
                                f.seek(-1, os.SEEK_END)
                                needs_nl = f.read(1) not in (b"\n", b"\r")
                    with open(self._csv_path, "a", newline="", encoding="utf-8-sig") as f:
                        if needs_nl:
                            f.write("\n")
                        writer = csv.writer(f)
                        if not exists:
                            writer.writerow(["username", "user_id"])
                        for uname, uid_val in new_rows:
                            writer.writerow([uname, uid_val])
                    self._mtime = os.path.getmtime(self._csv_path)
                except OSError as exc:
                    print(f"⚠️  Couldn't append discovered players to {self._csv_path}: {exc!r}")
        return len(new_rows)

    def active_player_ids(self, window_seconds: float = 7 * 24 * 3600) -> set[str]:
        """Return known player IDs seen active within window_seconds."""
        cutoff = time.time() - window_seconds
        ids = {u for u, ts in self._active_players.items() if ts >= cutoff and u in self._names}
        ids.update(u for u, ts in self._hot.items() if ts >= cutoff and u in self._names)
        return ids

    # ── private profiles (403 "Profile is private") ──────────────────────────
    @staticmethod
    def _load_private() -> set:
        try:
            with open(PRIVATE_USERS_PATH, encoding="utf-8") as f:
                return {ln.strip() for ln in f if ln.strip().isdigit()}
        except OSError:
            return set()

    def _mark_private(self, uid: str) -> None:
        if uid in self._private:
            return
        self._private.add(uid)
        try:
            with open(PRIVATE_USERS_PATH, "a", encoding="utf-8") as f:
                f.write(uid + "\n")
        except OSError:
            pass

    # ── user_id.csv ──────────────────────────────────────────────────────────
    def load_users(self, force: bool = False) -> int:
        """Load user_id.csv into memory. Cheap no-op unless the file changed."""
        try:
            mtime = os.path.getmtime(self._csv_path)
        except OSError as e:
            print(f"⚠️  Can't read {self._csv_path}: {e!r}")
            return len(self._names)
        if not force and mtime == self._mtime:
            return len(self._names)
        names: dict[str, str] = {}
        try:
            with open(self._csv_path, newline="", encoding="utf-8-sig") as f:
                for row in csv.DictReader(f):
                    uid = (row.get("user_id") or "").strip()
                    if uid.isdigit() and uid not in names:
                        names[uid] = (row.get("username") or "").strip() or "unknown"
        except (OSError, csv.Error) as e:
            print(f"⚠️  Couldn't load {self._csv_path}: {e!r}")
            return len(self._names)
        self._names, self._order, self._mtime = names, list(names), mtime
        print(f"👥  Loaded {len(names)} player(s) from {self._csv_path}")
        return len(names)

    # ── bookkeeping ──────────────────────────────────────────────────────────
    def _touch(self, uid: str, ts: float) -> None:
        if ts > self._hot.get(uid, 0):
            self._hot[uid] = ts
        if len(self._hot) > HOT_LIST_SIZE * 2:
            keep = sorted(self._hot.items(), key=lambda kv: -kv[1])[:HOT_LIST_SIZE]
            self._hot = dict(keep)

    def _index_add(self, card: dict, uid: str, ts: float, cid: int) -> None:
        ucid = str(card.get("userCardId") or "")
        if not ucid:
            return
        lst = self._recent.setdefault(cid, [])
        if any(e["ucid"] == ucid for e in lst):
            return
        lst.append({"uid": uid, "ucid": ucid, "ts": ts, "rarity": card.get("rarity")})
        if len(lst) > 50:
            del lst[0]

    def _prune(self, now: float) -> None:
        cutoff = now - INDEX_TTL_SECONDS
        for cid in list(self._recent):
            kept = [e for e in self._recent[cid] if e["ts"] >= cutoff]
            if kept:
                self._recent[cid] = kept
            else:
                del self._recent[cid]
        for ucid in [k for k, t in self._claimed.items() if t < now - 3600]:
            del self._claimed[ucid]

    def _candidates(self):
        """Hot players (recently active / recently matched) first, then CSV order."""
        now = time.time()
        hot = sorted(((u, t) for u, t in self._hot.items()
                      if t >= now - ACTIVE_WINDOW_SECONDS and u in self._names
                      and u not in self._private),
                     key=lambda kv: -kv[1])
        seen = set()
        for uid, _ in hot:
            seen.add(uid)
            yield uid
        for uid in self._order:
            if uid not in seen and uid not in self._private:
                yield uid

    # ── HTTP ─────────────────────────────────────────────────────────────────
    async def _fetch_page(self, uid: str, page: int, rarity: str,
                          *, page_size: int = COLLECTION_PAGE_SIZE,
                          series: str = "", character: str = "", banner: str = "",
                          image_number: str = "", card_code: str = "",
                          trade_tag: str = "", frame_search: str = "",
                          priority: int = 1):
        url = collection_url(uid, page=page, page_size=page_size, rarity=rarity,
                             series=series, character=character, banner=banner,
                             image_number=image_number, card_code=card_code,
                             trade_tag=trade_tag, frame_search=frame_search)
        session = await self._get_session()
        headers = {"Referer": f"https://luminabot.net/players/{uid}?tab=collection"}
        cookie = os.environ.get("LUMINA_COOKIE", "").strip()
        if cookie:
            headers["Cookie"] = cookie
        for attempt in range(REQUEST_RETRIES + 1):
            await self._gate.wait(priority=priority)
            retry_after = None
            err_body = None
            try:
                async with session.get(url, headers=headers,
                                       timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as resp:
                    status = resp.status
                    if status == 200:
                        data = await resp.json(content_type=None)
                    elif status == 429:
                        try:
                            err_body = await resp.json(content_type=None)
                        except Exception:
                            err_body = None
                        retry_after = extract_retry_after(resp.headers, err_body)
                        data = None
                    else:
                        data = await resp.text() if status == 403 else None
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                print(f"⚠️  Collection request failed for {uid} (attempt {attempt + 1}): {e!r}")
                await asyncio.sleep(0.3 * (attempt + 1))
                continue

            if status == 403 and "private" in (data or "").lower():
                self._mark_private(uid)         # normal: this player hid their collection
                return None
            if status == 403:
                self._forbidden_run += 1
                if self._forbidden_run >= FORBIDDEN_ABORT_AFTER and not self._blocked:
                    self._blocked = True
                    print(f"🚫  {FORBIDDEN_ABORT_AFTER} consecutive HTTP 403s from the collection endpoint — "
                          f"looks like a site-wide refusal (not 'Profile is private'). Scan aborted; check LUMINA_COOKIE.")
                return None
            self._forbidden_run = 0
            self._blocked = False
            if status == 200:
                self._private.discard(uid)
                self._gate.success()
                return _unwrap(data)            # (cards, total_pages, total_count) or None
            if status == 429:
                self._gate.penalize(retry_after or 2.0)
                continue
            if status in (400, 404):
                return None                     # missing/private player — skip
            await asyncio.sleep(0.3 * (attempt + 1))
        return None

    # ── core ─────────────────────────────────────────────────────────────────
    async def _check_player(self, uid: str, card_id: int, rarity: str, detected_at: float,
                            series: str = "", character: str = ""):
        """Return the matching card dict if this player just pulled card_id."""
        cutoff = detected_at - FRESH_WINDOW_SECONDS
        now = time.time()
        for page in range(1, MAX_PAGES_PER_PLAYER + 1):
            res = await self._fetch_page(uid, page, rarity, series=series, character=character)
            if res is None:
                return None
            cards, total_pages, _total_count = res
            page_all_fresh = bool(cards)
            match = None
            for c in cards:
                ts = _ts_seconds(c.get("inventoryTs"))
                try:
                    cid = int(c.get("cardCatalogId"))
                except (TypeError, ValueError):
                    cid = None
                if ts is not None:
                    if ts >= now - ACTIVE_WINDOW_SECONDS:
                        self._touch(uid, ts)
                    if cid is not None and ts >= now - INDEX_TTL_SECONDS:
                        self._index_add(c, uid, ts, cid)
                if ts is not None and ts < cutoff:
                    page_all_fresh = False
                # The correct comparison: cardCatalogId, NOT id / userCardId.
                if (match is None and cid == card_id
                        and str(c.get("userCardId")) not in self._claimed
                        and (not REQUIRE_FRESH or ts is None or ts >= cutoff)):
                    match = {"user_card_id": str(c.get("userCardId") or ""), "ts": ts or now}
                # (no early return: finish the page so the rest of a 10-pull gets indexed)
            if match:
                return match
            # Newest-first order: only look deeper if this whole page was fresh.
            if not page_all_fresh or page >= total_pages:
                break
        return None

    async def find_owners(self, card_id, rarity: str, detected_at: float | None = None,
                          want: int = 1, max_seconds: float = OWNER_SEARCH_MAX_SECONDS,
                          series: str = "", character: str = "") -> list[dict]:
        """Return up to `want` players who just pulled this card:
        [{"user_id", "username", "user_card_id", "ts"}, ...]. Never raises."""
        try:
            return await self._find_owners(int(card_id), rarity,
                                           detected_at or time.time(), max(1, want), max_seconds,
                                           series, character)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"⚠️  find_owners error for card #{card_id}: {e!r}")
            return []

    async def collection_total(self, uid: str, rarity: str, series: str, character: str, banner: str,
                               image_number: str = "", card_code: str = "",
                               trade_tag: str = "", frame_search: str = "") -> int | None:
        """Return pagination.totalCount for one filtered collection, or None on failure."""
        result = await self._fetch_page(uid, 1, rarity, page_size=1,
                                        series=series, character=character, banner=banner,
                                        image_number=image_number, card_code=card_code,
                                        trade_tag=trade_tag, frame_search=frame_search)
        return result[2] if result is not None else None

    async def equipped_frame_total(self, uid: str, frame_name: str) -> int | None:
        """Return count of cards in player's collection with frame_name equipped."""
        return await self.collection_total(uid, "", "", "", "", frame_search=frame_name)

    async def fetch_profile_stats(self, uid: str, priority: int = 1) -> dict | None:
        """Fetch lightweight /api/players/{uid}/profile (~850 bytes). Marks private accounts
        automatically when access == 'denied' and returns the parsed profile dict."""
        url = PROFILE_URL.format(user_id=uid)
        session = await self._get_session()
        headers = {"Referer": f"https://luminabot.net/players/{uid}", "Accept": "application/json"}
        cookie = os.environ.get("LUMINA_COOKIE", "").strip()
        if cookie:
            headers["Cookie"] = cookie
        for attempt in range(REQUEST_RETRIES + 1):
            await self._gate.wait(priority=priority)
            try:
                async with session.get(url, headers=headers,
                                       timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as resp:
                    status = resp.status
                    if status == 200:
                        data = await resp.json(content_type=None)
                        self._gate.success()
                        if isinstance(data, dict) and data.get("access") == "denied":
                            self._mark_private(uid)
                        return data if isinstance(data, dict) else None
                    if status == 429:
                        try:
                            err_body = await resp.json(content_type=None)
                        except Exception:
                            err_body = None
                        self._gate.penalize(extract_retry_after(resp.headers, err_body))
                        continue
                    if status in (400, 403, 404):
                        return None
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                await asyncio.sleep(0.3 * (attempt + 1))
        return None

    async def fetch_card_sales(self, card_id: str, rarity_num: str, priority: int = 0) -> list[dict] | None:
        """Fetch recent sold auction history from /api/cards/auctions."""
        url = f"{CARD_AUCTIONS_URL}?{urlencode({'cardCatalogId': card_id, 'rarity': rarity_num})}"
        session = await self._get_session()
        headers = {"Referer": "https://luminabot.net/cards", "Accept": "application/json"}
        cookie = os.environ.get("LUMINA_COOKIE", "").strip()
        if cookie:
            headers["Cookie"] = cookie
        await self._gate.wait(priority=priority)
        try:
            async with session.get(url, headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    self._gate.success()
                    if isinstance(data, dict) and data.get("ok") and isinstance(data.get("sales"), list):
                        return data["sales"]
                elif resp.status == 429:
                    try:
                        err_body = await resp.json(content_type=None)
                    except Exception:
                        err_body = None
                    self._gate.penalize(extract_retry_after(resp.headers, err_body))
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
        return None

    async def fetch_live_auctions(self, page: int = 0, page_size: int = 60, priority: int = 1) -> list[dict] | None:
        """Fetch active auctions (ps=60 required by API) for active-player discovery."""
        url = f"{AUCTIONS_URL}?{urlencode({'ps': page_size, 'page': page})}"
        session = await self._get_session()
        headers = {"Referer": "https://luminabot.net/auctions", "Accept": "application/json"}
        cookie = os.environ.get("LUMINA_COOKIE", "").strip()
        if cookie:
            headers["Cookie"] = cookie
        await self._gate.wait(priority=priority)
        try:
            async with session.get(url, headers=headers,
                                   timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    self._gate.success()
                    if isinstance(data, dict) and isinstance(data.get("items"), list):
                        return data["items"]
                elif resp.status == 429:
                    try:
                        err_body = await resp.json(content_type=None)
                    except Exception:
                        err_body = None
                    self._gate.penalize(extract_retry_after(resp.headers, err_body))
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
        return None

    async def sync_banners(self, priority: int = 1) -> int:
        """Fetch live banner list from GET /api/banners and update BANNERS/LIMITED_BANNERS."""
        session = await self._get_session()
        await self._gate.wait(priority=priority)
        try:
            async with session.get(BANNERS_URL, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    self._gate.success()
                    banners = data.get("banners") if isinstance(data, dict) else None
                    if isinstance(banners, list):
                        return update_banners(banners)
                elif resp.status == 429:
                    try:
                        err_body = await resp.json(content_type=None)
                    except Exception:
                        err_body = None
                    self._gate.penalize(extract_retry_after(resp.headers, err_body))
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            print(f"⚠️  Failed to sync /api/banners: {exc!r}")
        return 0

    async def sync_official_frames(self, max_pages: int = 200, priority: int = 1) -> tuple[int, int]:
        """Paginate GET /api/frames and persist all official frame names to known_frames.json.
        Returns (newly_added, total_known)."""
        session = await self._get_session()
        added = 0
        page = 1
        total_pages = 1
        while page <= total_pages and page <= max_pages:
            await self._gate.wait(priority=priority)
            try:
                async with session.get(
                    f"{FRAMES_CATALOG_URL}?page={page}",
                    timeout=aiohttp.ClientTimeout(total=12),
                ) as resp:
                    if resp.status == 429:
                        try:
                            err_body = await resp.json(content_type=None)
                        except Exception:
                            err_body = None
                        self._gate.penalize(extract_retry_after(resp.headers, err_body))
                        continue
                    if resp.status != 200:
                        break
                    data = await resp.json(content_type=None)
                    self._gate.success()
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                break
            if not isinstance(data, dict):
                break
            pag = data.get("pagination") or {}
            try:
                total_pages = int(pag.get("totalPages", page))
            except (TypeError, ValueError):
                total_pages = page
            frames = data.get("frames") or []
            if not frames:
                break
            for item in frames:
                if not isinstance(item, dict):
                    continue
                name = (item.get("fullName") or item.get("name") or "").strip()
                if name and name not in KNOWN_FRAMES:
                    KNOWN_FRAMES.add(name)
                    added += 1
            page += 1
        if added:
            await asyncio.to_thread(save_known_frames)
        return added, len(KNOWN_FRAMES)

    async def fetch_inventory(self, uid: str, priority: int = 1) -> dict | None:
        """Fetch /api/players/{uid}/inventory. Returns parsed dict or None on failure/private."""
        url = INVENTORY_URL.format(user_id=uid)
        session = await self._get_session()
        headers = {
            "Referer": f"https://luminabot.net/players/{uid}?tab=inventory",
            "Accept": "application/json",
        }
        cookie = os.environ.get("LUMINA_COOKIE", "").strip()
        if cookie:
            headers["Cookie"] = cookie
        for attempt in range(REQUEST_RETRIES + 1):
            await self._gate.wait(priority=priority)
            retry_after = None
            err_body = None
            try:
                async with session.get(url, headers=headers,
                                       timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)) as resp:
                    status = resp.status
                    if status == 200:
                        data = await resp.json(content_type=None)
                    elif status == 429:
                        try:
                            err_body = await resp.json(content_type=None)
                        except Exception:
                            err_body = None
                        retry_after = extract_retry_after(resp.headers, err_body)
                        data = None
                    else:
                        data = await resp.text() if status == 403 else None
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                print(f"⚠️  Inventory request failed for {uid} (attempt {attempt + 1}): {e!r}")
                await asyncio.sleep(0.3 * (attempt + 1))
                continue

            if status == 403 and "private" in (data or "").lower():
                self._mark_private(uid)
                return None
            if status == 403:
                self._forbidden_run += 1
                if self._forbidden_run >= FORBIDDEN_ABORT_AFTER and not self._blocked:
                    self._blocked = True
                    print(f"🚫  {FORBIDDEN_ABORT_AFTER} consecutive HTTP 403s from the inventory endpoint — "
                          f"looks like a site-wide refusal (not 'Profile is private').")
                return None
            self._forbidden_run = 0
            self._blocked = False
            if status == 200:
                self._private.discard(uid)
                self._gate.success()
                return data if isinstance(data, dict) else None
            if status == 429:
                self._gate.penalize(retry_after or 2.0)
                continue
            if status in (400, 404):
                return None
            await asyncio.sleep(0.3 * (attempt + 1))
        return None

    async def fetch_frames(self, uid: str) -> list[dict] | None:
        """Return the items list inside the frames section of the player's inventory, or None on failure."""
        data = await self.fetch_inventory(uid)
        if data is None:
            return None
        sections = data.get("sections")
        if not isinstance(sections, list):
            return []
        for sec in sections:
            if isinstance(sec, dict) and (sec.get("kind") == "frames" or str(sec.get("title", "")).lower() == "frames"):
                items = sec.get("items")
                return items if isinstance(items, list) else []
        return []

    async def _find_owners(self, card_id: int, rarity: str, detected_at: float,
                           want: int, max_seconds: float, series: str, character: str) -> list[dict]:
        self.load_users()
        if not self._names:
            return []
        print(f"🔎 Owner lookup: card #{card_id}, rarity={rarity}, character={character!r}, series={series!r}, players={len(self._names)}")
        self._blocked = False
        self._forbidden_run = 0
        self._prune(time.time())
        cutoff = detected_at - FRESH_WINDOW_SECONDS

        # 1) Zero-request shortcut: copies already seen on earlier scans.
        if REQUIRE_FRESH:
            hits = []
            for e in sorted(self._recent.get(card_id, []), key=lambda e: -e["ts"]):
                if e["ts"] >= cutoff and e["rarity"] == rarity and e["ucid"] not in self._claimed:
                    hits.append(e)
                    if len(hits) >= want:
                        break
            if hits:
                out = []
                for e in hits:
                    self._claimed[e["ucid"]] = time.time()
                    self._touch(e["uid"], e["ts"])
                    out.append({"user_id": e["uid"], "username": self._names.get(e["uid"], "unknown"),
                                "user_card_id": e["ucid"], "ts": e["ts"]})
                return out

        # 2) Bounded-concurrency scan, hot players first.
        found: dict[str, dict] = {}
        done = asyncio.Event()
        it = self._candidates()
        loop = asyncio.get_running_loop()
        grace_set = False

        async def worker():
            nonlocal grace_set
            while not done.is_set() and not self._blocked:
                uid = next(it, None)          # sync iterator: safe across tasks
                if uid is None:
                    return
                hit = await self._check_player(uid, card_id, rarity, detected_at, series, character)
                if hit and uid not in found and str(hit["user_card_id"]) not in self._claimed:
                    self._claimed[hit["user_card_id"]] = time.time()
                    self._touch(uid, hit["ts"])
                    found[uid] = {"user_id": uid, "username": self._names.get(uid, "unknown"), **hit}
                    print(f"✅ Owner lookup: #{card_id} matched {found[uid]['username']} ({uid})")
                    if len(found) >= want:
                        done.set()
                    elif not grace_set:       # arrival order wins; give parallel matches a moment
                        grace_set = True
                        loop.call_later(OWNER_GRACE_SECONDS, done.set)

        workers = [asyncio.ensure_future(worker()) for _ in range(SCAN_CONCURRENCY)]
        all_done = asyncio.ensure_future(asyncio.gather(*workers, return_exceptions=True))
        evt = asyncio.ensure_future(done.wait())
        try:
            await asyncio.wait({all_done, evt}, timeout=max_seconds,
                               return_when=asyncio.FIRST_COMPLETED)
        finally:
            done.set()
            for t in (*workers, all_done, evt):
                t.cancel()
            await asyncio.gather(*workers, all_done, evt, return_exceptions=True)
        results = sorted(found.values(), key=lambda o: -o["ts"])
        print(f"ℹ️  Owner lookup complete: card #{card_id}, matches={len(results)}, blocked={self._blocked}")
        return results


class HoardScanner:
    """Resumable, rate-limited all-player collection scan with incremental fast refresh."""
    def __init__(self, finder: OwnerFinder, cache_dir: str = HOARD_CACHE_DIR):
        self.finder = finder
        self.cache_dir = cache_dir
        self._active_searches: dict[tuple, dict] = {}

    def _path(self, character: str, series: str, rarity: str = "", banner: str = "",
              image_number: str = "", trade_tag: str = "") -> str:
        return os.path.join(
            self.cache_dir,
            hoard_cache_filename(character, series, rarity, banner, image_number, trade_tag=trade_tag),
        )

    def _load(self, path: str) -> dict | None:
        try:
            with open(path, encoding="utf-8") as handle:
                value = json.load(handle)
            return value if isinstance(value, dict) else None
        except (OSError, json.JSONDecodeError):
            return None

    async def search(self, *, character: str, series: str, rarity: str = "", banner: str = "",
                     image_number: str = "", card_code: str = "", trade_tag: str = "",
                     refresh: str = "auto",
                     on_progress: Callable[[dict], Awaitable[None]] | None = None) -> dict:
        character = character.strip()
        series = series.strip()
        rarity = rarity.strip().upper() if rarity and rarity.strip().upper() not in ("ALL", "ANY") else ""
        banner = normalize_banner(banner)               # "" = permanent + all limited banners; "Limited" = bannerType=limited
        image_number = normalize_image_number(image_number)
        card_code = str(card_code or "").strip()
        trade_tag = trade_tag.strip().lower() if trade_tag and trade_tag.strip().lower() in ("ft", "nft") else ""
        refresh = refresh if refresh in ("auto", "fast", "full") else "auto"
        key = (character.lower(), series.lower(), rarity, banner.lower(), image_number, trade_tag)

        if key in self._active_searches:
            entry = self._active_searches[key]
            if on_progress is not None:
                entry["listeners"].append(on_progress)
            try:
                return await asyncio.shield(entry["task"])
            finally:
                if on_progress is not None and on_progress in entry["listeners"]:
                    entry["listeners"].remove(on_progress)

        listeners: list[Callable[[dict], Awaitable[None]]] = []
        if on_progress is not None:
            listeners.append(on_progress)
        loop = asyncio.get_running_loop()
        task = loop.create_task(self._do_search(
            character=character, series=series, rarity=rarity, banner=banner,
            image_number=image_number, card_code=card_code, trade_tag=trade_tag,
            refresh=refresh, listeners=listeners
        ))
        self._active_searches[key] = {"task": task, "listeners": listeners}
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                self._active_searches.pop(key, None)

    async def _do_search(self, *, character: str, series: str, rarity: str = "", banner: str = "",
                         image_number: str = "", card_code: str = "", trade_tag: str = "",
                         refresh: str = "auto",
                         listeners: list[Callable[[dict], Awaitable[None]]] | None = None) -> dict:
        self.finder.load_users()
        players = self.finder._names
        if not players:
            raise RuntimeError("No valid players were loaded from user_id.csv")
        path = self._path(character, series, rarity, banner, image_number, trade_tag=trade_tag)
        cached = self._load(path)
        now = time.time()
        search = {
            "character": character, "series": series, "rarity": rarity,
            "banner": banner, "image_number": image_number, "trade_tag": trade_tag,
        }
        same_search = bool(
            cached
            and {"image_number": "", "trade_tag": "", **(cached.get("search") or {})} == search
        )
        cache_complete = bool(same_search and cached.get("status") == "complete")
        cache_age = (now - float(cached.get("updated_at", 0))) if cache_complete else float("inf")

        if cache_complete and refresh == "auto" and cache_age < HOARD_CACHE_TTL:
            cached["cache_hit"] = True
            cached["blocked"] = False
            cached["refresh_type"] = "cache"
            cached["leaderboard"] = sorted(cached.get("results", []), key=lambda r: (-r["total_count"], r["username"].lower(), r["user_id"]))
            cached["successful_requests"] = cached.get("successful_requests", cached.get("total_players", len(players)))
            cached["failed_requests"] = 0
            return cached

        self.finder._blocked = False
        self.finder._forbidden_run = 0

        prior = cached if same_search else {}
        results = {str(r["user_id"]): r for r in prior.get("results", []) if str(r.get("user_id", "")) in players}
        full_scan_at = float(prior.get("full_scan_at") or (prior.get("updated_at", 0) if cache_complete else 0))

        raw_scanned = prior.get("scanned_user_ids")
        if isinstance(raw_scanned, list):
            scanned = {str(uid) for uid in raw_scanned if str(uid) in players}
        else:
            scanned = set(results.keys())

        # Determine refresh tier:
        #   - "full": forced full scan, no prior complete scan, or full_scan_at expired (>72h)
        #   - "fast": re-check known holders (count > 0) + recently active players + newly added CSV IDs
        #   - "resume": finish remaining unscanned players from a partial prior scan
        if refresh == "full":
            refresh_type = "full"
            scanned = set()
            todo = [uid for uid in players if uid not in self.finder._private]
            # Private accounts count as checked without hitting the API
            scanned.update(uid for uid in players if uid in self.finder._private)
        elif cache_complete and (refresh == "fast" or (now - full_scan_at) < HOARD_FULL_RESCAN_TTL):
            refresh_type = "fast"
            recheck = (
                set(results.keys())
                | self.finder.active_player_ids()
                | {uid for uid in players if uid not in scanned}
            )
            todo = [uid for uid in players if uid in recheck and uid not in self.finder._private]
            scanned.update(uid for uid in players if uid in self.finder._private)
        elif cache_complete:
            refresh_type = "full"
            scanned = {uid for uid in players if uid in self.finder._private}
            todo = [uid for uid in players if uid not in self.finder._private]
        else:
            refresh_type = "resume" if scanned else "full"
            scanned.update(uid for uid in players if uid in self.finder._private)
            todo = [uid for uid in players if uid not in scanned]

        failed_network: set[str] = set()
        target_total = len(todo)

        state = {
            "search": search,
            "started_at": prior.get("started_at", now) if refresh_type == "resume" else now,
            "updated_at": now,
            "full_scan_at": full_scan_at,
            "status": "partial",
            "blocked": False,
            "refresh_type": refresh_type,
            "results": list(results.values()),
            "scanned_user_ids": list(scanned),
            "pending_user_ids": todo,
            "total_players": len(players),
            "successful_requests": len(scanned),
            "failed_requests": 0,
            "cache_hit": False,
        }
        save_lock = asyncio.Lock()
        processed = 0

        async def checkpoint() -> None:
            state["results"] = list(results.values())
            state["scanned_user_ids"] = list(scanned)
            state["pending_user_ids"] = [uid for uid in players if uid not in scanned]
            state["successful_requests"] = len(scanned)
            state["failed_requests"] = len(failed_network)
            state["blocked"] = bool(self.finder._blocked)
            state["updated_at"] = time.time()
            async with save_lock:
                await asyncio.to_thread(_atomic_json_write, path, state)

        queue: asyncio.Queue[str] = asyncio.Queue()
        for uid in todo:
            queue.put_nowait(uid)

        stop_progress = asyncio.Event()

        async def progress_loop() -> None:
            while not stop_progress.is_set():
                try:
                    await asyncio.wait_for(stop_progress.wait(), timeout=8.0)
                except asyncio.TimeoutError:
                    pass
                if stop_progress.is_set():
                    break
                if not listeners:
                    continue
                prog = {
                    "scanned": processed if refresh_type == "fast" else len(scanned),
                    "total": target_total if refresh_type == "fast" else len(players),
                    "found": len(results),
                    "rps": self.finder._gate.rps,
                    "processed": processed,
                    "refresh_type": refresh_type,
                }
                for cb in list(listeners):
                    try:
                        await cb(prog)
                    except Exception:
                        pass

        async def worker() -> None:
            nonlocal processed
            while not self.finder._blocked:
                try:
                    uid = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    # Prefer exact cardCode when caller supplied a resolved catalog ID
                    extra = {}
                    if card_code:
                        extra["card_code"] = card_code
                    if trade_tag:
                        extra["trade_tag"] = trade_tag
                    count = await self.finder.collection_total(
                        uid, rarity, "" if card_code else series, "" if card_code else character,
                        banner, "" if card_code else image_number, **extra
                    )
                    if count is None:
                        if uid in self.finder._private:
                            scanned.add(uid)
                            failed_network.discard(uid)
                        else:
                            failed_network.add(uid)
                    else:
                        scanned.add(uid)
                        failed_network.discard(uid)
                        if count > 0:
                            results[uid] = {"username": players[uid], "user_id": uid, "total_count": count}
                        else:
                            results.pop(uid, None)
                except Exception as exc:
                    print(f"⚠️  Hoard lookup failed for {uid}: {exc!r}")
                    failed_network.add(uid)
                finally:
                    queue.task_done()
                    processed += 1
                    if processed % 100 == 0:
                        await checkpoint()

        r_label = rarity or "All"
        b_label = banner or "All (permanent + limited)"
        i_label = image_number or "All"
        print(f"🏆 Hoard scan ({refresh_type}): {len(todo)} player(s) queued out of {len(players)}, {character!r} / {series!r} / {r_label} / {b_label} / image {i_label}")
        progress_task = asyncio.create_task(progress_loop())
        try:
            await asyncio.gather(*(worker() for _ in range(SCAN_CONCURRENCY)))
        finally:
            stop_progress.set()
            await progress_task
            key = (character.lower(), series.lower(), rarity, banner.lower(), image_number, trade_tag)
            self._active_searches.pop(key, None)

        state["blocked"] = bool(self.finder._blocked)
        state["successful_requests"] = len(scanned)
        state["failed_requests"] = len(failed_network)
        state["leaderboard"] = sorted(results.values(), key=lambda r: (-r["total_count"], r["username"].lower(), r["user_id"]))
        completed = (len(scanned) >= len(players) and not self.finder._blocked and not failed_network)
        if refresh_type == "fast" and not self.finder._blocked:
            completed = len(scanned) >= len(players)
        state["status"] = "complete" if completed else "partial"
        if completed and refresh_type in ("full", "resume"):
            state["full_scan_at"] = time.time()
        await checkpoint()
        print(f"🏆 Hoard scan complete ({refresh_type}): successes={state['successful_requests']}, failures={state['failed_requests']}, results={len(results)}, blocked={state['blocked']}")
        return state


class FrameScanner:
    """Resumable, rate-limited all-player frame scan (inventory or equipped on cards)
    with incremental fast refresh."""
    def __init__(self, finder: OwnerFinder, cache_dir: str = FRAME_CACHE_DIR):
        self.finder = finder
        self.cache_dir = cache_dir
        self._active_searches: dict[tuple, dict] = {}

    def _path(self, frames: list[str], source: str = "inventory") -> str:
        return os.path.join(self.cache_dir, frame_cache_filename(frames, source=source))

    def _load(self, path: str) -> dict | None:
        try:
            with open(path, encoding="utf-8") as handle:
                value = json.load(handle)
            return value if isinstance(value, dict) else None
        except (OSError, json.JSONDecodeError):
            return None

    async def search(self, *, frames: list[str], source: str = "inventory",
                     refresh: str = "auto",
                     on_progress: Callable[[dict], Awaitable[None]] | None = None) -> dict:
        frames = parse_frame_targets(",".join(frames))
        if not frames:
            raise ValueError("At least one frame name must be specified.")
        source = "equipped" if source == "equipped" else "inventory"
        refresh = refresh if refresh in ("auto", "fast", "full") else "auto"
        key = (source, tuple(sorted(f.lower() for f in frames)))

        if key in self._active_searches:
            entry = self._active_searches[key]
            if on_progress is not None:
                entry["listeners"].append(on_progress)
            try:
                return await asyncio.shield(entry["task"])
            finally:
                if on_progress is not None and on_progress in entry["listeners"]:
                    entry["listeners"].remove(on_progress)

        listeners: list[Callable[[dict], Awaitable[None]]] = []
        if on_progress is not None:
            listeners.append(on_progress)
        loop = asyncio.get_running_loop()
        task = loop.create_task(self._do_search(frames=frames, source=source, refresh=refresh, listeners=listeners))
        self._active_searches[key] = {"task": task, "listeners": listeners}
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                self._active_searches.pop(key, None)

    async def _do_search(self, *, frames: list[str], source: str = "inventory",
                         refresh: str = "auto",
                         listeners: list[Callable[[dict], Awaitable[None]]] | None = None) -> dict:
        self.finder.load_users()
        players = self.finder._names
        if not players:
            raise RuntimeError("No valid players were loaded from user_id.csv")

        path = self._path(frames, source=source)
        cached = self._load(path)
        now = time.time()

        norm_key = sorted(f.lower() for f in frames)
        cached_norm = sorted(f.lower() for f in cached.get("frames", [])) if cached else []
        cached_source = (cached.get("source") or "inventory") if cached else "inventory"
        same_search = bool(cached and cached_norm == norm_key and cached_source == source)
        cache_complete = bool(same_search and cached.get("status") == "complete")
        cache_age = (now - float(cached.get("updated_at", 0))) if cache_complete else float("inf")

        if cache_complete and refresh == "auto" and cache_age < FRAME_CACHE_TTL:
            cached["cache_hit"] = True
            cached["blocked"] = False
            cached["source"] = source
            cached["refresh_type"] = "cache"
            cached["leaderboard"] = sorted(cached.get("results", []), key=lambda r: (-r["total_count"], r["username"].lower(), r["user_id"]))
            cached["successful_requests"] = cached.get("successful_requests", cached.get("total_players", len(players)))
            cached["failed_requests"] = 0
            return cached

        self.finder._blocked = False
        self.finder._forbidden_run = 0

        prior = cached if same_search else {}
        results = {str(r["user_id"]): r for r in prior.get("results", []) if str(r.get("user_id", "")) in players}
        full_scan_at = float(prior.get("full_scan_at") or (prior.get("updated_at", 0) if cache_complete else 0))

        raw_scanned = prior.get("scanned_user_ids")
        if isinstance(raw_scanned, list):
            scanned = {str(uid) for uid in raw_scanned if str(uid) in players}
        else:
            scanned = set(results.keys())

        if refresh == "full":
            refresh_type = "full"
            scanned = {uid for uid in players if uid in self.finder._private}
            todo = [uid for uid in players if uid not in self.finder._private]
        elif cache_complete and (refresh == "fast" or (now - full_scan_at) < FRAME_FULL_RESCAN_TTL):
            refresh_type = "fast"
            recheck = (
                set(results.keys())
                | self.finder.active_player_ids()
                | {uid for uid in players if uid not in scanned}
            )
            todo = [uid for uid in players if uid in recheck and uid not in self.finder._private]
            scanned.update(uid for uid in players if uid in self.finder._private)
        elif cache_complete:
            refresh_type = "full"
            scanned = {uid for uid in players if uid in self.finder._private}
            todo = [uid for uid in players if uid not in self.finder._private]
        else:
            refresh_type = "resume" if scanned else "full"
            scanned.update(uid for uid in players if uid in self.finder._private)
            todo = [uid for uid in players if uid not in scanned]

        failed_network: set[str] = set()
        new_frames_discovered = False
        target_total = len(todo)

        state = {
            "frames": frames,
            "source": source,
            "started_at": prior.get("started_at", now) if refresh_type == "resume" else now,
            "updated_at": now,
            "full_scan_at": full_scan_at,
            "status": "partial",
            "blocked": False,
            "refresh_type": refresh_type,
            "results": list(results.values()),
            "scanned_user_ids": list(scanned),
            "pending_user_ids": todo,
            "total_players": len(players),
            "successful_requests": len(scanned),
            "failed_requests": 0,
            "cache_hit": False,
        }
        save_lock = asyncio.Lock()
        processed = 0

        async def checkpoint() -> None:
            state["results"] = list(results.values())
            state["scanned_user_ids"] = list(scanned)
            state["pending_user_ids"] = [uid for uid in players if uid not in scanned]
            state["successful_requests"] = len(scanned)
            state["failed_requests"] = len(failed_network)
            state["blocked"] = bool(self.finder._blocked)
            state["updated_at"] = time.time()
            async with save_lock:
                await asyncio.to_thread(_atomic_json_write, path, state)

        queue: asyncio.Queue[str] = asyncio.Queue()
        for uid in todo:
            queue.put_nowait(uid)

        stop_progress = asyncio.Event()

        async def progress_loop() -> None:
            while not stop_progress.is_set():
                try:
                    await asyncio.wait_for(stop_progress.wait(), timeout=8.0)
                except asyncio.TimeoutError:
                    pass
                if stop_progress.is_set():
                    break
                if not listeners:
                    continue
                prog = {
                    "scanned": processed if refresh_type == "fast" else len(scanned),
                    "total": target_total if refresh_type == "fast" else len(players),
                    "found": len(results),
                    "rps": self.finder._gate.rps,
                    "processed": processed,
                    "refresh_type": refresh_type,
                }
                for cb in list(listeners):
                    try:
                        await cb(prog)
                    except Exception:
                        pass

        norm_targets = {f.casefold(): f for f in frames}

        async def worker() -> None:
            nonlocal processed, new_frames_discovered
            while not self.finder._blocked:
                try:
                    uid = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    if source == "equipped":
                        matched_count = 0
                        breakdown: dict[str, int] = {}
                        any_failed = False
                        for frame_name in frames:
                            cnt = await self.finder.equipped_frame_total(uid, frame_name)
                            if cnt is None:
                                if uid in self.finder._private:
                                    any_failed = False
                                    break
                                any_failed = True
                                break
                            if cnt > 0:
                                breakdown[frame_name] = cnt
                                matched_count += cnt
                        if any_failed:
                            failed_network.add(uid)
                        else:
                            scanned.add(uid)
                            failed_network.discard(uid)
                            if matched_count > 0:
                                results[uid] = {
                                    "username": players[uid],
                                    "user_id": uid,
                                    "total_count": matched_count,
                                    "breakdown": breakdown,
                                }
                            else:
                                results.pop(uid, None)
                    else:
                        items = await self.finder.fetch_frames(uid)
                        if items is None:
                            if uid in self.finder._private:
                                scanned.add(uid)
                                failed_network.discard(uid)
                            else:
                                failed_network.add(uid)
                        else:
                            scanned.add(uid)
                            failed_network.discard(uid)
                            matched_count = 0
                            breakdown = {}
                            for item in items:
                                name = (item.get("name") or "").strip()
                                key_part = (item.get("key") or "").removeprefix("f:").strip()
                                if name and name not in KNOWN_FRAMES:
                                    KNOWN_FRAMES.add(name)
                                    new_frames_discovered = True
                                if name.casefold() in norm_targets or key_part.casefold() in norm_targets:
                                    canonical = norm_targets.get(name.casefold()) or norm_targets.get(key_part.casefold()) or name
                                    try:
                                        cnt = int(item.get("count", 1))
                                    except (TypeError, ValueError):
                                        cnt = 1
                                    breakdown[canonical] = breakdown.get(canonical, 0) + cnt
                                    matched_count += cnt
                            if matched_count > 0:
                                results[uid] = {
                                    "username": players[uid],
                                    "user_id": uid,
                                    "total_count": matched_count,
                                    "breakdown": breakdown,
                                }
                            else:
                                results.pop(uid, None)
                except Exception as exc:
                    print(f"⚠️  Frame lookup failed for {uid}: {exc!r}")
                    failed_network.add(uid)
                finally:
                    queue.task_done()
                    processed += 1
                    if processed % 100 == 0:
                        await checkpoint()

        frames_label = ", ".join(frames)
        print(f"🖼️ Frame scan ({source}/{refresh_type}): {len(todo)} player(s) queued out of {len(players)}, frames={frames_label!r}")
        progress_task = asyncio.create_task(progress_loop())
        try:
            await asyncio.gather(*(worker() for _ in range(SCAN_CONCURRENCY)))
        finally:
            stop_progress.set()
            await progress_task
            if new_frames_discovered:
                await asyncio.to_thread(save_known_frames)
            key = (source, tuple(sorted(f.lower() for f in frames)))
            self._active_searches.pop(key, None)

        state["blocked"] = bool(self.finder._blocked)
        state["successful_requests"] = len(scanned)
        state["failed_requests"] = len(failed_network)
        state["leaderboard"] = sorted(results.values(), key=lambda r: (-r["total_count"], r["username"].lower(), r["user_id"]))
        completed = (len(scanned) >= len(players) and not self.finder._blocked and not failed_network)
        if refresh_type == "fast" and not self.finder._blocked:
            completed = len(scanned) >= len(players)
        state["status"] = "complete" if completed else "partial"
        if completed and refresh_type in ("full", "resume"):
            state["full_scan_at"] = time.time()
        await checkpoint()
        print(f"🖼️ Frame scan complete ({source}/{refresh_type}): successes={state['successful_requests']}, failures={state['failed_requests']}, results={len(results)}, blocked={state['blocked']}")
        return state