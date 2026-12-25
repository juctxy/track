"""
Lumina Card Pool Monitor — Discord Bot (track6.py)
===================================================
Built on track5.py (kept as backup) with architectural upgrades from live
luminabot.net inspection:
  - Shared two-lane PriorityRateGate (priority 0: /monitor & /find,
    priority 1: /hoard, /frame, catalog/metadata sync) with Retry-After +
    JSON retryAfter backoff so features never starve or 429 each other.
  - Central Hot/Cold /monitor scheduler: active/limited/UR/LR cards poll every
    ~7s while quiet permanent cards poll every ~28s (instant promotion on move),
    replacing independent drifting tasks.
  - /hoard fixes banner="Limited" -> bannerType=limited, uses exact cardCode
    when resolved to a single card, adds for_trade (tradeTag=ft), and supports
    incremental Fast Refresh (holders + active players in ~15-25s).
  - /frame supports both Inventory (unequipped) and Equipped (on cards) modes,
    incremental Fast Refresh, and /syncframes (full ~2,433 official frame list).
  - /find optionally displays recent sold auction prices (/api/cards/auctions).
  - Live /api/banners sync + passive active-player discovery from /api/auctions
    and Luminabot pull messages.
  - /botstats telemetry for scheduler, shared rate gate, and directory counts.
"""

import asyncio
import csv
from datetime import datetime, timezone
import json
import os
import re
import subprocess
import tempfile
import time

import aiohttp
import discord
from discord import app_commands
from dotenv import load_dotenv

load_dotenv()  # MUST run before importing submodules that inspect os.environ

from autoreact import setup_autoreact_commands
from owner_finder import (
    BANNERS,
    HOST_MAX_RPS,
    KNOWN_FRAMES,
    FrameScanner,
    HoardScanner,
    OwnerFinder,
    PriorityRateGate,
    banner_choices,
    extract_retry_after,
    normalize_banner,
    normalize_image_number,
    parse_frame_targets,
)
from novel_tracker import setup_novel_commands
from petit_planet import setup_petit_commands
from say import setup_say_commands
from voice import setup_voice_commands

# ── Settings ──────────────────────────────────────────────────────────────────

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

BOT_TOKEN = os.environ.get("DISCORD_BOT_TOKEN")

# Shared host-wide rate ceiling across ALL luminabot.net requests
SHARED_HOST_MAX_RPS    = HOST_MAX_RPS   # 15.0 req/s ceiling shared across monitor + scans
MONITOR_TARGET_MAX_RPS = 9.0            # /monitor self-scales if card count exceeds this
POOL_FETCH_CONCURRENCY = 3              # simultaneous /api/cards/pool workers

# Central Hot/Cold /monitor cadence
HOT_INTERVAL       = 7.0                # active / new / UR / LR / limited-banner cards
COLD_INTERVAL      = 28.0               # quiet older permanent cards
HOT_WINDOW_SECONDS = 30 * 60            # keep any moving card in the Hot tier for 30 min
HOT_NEW_ID_OFFSET  = 1500               # newest ~1,500 catalog IDs stay Hot automatically

SYNC_INTERVAL             = 3600        # catalog + /api/banners sync every 1 hour
AUCTION_DISCOVERY_SECONDS = 600         # sample active auction traders every 10 min

CONFIG_PATH    = os.path.join(BASE_DIR, "bot_config.json")
MONITORS_PATH  = os.path.join(BASE_DIR, "monitors.json")
CARDS_CSV_PATH = os.path.join(BASE_DIR, "lumina_cards.csv")
MAIN_REL_PATH  = os.path.basename(__file__)

# ── Git sync (two-operator baton pass) ────────────────────────────────────────
GIT_AUTO_SYNC          = True
GIT_PUSH_INTERVAL      = 300
GIT_SYNC_PATHS         = ["monitors.json", "lumina_cards.csv", MAIN_REL_PATH, "owner_finder.py"]
GIT_HARD_RESET_ON_PULL = ["monitors.json", "lumina_cards.csv"]

# ─────────────────────────────────────────────────────────────────────────────

POOL_URL       = "https://luminabot.net/api/cards/pool?cardCatalogId={card_id}"
CARDS_LIST_URL = "https://luminabot.net/api/cards"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
    "Accept":     "application/json",
    "Referer":    "https://luminabot.net/cards",
}

# Verified rarity mapping from Luminabot API & JS bundle:
# "3"=R  "4"=SR  "5"=SSR  "6"=LR  "7"=UR  ("8"=SP untradable)
RARITIES = {
    "3": ("R",   "🟦"),
    "4": ("SR",  "🟪"),
    "5": ("SSR", "🟨"),
    "6": ("LR",  "⬛"),
    "7": ("UR",  "🟥"),
}
DISPLAY_ORDER = ["3", "4", "5", "7", "6"]  # R, SR, SSR, UR, LR


def fmt_pool(by_rar: dict) -> str:
    return "  ".join(
        f"{RARITIES[key][1]} {RARITIES[key][0]} `{by_rar.get(key, 0)}`"
        for key in DISPLAY_ORDER
    )


def _format_alert_labels(alert_r: bool, alert_sr: bool, alert_ssr: bool,
                         alert_ur: bool, alert_lr: bool) -> list[str]:
    out = []
    if alert_r:   out.append(f"{RARITIES['3'][1]} R")
    if alert_sr:  out.append(f"{RARITIES['4'][1]} SR")
    if alert_ssr: out.append(f"{RARITIES['5'][1]} SSR")
    if alert_ur:  out.append(f"{RARITIES['7'][1]} UR")
    if alert_lr:  out.append(f"{RARITIES['6'][1]} LR")
    return out


# monitors[card_id] = {
#     "prev":           counts_dict,
#     "users":          { user_id: { "note", "alert_*", "channel_id" } },
#     "label":          str,
#     "character":      str | None,
#     "series":         str | None,
#     "last_change_ts": float,   # runtime only; promotes card to Hot tier
# }
monitors: dict[str, dict] = {}
guild_channel_locks: dict[str, int] = {}

# Matches Luminabot Discord pull lines like "**Username** (123456789012345678)"
_PULL_USER_RE = re.compile(r"\*\*([^*]{1,64})\*\*\s*\((\d{17,20})\)")


# ── Atomic JSON writes ────────────────────────────────────────────────────────

def _atomic_write_json(path: str, data, compact: bool = False) -> None:
    directory = os.path.dirname(os.path.abspath(path)) or "."
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".tmp_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            if compact:
                json.dump(data, f, separators=(",", ":"), ensure_ascii=False)
            else:
                json.dump(data, f, indent=2, ensure_ascii=False)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise


# ── Git sync helpers ──────────────────────────────────────────────────────────

def _run_git(*args: str, timeout: int = 30) -> tuple[bool, str]:
    """Run a git command in BASE_DIR. Returns (ok, output)."""
    try:
        result = subprocess.run(
            ["git", *args],
            cwd=BASE_DIR,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        output = (result.stdout + result.stderr).strip()
        return result.returncode == 0, output
    except Exception as e:
        return False, repr(e)


def git_pull_monitors_sync() -> None:
    if not GIT_AUTO_SYNC:
        return
    for path in GIT_HARD_RESET_ON_PULL:
        ok, out = _run_git("checkout", "--", path)
        if not ok and out.strip():
            if "did not match any file" not in out and "pathspec" not in out:
                print(f"⚠️  Couldn't reset local {path} before pull: {out}")

    ok, out = _run_git("pull", "--rebase", "--autostash")
    if ok:
        print("🔄  git pull: up to date with remote before starting.")
    else:
        print(f"⚠️  git pull failed (continuing with local files): {out}")


def _git_push_monitors_sync(reason: str) -> None:
    if not GIT_AUTO_SYNC:
        return
    changed_paths = []
    for path in GIT_SYNC_PATHS:
        if not os.path.exists(os.path.join(BASE_DIR, path)):
            continue
        unchanged, _ = _run_git("diff", "--quiet", "--", path)
        status_ok, status_out = _run_git("status", "--porcelain", "--", path)
        is_untracked = status_ok and status_out.strip().startswith("??")
        if not unchanged or is_untracked:
            changed_paths.append(path)

    if not changed_paths:
        return

    _run_git("add", "--", *changed_paths)
    files_desc = ", ".join(changed_paths)
    ok, out = _run_git("commit", "-m", f"Sync {files_desc} ({reason})")
    if not ok:
        if "nothing to commit" not in out.lower():
            print(f"⚠️  git commit failed: {out}")
        return
    ok, out = _run_git("push")
    if ok:
        print(f"⬆️   Pushed {files_desc} to git ({reason}).")
    else:
        print(f"⚠️  git push failed — committed locally but NOT on GitHub yet: {out}")


async def git_push_monitors(reason: str) -> None:
    await asyncio.get_running_loop().run_in_executor(None, _git_push_monitors_sync, reason)


async def git_sync_loop():
    if not GIT_AUTO_SYNC:
        return
    while True:
        await asyncio.sleep(GIT_PUSH_INTERVAL)
        await git_push_monitors("periodic")


# ── Config persistence ────────────────────────────────────────────────────────

def load_config():
    global guild_channel_locks
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            guild_channel_locks = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        guild_channel_locks = {}


def _save_config_sync():
    try:
        _atomic_write_json(CONFIG_PATH, guild_channel_locks)
    except Exception as e:
        print(f"⚠️  Failed to save {CONFIG_PATH}: {e!r}")


async def save_config():
    await asyncio.get_running_loop().run_in_executor(None, _save_config_sync)


# ── Monitors persistence ──────────────────────────────────────────────────────

_monitors_dirty     = False
_monitors_save_lock = asyncio.Lock()

ALERT_KEYS = ("alert_r", "alert_sr", "alert_ssr", "alert_ur", "alert_lr")


def _pack_alerts(prefs: dict) -> int:
    bits = 0
    for i, key in enumerate(ALERT_KEYS):
        if prefs.get(key):
            bits |= (1 << i)
    return bits


def _unpack_alerts(bits) -> dict:
    bits = bits or 0
    return {key: bool(bits & (1 << i)) for i, key in enumerate(ALERT_KEYS)}


def _serialize_monitors() -> dict:
    cards: dict[str, dict] = {}
    users: dict[str, dict] = {}
    for card_id, mon in monitors.items():
        cards[card_id] = {
            "prev":      mon.get("prev"),
            "label":     mon.get("label"),
            "character": mon.get("character"),
            "series":    mon.get("series"),
        }
        for user_id, prefs in mon.get("users", {}).items():
            entry = {
                "label": mon.get("label"),
                "a":     _pack_alerts(prefs),
                "ch":    prefs.get("channel_id"),
            }
            note = prefs.get("note")
            if note:
                entry["n"] = note
            users.setdefault(user_id, {})[card_id] = entry
    return {"cards": cards, "users": users}


def _render_monitors_json(data: dict) -> str:
    cards = data.get("cards", {})
    users = data.get("users", {})
    lines = ["{", '  "users": {']
    user_ids = list(users.keys())
    for ui, user_id in enumerate(user_ids):
        user_comma = "," if ui < len(user_ids) - 1 else ""
        card_map = users[user_id]
        lines.append(f'    "{user_id}": {{')
        card_ids = list(card_map.keys())
        for ci, card_id in enumerate(card_ids):
            card_comma = "," if ci < len(card_ids) - 1 else ""
            entry_json = json.dumps(card_map[card_id], separators=(",", ":"), ensure_ascii=False)
            lines.append(f'      "{card_id}": {entry_json}{card_comma}')
        lines.append(f'    }}{user_comma}')
    lines.append('  },')
    lines.append('  "cards": {')
    card_ids = list(cards.keys())
    for ci, card_id in enumerate(card_ids):
        comma = "," if ci < len(card_ids) - 1 else ""
        card_json = json.dumps(cards[card_id], separators=(",", ":"), ensure_ascii=False)
        lines.append(f'    "{card_id}": {card_json}{comma}')
    lines.append('  }')
    lines.append("}")
    return "\n".join(lines)


def _save_monitors_sync():
    try:
        text = _render_monitors_json(_serialize_monitors())
        directory = os.path.dirname(os.path.abspath(MONITORS_PATH)) or "."
        fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".tmp_", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(text)
            os.replace(tmp_path, MONITORS_PATH)
        except Exception:
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            raise
    except Exception as e:
        print(f"⚠️  Failed to save {MONITORS_PATH}: {e!r}")


async def save_monitors():
    global _monitors_dirty
    async with _monitors_save_lock:
        await asyncio.get_running_loop().run_in_executor(None, _save_monitors_sync)
    _monitors_dirty = False


def mark_monitors_dirty():
    global _monitors_dirty
    _monitors_dirty = True


async def monitors_autosave_loop():
    while True:
        await asyncio.sleep(2)
        if _monitors_dirty:
            await save_monitors()


def load_monitors_raw() -> dict:
    try:
        with open(MONITORS_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def _load_cards_and_users_raw() -> tuple[dict, dict]:
    raw = load_monitors_raw()
    if "cards" in raw or "users" in raw:
        return raw.get("cards", {}), raw.get("users", {})
    cards_raw: dict[str, dict] = {}
    users_raw: dict[str, dict] = {}
    for card_id, data in raw.items():
        cards_raw[card_id] = {
            "prev":      data.get("prev"),
            "label":     data.get("label"),
            "character": data.get("character"),
            "series":    data.get("series"),
        }
        for user_id, prefs in data.get("users", {}).items():
            entry = {"a": _pack_alerts(prefs), "ch": prefs.get("channel_id")}
            note = prefs.get("note")
            if note:
                entry["n"] = note
            users_raw.setdefault(user_id, {})[card_id] = entry
    return cards_raw, users_raw


# ── Shared HTTP session & two-lane priority rate gate ─────────────────────────

_http_session: aiohttp.ClientSession | None = None
host_gate = PriorityRateGate(SHARED_HOST_MAX_RPS)


async def get_http_session() -> aiohttp.ClientSession:
    global _http_session
    if _http_session is None or _http_session.closed:
        _http_session = aiohttp.ClientSession(headers=HEADERS)
    return _http_session


collection_finder = OwnerFinder(get_http_session, rate_gate=host_gate)
hoard_scanner     = HoardScanner(collection_finder)
frame_scanner     = FrameScanner(collection_finder)
_bg_tasks: set[asyncio.Task] = set()


async def fetch_pool(card_id: str, retries: int = 2, retry_delay: float = 0.75,
                     priority: int = 0) -> dict | None:
    """Fetch pool counts for one card via the shared priority rate gate.
    Reads both HTTP Retry-After and JSON retryAfter on 429s."""
    session = await get_http_session()
    url = POOL_URL.format(card_id=card_id)

    for attempt in range(retries + 1):
        await host_gate.wait(priority=priority)
        retry_after = None
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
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
                    data = None
        except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, ValueError) as e:
            print(f"⚠️  fetch_pool error for card #{card_id} (attempt {attempt + 1}/{retries + 1}): {e!r}")
            if attempt < retries:
                await asyncio.sleep(retry_delay)
            continue

        if status == 200:
            host_gate.success()
            if isinstance(data, dict) and data.get("ok"):
                return data.get("counts", {})
            reason = data.get("message") or data.get("error") or data if isinstance(data, dict) else data
            print(f"⚠️  Pool API returned ok=false for card #{card_id}: {reason}")
            return None

        if status == 429:
            host_gate.penalize(retry_after or 2.0)
            continue

        print(f"⚠️  fetch_pool HTTP {status} for card #{card_id} (attempt {attempt + 1}/{retries + 1})")
        if status in (403, 404):
            return None
        if attempt < retries:
            await asyncio.sleep(retry_delay)

    return None


# ── Card catalog (lumina_cards.csv + fast autocomplete indexes) ───────────────

card_catalog: dict[str, dict] = {}
_character_index: dict[str, list[str]] = {}
_unique_characters: list[tuple[str, str]] = []
_unique_series: list[tuple[str, str]] = []
_catalog_max_id: int = 0
_catalog_sync_lock = asyncio.Lock()


def _rebuild_autocomplete_indexes() -> None:
    global _unique_characters, _unique_series, _catalog_max_id
    chars = sorted({rec["character"] for rec in card_catalog.values() if rec.get("character")}, key=str.lower)
    sers  = sorted({rec["series"] for rec in card_catalog.values() if rec.get("series")}, key=str.lower)
    _unique_characters = [(c.lower(), c) for c in chars]
    _unique_series     = [(s.lower(), s) for s in sers]
    _catalog_max_id    = max((int(cid) for cid in card_catalog if cid.isdigit()), default=0)


def _split_name(name: str) -> tuple[str, int | None]:
    name = (name or "").strip()
    if "#" in name:
        base, _, num = name.rpartition("#")
        base = base.strip()
        num  = num.strip()
        if base and num.isdigit():
            return base, int(num)
    return name, None


_ID_PREFIX_RE = re.compile(r"^(\d+)")


def _confirmed_id_from_segment(segment: str) -> str | None:
    segment = segment.strip()
    m = _ID_PREFIX_RE.match(segment)
    if m and m.group(1) in card_catalog:
        return m.group(1)
    return None


def load_card_catalog():
    global card_catalog, _character_index
    catalog: dict[str, dict] = {}
    index: dict[str, list[str]] = {}
    try:
        with open(CARDS_CSV_PATH, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                cid = str(row.get("id", "")).strip()
                if not cid:
                    continue
                character, image = _split_name(row.get("name", ""))
                series = (row.get("series") or "").strip()
                rec = {
                    "id": cid, "character": character, "character_lower": character.lower(),
                    "image": image, "series": series,
                }
                catalog[cid] = rec
                index.setdefault(character.lower(), []).append(cid)
        print(f"📚  Loaded {len(catalog)} card(s) from {CARDS_CSV_PATH}")
    except (FileNotFoundError, OSError, csv.Error) as e:
        print(f"⚠️  Couldn't load {CARDS_CSV_PATH}: {e!r}")
    card_catalog, _character_index = catalog, index
    _rebuild_autocomplete_indexes()


def lookup_card_by_id(card_id: str) -> dict | None:
    return card_catalog.get(str(card_id))


def lookup_exact_card_id(character: str, series: str, image_number: str) -> str:
    """Resolve (character, series, image_number) to a single cardCatalogId if unique."""
    if not image_number or not image_number.isdigit():
        return ""
    img_int = int(image_number)
    s_cf = series.strip().casefold()
    matches = [
        cid for cid in _character_index.get(character.strip().lower(), [])
        if card_catalog[cid]["image"] == img_int and card_catalog[cid]["series"].casefold() == s_cf
    ]
    return matches[0] if len(matches) == 1 else ""


def search_cards(character: str = "", character_exact: bool = False,
                 image: int | None = None) -> list[dict]:
    character = (character or "").strip()
    if not character:
        return []
    needle = character.lower()
    if character_exact:
        results = [card_catalog[cid] for cid in _character_index.get(needle, [])]
    else:
        results = [
            rec for rec in card_catalog.values()
            if needle in (rec.get("character_lower") or rec["character"].lower())
        ]
    if image is not None:
        results = [rec for rec in results if rec["image"] == image]
    results.sort(key=lambda rec: (rec["character"].lower(), rec["image"] or 0))
    return results


def card_label(card: dict | None, fallback_id: str = "") -> str:
    if card is None:
        return f"Card #{fallback_id}"
    name   = card.get("character", "?")
    img    = card.get("image")
    series = card.get("series", "?")
    name_part = f"{name} #{img}" if img is not None else name
    return f"{name_part} — {series}"


card_display = card_label


def short_card_label(card: dict | None, fallback_id: str = "") -> str:
    if card is None:
        return f"Card #{fallback_id}" if fallback_id else "?"
    name = card.get("character", "?")
    img  = card.get("image")
    return f"{name} #{img}" if img is not None else name


# ── Catalog + Banner Sync ─────────────────────────────────────────────────────

def _unwrap_card_list(data) -> list:
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in ("cards", "data", "items", "results"):
            if isinstance(data.get(key), list):
                return data[key]
    return []


def _parse_card_item(item: dict) -> dict | None:
    cid = item.get("cardCatalogId", item.get("id"))
    if cid is None:
        return None
    cid = str(cid).strip()
    if not cid.isdigit():
        return None

    if item.get("name"):
        character, image = _split_name(str(item["name"]))
    else:
        character = str(item.get("character", "")).strip()
        image     = item.get("imageNumber", item.get("image"))
        try:
            image = int(image) if image is not None else None
        except (TypeError, ValueError):
            image = None

    series = str(item.get("series", "")).strip()
    if not character:
        return None
    rec = {"id": cid, "character": character, "image": image, "series": series}
    if item.get("banner"):
        rec["banner"] = str(item["banner"]).strip()
    if item.get("rarity"):
        rec["rarity"] = str(item["rarity"]).strip().upper()
    return rec


async def fetch_card_list_page(page: int, page_size: int = 100) -> list[dict] | None:
    url = f"{CARDS_LIST_URL}?page={page}&pageSize={page_size}&sort=newest"
    session = await get_http_session()
    await host_gate.wait(priority=1)
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status == 429:
                try:
                    err_body = await resp.json(content_type=None)
                except Exception:
                    err_body = None
                host_gate.penalize(extract_retry_after(resp.headers, err_body))
                return None
            if resp.status != 200:
                print(f"⚠️  fetch_card_list_page HTTP {resp.status} on page {page}")
                return None
            data = await resp.json(content_type=None)
            host_gate.success()
            return _unwrap_card_list(data)
    except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, ValueError) as e:
        print(f"⚠️  fetch_card_list_page failed on page {page}: {e!r}")
        return None


def _append_cards_to_csv(new_cards: list[dict]):
    if not new_cards:
        return
    file_exists = os.path.exists(CARDS_CSV_PATH)
    if file_exists:
        with open(CARDS_CSV_PATH, "rb") as f:
            f.seek(0, os.SEEK_END)
            if f.tell() > 0:
                f.seek(-1, os.SEEK_END)
                needs_newline = f.read(1) not in (b"\n", b"\r")
            else:
                needs_newline = False
        if needs_newline:
            with open(CARDS_CSV_PATH, "a", encoding="utf-8") as f:
                f.write("\n")

    with open(CARDS_CSV_PATH, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, quoting=csv.QUOTE_ALL)
        if not file_exists:
            writer.writerow(["id", "name", "series"])
        for rec in new_cards:
            name = f"{rec['character']} #{rec['image']}" if rec["image"] is not None else rec["character"]
            writer.writerow([rec["id"], name, rec["series"]])


async def sync_new_cards(max_pages: int = 50, page_size: int = 100) -> tuple[int, str]:
    async with _catalog_sync_lock:
        local_max_id = max((int(cid) for cid in card_catalog if cid.isdigit()), default=0)
        new_cards: list[dict] = []
        seen_ids: set[str] = set()
        caught_up = False

        for page in range(1, max_pages + 1):
            items = await fetch_card_list_page(page, page_size=page_size)
            if items is None:
                return len(new_cards), f"⚠️ Network/parse error fetching page {page} — stopped early."
            if not items:
                break

            for raw in items:
                rec = _parse_card_item(raw)
                if rec is None:
                    continue
                rec["character_lower"] = rec["character"].lower()
                cid = int(rec["id"])
                if cid <= local_max_id:
                    caught_up = True
                    continue
                if rec["id"] not in card_catalog and rec["id"] not in seen_ids:
                    seen_ids.add(rec["id"])
                    new_cards.append(rec)

            if caught_up:
                break

        if new_cards:
            await asyncio.to_thread(_append_cards_to_csv, new_cards)
            for rec in new_cards:
                card_catalog[rec["id"]] = rec
                _character_index.setdefault(rec["character"].lower(), []).append(rec["id"])
            _rebuild_autocomplete_indexes()

        return len(new_cards), (
            f"✅ Added {len(new_cards)} new card(s)." if new_cards
            else "ℹ️ No new cards found (already up to date)."
        )


async def metadata_sync_loop():
    """Sync /api/banners shortly after startup, then refresh banners + new cards hourly."""
    await asyncio.sleep(5)
    try:
        added_b = await collection_finder.sync_banners(priority=1)
        if added_b:
            print(f"🎪  Synced {added_b} new banner(s) from /api/banners ({len(BANNERS)} total)")
    except Exception as e:
        print(f"⚠️  Initial banner sync error: {e!r}")

    while True:
        await asyncio.sleep(SYNC_INTERVAL)
        try:
            added_b = await collection_finder.sync_banners(priority=1)
            if added_b:
                print(f"🎪  Banner sync: +{added_b} banner(s)")
            count, msg = await sync_new_cards()
            if count:
                print(f"📚  Catalog sync: {msg}")
        except Exception as e:
            print(f"⚠️  metadata_sync_loop error: {e!r}")


async def auction_discovery_loop():
    """Periodically sample 1 page of live auctions (60 items, 1 request) when
    LUMINA_COOKIE is configured. Skips silently when unauthenticated."""
    await asyncio.sleep(30)
    while True:
        if os.environ.get("LUMINA_COOKIE", "").strip():
            try:
                items = await collection_finder.fetch_live_auctions(page=0, page_size=60, priority=1)
                if items:
                    pairs: list[tuple[str, str]] = []
                    for it in items:
                        if not isinstance(it, dict):
                            continue
                        seller = it.get("seller")
                        if isinstance(seller, dict) and seller.get("id"):
                            pairs.append((seller.get("name") or "unknown", str(seller["id"])))
                        if it.get("topId"):
                            pairs.append((it.get("topName") or "unknown", str(it["topId"])))
                    if pairs:
                        added = await asyncio.to_thread(collection_finder.register_active_players, pairs)
                        if added:
                            print(f"👥  Auction discovery: +{added} new player(s) added to user_id.csv")
            except Exception as e:
                print(f"⚠️  auction_discovery_loop error: {e!r}")
        await asyncio.sleep(AUCTION_DISCOVERY_SECONDS)


# ── Announcing a pool increase ────────────────────────────────────────────────

def _alert_map(prefs: dict) -> dict:
    return {
        "3": prefs.get("alert_r",   False),
        "4": prefs.get("alert_sr",  False),
        "5": prefs.get("alert_ssr", False),
        "7": prefs.get("alert_ur",  False),
        "6": prefs.get("alert_lr",  False),
    }


def _format_ping(card_disp: str, emoji: str, label: str, old: int, new: int) -> str:
    return f"⭐ **{card_disp}** - {emoji} **{label}** (`{old}` → `{new}`)"


def _build_message(prefs: dict, user_id: str, card_disp: str, increased: dict) -> str | None:
    alerts = _alert_map(prefs)
    pings = [
        _format_ping(card_disp, emoji, label, old, new)
        for key, (old, new, label, emoji) in increased.items()
        if alerts.get(key)
    ]
    if not pings:
        return None
    note   = prefs.get("note", "")
    header = f"**[{note}]** " if note else ""
    return f"<@{user_id}> {header} " + " ".join(pings)


async def announce_increase(card_id: str, increased: dict, client: discord.Client):
    mon = monitors.get(card_id)
    if mon is None:
        return
    card_disp   = mon.get("label") or f"Card #{card_id}"
    subscribers = list(mon["users"].items())

    async def send_one(user_id: str, prefs: dict):
        text = _build_message(prefs, user_id, card_disp, increased)
        if text is None:
            return
        try:
            channel_id = prefs.get("channel_id")
            channel = client.get_channel(channel_id)
            if channel is None:
                channel = await client.fetch_channel(channel_id)
            await channel.send(text)
        except Exception as e:
            print(f"⚠️  Couldn't notify {user_id} about card #{card_id}: {e!r}")

    await asyncio.gather(*(send_one(u, p) for u, p in subscribers))


# ── Central Hot/Cold Monitor Scheduler ────────────────────────────────────────

def classify_monitor_tier(card_id: str, now: float | None = None) -> tuple[str, float]:
    """Return ('hot', HOT_INTERVAL) or ('cold', COLD_INTERVAL) for a tracked card."""
    now = now if now is not None else time.time()
    mon = monitors.get(card_id)
    if mon is None:
        return "cold", COLD_INTERVAL

    # 1) Recent pool movement (any rarity) keeps card Hot for HOT_WINDOW_SECONDS
    if now - float(mon.get("last_change_ts", 0.0)) < HOT_WINDOW_SECONDS:
        return "hot", HOT_INTERVAL

    # 2) UR/LR cards (limited drops) stay Hot
    prev_rar = (mon.get("prev") or {}).get("byRarity") or {}
    if int(prev_rar.get("6", 0) or 0) > 0 or int(prev_rar.get("7", 0) or 0) > 0:
        return "hot", HOT_INTERVAL

    # 3) Recently released catalog IDs or cards with live UR/LR/limited metadata
    cat = card_catalog.get(card_id)
    if cat:
        if cat.get("rarity") in ("UR", "LR"):
            return "hot", HOT_INTERVAL
        banner = (cat.get("banner") or "").strip()
        if banner and banner.casefold() != "permanent":
            return "hot", HOT_INTERVAL

    if card_id.isdigit() and _catalog_max_id > 0 and int(card_id) >= _catalog_max_id - HOT_NEW_ID_OFFSET:
        return "hot", HOT_INTERVAL

    return "cold", COLD_INTERVAL


class MonitorScheduler:
    """Single paced scheduler replacing N independent drifting poll tasks.
    Automatically scales intervals if monitored card volume exceeds MONITOR_TARGET_MAX_RPS."""

    def __init__(self, concurrency: int = POOL_FETCH_CONCURRENCY):
        self.concurrency = concurrency
        self._due: dict[str, float] = {}
        self._in_flight: set[str] = set()
        self._wakeup = asyncio.Event()
        self._work_queue: asyncio.Queue[str] = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []
        self._running = False
        self.polls_completed = 0

    def _scale_factor(self) -> float:
        if not monitors:
            return 1.0
        now = time.time()
        raw_rps = 0.0
        for cid in list(monitors):
            _, base = classify_monitor_tier(cid, now)
            raw_rps += 1.0 / base
        if raw_rps <= MONITOR_TARGET_MAX_RPS:
            return 1.0
        return raw_rps / MONITOR_TARGET_MAX_RPS

    def effective_interval(self, card_id: str) -> tuple[str, float]:
        tier, base = classify_monitor_tier(card_id)
        return tier, base * self._scale_factor()

    def stats(self) -> dict:
        now = time.time()
        hot = 0
        cold = 0
        raw_rps = 0.0
        for cid in list(monitors):
            tier, base = classify_monitor_tier(cid, now)
            if tier == "hot":
                hot += 1
            else:
                cold += 1
            raw_rps += 1.0 / base
        scale = 1.0 if raw_rps <= MONITOR_TARGET_MAX_RPS else raw_rps / MONITOR_TARGET_MAX_RPS
        return {
            "total": hot + cold,
            "hot": hot,
            "cold": cold,
            "hot_interval": HOT_INTERVAL * scale,
            "cold_interval": COLD_INTERVAL * scale,
            "est_rps": min(raw_rps, MONITOR_TARGET_MAX_RPS),
            "polls": self.polls_completed,
        }

    def schedule_all(self) -> None:
        """Spread initial due times evenly across each tier window to avoid startup bursts."""
        self._due.clear()
        self._in_flight.clear()
        now_m = time.monotonic()
        hot_ids, cold_ids = [], []
        for cid in list(monitors):
            tier, _ = classify_monitor_tier(cid)
            (hot_ids if tier == "hot" else cold_ids).append(cid)
        scale = self._scale_factor()
        for idx, cid in enumerate(hot_ids):
            self._due[cid] = now_m + ((idx + 1) / max(1, len(hot_ids))) * (HOT_INTERVAL * scale)
        for idx, cid in enumerate(cold_ids):
            self._due[cid] = now_m + ((idx + 1) / max(1, len(cold_ids))) * (COLD_INTERVAL * scale)
        self._wakeup.set()

    def add(self, card_id: str) -> None:
        _, interval = self.effective_interval(card_id)
        self._due[card_id] = time.monotonic() + interval
        self._wakeup.set()

    def remove(self, card_id: str) -> None:
        self._due.pop(card_id, None)
        self._wakeup.set()

    def start(self, loop: asyncio.AbstractEventLoop, bot_client: discord.Client) -> None:
        if self._running:
            return
        self._running = True
        self.schedule_all()
        self._tasks = [
            loop.create_task(self._dispatcher()),
            *(loop.create_task(self._worker(bot_client)) for _ in range(self.concurrency)),
        ]

    def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        self._tasks.clear()

    async def _dispatcher(self) -> None:
        while self._running:
            self._wakeup.clear()
            now_m = time.monotonic()
            ready: list[str] = []
            next_due: float | None = None

            for cid in list(self._due):
                if cid not in monitors:
                    self._due.pop(cid, None)
                    continue
                if cid in self._in_flight:
                    continue
                due = self._due[cid]
                if due <= now_m:
                    ready.append(cid)
                elif next_due is None or due < next_due:
                    next_due = due

            for cid in ready:
                self._in_flight.add(cid)
                await self._work_queue.put(cid)

            if not ready:
                wait_s = max(0.05, (next_due - time.monotonic())) if next_due is not None else 2.0
                try:
                    await asyncio.wait_for(self._wakeup.wait(), timeout=min(wait_s, 5.0))
                except asyncio.TimeoutError:
                    pass
            else:
                await asyncio.sleep(0.02)

    async def _worker(self, bot_client: discord.Client) -> None:
        while self._running:
            cid = await self._work_queue.get()
            try:
                if cid not in monitors:
                    continue
                counts = await fetch_pool(cid, priority=0)
                self.polls_completed += 1
                if counts is not None and cid in monitors:
                    mon      = monitors[cid]
                    prev     = mon.get("prev") or {}
                    prev_rar = prev.get("byRarity", {})
                    by_rar   = counts.get("byRarity", {})

                    increased = {}
                    for key, (label, emoji) in RARITIES.items():
                        old = prev_rar.get(key, 0)
                        new = by_rar.get(key, 0)
                        if new > old:
                            increased[key] = (old, new, label, emoji)

                    prev_total = prev.get("total", 0) or 0
                    new_total  = counts.get("total", 0) or 0
                    if increased or new_total > prev_total:
                        mon["last_change_ts"] = time.time()

                    if increased:
                        task = asyncio.ensure_future(announce_increase(cid, dict(increased), bot_client))
                        _bg_tasks.add(task)
                        task.add_done_callback(_bg_tasks.discard)

                    mon["prev"] = counts
                    if increased:
                        mark_monitors_dirty()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"⚠️  monitor worker error for card #{cid}: {e!r}")
            finally:
                self._in_flight.discard(cid)
                if cid in monitors:
                    _, interval = self.effective_interval(cid)
                    self._due[cid] = time.monotonic() + interval
                else:
                    self._due.pop(cid, None)
                self._work_queue.task_done()
                self._wakeup.set()


monitor_scheduler = MonitorScheduler(concurrency=POOL_FETCH_CONCURRENCY)


def restore_monitors() -> None:
    """Rebuild monitors dict from monitors.json (scheduler starts once in setup_hook)."""
    monitors.clear()
    cards_raw, users_raw = _load_cards_and_users_raw()

    card_users: dict[str, dict] = {}
    for user_id, card_map in users_raw.items():
        for card_id, entry in card_map.items():
            prefs = _unpack_alerts(entry.get("a"))
            prefs["note"]       = entry.get("n", "")
            prefs["channel_id"] = entry.get("ch")
            card_users.setdefault(card_id, {})[user_id] = prefs

    for card_id, data in cards_raw.items():
        card = lookup_card_by_id(card_id)
        monitors[card_id] = {
            "prev":           data.get("prev"),
            "users":          card_users.get(card_id, {}),
            "label":          card_display(card, fallback_id=card_id) if card else data.get("label"),
            "character":      card.get("character") if card else data.get("character"),
            "series":         card.get("series")    if card else data.get("series"),
            "last_change_ts": 0.0,
        }
    if cards_raw:
        st = monitor_scheduler.stats()
        print(f"🔁  Restored {len(cards_raw)} monitored card(s) from {MONITORS_PATH} "
              f"(🔥 {st['hot']} hot @ {st['hot_interval']:.1f}s, ❄️ {st['cold']} cold @ {st['cold_interval']:.1f}s, "
              f"~{st['est_rps']:.1f} req/s)")


# ── Discord bot ───────────────────────────────────────────────────────────────

class TrackBotClient(discord.Client):
    def __init__(self, *, intents: discord.Intents):
        super().__init__(intents=intents)
        self._daemon_tasks: list[asyncio.Task] = []

    async def setup_hook(self) -> None:
        load_config()
        load_card_catalog()
        collection_finder.load_users()
        await get_http_session()
        restore_monitors()
        monitor_scheduler.start(self.loop, self)
        petit_manager.start(self.loop)
        novel_manager.start(self.loop)
        await tree.sync()
        self._daemon_tasks = [
            self.loop.create_task(metadata_sync_loop()),
            self.loop.create_task(monitors_autosave_loop()),
            self.loop.create_task(git_sync_loop()),
            self.loop.create_task(auction_discovery_loop()),
        ]
        st = monitor_scheduler.stats()
        print(f"⚡  Shared host gate: {SHARED_HOST_MAX_RPS:.1f} req/s max | "
              f"Monitor: {st['hot']} hot ({st['hot_interval']:.1f}s) + {st['cold']} cold ({st['cold_interval']:.1f}s) "
              f"(~{st['est_rps']:.1f} req/s)")

    async def close(self) -> None:
        global _http_session
        monitor_scheduler.stop()
        await petit_manager.stop()
        await novel_manager.stop()
        for t in self._daemon_tasks:
            t.cancel()
        if _monitors_dirty:
            await save_monitors()
        if _http_session is not None and not _http_session.closed:
            await _http_session.close()
        await super().close()


intents = discord.Intents.default()
intents.message_content = True
client  = TrackBotClient(intents=intents)
tree    = app_commands.CommandTree(client)


# ── Auto-responses + passive pull-ID discovery ────────────────────────────────

AUTO_RESPONSES: dict[str, str] = {
    "<@&1524388897973473450>": "https://tenor.com/l1hv4rqfPJP.gif",
}
_AUTO_RESPONSES_NORM: dict[str, str] = {k.strip().casefold(): v for k, v in AUTO_RESPONSES.items()}


@client.event
async def on_message(message: discord.Message):
    if message.author.bot:
        # Passive zero-HTTP player activity discovery from Luminabot pull logs
        if message.author.id == (client.user.id if client.user else 0):
            return
        texts = [message.content or ""]
        for emb in message.embeds:
            if emb.description:
                texts.append(emb.description)
            for field in emb.fields:
                if field.value:
                    texts.append(field.value)
        pairs: list[tuple[str, str]] = []
        for txt in texts:
            if "(" in txt:
                pairs.extend(_PULL_USER_RE.findall(txt))
        if pairs:
            task = asyncio.ensure_future(asyncio.to_thread(collection_finder.register_active_players, pairs))
            _bg_tasks.add(task)
            task.add_done_callback(_bg_tasks.discard)
        return

    if not _AUTO_RESPONSES_NORM:
        return
    reply = _AUTO_RESPONSES_NORM.get(message.content.strip().casefold())
    if reply is not None and is_allowed_channel_for_message(message):
        try:
            await message.channel.send(reply)
        except discord.HTTPException:
            pass


@client.event
async def on_ready():
    print(f"✅  Bot ready: {client.user} (track6.py)")


@tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    original = getattr(error, "original", error)
    if isinstance(original, discord.NotFound) and getattr(original, "code", None) == 10062:
        print(f"⚠️  Interaction expired before response (command: {interaction.command and interaction.command.name}).")
        return
    print(f"⚠️  Unhandled app command error in '{interaction.command and interaction.command.name}': {original!r}")
    try:
        if interaction.response.is_done():
            await interaction.followup.send("❌ Something went wrong running that command.", ephemeral=True)
        else:
            await interaction.response.send_message("❌ Something went wrong running that command.", ephemeral=True)
    except discord.HTTPException:
        pass


# ── Channel lock & permissions ────────────────────────────────────────────────

def is_allowed_channel(interaction: discord.Interaction) -> bool:
    if interaction.guild is None:
        return True
    locked_channel_id = guild_channel_locks.get(str(interaction.guild_id))
    return locked_channel_id is None or interaction.channel_id == locked_channel_id


def is_allowed_channel_for_message(message: discord.Message) -> bool:
    if message.guild is None:
        return True
    locked_channel_id = guild_channel_locks.get(str(message.guild.id))
    return locked_channel_id is None or message.channel.id == locked_channel_id


async def enforce_channel_lock(interaction: discord.Interaction) -> bool:
    if is_allowed_channel(interaction):
        return True
    locked_channel_id = guild_channel_locks.get(str(interaction.guild_id))
    await interaction.response.send_message(
        f"🚫 This bot can only be used in <#{locked_channel_id}>.",
        ephemeral=True,
    )
    return False


def is_admin(interaction: discord.Interaction) -> bool:
    return (
        interaction.guild is not None
        and isinstance(interaction.user, discord.Member)
        and interaction.user.guild_permissions.administrator
    )


_cached_owner_ids: set[int] | None = None


async def is_bot_owner(user: discord.abc.User) -> bool:
    global _cached_owner_ids
    if _cached_owner_ids is None:
        try:
            info = await client.application_info()
        except Exception as e:
            print(f"⚠️  Couldn't fetch application info for owner check: {e!r}")
            return False
        if info.team is not None:
            _cached_owner_ids = {member.id for member in info.team.members}
        else:
            _cached_owner_ids = {info.owner.id}
    return user.id in _cached_owner_ids


# Wire submodules (autoreact chains onto on_message defined above)
setup_voice_commands(tree, is_admin, enforce_channel_lock)
setup_say_commands(tree, is_admin)
setup_autoreact_commands(tree, is_admin, client)
petit_manager = setup_petit_commands(tree, client, enforce_channel_lock, is_admin)
novel_manager = setup_novel_commands(tree, client, enforce_channel_lock, is_admin)


# ── Admin & Telemetry Commands ────────────────────────────────────────────────

@tree.command(name="setchannel", description="(Admin) Lock the bot to this channel only")
async def cmd_setchannel(interaction: discord.Interaction):
    if interaction.guild is None:
        await interaction.response.send_message("This command can only be used in a server.", ephemeral=True)
        return
    if not is_admin(interaction):
        await interaction.response.send_message("🚫 Only server administrators can use this command.", ephemeral=True)
        return
    guild_channel_locks[str(interaction.guild_id)] = interaction.channel_id
    await save_config()
    await interaction.response.send_message(
        f"🔒 Bot commands are now restricted to {interaction.channel.mention} in this server.",
        ephemeral=True,
    )


@tree.command(name="unlock", description="(Admin) Remove the channel restriction for this server")
async def cmd_unlock(interaction: discord.Interaction):
    if interaction.guild is None:
        await interaction.response.send_message("This command can only be used in a server.", ephemeral=True)
        return
    if not is_admin(interaction):
        await interaction.response.send_message("🚫 Only server administrators can use this command.", ephemeral=True)
        return
    guild_id = str(interaction.guild_id)
    if guild_id in guild_channel_locks:
        del guild_channel_locks[guild_id]
        await save_config()
        await interaction.response.send_message(
            "🔓 Channel restriction removed. The bot can now be used in any channel.",
            ephemeral=True,
        )
    else:
        await interaction.response.send_message("ℹ️ This server doesn't have a channel restriction set.", ephemeral=True)


@tree.command(name="upload", description="(Bot owner only) Save and push monitors.json / lumina_cards.csv to git now")
async def cmd_upload(interaction: discord.Interaction):
    if not await is_bot_owner(interaction.user):
        await interaction.response.send_message("🚫 Only the bot's owner can use this command.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    await save_monitors()
    ok, out = await asyncio.get_running_loop().run_in_executor(
        None, _run_git, "status", "--porcelain", *GIT_SYNC_PATHS
    )
    something_changed = ok and out.strip() != ""
    await git_push_monitors("remote /upload command")
    print(f"⬆️   /upload invoked by {interaction.user} ({interaction.user.id}).")
    if something_changed:
        await interaction.followup.send("✅ Pushed the latest files to GitHub.", ephemeral=True)
    else:
        await interaction.followup.send("ℹ️ Nothing had changed — GitHub already has the latest version.", ephemeral=True)


@tree.command(name="synccards", description="(Admin) Re-scrape luminabot.net for newly added cards & banners right now")
async def cmd_synccards(interaction: discord.Interaction):
    if not is_admin(interaction) and not await is_bot_owner(interaction.user):
        await interaction.response.send_message(
            "🚫 Only server administrators or the bot owner can use this command.", ephemeral=True
        )
        return
    await interaction.response.defer(ephemeral=True)
    before = len(card_catalog)
    added_b = await collection_finder.sync_banners(priority=1)
    count, msg = await sync_new_cards()
    await interaction.followup.send(
        f"{msg}\n"
        f"📚 Catalog now has **{len(card_catalog):,}** card(s) (was {before:,}).\n"
        f"🎪 Banners known: **{len(BANNERS)}** (+{added_b} new).",
        ephemeral=True,
    )


@tree.command(name="syncframes", description="(Admin) Fetch all official frame names from /api/frames for autocomplete")
async def cmd_syncframes(interaction: discord.Interaction):
    if not is_admin(interaction) and not await is_bot_owner(interaction.user):
        await interaction.response.send_message(
            "🚫 Only server administrators or the bot owner can use this command.", ephemeral=True
        )
        return
    await interaction.response.defer(ephemeral=True)
    added, total = await collection_finder.sync_official_frames(priority=1)
    await interaction.followup.send(
        f"🖼️ Synced official frame catalog: **+{added}** new frame(s), **{total:,}** total saved to `known_frames.json`.",
        ephemeral=True,
    )


@tree.command(name="botstats", description="Show live monitor scheduler, shared rate gate, and directory telemetry")
async def cmd_botstats(interaction: discord.Interaction):
    if not await enforce_channel_lock(interaction):
        return
    st = monitor_scheduler.stats()
    collection_finder.load_users()
    total_players   = len(collection_finder._names)
    private_players = len(collection_finder._private)
    active_players  = len(collection_finder.active_player_ids())
    embed = discord.Embed(
        title="📊 TrackBot v6 Telemetry",
        colour=discord.Colour.teal(),
        timestamp=datetime.now(tz=timezone.utc),
    )
    embed.add_field(
        name="⏱️ Monitor Scheduler",
        value=(
            f"Tracked cards: **{st['total']}** (🔥 `{st['hot']}` hot @ `{st['hot_interval']:.1f}s` · "
            f"❄️ `{st['cold']}` cold @ `{st['cold_interval']:.1f}s`)\n"
            f"Est. monitor load: **`{st['est_rps']:.1f} req/s`** | Polls done: `{st['polls']:,}`"
        ),
        inline=False,
    )
    embed.add_field(
        name="🚦 Shared Priority Rate Gate",
        value=(
            f"Current speed: **`{host_gate.rps:.1f} / {host_gate.max_rps:.1f} req/s`**\n"
            f"Served: High `{host_gate.high_served:,}` · Background `{host_gate.bg_served:,}` · 429 pauses: `{host_gate.penalties}`"
        ),
        inline=False,
    )
    embed.add_field(
        name="📚 Catalog & Directory",
        value=(
            f"Cards: `{len(card_catalog):,}` | Banners: `{len(BANNERS)}` | Known frames: `{len(KNOWN_FRAMES):,}`\n"
            f"Players: `{total_players:,}` (`{private_players:,}` private · `{active_players:,}` recently active)"
        ),
        inline=False,
    )
    await interaction.response.send_message(embed=embed, ephemeral=True)


# ── Shared helpers used by /monitor and /find ─────────────────────────────────

async def _character_autocomplete_choices(interaction: discord.Interaction, current: str) -> list[app_commands.Choice]:
    parts = current.split(",")
    tail  = parts[-1].strip()
    if len(tail) < 2:
        return []
    prefix_segments = [(_confirmed_id_from_segment(p) or p.strip()) for p in parts[:-1] if p.strip()]
    prefix_str = (", ".join(prefix_segments) + ", ") if prefix_segments else ""
    if len(prefix_str) > 80:
        return []
    prefix_ids = {s for s in prefix_segments if s.isdigit()}
    ns = interaction.namespace
    results = search_cards(
        character=tail,
        character_exact=bool(getattr(ns, "character_exact", False)),
        image=getattr(ns, "image", None),
    )
    choices = []
    for c in results:
        if c["id"] in prefix_ids:
            continue
        display = f"{c['id']} · {short_card_label(c)}"
        choices.append(app_commands.Choice(
            name=(prefix_str + display)[:100],
            value=(prefix_str + c["id"])[:100],
        ))
        if len(choices) >= 25:
            break
    return choices


def _register_monitor(card_id: str, card: dict | None, user_id: str, note: str,
                      alert_r: bool, alert_sr: bool, alert_ssr: bool,
                      alert_ur: bool, alert_lr: bool, channel_id: int,
                      counts: dict) -> str:
    label     = card_display(card, fallback_id=card_id)
    character = card.get("character") if card else None
    series    = card.get("series") if card else None
    is_new    = card_id not in monitors

    if is_new:
        monitors[card_id] = {
            "prev":           counts,
            "users":          {},
            "label":          label,
            "character":      character,
            "series":         series,
            "last_change_ts": time.time(),  # freshly added cards start Hot for 30 min
        }
    else:
        monitors[card_id]["label"]     = label
        monitors[card_id]["character"] = character
        monitors[card_id]["series"]    = series

    monitors[card_id]["users"][user_id] = {
        "note":       note,
        "alert_r":    alert_r,
        "alert_sr":   alert_sr,
        "alert_ssr":  alert_ssr,
        "alert_ur":   alert_ur,
        "alert_lr":   alert_lr,
        "channel_id": channel_id,
    }
    if is_new:
        monitor_scheduler.add(card_id)
    return label


def _resolve_character_names(
    character: str, character_exact: bool, image: int | None
) -> tuple[list[tuple[str, dict]], list[str]]:
    names    = [x.strip() for x in character.split(",") if x.strip()]
    targets: list[tuple[str, dict]] = []
    issues:  list[str] = []
    seen_ids: set[str] = set()

    for raw_name in names[:25]:
        confirmed_id = _confirmed_id_from_segment(raw_name)
        if confirmed_id:
            if confirmed_id not in seen_ids:
                seen_ids.add(confirmed_id)
                targets.append((confirmed_id, lookup_card_by_id(confirmed_id)))
            continue

        name, inline_image = _split_name(raw_name)
        this_image = inline_image if inline_image is not None else image
        results = search_cards(character=name, character_exact=character_exact, image=this_image)

        if not results:
            issues.append(f"❌ No cards found matching **{raw_name}**.")
        elif len(results) > 1:
            preview = "\n".join(f"  • {card_label(c)}  `#{c['id']}`" for c in results[:5])
            more = f"\n  …and {len(results) - 5} more." if len(results) > 5 else ""
            issues.append(
                f"🔎 **{name}** matched {len(results)} cards — narrow it down "
                f"(add `image`/`character_exact`), or pick one from autocomplete:\n{preview}{more}"
            )
        elif results[0]["id"] not in seen_ids:
            seen_ids.add(results[0]["id"])
            targets.append((results[0]["id"], results[0]))

    return targets, issues


# ── /monitor ──────────────────────────────────────────────────────────────────

@tree.command(name="monitor", description="Track one or more Lumina card pools and get pinged on changes")
@app_commands.describe(
    card_ids        = "One or more exact card catalog IDs, comma-separated",
    character       = "Character name(s) — comma-separated for multiple, or pick suggestions as you type",
    image           = "Specific image/artwork number (optional, narrows the search)",
    character_exact = "Match the character name exactly, not partially (optional)",
    note            = "Label to identify these cards in pings",
    alert_r         = "Ping when R increases",
    alert_sr        = "Ping when SR increases",
    alert_ssr       = "Ping when SSR increases",
    alert_ur        = "Ping when UR increases",
    alert_lr        = "Ping when LR increases",
)
async def cmd_monitor(
    interaction:     discord.Interaction,
    card_ids:        str  = "",
    character:       str  = "",
    image:           int | None = None,
    character_exact: bool = False,
    note:            str  = "",
    alert_r:         bool = False,
    alert_sr:        bool = False,
    alert_ssr:       bool = False,
    alert_ur:        bool = False,
    alert_lr:        bool = False,
):
    if not await enforce_channel_lock(interaction):
        return
    if not any([alert_r, alert_sr, alert_ssr, alert_ur, alert_lr]):
        await interaction.response.send_message(
            "⚠️ Please enable at least one alert: R, SR, SSR, UR, or LR.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    targets: list[tuple[str, dict | None]] = []
    issues:  list[str] = []

    if card_ids.strip():
        seen_ids: set[str] = set()
        ids = []
        for x in card_ids.split(","):
            x = x.strip()
            if x and x not in seen_ids:
                seen_ids.add(x)
                ids.append(x)
        bad = [x for x in ids if not x.isdigit()]
        if bad:
            await interaction.followup.send(
                f"⚠️ `card_ids` must be numbers separated by commas. Not valid: {', '.join(bad)}",
                ephemeral=True,
            )
            return
        for cid in ids[:25]:
            targets.append((cid, lookup_card_by_id(cid)))
    elif character.strip():
        targets, issues = _resolve_character_names(character, character_exact, image)
        if not targets:
            await interaction.followup.send(
                "\n\n".join(issues) if issues else f"❌ No cards found matching **{character}**.",
                ephemeral=True,
            )
            return
    else:
        await interaction.followup.send(
            "⚠️ Provide either `card_ids` or a `character` name to search for.", ephemeral=True
        )
        return

    on_labels    = _format_alert_labels(alert_r, alert_sr, alert_ssr, alert_ur, alert_lr)
    user_id      = str(interaction.user.id)
    note_line    = f"📝 Note: **{note}**\n" if note else ""
    result_lines = list(issues)
    any_changed  = False

    for card_id, card in targets:
        counts = await fetch_pool(card_id, priority=0)
        if counts is None:
            result_lines.append(
                f"❌ `#{card_id}` — couldn't fetch pool data "
                f"(<https://luminabot.net/api/cards/pool?cardCatalogId={card_id}>)"
            )
            continue
        label = _register_monitor(
            card_id, card, user_id, note,
            alert_r, alert_sr, alert_ssr, alert_ur, alert_lr,
            interaction.channel_id, counts,
        )
        any_changed = True
        by_rar = counts.get("byRarity", {})
        tier, eff_s = monitor_scheduler.effective_interval(card_id)
        badge = f"🔥 {eff_s:.0f}s" if tier == "hot" else f"❄️ {eff_s:.0f}s"
        result_lines.append(
            f"✅ **{label}** (`#{card_id}` · {badge})\n"
            f"> 📦 Total `{counts.get('total', '?')}`  {fmt_pool(by_rar)}"
        )

    if any_changed:
        await save_monitors()

    st = monitor_scheduler.stats()
    header = (
        f"{note_line}"
        f"🔔 Alerts: {' · '.join(on_labels)}\n"
        f"⏱️ Adaptive polling: 🔥 **{st['hot_interval']:.0f}s** (active/UR/LR) · ❄️ **{st['cold_interval']:.0f}s** (quiet)\n\n"
    )
    text = header + "\n".join(result_lines)
    if len(text) <= 2000:
        await interaction.followup.send(text, ephemeral=True)
    else:
        for i in range(0, len(text), 1950):
            await interaction.followup.send(text[i:i + 1950], ephemeral=True)


@cmd_monitor.autocomplete("character")
async def cmd_monitor_autocomplete(interaction: discord.Interaction, current: str):
    return await _character_autocomplete_choices(interaction, current)


# ── /hoard ──────────────────────────────────────────────────────────────────

HOARD_RARITIES = {"R", "SR", "SSR", "UR", "LR"}


def _hoard_embed(result: dict, page: int) -> discord.Embed:
    search = result["search"]
    board = result.get("leaderboard", [])
    pages = max(1, (len(board) + 9) // 10)
    page = min(max(page, 0), pages - 1)
    start = page * 10
    lines = [
        f"**{start + index}.** {discord.utils.escape_markdown(row['username'])} — `{row['user_id']}` — **{row['total_count']} copies**"
        for index, row in enumerate(board[start:start + 10], start=1)
    ] or ["No public collections matched this search."]
    r_display = search.get("rarity") or "All Rarities"
    b_raw     = search.get("banner") or ""
    b_display = "All Limited Banners" if b_raw == "Limited" else (b_raw or "All Banners (Permanent + Limited)")
    i_display = f"Image #{search['image_number']}" if search.get("image_number") else "All Images"
    t_display = " | For Trade Only" if search.get("trade_tag") == "ft" else ""
    mode_tag  = result.get("refresh_type") or ("cache" if result.get("cache_hit") else "full")
    embed = discord.Embed(
        title="🏆 HOARD LEADERBOARD",
        description=(f"**{search['character']}** — **{search['series']}**\n"
                     f"{r_display} | {b_display} | {i_display}{t_display}\n\n" + "\n".join(lines)),
        colour=discord.Colour.gold(),
        timestamp=datetime.fromtimestamp(result.get("updated_at", time.time()), tz=timezone.utc),
    )
    embed.set_footer(text=(
        f"Page {page + 1}/{pages} • Mode: {mode_tag} • "
        f"Players checked: {result.get('successful_requests', 0)}/{result.get('total_players', 0)} "
        f"• Failed: {result.get('failed_requests', 0)}"
    ))
    return embed


class HoardLeaderboardView(discord.ui.View):
    def __init__(self, result: dict, invoker_id: int):
        super().__init__(timeout=15 * 60)
        self.result = result
        self.invoker_id = invoker_id
        self.page = 0
        self._refresh()

    def _refresh(self) -> None:
        pages = max(1, (len(self.result.get("leaderboard", [])) + 9) // 10)
        self.previous.disabled = self.page == 0
        self.next.disabled = self.page >= pages - 1

    async def _change_page(self, interaction: discord.Interaction, delta: int) -> None:
        if interaction.user.id != self.invoker_id:
            await interaction.response.send_message(
                "Only the person who ran `/hoard` can change this leaderboard page.", ephemeral=True
            )
            return
        self.page += delta
        self._refresh()
        await interaction.response.edit_message(embed=_hoard_embed(self.result, self.page), view=self)

    @discord.ui.button(label="Previous Page", style=discord.ButtonStyle.secondary)
    async def previous(self, interaction: discord.Interaction, _button: discord.ui.Button) -> None:
        await self._change_page(interaction, -1)

    @discord.ui.button(label="Next Page", style=discord.ButtonStyle.primary)
    async def next(self, interaction: discord.Interaction, _button: discord.ui.Button) -> None:
        await self._change_page(interaction, 1)


async def _hoard_character_autocomplete(_interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    needle = current.strip().lower()
    if len(needle) < 2:
        return []
    choices: list[app_commands.Choice[str]] = []
    for low, name in _unique_characters:
        if needle in low:
            choices.append(app_commands.Choice(name=name[:100], value=name[:100]))
            if len(choices) >= 25:
                break
    return choices


async def _hoard_series_autocomplete(_interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    needle = current.strip().lower()
    if len(needle) < 2:
        return []
    choices: list[app_commands.Choice[str]] = []
    for low, name in _unique_series:
        if needle in low:
            choices.append(app_commands.Choice(name=name[:100], value=name[:100]))
            if len(choices) >= 25:
                break
    return choices


async def _hoard_rarity_autocomplete(_interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    rarities = ["R", "SR", "SSR", "UR", "LR"]
    needle = current.strip().upper()
    matches = [r for r in rarities if needle in r] if needle else rarities
    return [app_commands.Choice(name=r, value=r) for r in matches]


async def _hoard_banner_autocomplete(_interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    return [app_commands.Choice(name=b, value=b) for b in banner_choices(current)]


def _available_images(character: str, series: str) -> list[int]:
    c_ids = _character_index.get(character.strip().lower(), [])
    s_ = series.strip().casefold()
    return sorted({
        card_catalog[cid]["image"] for cid in c_ids
        if card_catalog[cid]["image"] is not None and card_catalog[cid]["series"].casefold() == s_
    })


async def _hoard_image_autocomplete(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    ns = interaction.namespace
    character = (getattr(ns, "character", None) or "").strip()
    series = (getattr(ns, "series", None) or "").strip()
    if not character or not series:
        return []
    needle = current.strip().lstrip("#")
    nums = [str(n) for n in _available_images(character, series) if str(n).startswith(needle)]
    return [app_commands.Choice(name=f"Image #{n}", value=n) for n in nums[:25]]


@tree.command(name="hoard", description="Rank public collections for a character search")
@app_commands.describe(
    character    = "Character name",
    series       = "Series name",
    rarity       = "Optional: R, SR, SSR, UR, or LR (empty = all rarities)",
    banner       = "Optional: Permanent, Limited (all limited), or a specific banner",
    image_number = "Optional: image/artwork number (empty = all images)",
    for_trade    = "Optional: only count copies tagged For Trade (tradeTag=ft)",
    refresh      = "Auto (cache / fast refresh), Fast Refresh (holders + active), or Full Rescan",
)
@app_commands.choices(refresh=[
    app_commands.Choice(name="Auto (cache / fast refresh)", value="auto"),
    app_commands.Choice(name="Fast Refresh (holders + active)", value="fast"),
    app_commands.Choice(name="Full Rescan (all players)", value="full"),
])
async def cmd_hoard(
    interaction: discord.Interaction,
    character: str,
    series: str,
    rarity: str | None = None,
    banner: str | None = None,
    image_number: str | None = None,
    for_trade: bool = False,
    refresh: app_commands.Choice[str] | None = None,
):
    if not await enforce_channel_lock(interaction):
        return
    character, series = character.strip(), series.strip()
    rarity_clean = (rarity or "").strip().upper()
    banner_clean = normalize_banner(banner)
    if rarity_clean in ("ALL", "ANY"):
        rarity_clean = ""
    try:
        image_clean = normalize_image_number(image_number)
    except ValueError:
        await interaction.response.send_message(
            "⚠️ Image number must be a whole number (e.g. `10`), or leave it empty for all images.", ephemeral=True
        )
        return
    if not character or not series:
        await interaction.response.send_message("⚠️ Character and series are required.", ephemeral=True)
        return
    if rarity_clean and rarity_clean not in HOARD_RARITIES:
        await interaction.response.send_message(
            "⚠️ Rarity must be one of: R, SR, SSR, UR, LR (or leave empty for all rarities).", ephemeral=True
        )
        return

    candidate_ids = _character_index.get(character.lower(), [])
    match = next((card_catalog[cid] for cid in candidate_ids if card_catalog[cid]["series"].casefold() == series.casefold()), None)
    if match is None:
        await interaction.response.send_message(
            "⚠️ That character and series do not match an entry in `lumina_cards.csv`. Use autocomplete suggestions.",
            ephemeral=True,
        )
        return
    character, series = match["character"], match["series"]

    card_code = ""
    if image_clean:
        available = _available_images(character, series)
        if available and int(image_clean) not in available:
            shown = ", ".join(str(n) for n in available[:30])
            await interaction.response.send_message(
                f"⚠️ **{character}** has no image #{image_clean} in `lumina_cards.csv`. Available: {shown}",
                ephemeral=True,
            )
            return
        card_code = lookup_exact_card_id(character, series, image_clean)

    trade_tag = "ft" if for_trade else ""
    refresh_mode = refresh.value if refresh is not None else "auto"

    await interaction.response.defer(thinking=True)
    last_edit = 0.0

    async def on_progress(info: dict) -> None:
        nonlocal last_edit
        now = time.monotonic()
        if now - last_edit < 8.0:
            return
        last_edit = now
        scanned = info["scanned"]
        total = info["total"]
        found = info["found"]
        pct = (scanned / total * 100) if total else 0.0
        r_label = rarity_clean or "All Rarities"
        b_label = "All Limited Banners" if banner_clean == "Limited" else (banner_clean or "All Banners")
        i_label = f"Image #{image_clean}" if image_clean else "All Images"
        mode_lbl = info.get("refresh_type", "full")
        embed = discord.Embed(
            title=f"⏳ Scanning Collections ({mode_lbl})...",
            description=(
                f"**{character}** — **{series}**\n"
                f"{r_label} | {b_label} | {i_label}" + (" | For Trade" if for_trade else "") + "\n\n"
                f"📊 **Progress**: `{scanned:,} / {total:,}` ({pct:.1f}%)\n"
                f"👥 **Collectors Found**: `{found}`\n"
                f"⚡ **Shared Gate**: `{info['rps']:.1f} req/s`\n\n"
                f"*Monitor alerts keep priority 0; checkpoints save every 100 players.*"
            ),
            colour=discord.Colour.blue(),
        )
        try:
            await interaction.edit_original_response(content=None, embed=embed)
        except Exception:
            pass

    try:
        result = await hoard_scanner.search(
            character=character, series=series, rarity=rarity_clean, banner=banner_clean,
            image_number=image_clean, card_code=card_code, trade_tag=trade_tag,
            refresh=refresh_mode, on_progress=on_progress,
        )
    except Exception as exc:
        print(f"⚠️  /hoard failed: {exc!r}")
        try:
            await interaction.edit_original_response(content="❌ The collection scan could not start. Check the bot logs.")
        except Exception:
            try:
                await interaction.channel.send(content=f"❌ <@{interaction.user.id}> The hoard scan for **{character}** failed.")
            except Exception:
                pass
        return

    view = HoardLeaderboardView(result, interaction.user.id)
    if result.get("cache_hit"):
        note = " (cached result)"
    elif result.get("blocked"):
        note = " — stopped early due to repeated HTTP 403 refusals (check LUMINA_COOKIE)"
    elif result.get("refresh_type") == "fast":
        note = " (fast holder + active refresh)"
    elif result.get("status") != "complete":
        note = " — partial results; failed accounts will be retried next time"
    else:
        note = ""
    content = f"Hoard search complete{note}."
    embed = _hoard_embed(result, 0)
    try:
        await interaction.edit_original_response(content=content, embed=embed, view=view)
    except (discord.NotFound, discord.HTTPException):
        try:
            await interaction.channel.send(content=f"🏆 <@{interaction.user.id}> {content}", embed=embed, view=view)
        except Exception as e:
            print(f"⚠️  Failed to post hoard results to channel: {e!r}")


@cmd_hoard.autocomplete("character")
async def cmd_hoard_character_autocomplete(interaction: discord.Interaction, current: str):
    return await _hoard_character_autocomplete(interaction, current)


@cmd_hoard.autocomplete("series")
async def cmd_hoard_series_autocomplete(interaction: discord.Interaction, current: str):
    return await _hoard_series_autocomplete(interaction, current)


@cmd_hoard.autocomplete("rarity")
async def cmd_hoard_rarity_autocomplete(interaction: discord.Interaction, current: str):
    return await _hoard_rarity_autocomplete(interaction, current)


@cmd_hoard.autocomplete("banner")
async def cmd_hoard_banner_autocomplete(interaction: discord.Interaction, current: str):
    return await _hoard_banner_autocomplete(interaction, current)


@cmd_hoard.autocomplete("image_number")
async def cmd_hoard_image_autocomplete(interaction: discord.Interaction, current: str):
    return await _hoard_image_autocomplete(interaction, current)


# ── /frame ──────────────────────────────────────────────────────────────────

def _frame_embed(result: dict, page: int) -> discord.Embed:
    frames = result["frames"]
    board = result.get("leaderboard", [])
    source = result.get("source", "inventory")
    mode_tag = result.get("refresh_type") or ("cache" if result.get("cache_hit") else "full")
    pages = max(1, (len(board) + 9) // 10)
    page = min(max(page, 0), pages - 1)
    start = page * 10

    multi = len(frames) > 1
    lines = []
    for index, row in enumerate(board[start:start + 10], start=1):
        line = f"**{start + index}.** {discord.utils.escape_markdown(row['username'])} — `{row['user_id']}` — **{row['total_count']} copies**"
        if multi and row.get("breakdown"):
            parts = [f"{name}: {cnt}" for name, cnt in row["breakdown"].items()]
            line += f"\n  └ *{', '.join(parts)}*"
        lines.append(line)
    if not lines:
        lines = ["No public profiles matched this frame search."]

    frames_title = ", ".join(frames) if len(frames) <= 3 else f"{', '.join(frames[:3])} (+{len(frames) - 3} more)"
    src_label = "Equipped on Cards" if source == "equipped" else "Inventory (Unequipped)"
    embed = discord.Embed(
        title="🖼️ FRAME LEADERBOARD",
        description=f"**Target Frame(s)**: {frames_title}\n**Source**: {src_label}\n\n" + "\n".join(lines),
        colour=discord.Colour.purple(),
        timestamp=datetime.fromtimestamp(result.get("updated_at", time.time()), tz=timezone.utc),
    )
    embed.set_footer(text=(
        f"Page {page + 1}/{pages} • Mode: {mode_tag} • "
        f"Players checked: {result.get('successful_requests', 0)}/{result.get('total_players', 0)} "
        f"• Failed: {result.get('failed_requests', 0)}"
    ))
    return embed


class FrameLeaderboardView(discord.ui.View):
    def __init__(self, result: dict, invoker_id: int):
        super().__init__(timeout=15 * 60)
        self.result = result
        self.invoker_id = invoker_id
        self.page = 0
        self._refresh()

    def _refresh(self) -> None:
        pages = max(1, (len(self.result.get("leaderboard", [])) + 9) // 10)
        self.previous.disabled = self.page == 0
        self.next.disabled = self.page >= pages - 1

    async def _change_page(self, interaction: discord.Interaction, delta: int) -> None:
        if interaction.user.id != self.invoker_id:
            await interaction.response.send_message(
                "Only the person who ran `/frame` can change this leaderboard page.", ephemeral=True
            )
            return
        self.page += delta
        self._refresh()
        await interaction.response.edit_message(embed=_frame_embed(self.result, self.page), view=self)

    @discord.ui.button(label="Previous Page", style=discord.ButtonStyle.secondary)
    async def previous(self, interaction: discord.Interaction, _button: discord.ui.Button) -> None:
        await self._change_page(interaction, -1)

    @discord.ui.button(label="Next Page", style=discord.ButtonStyle.primary)
    async def next(self, interaction: discord.Interaction, _button: discord.ui.Button) -> None:
        await self._change_page(interaction, 1)


async def _frame_autocomplete(_interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    prefix = current.rsplit(",", 1)[0] + ", " if "," in current else ""
    needle = current.rsplit(",", 1)[-1].strip().lower()
    matches = [name for name in sorted(KNOWN_FRAMES) if needle in name.lower()] if needle else sorted(KNOWN_FRAMES)
    return [app_commands.Choice(name=f"{prefix}{m}"[:100], value=f"{prefix}{m}"[:100]) for m in matches[:25]]


@tree.command(name="frame", description="Rank public inventories or equipped cards for specific frame(s)")
@app_commands.describe(
    frame    = "Frame name(s) separated by commas (e.g. Aqualis Twilight, Siren Fuchsia)",
    location = "Scan unequipped Inventory frames or Equipped frames on cards",
    refresh  = "Auto (cache / fast refresh), Fast Refresh (holders + active), or Full Rescan",
)
@app_commands.choices(
    location=[
        app_commands.Choice(name="Inventory (unequipped)", value="inventory"),
        app_commands.Choice(name="Equipped (on cards)", value="equipped"),
    ],
    refresh=[
        app_commands.Choice(name="Auto (cache / fast refresh)", value="auto"),
        app_commands.Choice(name="Fast Refresh (holders + active)", value="fast"),
        app_commands.Choice(name="Full Rescan (all players)", value="full"),
    ],
)
async def cmd_frame(
    interaction: discord.Interaction,
    frame: str,
    location: app_commands.Choice[str] | None = None,
    refresh: app_commands.Choice[str] | None = None,
):
    if not await enforce_channel_lock(interaction):
        return
    frame = frame.strip()
    if not frame:
        await interaction.response.send_message("⚠️ Please specify at least one frame name.", ephemeral=True)
        return
    frames = parse_frame_targets(frame)
    if not frames:
        await interaction.response.send_message("⚠️ Please specify valid frame name(s).", ephemeral=True)
        return

    source = location.value if location is not None else "inventory"
    refresh_mode = refresh.value if refresh is not None else "auto"

    await interaction.response.defer(thinking=True)
    last_edit = 0.0

    async def on_progress(info: dict) -> None:
        nonlocal last_edit
        now = time.monotonic()
        if now - last_edit < 8.0:
            return
        last_edit = now
        scanned = info["scanned"]
        total = info["total"]
        found = info["found"]
        pct = (scanned / total * 100) if total else 0.0
        frames_display = ", ".join(frames) if len(frames) <= 3 else f"{', '.join(frames[:3])} (+{len(frames) - 3} more)"
        mode_lbl = info.get("refresh_type", "full")
        src_lbl = "Equipped Cards" if source == "equipped" else "Inventories"
        embed = discord.Embed(
            title=f"⏳ Scanning {src_lbl} for Frames ({mode_lbl})...",
            description=(
                f"**Target Frame(s)**: {frames_display}\n\n"
                f"📊 **Progress**: `{scanned:,} / {total:,}` ({pct:.1f}%)\n"
                f"👥 **Owners Found**: `{found}`\n"
                f"⚡ **Shared Gate**: `{info['rps']:.1f} req/s`\n\n"
                f"*Monitor alerts keep priority 0; checkpoints save every 100 players.*"
            ),
            colour=discord.Colour.purple(),
        )
        try:
            await interaction.edit_original_response(content=None, embed=embed)
        except Exception:
            pass

    try:
        result = await frame_scanner.search(
            frames=frames, source=source, refresh=refresh_mode, on_progress=on_progress
        )
    except Exception as exc:
        print(f"⚠️  /frame failed: {exc!r}")
        try:
            await interaction.edit_original_response(content="❌ The frame scan could not start. Check the bot logs.")
        except Exception:
            try:
                await interaction.channel.send(content=f"❌ <@{interaction.user.id}> The frame scan encountered an error.")
            except Exception:
                pass
        return

    view = FrameLeaderboardView(result, interaction.user.id)
    if result.get("cache_hit"):
        note = " (cached result)"
    elif result.get("blocked"):
        note = " — stopped early due to repeated HTTP 403 refusals (check LUMINA_COOKIE)"
    elif result.get("refresh_type") == "fast":
        note = " (fast holder + active refresh)"
    elif result.get("status") != "complete":
        note = " — partial results; failed accounts will be retried next time"
    else:
        note = ""
    content = f"Frame search complete{note}."
    embed = _frame_embed(result, 0)
    try:
        await interaction.edit_original_response(content=content, embed=embed, view=view)
    except (discord.NotFound, discord.HTTPException):
        try:
            await interaction.channel.send(content=f"🖼️ <@{interaction.user.id}> {content}", embed=embed, view=view)
        except Exception as e:
            print(f"⚠️  Failed to post frame results to channel: {e!r}")


@cmd_frame.autocomplete("frame")
async def cmd_frame_autocomplete(interaction: discord.Interaction, current: str):
    return await _frame_autocomplete(interaction, current)


# ── /status ─────────────────────────────────────────────────────────────────

@tree.command(name="status", description="See all cards YOU are currently tracking")
async def cmd_status(interaction: discord.Interaction):
    if not await enforce_channel_lock(interaction):
        return
    user_id  = str(interaction.user.id)
    my_cards = [(cid, mon) for cid, mon in monitors.items() if user_id in mon["users"]]
    if not my_cards:
        await interaction.response.send_message(
            "You're not tracking any cards yet. Use `/monitor` to start!", ephemeral=True
        )
        return

    lines = []
    for card_id, mon in my_cards:
        prefs  = mon["users"][user_id]
        counts = mon.get("prev") or {}
        by_rar = counts.get("byRarity", {})
        note   = prefs.get("note", "")
        on_labels = _format_alert_labels(
            prefs.get("alert_r", False), prefs.get("alert_sr", False),
            prefs.get("alert_ssr", False), prefs.get("alert_ur", False),
            prefs.get("alert_lr", False),
        )
        tier, eff_s = monitor_scheduler.effective_interval(card_id)
        badge = f"🔥 {eff_s:.0f}s" if tier == "hot" else f"❄️ {eff_s:.0f}s"
        note_line   = f" — 📝 *{note}*" if note else ""
        card_label_ = mon.get("label") or f"Card #{card_id}"
        lines.append(
            f"**{card_label_}** (`#{card_id}` · {badge}){note_line}\n"
            f"> Alerts: {' · '.join(on_labels)}\n"
            f"> 📦 Total `{counts.get('total','?')}`  {fmt_pool(by_rar)}"
        )

    DISCORD_MSG_LIMIT = 2000
    header = f"📋 **Your tracked cards ({len(my_cards)}):**\n\n"
    chunks: list[str] = []
    current = header
    for line in lines:
        candidate = current + ("" if current == header else "\n\n") + line
        if len(candidate) > DISCORD_MSG_LIMIT - 50:
            chunks.append(current)
            current = line
        else:
            current = candidate
    chunks.append(current)

    await interaction.response.send_message(chunks[0], ephemeral=True)
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, ephemeral=True)


# ── /stop & /stopall ──────────────────────────────────────────────────────────

@tree.command(name="stop", description="Stop tracking one or more cards")
@app_commands.describe(card_id="Card ID(s) to stop tracking, comma-separated — pick suggestions as you type")
async def cmd_stop(interaction: discord.Interaction, card_id: str):
    if not await enforce_channel_lock(interaction):
        return
    user_id = str(interaction.user.id)
    seen_ids: set[str] = set()
    ids: list[str] = []
    for raw in card_id.split(","):
        cid = _confirmed_id_from_segment(raw) or raw.strip()
        if cid and cid not in seen_ids:
            seen_ids.add(cid)
            ids.append(cid)

    if not ids:
        await interaction.response.send_message("⚠️ Provide at least one card id.", ephemeral=True)
        return

    lines: list[str] = []
    any_changed = False
    for cid in ids[:25]:
        if cid not in monitors or user_id not in monitors[cid]["users"]:
            lines.append(f"❌ You're not tracking `#{cid}`.")
            continue
        note  = monitors[cid]["users"][user_id].get("note", "")
        label = monitors[cid].get("label") or f"Card #{cid}"
        del monitors[cid]["users"][user_id]
        any_changed = True
        if not monitors[cid]["users"]:
            del monitors[cid]
            monitor_scheduler.remove(cid)
            lines.append(f"🛑 Stopped tracking **{label}**" + (f" (*{note}*)" if note else "") + ".")
        else:
            remaining = len(monitors[cid]["users"])
            lines.append(
                f"🔕 Unsubscribed from **{label}**" + (f" (*{note}*)" if note else "")
                + f". ({remaining} other user(s) still watching)"
            )

    if any_changed:
        await save_monitors()

    DISCORD_MSG_LIMIT = 2000
    chunks: list[str] = []
    current_chunk = ""
    for line in lines:
        candidate = current_chunk + ("\n" if current_chunk else "") + line
        if len(candidate) > DISCORD_MSG_LIMIT - 20:
            chunks.append(current_chunk)
            current_chunk = line
        else:
            current_chunk = candidate
    chunks.append(current_chunk)

    await interaction.response.send_message(chunks[0], ephemeral=True)
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, ephemeral=True)


@cmd_stop.autocomplete("card_id")
async def stop_autocomplete(interaction: discord.Interaction, current: str):
    user_id = str(interaction.user.id)
    parts = current.split(",")
    tail  = parts[-1].strip().lower()
    prefix_segments = [(_confirmed_id_from_segment(p) or p.strip()) for p in parts[:-1] if p.strip()]
    prefix_str = (", ".join(prefix_segments) + ", ") if prefix_segments else ""
    if len(prefix_str) > 80:
        return []
    prefix_ids = {s for s in prefix_segments if s.isdigit()}

    choices = []
    for cid, mon in monitors.items():
        if user_id not in mon["users"] or cid in prefix_ids:
            continue
        card = lookup_card_by_id(cid)
        base = short_card_label(card, fallback_id=cid) if card else (mon.get("character") or f"Card #{cid}")
        note = mon["users"][user_id].get("note", "")
        display_label = (base + (f" — {note}" if note else "")).replace(",", "")
        if tail and tail not in display_label.lower() and tail not in cid:
            continue
        display = f"{cid} · {display_label}"
        choices.append(app_commands.Choice(
            name=(prefix_str + display)[:100],
            value=(prefix_str + cid)[:100],
        ))
        if len(choices) >= 25:
            break
    return choices


@tree.command(name="stopall", description="Stop tracking ALL your cards at once")
async def cmd_stopall(interaction: discord.Interaction):
    if not await enforce_channel_lock(interaction):
        return
    user_id  = str(interaction.user.id)
    my_cards = [cid for cid, mon in monitors.items() if user_id in mon["users"]]
    if not my_cards:
        await interaction.response.send_message("You're not tracking any cards.", ephemeral=True)
        return
    for card_id in my_cards:
        del monitors[card_id]["users"][user_id]
        if not monitors[card_id]["users"]:
            del monitors[card_id]
            monitor_scheduler.remove(card_id)
    await save_monitors()
    await interaction.response.send_message(f"🛑 Stopped tracking all **{len(my_cards)}** card(s).", ephemeral=True)


# ── /find (with optional recent auction sale prices) ──────────────────────────

async def _format_recent_sale_line(cid: str, by_rar: dict) -> str:
    """Fetch recent auction sales only when LUMINA_COOKIE is set (avoids wasted 401s)."""
    if not os.environ.get("LUMINA_COOKIE", "").strip():
        return ""
    target_key = None
    for key in ("6", "7", "5"):
        if int(by_rar.get(key, 0) or 0) > 0:
            target_key = key
            break
    if target_key is None:
        return ""
    sales = await collection_finder.fetch_card_sales(cid, target_key, priority=0)
    if not sales:
        return ""
    recent = sorted(sales, key=lambda s: s.get("date", 0), reverse=True)[:3]
    prices = [f"`{s['price']:,}`" for s in recent if isinstance(s.get("price"), (int, float))]
    if not prices:
        return ""
    rar_name = RARITIES[target_key][0]
    return f"\n> 🏷️ Recent {rar_name} sales: {' · '.join(prices)}"


@tree.command(name="find", description="Look up Lumina cards (pool counts + recent auction sales)")
@app_commands.describe(
    card_id         = "One or more exact card catalog IDs, comma-separated",
    character       = "Character name(s) — comma-separated, or pick suggestions as you type",
    image           = "Specific image/artwork number (optional)",
    character_exact = "Match the character name exactly, not partially (optional)",
)
async def cmd_find(
    interaction:     discord.Interaction,
    card_id:         str  = "",
    character:       str  = "",
    image:           int | None = None,
    character_exact: bool = False,
):
    if not await enforce_channel_lock(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    lines = []

    if card_id.strip():
        ids = [x.strip() for x in card_id.split(",") if x.strip()]
        bad = [x for x in ids if not x.isdigit()]
        if bad:
            await interaction.followup.send(
                f"⚠️ `card_id` must be numbers separated by commas. Not valid: {', '.join(bad)}",
                ephemeral=True,
            )
            return
        batch = ids[:25]
        include_sales = len(batch) <= 5
        for cid in batch:
            card   = lookup_card_by_id(cid)
            counts = await fetch_pool(cid, priority=0)
            if card is None and counts is None:
                lines.append(f"❌ `#{cid}` — not found.")
                continue
            name   = card_label(card, fallback_id=cid)
            total  = counts.get("total", "?") if counts else "?"
            by_rar = counts.get("byRarity", {}) if counts else {}
            sale_line = await _format_recent_sale_line(cid, by_rar) if (include_sales and by_rar) else ""
            lines.append(f"**{name}**  `#{cid}`\n> 📦 Total `{total}`  {fmt_pool(by_rar)}{sale_line}")

    elif character.strip():
        names     = [x.strip() for x in character.split(",") if x.strip()]
        results   = []
        seen_ids: set[str] = set()
        not_found = []
        for raw_name in names[:25]:
            confirmed_id = _confirmed_id_from_segment(raw_name)
            if confirmed_id:
                if confirmed_id not in seen_ids:
                    seen_ids.add(confirmed_id)
                    results.append(card_catalog[confirmed_id])
                continue
            name, inline_image = _split_name(raw_name)
            this_image = inline_image if inline_image is not None else image
            matches = search_cards(character=name, character_exact=character_exact, image=this_image)
            if not matches:
                not_found.append(raw_name)
            else:
                for m in matches:
                    if m["id"] not in seen_ids:
                        seen_ids.add(m["id"])
                        results.append(m)

        if not results:
            await interaction.followup.send(f"❌ No cards found matching **{character}**.", ephemeral=True)
            return
        if not_found:
            lines.append("❌ No cards found matching: " + ", ".join(f"**{n}**" for n in not_found))

        batch = results[:25]
        include_sales = len(batch) <= 5
        for c in batch:
            cid    = c["id"]
            counts = await fetch_pool(cid, priority=0)
            total  = counts.get("total", "?") if counts else "?"
            by_rar = counts.get("byRarity", {}) if counts else {}
            sale_line = await _format_recent_sale_line(cid, by_rar) if (include_sales and by_rar) else ""
            lines.append(f"**{card_label(c)}**  `#{cid}`\n> 📦 Total `{total}`  {fmt_pool(by_rar)}{sale_line}")
    else:
        await interaction.followup.send(
            "⚠️ Provide either `card_id` or a `character` name to search for.", ephemeral=True
        )
        return

    DISCORD_MSG_LIMIT = 2000
    header = f"🔎 **Found {len(lines)} card(s):**\n\n"
    chunks: list[str] = []
    current_chunk = header
    for line in lines:
        candidate = current_chunk + ("" if current_chunk == header else "\n\n") + line
        if len(candidate) > DISCORD_MSG_LIMIT - 50:
            chunks.append(current_chunk)
            current_chunk = line
        else:
            current_chunk = candidate
    chunks.append(current_chunk)

    await interaction.followup.send(chunks[0], ephemeral=True)
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, ephemeral=True)


@cmd_find.autocomplete("character")
async def cmd_find_autocomplete(interaction: discord.Interaction, current: str):
    return await _character_autocomplete_choices(interaction, current)


# ── Run ───────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if not BOT_TOKEN:
        raise SystemExit(
            "❌ DISCORD_BOT_TOKEN environment variable is not set.\n"
            "Add DISCORD_BOT_TOKEN=... to .env in this folder."
        )

    git_pull_monitors_sync()

    try:
        client.run(BOT_TOKEN)
    finally:
        if _monitors_dirty:
            _save_monitors_sync()
        print("💾  Pushing final monitors.json state to git before exit...")
        _git_push_monitors_sync("shutdown")
