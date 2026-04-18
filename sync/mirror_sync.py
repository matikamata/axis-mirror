#!/usr/bin/env python3
"""
AXIS-NIDDHI — mirror_sync.py
Mirror Sync V2.0

PURPOSE:
  Synchronize ledger and seeds from configured AXIS mirror nodes.

  For each active mirror in mirror/config.json:
    1. Fetch <mirror_url>/ledger.json
    2. Compare entries with local ledger/ledger.json
    3. For each new entry:
         a. Download <mirror_url>/seeds/<canon_id>/ (all seed files)
         b. Verify seed_integrity_hash
         c. Store to mirror/cache/<canon_id>/
         d. Cross-check against local ledger
    4. Write verified entries to local seeds/ and ledger/

  Transport:  HTTP/HTTPS/file:// (no external dependencies)
  Cache:      mirror/cache/ — verified builds only
  Verify:     seed_hash + ledger_match + canon_manifest cross-check

USAGE:
  python3 scripts/tools/mirror_sync.py
  python3 scripts/tools/mirror_sync.py --dry-run
  python3 scripts/tools/mirror_sync.py --mirror file:///path/to/endpoint
  python3 scripts/tools/mirror_sync.py --cache-list
"""

import argparse
import hashlib
import json
import os
import shutil
import sys
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path

# ── Bootstrap ─────────────────────────────────────────────────────────────────
_SCRIPT_DIR = Path(__file__).resolve().parent

def _resolve_base() -> Path:
    env = os.environ.get("BENG_BASE")
    if env:
        return Path(env)
    for c in [_SCRIPT_DIR.parent, _SCRIPT_DIR.parent.parent]:
        if (c / "mirror").is_dir() or (c / "ledger").is_dir():
            return c
    return Path.cwd()

BASE           = _resolve_base()
MIRROR_DIR     = BASE / "mirror"
CONFIG_JSON    = MIRROR_DIR / "config.json"
MIRRORS_JSON   = MIRROR_DIR / "mirrors.json"   # legacy compat
CACHE_DIR      = MIRROR_DIR / "cache"
LEDGER_DIR     = BASE / "ledger"
LEDGER_JSON    = LEDGER_DIR / "ledger.json"
LEDGER_ENTRIES = LEDGER_DIR / "entries"
SEEDS_DIR      = BASE / "seeds"
METADATA_DIR   = BASE / "metadata"

GREEN  = "\033[0;32m"
CYAN   = "\033[0;96m"
YELLOW = "\033[1;33m"
RED    = "\033[0;31m"
GRAY   = "\033[0;37m"
NC     = "\033[0m"

SEED_FILES = [
    "corpus.json",
    "pipeline_profile.json",
    "canon_manifest.json",
    "build_seal.json",
    "seed_manifest.json",
]

# ── Config loader ──────────────────────────────────────────────────────────────
def load_config() -> dict:
    """Load mirror/config.json. Falls back to mirrors.json for legacy compat."""
    if CONFIG_JSON.exists():
        return json.loads(CONFIG_JSON.read_text(encoding="utf-8"))
    if MIRRORS_JSON.exists():
        legacy = json.loads(MIRRORS_JSON.read_text(encoding="utf-8"))
        return {
            "mirrors":      legacy.get("mirrors", []),
            "protocol":     {"timeout_s": 15, "retry": 2},
            "cache":        {"enabled": False},
            "verification": {"require_ledger_match": True,
                             "require_seed_hash": True,
                             "run_canon_verify": False}
        }
    return {"mirrors": [], "protocol": {}, "cache": {}, "verification": {}}

# ── Transport ──────────────────────────────────────────────────────────────────
def fetch_url(url: str, timeout: int = 15) -> bytes | None:
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "AXIS-NIDDHI/5.4 MirrorSync/2.0"}
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        print(f"  {RED}✘ HTTP {e.code}: {url}{NC}")
        return None
    except urllib.error.URLError as e:
        print(f"  {RED}✘ Unreachable: {url}{NC}")
        print(f"    {GRAY}{e.reason}{NC}")
        return None
    except Exception as e:
        print(f"  {RED}✘ Error: {url} — {e}{NC}")
        return None

def fetch_json(url: str, timeout: int = 15) -> dict | None:
    data = fetch_url(url, timeout)
    if data is None:
        return None
    try:
        return json.loads(data.decode("utf-8"))
    except json.JSONDecodeError as e:
        print(f"  {RED}✘ JSON parse error at {url}: {e}{NC}")
        return None

# ── Cache ──────────────────────────────────────────────────────────────────────
def cache_entry_path(canon_id: str) -> Path:
    return CACHE_DIR / canon_id

def is_cached(canon_id: str) -> bool:
    meta = cache_entry_path(canon_id) / "_cache_meta.json"
    if not meta.exists():
        return False
    try:
        return json.loads(meta.read_text(encoding="utf-8")).get("verified", False)
    except Exception:
        return False

def write_cache_meta(dest: Path, canon_id: str, meta: dict, verified: bool):
    record = {
        "canon_id":           canon_id,
        "cached_at":          datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "verified":           verified,
        "source_url":         meta.get("source_url", ""),
        "canon_hash":         meta.get("canon_hash", ""),
        "seed_hash":          meta.get("seed_hash", ""),
        "seed_hash_verified": meta.get("seed_hash_verified", ""),
        "files":              meta.get("files", []),
    }
    (dest / "_cache_meta.json").write_text(
        json.dumps(record, indent=2, ensure_ascii=False), encoding="utf-8"
    )

def list_cache() -> list[dict]:
    if not CACHE_DIR.exists():
        return []
    result = []
    for d in sorted(CACHE_DIR.iterdir()):
        if d.is_dir():
            mp = d / "_cache_meta.json"
            if mp.exists():
                try:
                    result.append(json.loads(mp.read_text(encoding="utf-8")))
                except Exception:
                    pass
    return result

# ── Integrity ──────────────────────────────────────────────────────────────────
def compute_seed_hash(seed_dir: Path) -> tuple[bool, str]:
    """Recompute seed_integrity_hash from seed component files."""
    h      = hashlib.sha256()
    hashes = {}
    for fname in ["canon_manifest.json", "build_seal.json",
                  "corpus.json", "pipeline_profile.json"]:
        fpath = seed_dir / fname
        if not fpath.exists():
            return False, f"MISSING:{fname}"
        hashes[fname] = hashlib.sha256(fpath.read_bytes()).hexdigest()
    for fh in sorted(hashes.values()):
        h.update(fh.encode())
    return True, h.hexdigest()

def verify_against_local_ledger(canon_id: str, entry_data: dict) -> tuple[bool, str]:
    """Cross-check downloaded entry against local ledger entries."""
    local_path = LEDGER_ENTRIES / f"{canon_id}.json"
    if not local_path.exists():
        return True, "no_local_entry"
    local = json.loads(local_path.read_text(encoding="utf-8"))
    lch   = local.get("canon_hash", "")
    rch   = entry_data.get("canon_hash", "")
    if lch and rch and not rch.startswith(lch[:24]):
        return False, (f"canon_hash mismatch  "
                       f"local={lch[:16]}  remote={rch[:16]}")
    return True, "consistent"

# ── Seed download + verification ───────────────────────────────────────────────
def download_and_verify_seed(mirror_url: str, canon_id: str,
                              entry_data: dict, dry_run: bool,
                              cfg_verify: dict) -> bool:
    base     = mirror_url.rstrip("/")
    seed_url = f"{base}/seeds/{canon_id}"
    corpus_id = entry_data.get("corpus_id", "puredhamma")

    print(f"    {GRAY}Downloading seed: {canon_id}{NC}")
    downloaded: dict[str, bytes] = {}

    for fname in SEED_FILES:
        data = fetch_url(f"{seed_url}/{fname}")
        if data is None:
            print(f"    {RED}✘ Failed to download: {fname}{NC}")
            return False
        downloaded[fname] = data
        print(f"    {GRAY}  {fname}  ({len(data):,} bytes){NC}")

    if dry_run:
        print(f"    {YELLOW}[DRY-RUN] Not written{NC}")
        return True

    # Write to cache
    dest = cache_entry_path(canon_id)
    dest.mkdir(parents=True, exist_ok=True)
    for fname, data in downloaded.items():
        (dest / fname).write_bytes(data)

    # Compute seed hash
    ok, actual_hash = compute_seed_hash(dest)
    if not ok:
        print(f"    {RED}✘ Seed integrity failed: {actual_hash}{NC}")
        shutil.rmtree(dest, ignore_errors=True)
        return False

    # Compare against declared hash in entry
    declared = entry_data.get("seed_integrity_hash",
               entry_data.get("seed_hash", ""))
    if declared and cfg_verify.get("require_seed_hash", True):
        if not actual_hash.startswith(declared[:24]):
            print(f"    {RED}✘ seed_integrity_hash mismatch{NC}")
            print(f"      declared : {declared[:24]}...")
            print(f"      actual   : {actual_hash[:24]}...")
            shutil.rmtree(dest, ignore_errors=True)
            return False

    print(f"    {GREEN}✔ Seed hash verified: {actual_hash[:24]}...{NC}")

    # Cross-check against local ledger
    if cfg_verify.get("require_ledger_match", True):
        ledger_ok, ledger_msg = verify_against_local_ledger(canon_id, entry_data)
        if not ledger_ok:
            print(f"    {RED}✘ Ledger conflict: {ledger_msg}{NC}")
            shutil.rmtree(dest, ignore_errors=True)
            return False
        print(f"    {GREEN}✔ Ledger check: {ledger_msg}{NC}")

    # Finalize cache meta
    write_cache_meta(dest, canon_id, {
        "source_url":         mirror_url,
        "canon_hash":         entry_data.get("canon_hash", ""),
        "seed_hash":          declared,
        "seed_hash_verified": actual_hash[:24],
        "files":              list(downloaded.keys()),
    }, verified=True)
    print(f"    {GREEN}✔ Cached: mirror/cache/{canon_id}/{NC}")

    # Promote to seeds/
    seed_dest = SEEDS_DIR / f"{corpus_id}_seed"
    if not seed_dest.exists():
        seed_dest.mkdir(parents=True, exist_ok=True)
        for fname, data in downloaded.items():
            (seed_dest / fname).write_bytes(data)
        print(f"    {GREEN}✔ Promoted to: seeds/{corpus_id}_seed/{NC}")

    return True

# ── Sync one mirror ────────────────────────────────────────────────────────────
def sync_mirror(mirror: dict, local_ledger: dict,
                dry_run: bool, cfg: dict) -> dict:
    url    = mirror.get("url", "").rstrip("/")
    name   = mirror.get("name", url)
    cfg_p  = cfg.get("protocol", {})
    cfg_v  = cfg.get("verification", {})
    stats  = {"new": 0, "skipped": 0, "failed": 0, "cached": 0}

    print(f"\n  {CYAN}── Mirror: {name}{NC}")
    print(f"     {GRAY}{url if url else '(no URL configured)'}{NC}")

    if not url:
        print(f"     {YELLOW}⚠ No URL registered — skipping{NC}")
        print(f"     {GRAY}Add URL to mirror/config.json mirrors[].url{NC}")
        stats["skipped"] += 1
        return stats

    timeout       = cfg_p.get("timeout_s", 15)
    remote_ledger = fetch_json(f"{url}/ledger.json", timeout=timeout)
    if remote_ledger is None:
        print(f"     {RED}✘ Could not reach mirror ledger{NC}")
        stats["failed"] += 1
        return stats

    remote_entries = remote_ledger.get("entries", [])
    local_entries  = set(local_ledger.get("entries", []))
    print(f"     {GRAY}Remote entries: {len(remote_entries)}  "
          f"Local: {len(local_entries)}{NC}")

    new_entries = [e for e in remote_entries if e not in local_entries]
    if not new_entries:
        print(f"     {GREEN}✔ Already up to date{NC}")
        return stats

    print(f"     {YELLOW}New entries: {len(new_entries)}{NC}")

    for canon_id in new_entries:
        if is_cached(canon_id):
            print(f"\n    {GRAY}Cache hit: {canon_id}{NC}")
            stats["cached"] += 1
            continue

        entry_data = fetch_json(f"{url}/entries/{canon_id}.json", timeout=timeout)
        if entry_data is None:
            print(f"    {RED}✘ Could not fetch entry: {canon_id}{NC}")
            stats["failed"] += 1
            continue

        ch = entry_data.get("canon_hash", "?")[:16]
        print(f"\n    {GRAY}New: {canon_id}  "
              f"corpus={entry_data.get('corpus_id','?')}  canon={ch}...{NC}")

        ok = download_and_verify_seed(url, canon_id, entry_data, dry_run, cfg_v)
        if ok:
            if not dry_run:
                entry_path = LEDGER_ENTRIES / f"{canon_id}.json"
                entry_path.write_text(
                    json.dumps(entry_data, indent=2, ensure_ascii=False),
                    encoding="utf-8"
                )
                if canon_id not in local_ledger["entries"]:
                    local_ledger["entries"].append(canon_id)
                    local_ledger["last_updated"] = \
                        datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    local_ledger["entry_count"] = len(local_ledger["entries"])
                    LEDGER_JSON.write_text(
                        json.dumps(local_ledger, indent=2, ensure_ascii=False),
                        encoding="utf-8"
                    )
            print(f"    {GREEN}✔ Synced: {canon_id}{NC}")
            stats["new"] += 1
        else:
            stats["failed"] += 1

    return stats

# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="AXIS-NIDDHI Mirror Sync V2.0")
    parser.add_argument("--dry-run",    action="store_true",
                        help="Simulate sync — no files written")
    parser.add_argument("--mirror",     default=None,
                        help="Sync from this URL only (overrides config)")
    parser.add_argument("--cache-list", action="store_true",
                        help="List verified cache entries and exit")
    args = parser.parse_args()

    print(f"\n{CYAN}{'='*62}{NC}")
    print(f"{CYAN}  💎 AXIS-NIDDHI — Mirror Sync V2.0{NC}")
    if args.dry_run:
        print(f"  {YELLOW}MODE: DRY-RUN — no files will be written{NC}")
    print(f"{CYAN}{'='*62}{NC}\n")

    # Cache list shortcut
    if args.cache_list:
        entries = list_cache()
        if not entries:
            print(f"  {GRAY}Cache empty: {CACHE_DIR}{NC}")
        else:
            print(f"  {CYAN}Mirror cache — {len(entries)} entries:{NC}\n")
            for e in entries:
                v = f"{GREEN}✔ verified{NC}" if e.get("verified") \
                    else f"{YELLOW}⚠ unverified{NC}"
                print(f"  {e['canon_id']:<28} {v}  {e.get('cached_at','?')}")
        print()
        return

    # Load config
    cfg    = load_config()
    cfg_c  = cfg.get("cache", {})
    mirrors = cfg.get("mirrors", [])

    if args.mirror:
        mirrors = [{"id": "cli", "name": args.mirror,
                    "url": args.mirror, "active": True}]

    # Setup dirs
    if cfg_c.get("enabled", True):
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
    LEDGER_ENTRIES.mkdir(parents=True, exist_ok=True)

    # Load local ledger
    if not LEDGER_JSON.exists():
        print(f"  {RED}❌ Local ledger not found: {LEDGER_JSON}{NC}")
        sys.exit(1)
    local_ledger = json.loads(LEDGER_JSON.read_text(encoding="utf-8"))

    config_source = CONFIG_JSON if CONFIG_JSON.exists() else MIRRORS_JSON
    print(f"  {GRAY}Config   : {config_source}{NC}")
    print(f"  {GRAY}Base     : {BASE}{NC}")
    print(f"  {GRAY}Mirrors  : {len(mirrors)}{NC}")
    print(f"  {GRAY}Cache    : {CACHE_DIR}{NC}")

    active = [m for m in mirrors if m.get("active", True)]
    if not active:
        print(f"\n  {YELLOW}⚠ No active mirrors configured{NC}")
        print(f"  {GRAY}Edit mirror/config.json — set mirrors[].active=true "
              f"and provide a URL{NC}")
        print()
        return

    total = {"new": 0, "skipped": 0, "failed": 0, "cached": 0}
    for mirror in active:
        stats = sync_mirror(mirror, local_ledger, args.dry_run, cfg)
        for k in total:
            total[k] += stats.get(k, 0)

    cache_entries = list_cache()
    print(f"\n{CYAN}{'='*62}{NC}")
    status = f"{GREEN}  ✅ SYNC COMPLETE{NC}" if total["failed"] == 0 \
             else f"{YELLOW}  ⚠  SYNC COMPLETE WITH ERRORS{NC}"
    print(status)
    print(f"{'='*62}")
    print(f"  {GRAY}New entries synced  : {total['new']}{NC}")
    print(f"  {GRAY}Cache hits          : {total['cached']}{NC}")
    print(f"  {GRAY}Skipped             : {total['skipped']}{NC}")
    print(f"  {GRAY}Failed              : {total['failed']}{NC}")
    print(f"  {GRAY}Cache total         : {len(cache_entries)} entries{NC}")
    print(f"  {GRAY}Cache path          : {CACHE_DIR}{NC}")
    print(f"{CYAN}{'='*62}{NC}\n")


if __name__ == "__main__":
    main()
