"""Set the copied video-strategy config to an uncapped currency-only pool.

Run from C:\\pp with: python .\\set_dynamic_universe.py
Edits config_video_strategy.json only; does not change Telegram settings.
"""
from __future__ import annotations

import copy
import json
import os
import shutil
import tempfile
from pathlib import Path

TARGET = Path("config_video_strategy.json")
BACKUP = Path("config_video_strategy.before_all_currency_test.json")


def main() -> int:
    if not TARGET.is_file():
        print(f"ERROR: {TARGET} not found in {Path.cwd()}; no files changed.")
        return 1
    try:
        cfg = json.loads(TARGET.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"ERROR: could not parse {TARGET}: {exc}; no files changed.")
        return 1
    if not isinstance(cfg, dict) or not isinstance(cfg.get("strategies"), dict):
        print("ERROR: expected a strategies object; no files changed.")
        return 1
    strategy = cfg["strategies"].get("video_reversal_2m")
    if not isinstance(strategy, dict) or not strategy.get("enabled"):
        print("ERROR: video_reversal_2m is not enabled; no files changed.")
        return 1
    if not isinstance(cfg.get("telegram"), dict):
        print("ERROR: Telegram settings not found; no files changed.")
        return 1

    original = copy.deepcopy(cfg)
    cfg["assets"] = []
    universe = cfg.setdefault("universe", {})
    universe["enabled"] = True
    universe["min_payout"] = 0
    universe["types"] = ["currency"]
    universe.setdefault("refresh_seconds", 300)
    universe.pop("max_assets", None)
    params = strategy.setdefault("params", {})
    params["minimum_payout_pct"] = 0

    # The notifier and every unrelated top-level field must remain identical.
    for key, value in original.items():
        if key not in {"assets", "universe", "strategies"}:
            if cfg.get(key) != value:
                print(f"ERROR: unrelated setting {key} changed; no file written.")
                return 1
    original_strategy = original["strategies"]["video_reversal_2m"]
    for key, value in original_strategy.items():
        if key != "params" and strategy.get(key) != value:
            print(f"ERROR: strategy setting {key} changed unexpectedly; no file written.")
            return 1
    for key, value in original_strategy.get("params", {}).items():
        if key != "minimum_payout_pct" and params.get(key) != value:
            print(f"ERROR: strategy parameter {key} changed unexpectedly; no file written.")
            return 1

    if not BACKUP.exists():
        try:
            shutil.copy2(TARGET, BACKUP)
        except OSError as exc:
            print(f"ERROR: could not create backup: {exc}; no files changed.")
            return 1

    temp_name = None
    try:
        fd, temp_name = tempfile.mkstemp(prefix=TARGET.name + ".", suffix=".tmp",
                                         dir=str(TARGET.parent))
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
            f.write("\n")
        os.replace(temp_name, TARGET)
    except Exception as exc:
        if temp_name and os.path.exists(temp_name):
            os.remove(temp_name)
        print(f"ERROR: could not safely write {TARGET}: {exc}.")
        print(f"Original copy preserved at {BACKUP}.")
        return 1

    saved = json.loads(TARGET.read_text(encoding="utf-8"))
    if saved.get("telegram") != original.get("telegram"):
        shutil.copy2(BACKUP, TARGET)
        print("ERROR: Telegram-preservation check failed; backup restored.")
        return 1

    print(f"Updated {TARGET} for the all-currency test.")
    print("Fixed asset list: empty (no fallback to the old configured list)")
    print("Universe: all reported currency assets; no payout filter or asset-count cap")
    print(f"Telegram enabled value preserved: {saved['telegram'].get('enabled')}")
    print(f"Backup: {BACKUP}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
