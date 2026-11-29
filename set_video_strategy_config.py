"""Safely replace the legacy Pocket Option strategy in a copied config.

Run from C:\\pp with: python set_video_strategy_config.py
This script edits only config_video_strategy.json and never prints secrets.
"""
from __future__ import annotations

import copy
import json
import os
import shutil
import tempfile
from pathlib import Path

TARGET = Path("config_video_strategy.json")
OLD_STRATEGY = "stoch_zigzag_keltner_2m"
NEW_STRATEGY = "video_reversal_2m"

NEW_SETTINGS = {
    "enabled": True,
    "period": 30,
    "amount": 1,
    "duration": 120,
    "cooldown_seconds": 120,
    "max_concurrent": 1,
    "params": {
        "stoch_k_period": 13,
        "stoch_d_period": 3,
        "stoch_smooth": 3,
        "stoch_overbought": 80,
        "stoch_oversold": 20,
        "keltner_ema_period": 18,
        "keltner_atr_period": 11,
        "keltner_multiplier": 2,
        "zigzag_deviation": 6,
        "zigzag_depth": 12,
        "zigzag_backstep": 4,
        "minimum_payout_pct": 70,
        "crossover_window_bars": 1,
        "max_confirmation_bars": 2,
        "max_live_tick_age_seconds": 3,
        "high_volatility_atr_ratio": 1.5,
        "volatility_atr_period": 14,
        "volatility_baseline_bars": 50,
        "default_tick_size": 0.00001,
        "jpy_tick_size": 0.001,
    },
}


def main() -> int:
    if not TARGET.is_file():
        print(f"ERROR: {TARGET} not found in {Path.cwd()}")
        print("No files were changed. Create the separate config copy first.")
        return 1

    try:
        config = json.loads(TARGET.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"ERROR: could not parse {TARGET}: {exc}")
        print("No files were changed.")
        return 1

    if not isinstance(config, dict) or not isinstance(config.get("strategies"), dict):
        print("ERROR: config must contain a strategies object. No files were changed.")
        return 1
    if "assets" not in config or "telegram" not in config:
        print("ERROR: expected assets and telegram settings were not found.")
        print("No files were changed.")
        return 1

    strategies = config["strategies"]
    other_enabled = [
        name for name, value in strategies.items()
        if name != OLD_STRATEGY and isinstance(value, dict) and value.get("enabled")
    ]
    if other_enabled:
        print("ERROR: other strategies are enabled:")
        for name in other_enabled:
            print(f"  - {name}")
        print("No files were changed; review the config before replacing anything.")
        return 1

    before = copy.deepcopy(config)
    backup = TARGET.with_name("config_video_strategy.before_strategy_edit.json")
    if not backup.exists():
        try:
            shutil.copy2(TARGET, backup)
        except OSError as exc:
            print(f"ERROR: could not create backup {backup}: {exc}")
            print("No files were changed.")
            return 1

    # Preserve disabled strategy entries for future use; remove only the old
    # enabled legacy entry and add the new strategy.
    if OLD_STRATEGY in strategies:
        del strategies[OLD_STRATEGY]
    strategies[NEW_STRATEGY] = copy.deepcopy(NEW_SETTINGS)

    # Assert that all unrelated top-level values, notably assets and Telegram,
    # have identical parsed values before writing.
    for key, value in before.items():
        if key != "strategies" and config.get(key) != value:
            print(f"ERROR: unrelated config section changed: {key}. No file written.")
            return 1

    try:
        fd, temp_name = tempfile.mkstemp(prefix=TARGET.name + ".", suffix=".tmp",
                                         dir=str(TARGET.parent))
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(config, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
        os.replace(temp_name, TARGET)
    except Exception as exc:
        try:
            if "temp_name" in locals() and os.path.exists(temp_name):
                os.remove(temp_name)
        except OSError:
            pass
        print(f"ERROR: could not safely write {TARGET}: {exc}")
        print(f"Original copy is preserved at {backup}.")
        return 1

    saved = json.loads(TARGET.read_text(encoding="utf-8"))
    if saved.get("assets") != before.get("assets") or saved.get("telegram") != before.get("telegram"):
        shutil.copy2(backup, TARGET)
        print("ERROR: preservation check failed; restored the backup. No settings changed.")
        return 1

    print(f"Updated only the strategies section in {TARGET}.")
    print(f"Backup: {backup}")
    print(f"Asset count preserved: {len(saved.get('assets', []))}")
    print(f"Telegram enabled value preserved: {saved.get('telegram', {}).get('enabled')}")
    print("Enabled strategy: video_reversal_2m | period=30 | duration=120")
    print("No credentials or token values were displayed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
