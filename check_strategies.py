"""
check_strategies.py
Run this BEFORE starting the bots.
Checks Pocket Option strategies only.
"""

import json
import os
import re

CONFIG_FILE = "config.json"
ENGINE_FILE = "test_bot.py"

# Original strategies use different function names
FUNCTION_MAP = {
    "rsi_1m": "eval_rsi",
    "trend_scalp_15s": "eval_trend_scalp",
}

def load_config():
    if not os.path.exists(CONFIG_FILE):
        print(f"ERROR: {CONFIG_FILE} not found")
        return None
    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        return json.load(f)

def get_enabled_strategies(config):
    strategies = config.get("strategies", {})
    enabled = []
    for name, settings in strategies.items():
        if settings.get("enabled", False):
            enabled.append(name)
    return enabled

def function_exists_in_file(filepath, func_name):
    if not os.path.exists(filepath):
        return False
    with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
        content = f.read()
    pattern = rf"def\s+{re.escape(func_name)}\s*\("
    return bool(re.search(pattern, content))

def main():
    print("=" * 60)
    print("STRATEGY CHECK - Pocket Option only")
    print("=" * 60)

    config = load_config()
    if config is None:
        return

    enabled = get_enabled_strategies(config)
    print(f"\nEnabled strategies in config.json: {len(enabled)}")
    for name in sorted(enabled):
        print(f"  - {name}")

    print("\n" + "-" * 60)
    print(f"Checking functions in {ENGINE_FILE}...")
    print("-" * 60)

    if not os.path.exists(ENGINE_FILE):
        print(f"ERROR: {ENGINE_FILE} not found")
        return

    all_ok = True
    for name in sorted(enabled):
        func_name = FUNCTION_MAP.get(name, f"eval_{name}")
        exists = function_exists_in_file(ENGINE_FILE, func_name)
        status = "OK" if exists else "MISSING"
        if not exists:
            all_ok = False
        print(f"  {status:7}  {name} -> {func_name}")

    print("\n" + "=" * 60)
    if all_ok:
        print("RESULT: All enabled strategies are present in test_bot.py")
        print("You can start the Pocket Option bot.")
    else:
        print("RESULT: Some strategies are missing.")
        print("Do not start the bot until this is fixed.")
    print("=" * 60)

if __name__ == "__main__":
    main()
