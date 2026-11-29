"""
verify_strategy1.py
Run this BEFORE starting the bot.
Confirms Strategy 1 is loaded and candle logging is present.
"""

import os
import re

def check_file(filepath, patterns, label):
    if not os.path.exists(filepath):
        print(f"MISSING  {label}: {filepath} not found")
        return False
    with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
        content = f.read()
    ok = True
    for name, pattern in patterns:
        if re.search(pattern, content):
            print(f"OK       {label}: {name}")
        else:
            print(f"MISSING  {label}: {name}")
            ok = False
    return ok

def main():
    print("=" * 60)
    print("VERIFY STRATEGY 1 - run before starting the bot")
    print("=" * 60)

    # Check test_bot.py
    bot_ok = check_file("test_bot.py", [
        ("Strategy 1 function", r"def eval_stoch_zigzag_keltner_2m"),
        ("EVALUATORS dict", r'"stoch_zigzag_keltner_2m"'),
        ("Independent candle key", r"key = \(asset, sname, period\)"),
        ("Candle pull logging", r"def log_candle_pull"),
        ("Candle pull call", r"log_candle_pull\(sname"),
    ], "test_bot.py")

    # Check config.json
    config_ok = check_file("config.json", [
        ("Strategy 1 enabled", r'"stoch_zigzag_keltner_2m"'),
        ("duration 120", r'"duration":\s*120'),
    ], "config.json")

    print("-" * 60)
    if bot_ok and config_ok:
        print("RESULT: Strategy 1 is ready.")
        print("You can start the bot with: python test_bot.py")
        print("Candle pulls will be logged to candle_pulls_YYYY-MM-DD.txt")
    else:
        print("RESULT: Something is missing. Do not start the bot.")
    print("=" * 60)

if __name__ == "__main__":
    main()
