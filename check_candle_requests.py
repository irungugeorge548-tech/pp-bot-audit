"""
check_candle_requests.py
Scans the daily log files and reports candle-related activity per strategy.
Run from C:\\pp
"""

import os
import re
from collections import defaultdict
from datetime import datetime

LOG_PATTERN = re.compile(r"log-(\d{4}-\d{2}-\d{2})\.txt")
TIME_PATTERN = re.compile(r"\[(\d{2}:\d{2}:\d{2})\]")

def find_log_files():
    files = []
    for name in os.listdir("."):
        m = LOG_PATTERN.match(name)
        if m:
            files.append((m.group(1), name))
    return sorted(files)

def parse_logs():
    activity = defaultdict(list)  # strategy -> list of (time, line)

    for date, filename in find_log_files():
        print(f"Reading {filename}...")
        with open(filename, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                tm = TIME_PATTERN.search(line)
                if not tm:
                    continue
                timestamp = f"{date} {tm.group(1)}"

                # RSI lines prove 1-minute candle fetches
                if "RSI |" in line and "candle" in line:
                    activity["rsi_1m"].append((timestamp, line))

                # SIGNAL lines show a strategy evaluated candles
                if "SIGNAL |" in line:
                    parts = line.split("|")
                    if len(parts) >= 3:
                        strategy = parts[1].strip()
                        activity[strategy].append((timestamp, line))

                # Any other candle-related mention
                if "CANDLES |" in line or "get_candles" in line:
                    activity["candle_fetch"].append((timestamp, line))

    return activity

def main():
    print("=" * 70)
    print("CANDLE REQUEST INVESTIGATION")
    print("=" * 70)

    activity = parse_logs()

    if not activity:
        print("\nNo candle-related activity found in the log files.")
        print("The bot does not log every candle fetch by default.")
        return

    print("\nSummary of recorded activity:\n")
    for strategy in sorted(activity.keys()):
        entries = activity[strategy]
        print(f"{strategy}: {len(entries)} entries")
        # Show first and last few
        for ts, line in entries[:3]:
            print(f"  {ts} | {line[:120]}")
        if len(entries) > 6:
            print("  ...")
        for ts, line in entries[-3:]:
            print(f"  {ts} | {line[:120]}")
        print()

    print("=" * 70)
    print("Note: The bot only logs RSI values and actual SIGNALS.")
    print("It does not log every candle fetch for every strategy.")
    print("Strategies that share the same period use the same candles.")
    print("=" * 70)

if __name__ == "__main__":
    main()
