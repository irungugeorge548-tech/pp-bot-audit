"""test_telegram.py - prove a bot link before a session.
Usage:  python test_telegram.py              (Pocket Option bot)
        python test_telegram.py config_qx.json   (Quotex bot)"""
import json
import sys

import telegram_notifier as tg

cfg_path = sys.argv[1] if len(sys.argv) > 1 else "config.json"
cfg = json.load(open(cfg_path, encoding="utf-8"))
tg.configure(cfg.get("telegram", {}))

ok, msg = tg.send_test()
print("PASS - message delivered" if ok else f"FAIL - {msg}")
sys.exit(0 if ok else 1)
