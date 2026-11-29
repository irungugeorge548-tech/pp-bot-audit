"""verify_update.py - fingerprint checker for the pp v4 guardian build."""
import json
import os
import sys

CHECKS = {
    "po_client.py": [
        ("v12.9 menu-open fix", "v12.9 (menu-open detection fix)"),
        ("authoritative demo source", "__po_main_demo"),
        ("auto trade-now / demo switch", "_auto_pilot_demo"),
        ("patient retries", "_try_click_any"),
        ("dom-walk fallback", "DOM-walk fallback"),
        ("exact demo row picker", "_click_dom_match"),
        ("live payout map", "self.payouts"),
        ("universe helper", "def get_universe"),
        ("candles sorted", "candles.sort(key=lambda c: c.timestamp)"),
        ("payout captured", "payout_pct"),
        ("order time = duration", '"time": int(duration)'),
        ("anti-throttle flags", "CalculateNativeWinOcclusion"),
    ],
    "telegram_notifier.py": [
        ("notifier present", "def notify"),
        ("chat auto-discovery", "getUpdates"),
        ("fire-and-forget queue", "Queue(maxsize=100)"),
        ("command polling", "getUpdates"),
        ("owner questions (otp)", "def ask_owner"),
    ],
    "test_bot.py": [
        ("guardian engine", "GUARDIAN"),
        ("STOP file", "stop_file"),
        ("daily log files", "log-{datetime.now():%Y-%m-%d}.txt"),
        ("loss limit + trade cap", "daily_loss_limit"),
        ("staleness watchdog", "WATCHDOG"),
        ("auto-restart", "os.execv"),
        ("night report", "NIGHT REPORT"),
        ("self-test", "SELF-TEST"),
        ("instance lock", "pp.lock"),
        ("payout in CSV", '["date", "time", "strategy", "asset", "direction",'),
        ("fetch threshold 0.93", "period * 0.93"),
        ("remote halt + telegram commands", "remote = "),
        ("news gate in signal path", "SKIP | news |"),
        ("universe mode", "assets_pool"),
        ("payout gate", "payout "),
    ],
    "test_trades_qx.py": [
        ("qx pipeline test", "QX ORDER PIPELINE"),
        ("rejection capture", "REJECTED"),
    ],
    "test_bot_qx.py": [
        ("qx guardian engine", "QX MULTI-STRATEGY ENGINE"),
        ("qx twin-switching universe", "resolve_twins"),
        ("qx rejection twin-fallback", "REJECT FALLBACK"),
        ("qx otp telegram relay", "otp_provider"),
        ("qx own lock/logs/limits", "qx.lock"),
    ],
    "guards.py": [
        ("news guard helper", "def news_block_reason"),
    ],
    "news_calendar.json": [
        ("owner news calendar", "US NFP"),
    ],
    "rsi.py": [
        ("indicators", "def parabolic_sar"),
    ],
    "qx_client.py": [
        ("qx relay client", "class QXClient"),
        ("quotex authorization", '42["authorization"'),
        ("orders/open protocol", '42["orders/open"'),
        ("order optionType 100 (platform-captured)", "option_type = 100"),
        ("live expiry alignment", "_qx_expiry_epoch"),
        ("history candles", "history/list/v2"),
        ("pending-vs-closed results", "closePrice"),
        ("payout map", "def get_universe"),
        ("qx demo auto-pilot", "practice account"),
        ("qx stealth flags", "disable-blink-features=AutomationControlled"),
        ("qx cloudflare wait", "Cloudflare check detected"),
        ("qx zero-footprint tap", "deliberately do NOT touch sock.binaryType"),
    ],
}

failures = 0
for fname, checks in CHECKS.items():
    if not os.path.exists(fname):
        print(f"MISSING FILE: {fname}")
        failures += 1
        continue
    text = open(fname, "r", encoding="utf-8", errors="ignore").read()
    for label, needle in checks:
        ok = needle in text
        if not ok:
            failures += 1
        print(f"{'OK     ' if ok else 'MISSING'} {fname}: {label}")

try:
    cfg = json.load(open("config.json", encoding="utf-8"))
    checks = {
        "config: 10 assets": len(cfg.get("assets", [])) == 10,
        "config: guardian section": "guardian" in cfg,
        "config: telegram section": "telegram" in cfg,
        "config: token present": bool(cfg["telegram"].get("token")),
        "config: universe section": "universe" in cfg,
    }
    for label, ok in checks.items():
        if not ok:
            failures += 1
        print(f"{'OK     ' if ok else 'MISSING'} {label}")
except Exception as e:
    print(f"MISSING config.json unreadable: {e}")
    failures += 1

print()
if failures == 0:
    print("ALL CHECKS PASSED - pp v4 guardian build.")
    print("Next: python test_telegram.py  then  python test_bot.py")
else:
    print(f"{failures} FAILED - replace marked files.")
sys.exit(1 if failures else 0)
