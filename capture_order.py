"""
capture_order.py - Record exactly how Pocket Option places a trade.

Opens the relay browser (your saved login). When ready, it asks you to
place ONE small manual trade in the window (click BUY or SELL with $1).
It records the exact order message the platform sends, plus everything
the server replies with, and saves it all to order_capture.txt.

    python capture_order.py
"""

import base64
import json
import sys
import time

from playwright.sync_api import sync_playwright

CAPTURE_JS = """
window.__po_sent = [];
window.__po_inbox = [];
window.__po_tapped = [];
(function () {
    function tap(sock) {
        if (sock.__po_cap_tapped) return;
        sock.__po_cap_tapped = true;
        sock.addEventListener('message', function (ev) {
            try {
                if (typeof ev.data === 'string') {
                    window.__po_inbox.push(ev.data);
                } else if (ev.data instanceof Blob) {
                    ev.data.arrayBuffer().then(pushBin);
                } else if (ev.data instanceof ArrayBuffer) {
                    pushBin(ev.data);
                }
            } catch (e) {}
        });
    }
    function pushBin(buf) {
        try {
            var bytes = new Uint8Array(buf);
            var s = '';
            for (var i = 0; i < bytes.length; i += 32768) {
                s += String.fromCharCode.apply(null,
                    bytes.subarray(i, i + 32768));
            }
            window.__po_inbox.push('[bin] ' + btoa(s));
        } catch (e) {}
    }
    const O = WebSocket.prototype.send;
    WebSocket.prototype.send = function (data) {
        try {
            tap(this);
            if (typeof data === 'string') {
                window.__po_sent.push(data);
            }
        } catch (e) {}
        return O.apply(this, arguments);
    };
    window.__po_drain_sent = function () {
        var o = window.__po_sent; window.__po_sent = []; return o;
    };
    window.__po_drain_in = function () {
        var o = window.__po_inbox; window.__po_inbox = []; return o;
    };
})();
"""

OUT_FILE = "order_capture.txt"
LOGIN_TIMEOUT = 300     # 5 min to log in
TRADE_TIMEOUT = 180     # 3 min for you to click BUY/SELL
AFTER_SECONDS = 90      # collect server replies this long after


def decode_frame(m: str) -> str:
    if m.startswith("[bin] "):
        raw = base64.b64decode(m[6:])
        try:
            import msgpack
            return "[bin-decoded] " + repr(msgpack.unpackb(raw, raw=False))
        except Exception:
            return "[bin-raw] " + repr(raw[:200])
    return m


def main():
    print("Opening Pocket Option (saved login)...")
    collected_sent = []
    collected_in = []

    with sync_playwright() as p:
        ctx = p.chromium.launch_persistent_context(
            "po_profile", headless=False,
            args=["--window-size=900,700"],
            viewport={"width": 900, "height": 700})
        page = ctx.pages[0] if ctx.pages else ctx.new_page()
        page.add_init_script(CAPTURE_JS)
        page.goto("https://pocketoption.com", wait_until="domcontentloaded")

        deadline = time.time() + LOGIN_TIMEOUT
        while time.time() < deadline:
            try:
                auth = page.evaluate("window.__po_sent.length >= 0 && "
                                     "window.__po_sent.find ? null : null")
            except Exception:
                pass
            try:
                sent = page.evaluate("window.__po_drain_sent()")
                collected_sent.extend(sent)
                if any('42["auth"' in s for s in sent):
                    break
            except Exception:
                pass
            time.sleep(2)
        print("Platform socket detected.")
        print("")
        print("NOW: in the Chrome window, place ONE manual trade:")
        print("  - amount $1 (minimum)")
        print("  - click BUY or SELL on any asset")
        print("  - you have 3 minutes")
        print("")

        deadline = time.time() + TRADE_TIMEOUT
        got_order = False
        while time.time() < deadline:
            try:
                sent = page.evaluate("window.__po_drain_sent()")
            except Exception:
                sent = []
            collected_sent.extend(sent)
            if any("openOrder" in s for s in sent):
                got_order = True
                break
            time.sleep(2)

        if not got_order:
            print("No order captured - did you click BUY/SELL? Try again.")
            ctx.close()
            sys.exit(1)

        print("Order frame captured! Collecting server replies for 90s...")
        print("(let the trade finish on screen)")
        end = time.time() + AFTER_SECONDS
        while time.time() < end:
            try:
                sent = page.evaluate("window.__po_drain_sent()")
                inn = page.evaluate("window.__po_drain_in()")
            except Exception:
                sent, inn = [], []
            collected_sent.extend(sent)
            collected_in.extend(inn)
            time.sleep(2)

        try:
            collected_in.extend(page.evaluate("window.__po_drain_in()"))
        except Exception:
            pass

    lines = ["=== SENT BY PLATFORM ==="]
    for s in collected_sent:
        if "openOrder" in s or "auth" in s[:20]:
            lines.append(s)
    lines.append("")
    lines.append("=== RECEIVED FROM SERVER (around the trade) ===")
    for m in collected_in:
        lines.append(decode_frame(m)[:800])

    with open(OUT_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print("")
    print("Saved ->", OUT_FILE)
    print("Send me that file.")


if __name__ == "__main__":
    main()
