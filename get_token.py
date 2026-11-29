"""
get_token.py - Capture your Pocket Option auth token (DEMO ONLY).

A Chrome window opens at pocketoption.com. Log in, switch to DEMO
(top-right balance dropdown), then press F5 to refresh.
The script only accepts a DEMO token (isDemo=1) and saves it to
po_token.txt. It keeps waiting and reminding you until it gets one.
"""

import json
import sys
import time

from playwright.sync_api import sync_playwright

# Always keep the NEWEST auth frame -> a post-login refresh in demo mode
# overwrites any earlier real-mode token.
CAPTURE_JS = """
window.__po_auth = null;
(function () {
    const origSend = WebSocket.prototype.send;
    WebSocket.prototype.send = function (data) {
        try {
            if (typeof data === "string" &&
                data.indexOf('42["auth"') === 0) {
                window.__po_auth = data;
            }
        } catch (e) {}
        return origSend.apply(this, arguments);
    };
})();
"""

TOKEN_FILE = "po_token.txt"
LOGIN_URL = "https://pocketoption.com"
WAIT_MINUTES = 10


def is_demo_token(token):
    try:
        auth = json.loads(token[2:])[1]
        return str(auth.get("isDemo")) in ("1", "True")
    except Exception:
        return False


def main():
    print("Opening Pocket Option in Chrome...")
    print("")
    print("  1. LOG IN in the browser window.")
    print("  2. Switch to DEMO: click the balance box top-right")
    print('     (e.g. "QT Real USD 0") and pick the demo account.')
    print("  3. Press F5 to refresh the page (so the demo token is sent).")
    print("")
    print("I will ONLY save a DEMO token. Waiting up to %d minutes..."
          % WAIT_MINUTES)

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=False)
        context = browser.new_context()
        page = context.new_page()
        page.add_init_script(CAPTURE_JS)

        # DNS can be flaky on some routers - retry the page load.
        loaded = False
        for attempt in range(3):
            try:
                page.goto(LOGIN_URL, wait_until="domcontentloaded")
                loaded = True
                break
            except Exception as e:
                print("Page load failed (%s) - retrying %d/3..."
                      % (type(e).__name__, attempt + 1))
                time.sleep(3)
        if not loaded:
            print("")
            print("The page would not load. Your DNS/router is blocking it.")
            print("Quick fix: connect through a phone hotspot and run again,")
            print("or change your DNS to 8.8.8.8. Then re-run get_token.py.")
            browser.close()
            sys.exit(1)

        token = None
        demo_token = None
        last_nudge = 0.0
        deadline = time.time() + WAIT_MINUTES * 60
        while time.time() < deadline:
            try:
                token = page.evaluate("window.__po_auth")
            except Exception:
                token = None
            if token and is_demo_token(token):
                demo_token = token
                break
            if token and time.time() - last_nudge > 30:
                last_nudge = time.time()
                print("")
                print(">> I see a LIVE token so far.")
                print(">> Switch to DEMO (top-right balance box),")
                print(">> then press F5 in that browser window.")
                print(">> Still waiting...")
        if not demo_token:
            print("")
            print("Timed out with no DEMO token. Run again and make sure")
            print("you switch to demo + F5 within the 10 minutes.")
            browser.close()
            sys.exit(1)

        # small grace period so a late refresh can't replace it with worse
        time.sleep(2)
        try:
            newer = page.evaluate("window.__po_auth")
            if newer and is_demo_token(newer):
                demo_token = newer
        except Exception:
            pass

        with open(TOKEN_FILE, "w", encoding="utf-8") as f:
            f.write(demo_token)

        auth = json.loads(demo_token[2:])[1]
        print("")
        print("DEMO TOKEN SAVED ->", TOKEN_FILE)
        print("  isDemo :", auth.get("isDemo"))
        print("  uid    :", auth.get("uid"))
        print("  session:", str(auth.get("session"))[:40], "...")

        browser.close()


if __name__ == "__main__":
    main()
