"""
po_client.py - Pocket Option client with TWO transports.

1) DIRECT websocket (fast, but Pocket Option's Cloudflare often blocks
   python with HTTP 403)
2) BROWSER RELAY - launches a real Chrome (Playwright, persistent profile
   "po_profile" so you only log in ONCE). The bot sends/receives socket.io
   messages through the browser's own websocket, so Cloudflare sees a
   genuine browser and lets it through.

Same public API for both: connect(), get_balance(), get_candles(),
place_order(), check_win(), disconnect().

Protocol (verified against real platform traffic via capture_order.py):
  * socket.io EIO=4, regions like wss://demo-api-eu.po.market/...
  * auth: 42["auth",{"session":...,"isDemo":1,...}] (the browser sends it)
  * heartbeat: 42["ps"] every 20 s, reply "3" to server "2"
  * balance:  42["updateBalance",{}] -> 451-["successupdateBalance"]
              binary: {"isDemo":1,"balance":50000}
  * candles:  42["changeSymbol",{"asset":"EURUSD_otc","period":60}]
              -> binary events (updateHistoryNewFast / loadHistoryPeriod...)
              rows are [ts, open, CLOSE, HIGH, LOW]  (note the order!)
  * orders:   42["openOrder",{asset,amount,action:"call"/"put",isDemo,
                            requestId:<small int>,optionType:100,
                            time:<duration SECONDS>}]
              (captured live: "time":3 == a 3-second trade)
              -> 451-["successopenOrder"] / ["failopenOrder"] binary dicts
              -> 451-["successcloseOrder"] binary {"profit":x,"deals":[...]}
"""

import asyncio
import base64
import json
import os
import random
import re
import ssl
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Dict, List, Optional


def _normalize_asset_symbol(value: str) -> str:
    """Normalize OTC suffix casing so payout/tick keys match bot asset IDs."""
    symbol = str(value).strip().lstrip("#")
    if symbol.upper().endswith("_OTC"):
        return symbol[:-4] + "_otc"
    return symbol


DEMO_REGIONS = [
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://try-demo-eu.po.market/socket.io/?EIO=4&transport=websocket",
]

LIVE_REGIONS = [
    "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-fr.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-fin.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-in.po.market/socket.io/?EIO=4&transport=websocket",
]

HEADERS = {
    "Origin": "https://pocketoption.com",
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
}

# Injected into the relay browser. Taps every websocket:
# - captures the newest auth frame (demo/live detection + socket list)
# - collects every incoming frame (strings AND binary) into an outbox
# - window.__po_send lets python push frames through all live sockets
BRIDGE_JS = """
window.__po_outbox = [];
window.__po_fills = [];
window.__po_last_auth = null;
window.__po_main = null;
window.__po_main_demo = null;
window.__po_socks = [];
(function () {
    function binToB64(buf) {
        var bytes = new Uint8Array(buf);
        var s = '';
        for (var i = 0; i < bytes.length; i += 32768) {
            s += String.fromCharCode.apply(null,
                bytes.subarray(i, i + 32768));
        }
        return btoa(s);
    }
    function tap(sock) {
        if (sock.__po_tapped) return;
        sock.__po_tapped = true;
        window.__po_socks.push(sock);
        try { sock.binaryType = 'arraybuffer'; } catch (e) {}
        sock.addEventListener('message', function (ev) {
            try {
                var box = window.__po_outbox;
                if (typeof ev.data === 'string') {
                    box.push(ev.data);
                } else if (ev.data instanceof ArrayBuffer) {
                    box.push('[bin] ' + binToB64(ev.data));
                } else if (ev.data instanceof Blob) {
                    // reserve the slot NOW so order is preserved; the
                    // drain waits for all pending fills before returning
                    var idx = box.length;
                    box.push(null);
                    window.__po_fills.push(ev.data.arrayBuffer().then(
                        function (buf) {
                            box[idx] = '[bin] ' + binToB64(buf);
                        }));
                }
            } catch (e) {}
        });
    }
    // tap EVERY new socket at construction (some sockets only receive)
    const RealWS = WebSocket;
    const FakeWS = function (url, protocols) {
        var sock = (protocols === undefined)
            ? new RealWS(url) : new RealWS(url, protocols);
        try { sock.binaryType = 'arraybuffer'; } catch (e) {}
        setTimeout(function () { tap(sock); }, 0);
        return sock;
    };
    FakeWS.prototype = RealWS.prototype;
    FakeWS.CONNECTING = RealWS.CONNECTING;
    FakeWS.OPEN = RealWS.OPEN;
    FakeWS.CLOSING = RealWS.CLOSING;
    FakeWS.CLOSED = RealWS.CLOSED;
    window.WebSocket = FakeWS;
    const O = RealWS.prototype.send;
    RealWS.prototype.send = function (data) {
        try {
            tap(this);
            if (typeof data === 'string' &&
                data.indexOf('42["auth"') === 0) {
                window.__po_last_auth = data;
                // the TRADING socket is the one that auths with a
                // "session" field (chat/signals sockets use sessionToken);
                // ITS isDemo is authoritative - other sockets can carry
                // mixed flags during boot, which raced the old check
                if (data.indexOf('"session"') !== -1) {
                    window.__po_main = this;
                    window.__po_main_demo =
                        data.indexOf('"isDemo":1') !== -1 ? 1 : 0;
                }
            }
        } catch (e) {}
        return O.apply(this, arguments);
    };
    window.__po_send = function (msg) {
        try {
            var s = window.__po_main;   // the TRADING socket
            if (s && s.readyState === 1) { s.send(msg); return true; }
        } catch (e) {}
        try {
            var socks = window.__po_socks;
            for (var i = 0; i < socks.length; i++) {
                if (socks[i].readyState === 1) {
                    try { socks[i].send(msg); return true; } catch (e) {}
                }
            }
        } catch (e) {}
        return false;
    };
    window.__po_drain = function () {
        var out = window.__po_outbox;
        window.__po_outbox = [];
        return out;
    };
    window.__po_drain_async = function () {
        var fills = window.__po_fills;
        window.__po_fills = [];
        var box = window.__po_outbox;
        window.__po_outbox = [];
        return Promise.all(fills).then(function () { return box; });
    };
})();
"""


class POError(Exception):
    pass


class POAuthError(POError):
    pass


class POOrderError(POError):
    pass


@dataclass
class Candle:
    timestamp: int
    open: float
    high: float
    low: float
    close: float


@dataclass
class OrderResult:
    request_id: str
    asset: str = ""
    amount: float = 0.0
    direction: str = ""        # "CALL" or "PUT"
    server_id: str = ""
    status: str = "PENDING"    # PENDING -> OPEN -> WIN / LOSS / DRAW
    profit: float = 0.0
    payout_pct: float = 0.0


def parse_ssid(ssid: str, uid: int = 0, platform: int = 1):
    """Return (auth_message, session, is_demo, uid)."""
    ssid = (ssid or "").strip()
    if ssid.startswith("42["):
        payload = json.loads(ssid[2:])
        auth = payload[1]
        is_demo = bool(int(auth.get("isDemo", 1)))
        return ssid, auth.get("session", ""), is_demo, auth.get("uid", uid)
    if ssid:
        auth = {"session": ssid, "isDemo": 1, "uid": uid, "platform": platform}
        msg = '42["auth",' + json.dumps(auth) + "]"
        return msg, ssid, True, uid
    return "", "", True, uid   # empty -> browser relay will decide


def _bare_ssl_context() -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


class POClient:
    def __init__(self, ssid: str = "", uid: int = 0, debug_frames: bool = False):
        self.debug_frames = debug_frames
        self.auth_message, self.session, self.is_demo, self.uid = parse_ssid(ssid, uid)
        self.mode = "direct"        # "direct" | "browser"
        # direct transport
        self.ws = None
        self._recv_task: Optional[asyncio.Task] = None
        # browser transport
        self._pw = None
        self._bctx = None
        self._page = None
        self._chart_lock = asyncio.Lock()
        self.last_screenshot_error = ""
        self._pump_task: Optional[asyncio.Task] = None
        # shared
        self._ping_task: Optional[asyncio.Task] = None
        self._auth_event = asyncio.Event()
        self._auth_error: Optional[str] = None
        self._balance: float = 0.0
        self._balance_at: float = 0.0
        self._balance_waiters: List[asyncio.Future] = []
        self._candle_waiters: Dict[str, asyncio.Future] = {}
        self._open_waiters: Dict[str, asyncio.Future] = {}
        self.orders: Dict[str, OrderResult] = {}
        self._server_to_req: Dict[str, str] = {}
        self._pending_bin = deque()
        self.live_ticks: Dict[str, float] = {}   # asset -> last price
        self.live_tick_at: Dict[str, float] = {}  # asset -> local receive time
        self.payouts: Dict[str, float] = {}      # asset -> payout %
        self.asset_types: Dict[str, str] = {}    # asset -> currency/stock/...
        self.last_data_at: float = 0.0           # last tick/balance/candle
        self.connected = False

    # ------------------------------------------------------------------ util

    async def _send(self, message: str):
        if self.mode == "browser":
            if self._page is None:
                raise POError("Not connected")
            try:
                ok = await self._page.evaluate("m => window.__po_send(m)",
                                               message)
            except Exception as e:
                raise POError(f"browser send failed (navigation?): {e}")
            if not ok:
                raise POError("browser socket not ready (page closed?)")
            return
        if self.ws is None:
            raise POError("Not connected")
        await self.ws.send(message)

    @staticmethod
    def _region_order():
        urls = list(DEMO_REGIONS) + list(LIVE_REGIONS)
        tail = urls[1:]
        random.shuffle(tail)
        return [urls[0]] + tail

    # ------------------------------------------------------------ connection

    async def connect(self, timeout: float = 25.0) -> bool:
        if self.auth_message:
            try:
                return await asyncio.wait_for(
                    self._connect_direct(timeout=12), timeout=20)
            except Exception:
                await self._cleanup()
        return await self._connect_browser()

    async def _connect_direct(self, timeout: float = 12.0) -> bool:
        import websockets.legacy.client as ws_legacy
        last_err = None
        for url in self._region_order():
            try:
                self.ws = await asyncio.wait_for(
                    ws_legacy.connect(
                        url, ssl=_bare_ssl_context(), extra_headers=HEADERS,
                        ping_interval=20, ping_timeout=10, close_timeout=10,
                        max_queue=2048),
                    timeout=8.0)
                self.connected = True
                self.mode = "direct"
                self._auth_event.clear()
                self._auth_error = None

                initial = await asyncio.wait_for(self.ws.recv(), timeout=8.0)
                initial = self._to_text(initial)
                if initial.startswith("0") and "sid" in initial:
                    await self._send("40")
                    conn = await asyncio.wait_for(self.ws.recv(), timeout=8.0)
                    conn = self._to_text(conn)
                    if not (conn.startswith("40") and "sid" in conn):
                        raise POError("bad handshake")
                elif not initial.startswith("40"):
                    raise POError("bad handshake start")

                await self._send(self.auth_message)
                self._recv_task = asyncio.create_task(self._recv_loop())
                await asyncio.wait_for(self._auth_event.wait(), timeout=timeout)
                if self._auth_error:
                    raise POAuthError(self._auth_error)
                self._ping_task = asyncio.create_task(self._ping_loop())
                await self.get_balance()
                return True
            except Exception as e:
                last_err = e
                await self._cleanup()
                continue
        raise POAuthError(f"direct failed: {last_err}")

    async def _connect_browser(self, login_timeout: float = 300.0) -> bool:
        from playwright.async_api import async_playwright

        print("[po_client] browser relay v12.9 (menu-open detection fix) - "
              "starting Chrome...", flush=True)
        self._pw = await async_playwright().start()
        # CRITICAL: without these flags, Windows Chrome marks the window
        # "occluded" when another app covers it, the tab goes hidden, and
        # Pocket Option PAUSES all market data (no ticks, no candle
        # answers) - the exact "connected but silent" failure. These flags
        # keep the page fully alive in the background.
        self._bctx = await self._pw.chromium.launch_persistent_context(
            user_data_dir="po_profile",
            headless=False,
            args=["--window-size=900,700",
                  "--disable-backgrounding-occluded-windows",
                  "--disable-background-timer-throttling",
                  "--disable-renderer-backgrounding",
                  "--disable-features=CalculateNativeWinOcclusion"],
            viewport={"width": 900, "height": 700},
        )
        page = self._bctx.pages[0] if self._bctx.pages else await self._bctx.new_page()
        self._page = page
        await page.add_init_script(BRIDGE_JS)
        try:
            await page.goto("https://pocketoption.com",
                            wait_until="domcontentloaded", timeout=45000)
        except Exception as e:
            raise POAuthError(f"could not load pocketoption.com: {e}")

        # AUTO-PILOT: click "Trade now" if the landing page shows it, and
        # switch the account to DEMO if it opened in LIVE. Navigational
        # clicks only; verified via the auth frame before proceeding.
        await self._auto_pilot_demo(page)

        auth = None
        deadline = time.time() + login_timeout
        warned = False
        while time.time() < deadline:
            try:
                auth = await page.evaluate("window.__po_last_auth")
            except Exception:
                auth = None
            if auth:
                break
            if not warned:
                warned = True
                print("[po_client] waiting for login in the Chrome window...",
                      flush=True)
            await asyncio.sleep(2)

        if not auth:
            raise POAuthError(
                "timed out waiting for platform login in the browser")

        try:
            payload = json.loads(auth[2:])
            self.is_demo = bool(int(payload[1].get("isDemo", 1)))
            self.uid = payload[1].get("uid", self.uid)
        except Exception:
            pass
        try:
            md = await page.evaluate("window.__po_main_demo")
            if md is not None:
                self.is_demo = bool(int(md))
        except Exception:
            pass

        self.mode = "browser"
        self.connected = True
        self._pump_task = asyncio.create_task(self._browser_pump())
        self._ping_task = asyncio.create_task(self._ping_loop())
        try:
            await self.get_balance(timeout=15.0)
        except POError as e:
            print(f"[po_client] balance not ready yet ({e}) - continuing",
                  flush=True)
        print(f"[po_client] browser relay up | demo={self.is_demo} "
              f"| balance=${self._balance:.2f}", flush=True)
        return True

    def get_universe(self, min_payout=0.0, types=None):
        """Live asset pool filtered by payout and type.
        Uses known asset metadata even if a payout quote is unavailable.
        types e.g. ["currency"]; None = all types."""
        out = []
        assets = set(self.asset_types) | set(self.payouts)
        for asset in assets:
            t = self.asset_types.get(asset, "")
            if types and t not in types:
                continue
            payout = self.payouts.get(asset, 0.0)
            if payout >= min_payout:
                out.append((asset, payout, t))
        out.sort(key=lambda x: -x[1])
        return out

    async def _read_is_demo(self, page):
        """Authoritative demo flag = the TRADING socket's own auth,
        read twice one second apart and agreeing (boot sends mixed
        flags on the other sockets - a single read can lie)."""
        async def once():
            try:
                v = await page.evaluate("window.__po_main_demo")
                if v is None:
                    return None
                return bool(int(v))
            except Exception:
                return None

        a = await once()
        if a is None:
            return None
        await asyncio.sleep(1.2)
        b = await once()
        if b is None:
            return None
        return a if a == b else None

    async def _try_click_any(self, page, selectors, note, text_fallback=None):
        for sel in selectors:
            try:
                el = page.locator(sel).first
                if await el.is_visible(timeout=1200):
                    await el.click(timeout=3000)
                    print(f"[po_client] auto-pilot: {note}", flush=True)
                    return True
            except Exception:
                continue
        if not text_fallback:
            return False
        # DOM-walk fallback: finds whatever element (div/span/iframe)
        # carries the text - immune to missing roles/frames
        try:
            clicked = await page.evaluate(
                """(want) => {
                    const vis = (el) => {
                        const r = el.getBoundingClientRect();
                        const s = getComputedStyle(el);
                        return r.width > 2 && r.height > 2 &&
                               s.visibility !== 'hidden' &&
                               s.display !== 'none';
                    };
                    const hit = (el) => (el.textContent || '')
                        .trim().toLowerCase().includes(want);
                    const roots = [document];
                    document.querySelectorAll('iframe').forEach((f) => {
                        try { if (f.contentDocument) roots.push(f.contentDocument); }
                        catch (e) {}
                    });
                    const grab = (tags) => {
                        const m = [];
                        for (const root of roots) {
                            root.querySelectorAll(tags).forEach((el) => {
                                if (vis(el) && hit(el)) m.push(el);
                            });
                        }
                        return m;
                    };
                    // clickable tags first, then generic containers
                    let matches = grab('button, a, [role="button"], li');
                    if (!matches.length)
                        matches = grab('button, a, div, span, li');
                    if (!matches.length) return null;
                    matches.sort((a, b) =>
                        (a.getBoundingClientRect().width *
                         a.getBoundingClientRect().height) -
                        (b.getBoundingClientRect().width *
                         b.getBoundingClientRect().height));
                    matches[0].click();
                    return matches[0].tagName + ':' +
                           (matches[0].textContent || '').trim().slice(0, 30);
                }""", text_fallback.lower())
            if clicked:
                print(f"[po_client] auto-pilot: {note} "
                      f"(dom-walk {clicked})", flush=True)
                return True
        except Exception:
            pass
        return False

    async def _dom_match_count(self, page, want):
        """How many visible short-label elements contain `want` (probe)."""
        try:
            return await page.evaluate(
                """(want) => {
                    const vis = (el) => {
                        const r = el.getBoundingClientRect();
                        const s = getComputedStyle(el);
                        return r.width > 2 && r.height > 2 &&
                               s.visibility !== 'hidden' &&
                               s.display !== 'none';
                    };
                    const hit = (el) => (el.textContent || '')
                        .trim().toLowerCase().includes(want);
                    const roots = [document];
                    document.querySelectorAll('iframe').forEach((f) => {
                        try { if (f.contentDocument) roots.push(f.contentDocument); }
                        catch (e) {}
                    });
                    let n = 0;
                    for (const root of roots) {
                        root.querySelectorAll(
                            'li, [role="button"], button, a, div, span, label'
                        ).forEach((el) => {
                            if (!vis(el) || !hit(el)) return;
                            if ((el.textContent || '').trim().length > 60) return;
                            n++;
                        });
                    }
                    return n;
                }""", want.lower())
        except Exception:
            return 0

    async def _click_dom_match(self, page, want, idx):
        """Click the idx-th VISIBLE element containing `want`, considering
        only short-label elements (account rows, not menu containers),
        largest first. Returns a description or None."""
        try:
            return await page.evaluate(
                """([want, idx]) => {
                    const vis = (el) => {
                        const r = el.getBoundingClientRect();
                        const s = getComputedStyle(el);
                        return r.width > 2 && r.height > 2 &&
                               s.visibility !== 'hidden' &&
                               s.display !== 'none';
                    };
                    const hit = (el) => (el.textContent || '')
                        .trim().toLowerCase().includes(want);
                    const roots = [document];
                    document.querySelectorAll('iframe').forEach((f) => {
                        try { if (f.contentDocument) roots.push(f.contentDocument); }
                        catch (e) {}
                    });
                    const m = [];
                    for (const root of roots) {
                        root.querySelectorAll(
                            'li, [role="button"], button, a, div, span'
                        ).forEach((el) => {
                            if (!vis(el) || !hit(el)) return;
                            if ((el.textContent || '').trim().length > 60)
                                return;               // rows only
                            m.push(el);
                        });
                    }
                    m.sort((a, b) => {
                        const A = a.getBoundingClientRect();
                        const B = b.getBoundingClientRect();
                        return (B.width * B.height) - (A.width * A.height);
                    });
                    if (idx >= m.length) return null;
                    m[idx].click();
                    return m[idx].tagName + ':' +
                           (m[idx].textContent || '').trim().slice(0, 40);
                }""", [want.lower(), idx])
        except Exception:
            return None

    async def _auto_pilot_demo(self, page):
        """1) click 'Trade now' if present  2) if LIVE, switch to DEMO.
        v12.5: waits for the terminal chip to EXIST (no fixed waits),
        re-opens the account menu before every pick attempt, and retries
        the whole sequence once after a reload before asking a human."""
        async def open_menu_once():
            await self._try_click_any(
                page,
                ('text=QT Real',
                 '[class*="balance"]:has-text("QT Real")',
                 'header >> text=QT Real',
                 'div:has-text("QT Real")'),
                "opened account menu",
                text_fallback="qt real")
            await page.wait_for_timeout(1200)

        async def try_switch():
            # wait for the terminal to finish drawing (chip exists)
            for _ in range(30):
                if await self._read_is_demo(page):
                    return True
                n = await self._dom_match_count(page, "qt real")
                n += await self._dom_match_count(page, "qt demo")
                if n > 0:
                    break
                await page.wait_for_timeout(1000)
            if await self._read_is_demo(page):
                return True
            # exact row labels only - a bare "demo" fallback clicks
            # banners like "Virtual money on your Demo account"
            plan = [("qt demo", 0), ("qt demo", 1),
                    ("quick trading demo", 0), ("quick trading demo", 1)]
            for want, idx in plan:
                if await self._read_is_demo(page):
                    return True
                # menu-open test: on a REAL terminal the open dropdown is
                # the ONLY place a "qt demo" element exists (the chip says
                # QT Real). Counting "qt real" was the bug - the chip
                # matches it even with the menu closed.
                if await self._dom_match_count(page, "qt demo") == 0:
                    await open_menu_once()
                desc = await self._click_dom_match(page, want, idx)
                if desc:
                    print(f"[po_client] auto-pilot: clicked {desc} "
                          f"[{want}]", flush=True)
                    for _ in range(6):
                        await page.wait_for_timeout(1000)
                        if await self._read_is_demo(page):
                            return True
                else:
                    await page.wait_for_timeout(1500)
            return await self._read_is_demo(page)

        try:
            # Phase 0 - 'Trade now': PATIENT + dom-walk. The landing CTA
            # is NOT a plain button/a (React div) - only the dom-walk
            # fallback finds it (regression v12.5/12.6: dropped it).
            for _attempt in range(10):
                if await self._read_is_demo(page):
                    return True
                if await self._try_click_any(
                        page,
                        ('button:has-text("Trade now")',
                         'a:has-text("Trade now")',
                         '[role="button"]:has-text("Trade now")'),
                        "clicked 'Trade now'",
                        text_fallback="trade now"):
                    break
                await page.wait_for_timeout(2000)

            for rnd in range(2):
                if await try_switch():
                    print("[po_client] auto-pilot: DEMO confirmed",
                          flush=True)
                    return True
                if rnd == 0:
                    print("[po_client] auto-pilot: retrying after reload",
                          flush=True)
                    try:
                        await page.reload(wait_until="domcontentloaded",
                                          timeout=45000)
                    except Exception:
                        pass
                    await page.wait_for_timeout(5000)
            print("[po_client] auto-pilot: could not confirm DEMO - "
                  "waiting for manual switch", flush=True)
            return False
        except Exception as e:
            print(f"[po_client] auto-pilot note: {e}", flush=True)
            return False

    async def _browser_pump(self):
        # Survives page reloads (F5): a navigation makes evaluate throw for
        # a moment - retry until the page is back; only give up if the
        # browser is genuinely gone for ~10 seconds.
        fails = 0
        while self.connected and self._page is not None:
            try:
                msgs = await self._page.evaluate(
                    "() => window.__po_drain_async()")
                fails = 0
                for m in msgs:
                    if m is None:
                        continue    # reserved slot, filled by next drain
                    await self._route(m)
            except Exception as ex:
                fails += 1
                if self.debug_frames:
                    print(f"[pump-error] {type(ex).__name__}: {ex}",
                          flush=True)
                if fails > 20:
                    self.connected = False
                    break
            await asyncio.sleep(0.2)

    @staticmethod
    def _to_text(msg) -> str:
        if isinstance(msg, memoryview):
            return bytes(msg).decode("utf-8", "ignore")
        if isinstance(msg, (bytes, bytearray)):
            return bytes(msg).decode("utf-8", "ignore")
        return msg

    async def _cleanup(self):
        self.connected = False
        for task in (self._recv_task, self._ping_task, self._pump_task):
            if task:
                task.cancel()
        self._recv_task = self._ping_task = self._pump_task = None
        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass
        self.ws = None
        if self._bctx:
            try:
                await self._bctx.close()
            except Exception:
                pass
        self._bctx = None
        self._page = None
        if self._pw:
            try:
                await self._pw.stop()
            except Exception:
                pass
        self._pw = None

    async def disconnect(self):
        await self._cleanup()

    async def _ping_loop(self):
        while self.connected:
            try:
                await self._send('42["ps"]')
            except Exception:
                break
            await asyncio.sleep(20)

    async def _recv_loop(self):
        try:
            async for raw in self.ws:
                await self._route(self._to_text(raw))
        except Exception:
            pass
        self.connected = False

    async def _route(self, msg: str):
        if not msg:
            return
        if "\x1e" in msg:            # multiple packets in one frame
            for part in msg.split("\x1e"):
                await self._route(part)
            return
        noisy = msg.startswith("[[5,") or msg.startswith("[bin] ") \
            or '451-["updateStream"' in msg or '451-["chafor"' in msg
        if self.debug_frames and msg not in ("2", "3", "40") and not noisy:
            print(f"[frame] {msg[:500]}", flush=True)
        if msg == "2":
            try:
                await self._send("3")
            except Exception:
                pass
            return
        if msg in ("3", "40"):
            return
        if msg.startswith("0") and "sid" in msg:
            try:
                await self._send("40")
            except Exception:
                pass
            return
        if msg == "41":
            self.connected = False
            return
        if msg.startswith("[[5,"):
            return                          # payout array - not needed yet
        if len(msg) > 4 and msg[0] == "4" and msg[1] == "5":
            # binary event placeholder: 45<n>-["event",{_placeholder...}]
            # <n> = number of binary attachments that follow; remember the
            # event and consume one attachment per [bin] frame
            m = re.match(r"^45(\d+)-", msg)
            n_att = int(m.group(1)) if m else 1
            event = None
            try:
                arr = json.loads(msg.split("-", 1)[1])
                if isinstance(arr, list) and arr:
                    event = arr[0]
            except Exception:
                pass
            self._pending_bin.append([event, n_att])
            return
        if msg.startswith("[bin] "):
            await self._handle_binary(msg[6:])
            return
        if msg.startswith("42"):
            if "NotAuthorized" in msg:
                self._auth_error = "Server rejected the token (NotAuthorized)"
                self._auth_event.set()
                if self.mode == "browser":
                    self.connected = False   # force engine reconnect
                return
            try:
                event, payload = json.loads(msg[2:])
            except Exception:
                return
            await self._on_event(event, payload)
            return
        try:
            data = json.loads(msg)
        except Exception:
            return
        await self._route_content(None, data)

    # ------------------------------------------------------------ event core

    async def _route_content(self, event: Optional[str], obj: Any):
        """Route a DECODED payload by what it contains. Works for binary
        attachments AND orphan JSON text frames; event labels are hints
        only (placeholder pairing can drift) - CONTENT decides."""
        if isinstance(obj, dict):
            if obj.get("balance") is not None:
                self._scan_balance(obj)
            deals = obj.get("deals")
            if isinstance(deals, list) and deals:
                # summary wrapper (e.g. successcloseOrder outer dict):
                # the per-deal entries carry the truth - never trust the
                # outer "profit" alone
                await self._route_content(event, deals)
                return
            is_deal = ("id" in obj
                       and ("openTime" in obj or "openTimestamp" in obj))
            if is_deal and obj.get("profit") is not None:
                if obj.get("closePrice") in (0, None):
                    # PENDING deal (open confirmation / opened-deals sync).
                    # profit here is the POTENTIAL profit - never count it.
                    self._on_opened(obj)
                else:
                    # CLOSED deal with a real close price -> final result
                    self._scan_closed(obj)
            if ((obj.get("asset") or obj.get("symbol")) is not None
                    and ("history" in obj or "candles" in obj
                         or obj.get("period") is not None)):
                self._on_candles(obj)
            return
        if isinstance(obj, list):
            if all(isinstance(d, dict) for d in obj):
                for d in obj:
                    await self._route_content(event, d)
                return
            # payout pings: [["EURUSD_otc", 90], ...]
            if obj and all(isinstance(r, (list, tuple)) and len(r) == 2
                           and isinstance(r[0], str)
                           and isinstance(r[1], (int, float))
                           for r in obj[:5]):
                for r in obj:
                    try:
                        symbol = _normalize_asset_symbol(r[0])
                        self.payouts[symbol] = float(r[1])
                        self.last_data_at = time.time()
                    except Exception:
                        pass
                return
            # full asset list rows: [5,"EURUSD_OTC","EUR/USD","currency",
            #                       2,92,...]  (type idx 3, payout idx 5)
            if obj and all(isinstance(r, (list, tuple)) and len(r) >= 6
                           and isinstance(r[1], str)
                           and isinstance(r[3], str)
                           and isinstance(r[5], (int, float))
                           for r in obj[:5]):
                for r in obj:
                    try:
                        sym = _normalize_asset_symbol(r[1])
                        self.payouts[sym] = float(r[5])
                        self.asset_types[sym] = str(r[3])
                        self.last_data_at = time.time()
                    except Exception:
                        pass
                return
            # live tick batches: [["EURUSD_otc", ts, price], ...]
            if obj and all(isinstance(r, (list, tuple)) and len(r) == 3
                           and isinstance(r[0], str)
                           and isinstance(r[1], (int, float))
                           for r in obj[:5]):
                for r in obj:
                    try:
                        symbol = _normalize_asset_symbol(r[0])
                        self.live_ticks[symbol] = float(r[2])
                        self.live_tick_at[symbol] = time.time()
                        self.last_data_at = time.time()
                    except Exception:
                        pass
                return
            if obj and all(isinstance(r, (list, tuple)) and len(r) >= 5
                           for r in obj[:5]):
                self._on_candles(obj)                  # bare candle rows

    async def _on_event(self, event: str, payload: Any):
        if event in ("successauth", "authenticated"):
            self._auth_event.set()
            self._scan_balance(payload)
        elif event in ("successupdateBalance", "balance_data",
                       "updateBalance", "balance_updated"):
            self._scan_balance(payload)
        elif event == "successopenOrder":
            self._on_opened(payload)
        elif event == "failopenOrder":
            self._on_failed(payload)
        elif event == "successcloseOrder":
            await self._route_content(event, payload)
        elif event in ("loadHistoryPeriod", "loadHistoryPeriodFast",
                       "updateHistoryNew", "updateHistoryNewFast",
                       "updateStream", "candles_received"):
            self._on_candles(payload)

        self._scan_balance(payload)
        self._scan_closed(payload)

    async def _on_raw(self, data: Any):
        if not isinstance(data, dict):
            return
        self._scan_balance(data)
        if "deals" in data:
            self._scan_closed(data["deals"])
            if "profit" in data:
                self._scan_closed([data])
        elif "candles" in data or "data" in data:
            self._on_candles(data)
        else:
            self._scan_closed(data)

    # -------------------------------------------------------------- scanners

    def _scan_balance(self, payload: Any):
        if not isinstance(payload, dict):
            return
        demo = payload.get("isDemo")
        if demo is not None:
            try:
                self.is_demo = bool(int(demo))
            except Exception:
                pass
        bal = payload.get("balance")
        if isinstance(bal, (int, float)):
            self.last_data_at = time.time()
            self._balance = float(bal)
            self._balance_at = time.time()
            for fut in self._balance_waiters:
                if not fut.done():
                    fut.set_result(self._balance)
            self._balance_waiters.clear()

    def _scan_closed(self, payload: Any):
        items = payload if isinstance(payload, list) else [payload]
        for deal in items:
            if not isinstance(deal, dict):
                continue
            if deal.get("profit") is None:
                continue
            req = str(deal.get("requestId") or "")
            server_id = str(deal.get("id") or "")
            if not req and server_id in self._server_to_req:
                req = self._server_to_req[server_id]
            if not req and len(self.orders) == 1:
                req = next(iter(self.orders))
            result = self.orders.get(req)
            if result is None or result.status in ("WIN", "LOSS", "DRAW"):
                continue
            profit = float(deal.get("profit") or 0.0)
            result.profit = profit
            try:
                pct = deal.get("percentProfit")
                if pct is not None:
                    result.payout_pct = float(pct)
                    if result.payout_pct > 0 and result.asset:
                        self.payouts[result.asset] = result.payout_pct
            except Exception:
                pass
            result.server_id = server_id or result.server_id
            if profit > 0:
                result.status = "WIN"
            elif profit < 0:
                result.status = "LOSS"
            else:
                result.status = "DRAW"

    # ------------------------------------------------------------ sub-events

    def _on_opened(self, payload: Any):
        deals = payload if isinstance(payload, list) else [payload]
        for deal in deals:
            if not isinstance(deal, dict):
                continue
            req = str(deal.get("requestId") or "")
            if not req and len(self._open_waiters) == 1:
                req = next(iter(self._open_waiters))
            if not req:
                live = [k for k, v in self.orders.items()
                        if v.status in ("PENDING", "UNCONFIRMED")]
                if len(live) == 1:
                    req = live[0]
            if not req:
                continue
            result = self.orders.get(req)
            if result:
                if result.status not in ("WIN", "LOSS", "DRAW"):
                    result.status = "OPEN"
                result.server_id = str(deal.get("id") or "")
                if result.server_id:
                    self._server_to_req[result.server_id] = req
            fut = self._open_waiters.pop(req, None)
            if fut and not fut.done():
                fut.set_result(result)

    def _on_failed(self, payload: Any):
        req = ""
        if isinstance(payload, dict):
            req = str(payload.get("requestId") or "")
        if not req and len(self._open_waiters) == 1:
            req = next(iter(self._open_waiters))
        fut = self._open_waiters.pop(req, None)
        if fut and not fut.done():
            fut.set_exception(POOrderError(f"Order rejected: {payload}"))

    def _on_candles(self, payload: Any):
        if isinstance(payload, list):
            payload = {"candles": payload}
        if not isinstance(payload, dict):
            return
        asset = payload.get("asset") or payload.get("symbol")
        period = payload.get("period") or payload.get("timeframe")
        raw = payload.get("candles") or payload.get("data") or []
        if asset is None or period is None:
            return
        candles: List[Candle] = []
        for row in raw:
            try:
                if isinstance(row, dict):
                    candles.append(Candle(
                        timestamp=int(row.get("time", row.get("timestamp", 0))),
                        open=float(row["open"]), high=float(row["high"]),
                        low=float(row["low"]), close=float(row["close"])))
                elif isinstance(row, (list, tuple)) and len(row) >= 5:
                    # server order: [ts, open, CLOSE, HIGH, LOW]
                    candles.append(Candle(
                        timestamp=int(row[0]), open=float(row[1]),
                        close=float(row[2]), high=float(row[3]),
                        low=float(row[4])))
            except Exception:
                continue
        if not candles:
            return
        # the server may send history newest-first (gaps of -60s) - always
        # normalize to oldest->newest before anything consumes it
        candles.sort(key=lambda c: c.timestamp)
        self.last_data_at = time.time()
        key = f"{asset}_{int(period)}"
        fut = self._candle_waiters.pop(key, None)
        if fut and not fut.done():
            fut.set_result(candles)

    async def _handle_binary(self, b64: str):
        event = None
        if self._pending_bin:
            entry = self._pending_bin[0]
            event = entry[0]
            entry[1] -= 1
            if entry[1] <= 0:
                self._pending_bin.popleft()
        try:
            raw = base64.b64decode(b64)
        except Exception:
            return
        obj = None
        try:
            import msgpack
            obj = msgpack.unpackb(raw, raw=False)
        except ImportError:
            try:
                obj = json.loads(raw.decode("utf-8", "ignore"))
            except Exception:
                obj = None
        except Exception:
            try:
                obj = json.loads(raw.decode("utf-8", "ignore"))
            except Exception:
                obj = None
        if obj is None:
            if self.debug_frames:
                print(f"[bin:{event}] UNDECODED len={len(raw)} "
                      f"hex={raw[:64].hex(' ')}", flush=True)
            return
        if self.debug_frames:
            interesting = ("Order" in str(event) or "profit" in str(obj)
                           or "id" in str(obj)[:40])
            if interesting:
                print(f"[bin:{event}] {str(obj)[:600]}", flush=True)
        await self._route_content(event, obj)

    async def refresh_demo_flag(self) -> bool:
        """Re-read the platform's auth frame from the relay browser.
        Call this after switching demo/live + pressing F5 in the window."""
        if self.mode != "browser" or self._page is None:
            return self.is_demo
        try:
            auth = await self._page.evaluate("window.__po_last_auth")
            if auth:
                payload = json.loads(auth[2:])
                self.is_demo = bool(int(payload[1].get("isDemo", 1)))
        except Exception:
            pass
        return self.is_demo

    # ------------------------------------------------------------ public API

    async def get_balance(self, timeout: float = 10.0) -> float:
        if self._balance > 0 and time.time() - self._balance_at < 60:
            return self._balance
        for _attempt in range(2):
            fut = asyncio.get_event_loop().create_future()
            self._balance_waiters.append(fut)
            try:
                await self._send('42["updateBalance",{}]')
            except POError:
                self._balance_waiters.remove(fut)
                break
            try:
                return await asyncio.wait_for(fut, timeout=timeout)
            except asyncio.TimeoutError:
                if fut in self._balance_waiters:
                    self._balance_waiters.remove(fut)
                continue
        if self._balance > 0:
            return self._balance        # stale is better than dead
        raise POError("Balance request timed out")

    async def get_candles(self, asset: str, period: int = 60,
                          timeout: float = 12.0) -> List[Candle]:
        async with self._chart_lock:
            return await self._get_candles_unlocked(asset, period, timeout)

    async def _get_candles_unlocked(self, asset: str, period: int,
                                   timeout: float) -> List[Candle]:
        key = f"{asset}_{int(period)}"
        fut = asyncio.get_event_loop().create_future()
        self._candle_waiters[key] = fut
        msg = '42["changeSymbol",' + json.dumps(
            {"asset": asset, "period": int(period)}) + "]"
        try:
            await self._send(msg)
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            return []
        finally:
            self._candle_waiters.pop(key, None)

    async def _switch_and_verify_visible_asset(self, asset: str) -> bool:
        """Use the page UI to select `asset`; return True only if the chart
        header visibly identifies that exact pair (including OTC status).

        Deliberately does not use changeSymbol: that protocol request can fetch
        candles without switching the chart visible to the user.
        """
        page = self._page
        target = _normalize_asset_symbol(asset)
        try:
            # Click the current instrument control in the chart toolbar. Match
            # short, visible pair labels and prefer semantic controls near the
            # top of the page; never click a hidden asset-list entry.
            opened = await page.evaluate("""() => {
                const roots = [document];
                document.querySelectorAll('iframe').forEach(f => {
                    try { if (f.contentDocument) roots.push(f.contentDocument); } catch (e) {}
                });
                const visible = el => {
                    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
                    return r.width > 2 && r.height > 2 && s.display !== 'none' &&
                           s.visibility !== 'hidden' && Number(s.opacity || 1) > 0;
                };
                const chartPairLabel = text => {
                    const raw = String(text || '').toUpperCase();
                    const letters = raw.replace(/[^A-Z]/g, '');
                    const base = letters.replace(/OTC/g, '');
                    return base.length === 6 && /^[A-Z]{6}$/.test(base);
                };
                const candidates = [];
                for (const root of roots) {
                    root.querySelectorAll('button,[role="button"],[role="combobox"],'+
                        '[aria-haspopup],[data-asset],[data-symbol],[class*="asset"],'+
                        '[class*="symbol"],[class*="instrument"]').forEach(el => {
                        if (!visible(el)) return;
                        const r = el.getBoundingClientRect();
                        const text = (el.innerText || el.textContent || '').trim();
                        const attrs = [el.getAttribute('aria-label'), el.getAttribute('title'),
                            el.getAttribute('data-asset'), el.getAttribute('data-symbol')].join(' ');
                        if (text.length > 48 || r.y > 300 ||
                            !chartPairLabel(text) && !chartPairLabel(attrs)) return;
                        candidates.push({el, area: r.width * r.height, y: r.y,
                                         semantic: /^(BUTTON)$/.test(el.tagName) ||
                                             el.getAttribute('role') === 'combobox' ||
                                             !!el.getAttribute('aria-haspopup')});
                    });
                }
                candidates.sort((a,b) => (Number(b.semantic)-Number(a.semantic)) ||
                    (a.y-b.y) || (a.area-b.area));
                if (!candidates.length) return false;
                candidates[0].el.click();
                return true;
            }""", target)
            if not opened:
                self.last_screenshot_error = (
                    f"could not locate the visible chart pair control for {target}")
                return False

            await asyncio.sleep(0.6)
            # Find a visible asset-picker search box by accessible label first,
            # then fall back to a visible text input after the picker opens.
            search_index = await page.evaluate("""() => {
                const inputs = [...document.querySelectorAll('input,[role="searchbox"]')];
                const visible = el => {
                    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
                    return r.width > 2 && r.height > 2 && s.display !== 'none' &&
                           s.visibility !== 'hidden';
                };
                const ranked = inputs.filter(visible).map((el, i) => {
                    const label = [el.placeholder, el.getAttribute('aria-label'),
                        el.getAttribute('title'), el.name].join(' ').toLowerCase();
                    return {i, score: /asset|symbol|pair|instrument|search/.test(label) ? 0 : 1};
                }).sort((a,b) => a.score-b.score || a.i-b.i);
                return ranked.length ? ranked[0].i : -1;
            }""")
            if search_index < 0:
                self.last_screenshot_error = (
                    f"opened the asset control but found no visible search field for {target}")
                return False
            wanted_base = target.upper().removesuffix("_OTC")
            wanted_base = re.sub(r"[^A-Z]", "", wanted_base)
            search_terms = [wanted_base]
            if len(wanted_base) == 6:
                search_terms.append(wanted_base[:3] + "/" + wanted_base[3:])
            selected = False
            visible_labels = []
            search_box = page.locator('input:visible, [role="searchbox"]:visible').nth(
                search_index)
            for search_term in dict.fromkeys(search_terms):
                await search_box.fill(search_term)
                await asyncio.sleep(0.55)
                result = await page.evaluate("""(target) => {
                    const wanted = String(target).toUpperCase();
                    const wantedOtc = wanted.endsWith('_OTC');
                    const wantedBase = wanted.replace(/_OTC$/, '').replace(/[^A-Z]/g, '');
                    const visible = el => {
                        const r = el.getBoundingClientRect(), s = getComputedStyle(el);
                        return r.width > 2 && r.height > 2 && s.display !== 'none' &&
                               s.visibility !== 'hidden' && Number(s.opacity || 1) > 0;
                    };
                    const pair = text => {
                        const letters = String(text || '').toUpperCase().replace(/[^A-Z]/g, '');
                        const at = letters.indexOf(wantedBase);
                        if (at < 0) return false;
                        const around = letters.slice(Math.max(0, at - 4),
                            at + wantedBase.length + 12);
                        return /OTC/.test(around) === wantedOtc;
                    };
                    const els = [...document.querySelectorAll(
                        '[role="option"],button,[role="button"],a,li,div,span')];
                    const labels = [];
                    const matches = els.filter(el => {
                        if (!visible(el)) return false;
                        const text = (el.innerText || el.textContent || '').trim();
                        const attrs = [el.getAttribute('aria-label'),el.getAttribute('title'),
                            el.getAttribute('data-asset'),el.getAttribute('data-symbol')].join(' ');
                        const combined = text + ' ' + attrs;
                        const letters = combined.toUpperCase().replace(/[^A-Z]/g, '');
                        if (letters.includes(wantedBase) && labels.length < 8)
                            labels.push(combined.slice(0, 100));
                        return text.length <= 100 &&
                            (pair(text) || pair(attrs) || pair(combined));
                    }).sort((a,b) => {
                        const rank = el => el.getAttribute('role') === 'option' ? 0 :
                            (/^(BUTTON|A|LI)$/.test(el.tagName) ||
                             el.getAttribute('role') === 'button' ? 1 : 2);
                        const ar=a.getBoundingClientRect(), br=b.getBoundingClientRect();
                        return rank(a)-rank(b) || (ar.width*ar.height)-(br.width*br.height);
                    });
                    if (!matches.length) return {selected:false, labels};
                    matches[0].click();
                    return {selected:true, labels};
                }""", target)
                if result:
                    for label in result.get("labels", []):
                        if label not in visible_labels:
                            visible_labels.append(label)
                if result and result.get("selected"):
                    selected = True
                    break
            if not selected:
                self.last_screenshot_error = (
                    f"asset picker did not show a matching visible result for {target}; "
                    f"nearby labels={visible_labels[:5]}")
                return False

            await asyncio.sleep(0.9)
            try:
                await page.keyboard.press('Escape')
            except Exception:
                pass
            await asyncio.sleep(0.4)

            # Verify the post-selection chart control itself, not merely a row
            # in the asset picker or a candle response from the socket.
            verified = await page.evaluate("""(target) => {
                const wanted = String(target).toUpperCase();
                const wantedOtc = wanted.endsWith('_OTC');
                const wantedBase = wanted.replace(/_OTC$/, '').replace(/[^A-Z]/g, '');
                const visible = el => {
                    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
                    return r.width > 2 && r.height > 2 && s.display !== 'none' &&
                           s.visibility !== 'hidden' && Number(s.opacity || 1) > 0;
                };
                const pair = text => {
                    const letters = String(text || '').toUpperCase().replace(/[^A-Z]/g, '');
                    const at = letters.indexOf(wantedBase);
                    if (at < 0) return false;
                    const around = letters.slice(Math.max(0, at - 4),
                        at + wantedBase.length + 12);
                    return /OTC/.test(around) === wantedOtc;
                };
                const nodes = [];
                for (const el of document.querySelectorAll(
                    'button,[role="button"],[role="combobox"],[aria-haspopup],'+
                    '[data-asset],[data-symbol],[class*="asset"],[class*="symbol"],'+
                    '[class*="instrument"]')) {
                    if (!visible(el)) continue;
                    const r = el.getBoundingClientRect();
                    if (r.y > 300 || r.width*r.height > 50000) continue;
                    const text = (el.innerText || el.textContent || '').trim();
                    const attrs = [el.getAttribute('aria-label'),el.getAttribute('title'),
                        el.getAttribute('data-asset'),el.getAttribute('data-symbol')].join(' ');
                    if (text.length <= 48 &&
                        (pair(text) || pair(attrs) || pair(text + ' ' + attrs)))
                        nodes.push(text || attrs);
                }
                return nodes.length ? nodes[0] : null;
            }""", target)
            if not verified:
                self.last_screenshot_error = (
                    f"selection was attempted, but the visible chart label did not verify as {target}")
                return False
            print(f"[po_client] screenshot chart asset verified | {target} | "
                  f"label={verified}", flush=True)
            self.last_screenshot_error = ""
            return True
        except Exception as e:
            self.last_screenshot_error = (
                f"visible-chart switch/verification failed for {target}: {e}")
            return False

    async def capture_trade_screenshot(self, asset: str, direction: str,
                                       request_id: str, period: int = 30) -> Optional[str]:
        """Switch the displayed chart to the traded pair, verify its label,
        and only then save a screenshot. A mismatch fails closed.
        """
        self.last_screenshot_error = ""
        if self.mode != "browser" or self._page is None:
            self.last_screenshot_error = "not using browser transport"
            return None
        async with self._chart_lock:
            if not await self._switch_and_verify_visible_asset(asset):
                print(f"[po_client] screenshot skipped | {self.last_screenshot_error}",
                      flush=True)
                return None
            await asyncio.sleep(0.4)
            os.makedirs("trade_screenshots", exist_ok=True)
            safe_asset = re.sub(r"[^A-Za-z0-9_-]", "_", str(asset))
            safe_dir = re.sub(r"[^A-Za-z0-9_-]", "_", str(direction).lower())
            safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", str(request_id))
            stamp = time.strftime("%Y%m%d_%H%M%S", time.localtime())
            path = os.path.abspath(os.path.join(
                "trade_screenshots",
                f"{stamp}_{safe_asset}_{safe_dir}_{safe_id}.png"))
            await self._page.screenshot(path=path, full_page=False,
                                        animations="disabled")
            return path

    async def place_order(self, asset: str, amount: float, direction: str,
                          duration: int = 60) -> OrderResult:
        """direction: 'CALL' (buy/up) or 'PUT' (sell/down)."""
        if not self.connected:
            raise POError("Not connected")
        action = "call" if direction.upper() == "CALL" else "put"
        # PO expects a small integer requestId (captured from the real
        # platform: "requestId":15803077) and time = duration in SECONDS
        # for optionType 100 (captured: "time":3 -> a 3-second trade).
        req_int = random.randint(10_000_000, 99_999_999)
        req = str(req_int)
        result = OrderResult(request_id=req, asset=asset, amount=amount,
                             direction=direction.upper())
        self.orders[req] = result
        payload = {
            "asset": asset,
            "amount": float(amount),
            "action": action,
            "isDemo": 1 if self.is_demo else 0,
            "requestId": req_int,
            "optionType": 100,
            "time": int(duration),
        }
        fut = asyncio.get_event_loop().create_future()
        self._open_waiters[req] = fut
        await self._send('42["openOrder",' + json.dumps(payload) + "]")
        try:
            await asyncio.wait_for(fut, timeout=20.0)
        except asyncio.TimeoutError:
            self._open_waiters.pop(req, None)
            # do NOT treat as fatal - the order may still be live on the
            # platform (confirmation can arrive late / via binary frames).
            # Caller should watch check_win() for the real result.
            if result.status not in ("WIN", "LOSS", "DRAW"):
                result.status = "UNCONFIRMED"
            return result
        if result.status != "OPEN":
            raise POOrderError(f"Order not opened (status={result.status})")
        return result

    async def check_win(self, request_id: str,
                        timeout: float = 120.0) -> OrderResult:
        result = self.orders.get(request_id)
        if result is None:
            raise POError(f"Unknown order {request_id}")
        start = time.time()
        while time.time() - start < timeout:
            if result.status in ("WIN", "LOSS", "DRAW"):
                return result
            await asyncio.sleep(1.0)
        if result.status not in ("WIN", "LOSS", "DRAW"):
            result.status = "UNKNOWN"   # never clobber a late-arriving result
        return result


async def wait_for_demo(client: "POClient", minutes: int = 3) -> bool:
    """Wait until the relay browser is in DEMO mode. Keeps the window open
    and reminds the user what to do. Returns True if demo confirmed."""
    deadline = time.time() + minutes * 60
    while time.time() < deadline:
        if client.is_demo:
            return True
        await client.refresh_demo_flag()
        if client.is_demo:
            return True
        print("[po_client] LIVE mode detected.", flush=True)
        print("[po_client] In the Chrome window: click the balance box "
              "top-right -> pick DEMO -> press F5.", flush=True)
        print("[po_client] Waiting for demo mode...", flush=True)
        await asyncio.sleep(10)
    await client.refresh_demo_flag()
    return bool(client.is_demo)
