"""
qx_client.py - Quotex client, pp-style BROWSER RELAY. DEMO-FIRST.

Why relay: direct python websockets to Quotex fail intermittently and
hide the charts; the browser never fails and shows everything.

Protocol ported from the TradeQ api (their proven order flow):
  * auth:     42["authorization",{session,isDemo,tournamentId:0,
                                  isFastHistory:true}]
  * balance:  42["balance",{}] + ambient {"balance":x} frames
  * candles:  42["instruments/follow","X"] +
              42["instruments/update",{"asset":"X","period":60}] +
              chart_notification/get -> history/list/v2
              rows are [ts, open, LOW, HIGH, close]  (note the order!)
  * orders:   42["orders/open",{asset,amount,time,action:"call"/"put",
                                 isDemo,tournamentId:0,requestId,optionType}]
              OTC  -> optionType 100, time = duration SECONDS
              live -> optionType 1,   time = expiry epoch (minute-aligned)
  * results:  successopenOrder / failopenOrder; deals carry the truth:
              closePrice==0/None -> PENDING, else final WIN/LOSS/DRAW
"""

import asyncio
import base64
import json
import os
import random
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

BRIDGE_JS = """
window.__po_outbox = [];
window.__po_fills = [];
window.__po_last_auth = null;
window.__po_main = null;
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
        // NOTE: deliberately do NOT touch sock.binaryType - the app's
        // own code may rely on the Blob default; we handle both forms.
        sock.addEventListener('message', function (ev) {
            try {
                var box = window.__po_outbox;
                if (typeof ev.data === 'string') {
                    box.push(ev.data);
                } else if (ev.data instanceof ArrayBuffer) {
                    box.push('[bin] ' + binToB64(ev.data));
                } else if (ev.data instanceof Blob) {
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
    const Osend = WebSocket.prototype.send;
    WebSocket.prototype.send = function (data) {
        try {
            tap(this);
            if (typeof data === 'string') {
                if (data.indexOf('42["authorization"') === 0) {
                    window.__po_last_auth = data;
                    window.__po_main = this;
                }
                if (data.indexOf('"orders/open"') > -1) {
                    window.__po_outbox.push('[sent] ' + data);
                }
            }
        } catch (e) {}
        return Osend.apply(this, arguments);
    };
    const Oael = WebSocket.prototype.addEventListener;
    WebSocket.prototype.addEventListener = function (type, fn, opts) {
        try { if (type === 'message') tap(this); } catch (e) {}
        return Oael.apply(this, arguments);
    };
    window.__po_send = function (msg) {
        try {
            var s = window.__po_main;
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


class QXError(Exception):
    pass


class QXAuthError(QXError):
    pass


class QXOrderError(QXError):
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
    status: str = "PENDING"    # PENDING -> OPEN/UNCONFIRMED -> WIN/LOSS/DRAW
    profit: float = 0.0
    payout_pct: float = 0.0


def parse_auth(auth: str):
    """(is_demo, session) from a 42["authorization",...] frame."""
    try:
        payload = json.loads(auth[2:])
        a = payload[1]
        return bool(int(a.get("isDemo", 1))), a.get("session", "")
    except Exception:
        return None, ""


def _qx_expiry_epoch(now_ts: int, duration: int) -> int:
    """Quotex live-market expiry: minute-aligned, 30s rounding shift."""
    from datetime import datetime, timedelta
    now = datetime.fromtimestamp(now_ts)
    shift = 1 if now.second >= 30 else 0
    mins = max(int((duration + 59) // 60), 1)
    base = now.replace(second=0, microsecond=0) + timedelta(
        minutes=shift + mins)
    return int(base.timestamp())


class QXClient:
    def __init__(self, uid: int = 0, profile_dir: str = "qx_profile",
                 debug_frames: bool = False):
        self.debug_frames = debug_frames
        self._frame_types: Dict[str, int] = {}
        self._debug_until: float = 0.0
        self.uid = uid
        self.profile_dir = profile_dir
        self.is_demo = True
        self.session = ""
        self.mode = "browser"
        self._pw = None
        self._bctx = None
        self._page = None
        self._pump_task: Optional[asyncio.Task] = None
        self._ping_task: Optional[asyncio.Task] = None
        self._balance: float = 0.0
        self._balance_at: float = 0.0
        self._balance_waiters: List[asyncio.Future] = []
        self._candle_waiters: Dict[str, asyncio.Future] = {}
        self._open_waiters: Dict[str, asyncio.Future] = {}
        self.orders: Dict[str, OrderResult] = {}
        self._server_to_req: Dict[str, str] = {}
        self.live_ticks: Dict[str, float] = {}
        self.payouts: Dict[str, float] = {}
        self.asset_types: Dict[str, str] = {}
        self.last_data_at: float = 0.0
        self.frame_count = 0
        self.otp_provider = None   # async callable -> code string
        self.connected = False

    # ------------------------------------------------------------ transport

    async def _send(self, message: str):
        if self._page is None:
            raise QXError("Not connected")
        try:
            ok = await self._page.evaluate("m => window.__po_send(m)",
                                           message)
        except Exception as e:
            raise QXError(f"browser send failed (navigation?): {e}")
        if not ok:
            raise QXError("browser socket not ready (page closed?)")

    async def connect(self, login_timeout: float = 300.0) -> bool:
        from playwright.async_api import async_playwright
        print("[qx_client] browser relay v2.1 (otp relay) - "
              "starting Chrome...", flush=True)
        self._pw = await async_playwright().start()
        self._bctx = await self._pw.chromium.launch_persistent_context(
            user_data_dir=self.profile_dir,
            headless=False,
            args=["--window-size=900,700",
                  "--disable-blink-features=AutomationControlled",
                  "--no-default-browser-check",
                  "--no-first-run",
                  "--disable-backgrounding-occluded-windows",
                  "--disable-background-timer-throttling",
                  "--disable-renderer-backgrounding",
                  "--disable-features=CalculateNativeWinOcclusion"],
            viewport={"width": 900, "height": 700},
        )
        page = self._bctx.pages[0] if self._bctx.pages \
            else await self._bctx.new_page()
        self._page = page
        await page.add_init_script(BRIDGE_JS)
        try:
            # go straight to the terminal (the proven TradeQ path);
            # redirects to sign-in if the profile is logged out
            await page.goto("https://quotex.com/en/demo-trade",
                            wait_until="domcontentloaded", timeout=60000)
        except Exception as e:
            raise QXAuthError(f"could not load quotex.com: {e}")

        # Cloudflare interstitial: wait for it to clear (visible + patient)
        for _ in range(30):
            try:
                html = await page.content()
            except Exception:
                html = ""
            low = html.lower()
            if ("just a moment" in low or "security verification" in low
                    or "verify you are human" in low
                    or "performing security" in low):
                print("[qx_client] Cloudflare check detected - waiting "
                      "for it to clear...", flush=True)
                await page.wait_for_timeout(3000)
            else:
                break

        # auto-pilot: if the terminal opened in REAL, try the practice
        # toggle ourselves (dom-walk, verified through the auth frame)
        await self._auto_pilot_demo(page)

        auth = None
        deadline = time.time() + login_timeout
        warned = False
        otp_asked = False
        while time.time() < deadline:
            try:
                auth = await page.evaluate("window.__po_last_auth")
            except Exception:
                auth = None
            if auth:
                break
            if (not otp_asked and self.otp_provider is not None
                    and await self.otp_pending()):
                otp_asked = True
                print("[qx_client] email code required - asking owner "
                      "via Telegram", flush=True)
                try:
                    code = await self.otp_provider()
                    await self.otp_submit(code.strip())
                    print("[qx_client] code submitted", flush=True)
                    deadline = time.time() + 240
                    otp_asked = False   # allow re-ask if wrong
                    continue
                except Exception as oe:
                    print(f"[qx_client] otp relay failed: {oe}",
                          flush=True)
            if not warned:
                warned = True
                print("[qx_client] waiting for login in the Chrome "
                      "window...", flush=True)
            await asyncio.sleep(2)
        if not auth:
            raise QXAuthError(
                "timed out waiting for the Quotex terminal - log in "
                "there, then it continues by itself")

        demo, session = parse_auth(auth)
        if demo is not None:
            self.is_demo = demo
        self.session = session
        self.connected = True
        if self.debug_frames:
            self._debug_until = time.time() + 40
            print("[qx_client] frame trace ON (40s)", flush=True)
        self._pump_task = asyncio.create_task(self._pump())
        self._ping_task = asyncio.create_task(self._ping_loop())
        try:
            await self.get_balance(timeout=30.0)
        except QXError as e:
            print(f"[qx_client] balance not ready yet ({e}) - continuing",
                  flush=True)
        top = sorted(self._frame_types.items(),
                     key=lambda kv: -kv[1])[:12]
        print(f"[qx_client] relay up | demo={self.is_demo} "
              f"| balance=${self._balance:.2f} "
              f"(frames so far: {self.frame_count})", flush=True)
        print("[qx_client] top incoming frame types:", flush=True)
        for k, n in top:
            print(f"    {n:>5}x  {k}", flush=True)
        return True

    async def otp_pending(self) -> bool:
        """True if the page is sitting on an email-code screen."""
        if self._page is None:
            return False
        try:
            low = (await self._page.content()).lower()
        except Exception:
            return False
        return any(k in low for k in (
            "verification code", "code from the email",
            "confirm the code", "enter the code", "email code"))

    async def otp_submit(self, code: str) -> bool:
        """Fill the code input(s) and press the primary button."""
        if self._page is None:
            return False
        try:
            return bool(await self._page.evaluate(
                """(code) => {
                    const vis = (el) => {
                        const r = el.getBoundingClientRect();
                        const s = getComputedStyle(el);
                        return r.width > 2 && r.height > 2 &&
                               s.visibility !== 'hidden' &&
                               s.display !== 'none';
                    };
                    const inputs = Array.from(
                        document.querySelectorAll('input')).filter(vis);
                    let filled = false;
                    const setter = Object.getOwnPropertyDescriptor(
                        window.HTMLInputElement.prototype, 'value').set;
                    for (const i of inputs) {
                        const meta = (i.placeholder || '') + ' ' +
                                     (i.name || '') + ' ' + (i.type || '');
                        if (/code|otp|confirm/i.test(meta) ||
                                (i.type === 'tel' && i.maxLength >= 4) ||
                                i.maxLength === 6) {
                            setter.call(i, code);
                            i.dispatchEvent(new Event('input',
                                {bubbles: true}));
                            i.dispatchEvent(new Event('change',
                                {bubbles: true}));
                            filled = true;
                        }
                    }
                    if (filled) {
                        const btns = Array.from(document.querySelectorAll(
                            'button, [role="button"]')).filter(vis);
                        const go = btns.find((b) =>
                            /confirm|verify|login|submit|next|ok/i.test(
                                (b.textContent || '').trim())) ||
                            btns[0];
                        if (go) { go.click(); return true; }
                    }
                    return filled;
                }""", code))
        except Exception:
            return False

    async def _auto_pilot_demo(self, page):
        """If the terminal is LIVE, click the practice/demo toggle."""
        try:
            for idx in range(6):
                try:
                    auth = await page.evaluate("window.__po_last_auth")
                    demo, _ = parse_auth(auth) if auth else (None, "")
                except Exception:
                    demo = None
                if demo:
                    return True
                for want in ("practice account", "demo", "practice"):
                    desc = await self._click_dom_match(page, want, 0)
                    if desc:
                        print(f"[qx_client] auto-pilot: clicked {desc} "
                              f"[{want}]", flush=True)
                        await page.wait_for_timeout(3000)
                        break
                await page.wait_for_timeout(2500)
        except Exception as e:
            print(f"[qx_client] auto-pilot note: {e}", flush=True)
        return False

    async def _click_dom_match(self, page, want, idx):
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
                            'button, a, [role="button"], li, div, span, label'
                        ).forEach((el) => {
                            if (!vis(el) || !hit(el)) return;
                            if ((el.textContent || '').trim().length > 60)
                                return;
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

    async def _pump(self):
        fails = 0
        while self.connected and self._page is not None:
            try:
                msgs = await self._page.evaluate(
                    "() => window.__po_drain_async()")
                fails = 0
                for m in msgs:
                    if m is None:
                        continue
                    await self._route(m)
            except Exception:
                fails += 1
                if fails > 20:
                    self.connected = False
                    break
            await asyncio.sleep(0.2)

    async def _ping_loop(self):
        while self.connected:
            try:
                await self._send('2')
            except Exception:
                break
            await asyncio.sleep(25)

    async def disconnect(self):
        self.connected = False
        for task in (self._pump_task, self._ping_task):
            if task:
                task.cancel()
        self._pump_task = self._ping_task = None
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

    # -------------------------------------------------------------- routing

    async def _route(self, msg: str):
        if not msg:
            return
        self.frame_count += 1
        key = msg[:26]
        self._frame_types[key] = self._frame_types.get(key, 0) + 1
        if self.debug_frames and time.time() < self._debug_until \
                and "quotes/stream" not in msg \
                and "depth/change" not in msg:
            print(f"[qx-frame] {msg[:220]}", flush=True)
        if "\x1e" in msg:
            for part in msg.split("\x1e"):
                await self._route(part)
            return
        if msg in ("2", "3", "40"):
            if msg == "2":
                try:
                    await self._send("3")
                except Exception:
                    pass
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
        if msg.startswith("[bin] "):
            await self._handle_binary(msg[6:])
            return
        if msg.startswith("42"):
            if "NotAuthorized" in msg:
                self.connected = False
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

    async def _on_event(self, event: str, payload: Any):
        if event in ("authorization", "authenticated", "successauth"):
            demo, session = parse_auth('42' + json.dumps(["authorization", payload])) \
                if isinstance(payload, dict) and "session" in payload else (None, "")
            if demo is not None:
                self.is_demo = demo
            self._scan_balance(payload)
        elif event in ("balance", "balance_data", "balance_updated",
                       "successupdateBalance"):
            self._scan_balance(payload)
        elif event == "successopenOrder":
            self._on_opened(payload)
        elif event == "failopenOrder":
            self._on_failed(payload)
        elif event in ("history/list/v2", "candles_received",
                       "updateHistoryNew", "updateStream"):
            self._on_candles(payload)
        elif event == "successcloseOrder":
            await self._route_content(event, payload)
        elif event in ("instruments/list", "assets_list"):
            self._on_assets(payload)
        self._scan_balance(payload)
        self._scan_closed(payload)

    async def _route_content(self, event, obj):
        if isinstance(obj, dict):
            self._scan_balance(obj)
            if "error" in obj and "requestId" in obj:
                self._on_failed(obj)
                return
            deals = obj.get("deals")
            if isinstance(deals, list) and deals:
                await self._route_content(event, deals)
                return
            is_deal = ("id" in obj
                       and ("openTime" in obj or "openTimestamp" in obj
                            or "openPrice" in obj))
            if is_deal and obj.get("profit") is not None:
                if obj.get("closePrice") in (0, None):
                    self._on_opened(obj)
                else:
                    self._scan_closed(obj)
            if (obj.get("asset") or obj.get("symbol")) is not None and \
                    ("history" in obj or "candles" in obj
                     or obj.get("period") is not None):
                self._on_candles(obj)
            return
        if isinstance(obj, list):
            if all(isinstance(d, dict) for d in obj):
                for d in obj:
                    await self._route_content(event, d)
                return
            # quotes/stream: [["EURUSD", ts, price, flag], ...] (len 3-4)
            if obj and all(isinstance(r, (list, tuple)) and len(r) in (3, 4)
                           and isinstance(r[0], str)
                           and isinstance(r[1], (int, float))
                           for r in obj[:5]):
                for r in obj:
                    try:
                        sym = r[0].replace("_OTC", "_otc")
                        self.live_ticks[sym] = float(r[2])
                        self.last_data_at = time.time()
                    except Exception:
                        pass
                return
            # instruments/list rows: [368,"ATOUSD_otc","Cosmos (OTC)",
            #   "cryptocurrency",4,84,60,30,3,1,0,0,...]  type idx 3,
            #   payout idx 5 - per-row tolerant parsing
            if obj and all(isinstance(r, (list, tuple)) and len(r) >= 6
                           and isinstance(r[1], str)
                           and isinstance(r[3], str)
                           for r in obj[:5]):
                for r in obj:
                    try:
                        payout = r[5] if isinstance(r[5], (int, float)) else 0
                        sym = r[1].lstrip("#").replace("_OTC", "_otc")
                        if payout > 0:
                            self.payouts[sym] = float(payout)
                        self.asset_types[sym] = str(r[3])
                        self.last_data_at = time.time()
                    except Exception:
                        continue
                return
            # OHLC candle rows: [ts, open, low, high, close]
            if obj and all(isinstance(r, (list, tuple)) and len(r) >= 5
                           and isinstance(r[0], (int, float))
                           for r in obj[:5]):
                self._on_candle_rows(obj)
                return
            # tick-history rows: [ts, price, flag] -> 1s synthetic bars so
            # the waiting request at least gets SOMETHING to aggregate
            if obj and all(isinstance(r, (list, tuple)) and len(r) == 3
                           and isinstance(r[0], (int, float))
                           for r in obj[:5]):
                self._on_tick_rows(obj)

    def _on_assets(self, payload):
        rows = payload if isinstance(payload, list) \
            else payload.get("assets") or payload.get("list") or []
        for r in rows:
            try:
                if not (isinstance(r, (list, tuple)) and len(r) > 5):
                    continue
                sym = str(r[1]).lstrip("#").replace("_OTC", "_otc")
                payout = float(r[5] or 0)
                if payout > 0:
                    self.payouts[sym] = payout
                if len(r) > 3:
                    self.asset_types[sym] = str(r[3])
            except Exception:
                continue

    def _scan_balance(self, payload):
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

    def _scan_closed(self, payload):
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
            result.server_id = server_id or result.server_id
            try:
                pct = deal.get("percentProfit") or deal.get("payout")
                if pct:
                    result.payout_pct = float(pct)
                    self.payouts[result.asset] = result.payout_pct
            except Exception:
                pass
            if profit > 0:
                result.status = "WIN"
            elif profit < 0:
                result.status = "LOSS"
            else:
                result.status = "DRAW"

    def _on_opened(self, payload):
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

    def _on_failed(self, payload):
        req = ""
        if isinstance(payload, dict):
            req = str(payload.get("requestId") or "")
        if not req and len(self._open_waiters) == 1:
            req = next(iter(self._open_waiters))
        fut = self._open_waiters.pop(req, None)
        if fut and not fut.done():
            fut.set_exception(QXOrderError(f"Order rejected: {payload}"))

    # -------------------------------------------------------------- candles

    def _on_tick_rows(self, rows):
        """List-shaped tick rows [ts, price, flag] with no period context -
        deliver as 1-second bars to whatever is waiting."""
        candles = []
        for r in sorted(rows, key=lambda x: float(x[0])):
            try:
                ts = int(float(r[0]))
                p = float(r[1])
                candles.append(Candle(ts, p, p, p, p))
            except Exception:
                continue
        if candles:
            self.last_data_at = time.time()
            if self._candle_waiters:
                key, fut = next(iter(self._candle_waiters.items()))
                self._candle_waiters.pop(key, None)
                if not fut.done():
                    fut.set_result(candles)

    def _ticks_to_candles(self, rows, period):
        """Aggregate tick rows [ts, price, flag] into period OHLC candles."""
        buckets: Dict[int, list] = {}
        for r in rows:
            try:
                ts = int(float(r[0]))
                price = float(r[1])
            except Exception:
                continue
            b = ts - (ts % int(period))
            o = buckets.setdefault(b, [price, price, price, price])
            o[1] = max(o[1], price)
            o[2] = min(o[2], price)
            o[3] = price
        return [Candle(ts, o[0], o[1], o[2], o[3])
                for ts, o in sorted(buckets.items())]

    def _on_candles(self, payload):
        if isinstance(payload, list):
            self._on_candle_rows(payload)
            return
        if not isinstance(payload, dict):
            return
        asset = payload.get("asset") or payload.get("symbol")
        period = payload.get("period") or payload.get("timeframe")
        raw = list(payload.get("candles") or payload.get("history") or [])
        if asset is None or period is None:
            return
        if raw and not isinstance(raw[0], dict) and len(raw[0]) == 3:
            # tick history [ts, price, flag] -> aggregate to OHLC candles
            candles = self._ticks_to_candles(raw, int(period))
        else:
            candles = []
            for row in raw:
                try:
                    if isinstance(row, dict):
                        candles.append(Candle(
                            int(row.get("time", row.get("timestamp", 0))),
                            float(row["open"]), float(row["high"]),
                            float(row["low"]), float(row["close"])))
                    elif len(row) >= 5:
                        o = float(row[1])
                        lo = min(float(row[2]), float(row[3]))
                        hi = max(float(row[2]), float(row[3]))
                        candles.append(Candle(int(row[0]), o, hi, lo,
                                              float(row[4])))
                except Exception:
                    continue
        self._deliver_candles(str(asset).replace("_OTC", "_otc"),
                              int(period), candles)

    def _on_candle_rows(self, rows):
        candles = []
        for row in rows:
            try:
                if isinstance(row, dict):
                    candles.append(Candle(
                        int(row.get("time", row.get("timestamp", 0))),
                        float(row["open"]), float(row["high"]),
                        float(row["low"]), float(row["close"])))
                elif len(row) >= 5:
                    o = float(row[1])
                    lo = min(float(row[2]), float(row[3]))
                    hi = max(float(row[2]), float(row[3]))
                    candles.append(Candle(int(row[0]), o, hi, lo,
                                          float(row[4])))
            except Exception:
                continue
        if not candles:
            return
        self.last_data_at = time.time()
        # rows may be newest-first; deliver sorted ascending
        candles.sort(key=lambda c: c.timestamp)
        # resolve the newest pending waiter (single-chart relay)
        if self._candle_waiters:
            key, fut = next(iter(self._candle_waiters.items()))
            self._candle_waiters.pop(key, None)
            if not fut.done():
                fut.set_result(candles)

    def _deliver_candles(self, asset, period, candles):
        if not candles:
            return
        self.last_data_at = time.time()
        candles.sort(key=lambda c: c.timestamp)
        key = f"{asset}_{period}"
        fut = self._candle_waiters.pop(key, None)
        if fut and not fut.done():
            fut.set_result(candles)

    async def _handle_binary(self, b64: str):
        try:
            raw = base64.b64decode(b64)
        except Exception:
            return
        obj = None
        # Quotex attachments are PLAIN JSON TEXT prefixed by a raw
        # engine.io packet-type byte (\x04) - strip leading control
        # bytes, then JSON first (msgpack-first would partially parse
        # JSON bytes into garbage without raising).
        i = 0
        while i < len(raw) and raw[i] < 0x20:
            i += 1
        body = raw[i:]
        try:
            obj = json.loads(body.decode("utf-8", "ignore"))
        except Exception:
            try:
                import msgpack
                obj = msgpack.unpackb(body, raw=False)
            except Exception:
                obj = None
        if obj is not None:
            await self._route_content(None, obj)

    # ----------------------------------------------------------------- api

    async def get_balance(self, timeout: float = 10.0) -> float:
        if self._balance > 0 and time.time() - self._balance_at < 60:
            return self._balance
        for _attempt in range(2):
            fut = asyncio.get_event_loop().create_future()
            self._balance_waiters.append(fut)
            try:
                await self._send('42["balance",{}]')
            except QXError:
                self._balance_waiters.remove(fut)
                break
            try:
                return await asyncio.wait_for(fut, timeout=timeout)
            except asyncio.TimeoutError:
                if fut in self._balance_waiters:
                    self._balance_waiters.remove(fut)
                continue
        if self._balance > 0:
            return self._balance
        raise QXError("Balance request timed out")

    async def get_candles(self, asset: str, period: int = 60,
                          timeout: float = 15.0) -> List[Candle]:
        key = f"{asset}_{int(period)}"
        fut = asyncio.get_event_loop().create_future()
        self._candle_waiters[key] = fut
        try:
            await self._send(f'42["instruments/follow","{asset}"]')
            await self._send('42["instruments/update",' + json.dumps(
                {"asset": asset, "period": int(period)}) + "]")
            await self._send('42["chart_notification/get",' + json.dumps(
                {"asset": asset, "version": "1.0.0"}) + "]")
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            return []
        finally:
            self._candle_waiters.pop(key, None)

    async def place_order(self, asset: str, amount: float, direction: str,
                          duration: int = 60) -> OrderResult:
        if not self.connected:
            raise QXError("Not connected")
        action = "call" if direction.upper() == "CALL" else "put"
        req_int = int(time.time())          # epoch SECONDS (captured)
        req = str(req_int)
        # CAPTURED FROM THE LIVE PLATFORM (v1.8.1 sent-frame echo):
        # {"asset":"GBPUSD","amount":10,"time":60,"action":"call",
        #  "isDemo":1,"tournamentId":0,"requestId":1793208349,
        #  "optionType":100}
        # -> time = duration SECONDS; requestId = epoch SECONDS (a
        #    millis requestId reads as year 58765 -> "open_time").
        # The UI sent optionType 100 even for NON-OTC GBPUSD - the
        # platform no longer distinguishes. ALL rejections so far were
        # on OTC pairs, so assets are probed non-OTC first by the test.
        option_type = 100
        time_field = int(duration)
        result = OrderResult(request_id=req, asset=asset, amount=amount,
                             direction=direction.upper())
        self.orders[req] = result
        payload = {
            "asset": asset,
            "amount": int(amount) if float(amount) == int(amount)
                      else float(amount),
            "time": time_field,
            "action": action,
            "isDemo": 1 if self.is_demo else 0,
            "tournamentId": 0,
            "requestId": req_int,
            "optionType": option_type,
        }
        fut = asyncio.get_event_loop().create_future()
        self._open_waiters[req] = fut
        # TradeQ order ritual: subscribe to the asset BEFORE opening,
        # else the server silently drops the order (the exact failure
        # this test exists to catch)
        try:
            await self._send(f'42["instruments/follow","{asset}"]')
            await self._send('42["instruments/update",' + json.dumps(
                {"asset": asset, "period": 60}) + "]")
            await self._send('42["tick"]')
        except Exception:
            pass
        frame = '42["orders/open",' + json.dumps(payload) + "]"
        print(f"[qx_client] order sent: {frame[:180]}", flush=True)
        await self._send(frame)
        try:
            await asyncio.wait_for(fut, timeout=20.0)
        except asyncio.TimeoutError:
            self._open_waiters.pop(req, None)
            if result.status not in ("WIN", "LOSS", "DRAW"):
                result.status = "UNCONFIRMED"
            return result
        if result.status != "OPEN":
            raise QXOrderError(f"Order not opened (status={result.status})")
        return result

    async def check_win(self, request_id: str,
                        timeout: float = 120.0) -> OrderResult:
        result = self.orders.get(request_id)
        if result is None:
            raise QXError(f"Unknown order {request_id}")
        start = time.time()
        while time.time() - start < timeout:
            if result.status in ("WIN", "LOSS", "DRAW"):
                return result
            await asyncio.sleep(1.0)
        if result.status not in ("WIN", "LOSS", "DRAW"):
            result.status = "UNKNOWN"
        return result

    def get_universe(self, min_payout=0.0, types=None):
        out = []
        for asset, payout in self.payouts.items():
            t = self.asset_types.get(asset, "")
            if types and t not in types:
                continue
            if payout >= min_payout:
                out.append((asset, payout, t))
        out.sort(key=lambda x: -x[1])
        return out

    async def refresh_demo_flag(self) -> bool:
        if self._page is None:
            return self.is_demo
        try:
            auth = await self._page.evaluate("window.__po_last_auth")
            if auth:
                demo, _ = parse_auth(auth)
                if demo is not None:
                    self.is_demo = demo
        except Exception:
            pass
        return self.is_demo


async def wait_for_demo(client: "QXClient", minutes: int = 3) -> bool:
    deadline = time.time() + minutes * 60
    while time.time() < deadline:
        if client.is_demo:
            return True
        await client.refresh_demo_flag()
        if client.is_demo:
            return True
        print("[qx_client] LIVE mode detected.", flush=True)
        print("[qx_client] Chrome window: switch to the PRACTICE/demo "
              "account, the bot picks it up.", flush=True)
        await asyncio.sleep(10)
    await client.refresh_demo_flag()
    return bool(client.is_demo)
