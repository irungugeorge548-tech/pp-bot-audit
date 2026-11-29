"""
test_bot.py v4 - pp MULTI-STRATEGY ENGINE with Guardian (DEMO ONLY).

Strategies (from config.json, exactly as implemented):
  rsi_1m          - 1m RSI(14) extremes: >=70 SELL, <=30 BUY
  trend_scalp_15s - 15s candles, MA6/MA14 crossover (fresh, <=4 candles)
                    + Parabolic SAR (0.02/0.3) confirmation

Guardian (new in v4):
  STOP file          -> create a file named STOP in this folder to halt
  Daily log files    -> log-YYYY-MM-DD.txt mirrors the console
  Daily loss stop    -> halts trading at -$X (asked once, saved)
  Daily trade cap    -> halts trading after N trades (asked once, saved)
  Staleness watchdog -> alerts when market data stops flowing
  Auto daily restart -> clean self-restart at the configured hour
  Telegram link      -> startup/signal/open/close/alerts/night report
  Self-test at boot  -> candle flow + balance verified, reported
  Instance lock      -> refuses a second copy of pp running

Usage:  python test_bot.py            (asks limits on first run)
        python test_bot.py --defaults (no questions, config defaults)
"""

import asyncio
import csv
import json
import os
import sys
import time
from datetime import datetime

import guards
import telegram_notifier as tg
from qx_client import (QXClient as POClient, QXError as POError,
                       QXAuthError as POAuthError,
                       QXOrderError as POOrderError, wait_for_demo)
from rsi import calculate_rsi, sma, parabolic_sar, ma_cross_recent

CONFIG_FILE = "config_qx.json"
TRADE_LOG = "trade_log_qx.csv"
LIMITS_FILE = "limits_qx.txt"
LOCK_FILE = "qx.lock"
MIN_CANDLES = 30

_session = {"start": time.time(), "drops": 0}


def log(msg, daily=None):
    line = f"[{datetime.now():%H:%M:%S}] {msg}"
    print(line, flush=True)
    try:
        with open(f"log-{datetime.now():%Y-%m-%d}.txt", "a",
                  encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load_config():
    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def sanity_check(cfg):
    errors = []
    if not cfg.get("assets"):
        errors.append("config: no assets")
    for sname, scfg in cfg.get("strategies", {}).items():
        if scfg.get("enabled"):
            if float(scfg.get("amount", 0)) <= 0:
                errors.append(f"{sname}: amount must be > 0")
            if int(scfg.get("duration", 0)) < 30:
                errors.append(f"{sname}: duration looks wrong")
    if errors:
        for e in errors:
            log(f"CONFIG ERROR | {e}")
        raise SystemExit(1)


def acquire_lock():
    if os.path.exists(LOCK_FILE):
        try:
            pid = int(open(LOCK_FILE, "r", encoding="utf-8").read().strip())
            try:
                os.kill(pid, 0)
                print(f"pp is already running (PID {pid}). Exiting.")
                sys.exit(1)
            except OSError:
                pass                     # stale lock
        except ValueError:
            pass
    open(LOCK_FILE, "w", encoding="utf-8").write(str(os.getpid()))


def release_lock():
    try:
        os.remove(LOCK_FILE)
    except OSError:
        pass


def load_limits(cfg):
    g = cfg.get("guardian", {})
    if os.path.exists(LIMITS_FILE):
        try:
            return json.load(open(LIMITS_FILE, "r", encoding="utf-8"))
        except Exception:
            pass
    d_loss = g.get("default_daily_loss_limit_usd", 20)
    d_trades = g.get("default_max_trades_per_day", 50)
    if "--defaults" in sys.argv or not sys.stdin.isatty():
        lim = {"daily_loss_limit": d_loss, "max_trades": d_trades}
    else:
        print("=" * 50)
        a = input(f"Daily LOSS limit in USD before halt [{d_loss}]: ").strip()
        b = input(f"Max TRADES per day before halt [{d_trades}]: ").strip()
        lim = {
            "daily_loss_limit": float(a) if a else d_loss,
            "max_trades": int(b) if b else d_trades,
        }
    try:
        json.dump(lim, open(LIMITS_FILE, "w", encoding="utf-8"))
    except Exception:
        pass
    return lim


def log_trade(row):
    new = not os.path.exists(TRADE_LOG)
    with open(TRADE_LOG, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["date", "time", "strategy", "asset", "direction",
                        "amount", "result", "profit", "payout_pct", "detail"])
        w.writerow(row)


# ---------------------------------------------------------------- strategies

def eval_rsi(closed, p):
    closes = [c.close for c in closed]
    rsi_val = calculate_rsi(closes, p["rsi_period"])
    if rsi_val is None:
        return None, None
    if rsi_val >= p["overbought"]:
        return "PUT", f"RSI={rsi_val:.1f}"
    if rsi_val <= p["oversold"]:
        return "CALL", f"RSI={rsi_val:.1f}"
    return None, rsi_val


def eval_trend_scalp(closed, p):
    closes = [c.close for c in closed]
    fast = sma(closes, p["fast_ma"])
    slow = sma(closes, p["slow_ma"])
    sar = parabolic_sar(closed, p["sar_step"], p["sar_max"])
    direction, age = ma_cross_recent(fast, slow, p["freshness_candles"])
    if direction is None:
        return None, None
    i = len(closed) - 1
    c = closed[i]
    if fast[i] is None or slow[i] is None or sar[i] is None:
        return None, None
    if (direction == "DOWN"
            and c.close < slow[i] and fast[i] < slow[i]
            and sar[i] > c.high):
        return "PUT", f"MA{p['fast_ma']}x below MA{p['slow_ma']} " \
                      f"{age}x15s ago; SAR above"
    if (direction == "UP"
            and c.close > slow[i] and fast[i] > slow[i]
            and sar[i] < c.low):
        return "CALL", f"MA{p['fast_ma']}x above MA{p['slow_ma']} " \
                       f"{age}x15s ago; SAR below"
    return None, None


EVALUATORS = {
    "rsi_1m": eval_rsi,
    "trend_scalp_15s": eval_trend_scalp,
}


# ------------------------------------------------------------------- trading

async def run_trade(client, strategy, asset, direction, amount, duration,
                    detail, on_result):
    label = "BUY" if direction == "CALL" else "SELL"
    order = None
    try:
        order = await client.place_order(asset, amount, direction, duration)
        if order.status == "UNCONFIRMED":
            log(f"ORDER UNCONFIRMED | {strategy} | {asset} | "
                f"{label} ${amount} | watching for the result...")
            tg.notify(f"UNCONFIRMED | {strategy} | {asset} | {label} ${amount}")
        else:
            log(f"ORDER OPEN | {strategy} | {asset} | {label} ${amount} "
                f"| id={order.request_id}")
            tg.notify(f"OPEN | {strategy} | {asset} | {label} ${amount} "
                      f"| id={order.request_id}")
        result = await client.check_win(order.request_id,
                                        timeout=duration + 90)
        note = " (late confirm)" if order.status == "UNCONFIRMED" else ""
        log(f"TRADE CLOSE | {strategy} | {asset} | {result.status} "
            f"{result.profit:+.2f}{note}")
        log_trade([f"{datetime.now():%Y-%m-%d}",
                   f"{datetime.now():%H:%M:%S}",
                   strategy, asset, label, amount,
                   result.status, f"{result.profit:+.2f}",
                   f"{result.payout_pct:.0f}", detail])
        on_result(strategy, asset, result)
    except POOrderError as e:
        log(f"ORDER FAILED | {strategy} | {asset} | {e}")
        if REJECT_HOOK:
            try:
                REJECT_HOOK(asset, strategy, str(e))
            except Exception:
                pass
        log_trade([f"{datetime.now():%Y-%m-%d}",
                   f"{datetime.now():%H:%M:%S}",
                   strategy, asset, label, amount, "FAILED", "0.00", "0",
                   detail])
        on_result(strategy, asset, None)
    finally:
        ACTIVE[strategy] = max(0, ACTIVE.get(strategy, 1) - 1)


ACTIVE = {}
REJECT_HOOK = None      # qx engine installs a twin-fallback on rejections


# -------------------------------------------------------------------- guardian

def new_day_state():
    return {"date": datetime.now().strftime("%Y-%m-%d"), "pnl": 0.0,
            "trades": 0, "wins": 0, "losses": 0, "draws": 0,
            "halted": False, "halt_reason": "", "reported": False}


async def guardian_clock(state, limits, cfg, get_client):
    """Night report + daily reset + scheduled auto-restart."""
    g = cfg.get("guardian", {})
    report_hour = int(g.get("night_report_hour", 6))
    restart_hour = int(g.get("auto_restart_hour", 3))
    restart_done = False
    while True:
        await asyncio.sleep(30)
        now = datetime.now()
        if now.strftime("%Y-%m-%d") != state["date"]:
            state.update(new_day_state())
            log("new day - counters reset")
        if now.hour == report_hour and not state["reported"]:
            state["reported"] = True
            dec = state["wins"] + state["losses"]
            wr = f"{state['wins']/dec*100:.0f}%" if dec else "-"
            up = round((time.time() - _session["start"]) / 3600, 1)
            tg.notify(
                f"NIGHT REPORT {state['date']}\n"
                f"uptime {up}h | drops {_session['drops']}\n"
                f"trades {state['trades']} | WR {wr} | "
                f"PnL ${state['pnl']:+.2f}\n"
                f"halted: {state['halted']} {state['halt_reason']}")
            log("night report sent")
        if now.hour == restart_hour and not restart_done:
            restart_done = True
            log(f"scheduled auto-restart ({restart_hour:02d}:00)")
            tg.notify("pp: scheduled restart - back in ~1 minute")
            await asyncio.sleep(3)
            try:
                await get_client().disconnect()
            except Exception:
                pass
            release_lock()
            os.execv(sys.executable, [sys.executable] + sys.argv)
        elif now.hour != restart_hour:
            restart_done = False


async def main():
    cfg = load_config()
    sanity_check(cfg)
    acquire_lock()
    limits = load_limits(cfg)
    strategies = {k: v for k, v in cfg["strategies"].items()
                  if v.get("enabled")}
    state = new_day_state()
    client = POClient()
    tg.configure(cfg.get("telegram", {}))
    tg.start()
    asyncio.create_task(guardian_clock(state, limits, cfg, lambda: client))
    NEWS_EVENTS = (guards.load_news()
                   if cfg.get("news_guard", {}).get("enabled", True)
                   else [])
    remote = {"halted": False}

    def cmd_status():
        dec = state["wins"] + state["losses"]
        wr = f"{state['wins']/dec*100:.0f}%" if dec else "-"
        mode = ("HALTED: " + state["halt_reason"]) if state["halted"] \
               else ("remote-halt ON" if remote["halted"] else "trading")
        return (f"STATUS | {state['date']} | {state['trades']} trades "
                f"(W{state['wins']}/L{state['losses']}/D{state['draws']}) "
                f"| WR {wr} | PnL ${state['pnl']:+.2f} | {mode}")

    def cmd_stop():
        remote["halted"] = True
        return ("Trading halted by you. Watching continues; /start "
                "resumes. Daily caps still apply.")

    def cmd_start():
        remote["halted"] = False
        if state["halted"]:
            return ("Remote halt cleared - but daily caps keep the "
                    "engine halted today.")
        return "Trading resumed."

    def cmd_report():
        return cmd_status()

    tg.register_command("status", cmd_status)
    tg.register_command("stop", cmd_stop)
    tg.register_command("start", cmd_start)
    tg.register_command("report", cmd_report)

    async def _otp_ask():
        return await tg.ask_owner(
            "QUOTEX emailed a login code. Reply here with the digits.",
            validator=lambda t: t.strip().isdigit() and len(t.strip()) >= 4,
            hint="digits only")

    client.otp_provider = _otp_ask

    log("=" * 58)
    log("QX MULTI-STRATEGY ENGINE v4 | GUARDIAN | QUOTEX DEMO ONLY")
    log("strategies: " + ", ".join(strategies))
    uni_cfg = cfg.get("universe", {})
    if uni_cfg.get("enabled"):
        log(f"universe: {uni_cfg.get('types', ['currency'])} >= "
            f"{uni_cfg.get('min_payout', 70)}% payout, "
            f"max {uni_cfg.get('max_assets', 12)} pairs")
    else:
        log("assets: " + str(len(cfg["assets"])) + " currency pairs")
    log(f"limits: daily loss -${limits['daily_loss_limit']} | "
        f"max {limits['max_trades']} trades/day "
        f"(edit via {LIMITS_FILE})")
    log("=" * 58)

    retry_wait = 10
    last_candle_ts = {}
    last_fetch = {}
    locked_until = {}
    last_watchdog_alert = 0.0
    uni = cfg.get("universe", {})
    uni_enabled = bool(uni.get("enabled"))
    uni_min = float(uni.get("min_payout", 70))
    uni_types = uni.get("types", ["currency"])
    uni_max = int(uni.get("max_assets", 12))
    uni_refresh = float(uni.get("refresh_seconds", 300))
    TWIN_CACHE: Dict[str, str] = {}   # base pair -> tradeable twin (""=dark)
    prefer_otc: Dict[str, bool] = {}  # base -> prefer OTC twin (rejection flip)
    assets_pool = list(cfg["assets"])
    last_pool_refresh = 0.0

    def base_of(a: str) -> str:
        return a[:-4] if a.lower().endswith("_otc") else a

    async def resolve_twins():
        """For each base pair pick the tradeable twin: the real-market
        symbol when its market is open, its _otc twin when closed."""
        bases = []
        seeds = list(cfg["assets"])
        if uni_enabled:
            seeds += [x[0] for x in client.get_universe(uni_min, uni_types)]
        for a in seeds:
            b = base_of(a)
            if b not in bases:
                bases.append(b)
            if len(bases) >= max(uni_max, 10):
                break
        for b in bases:
            chosen = ""
            cands = ((b + "_otc", b) if prefer_otc.get(b) else (b, b + "_otc"))
            for cand in cands:
                try:
                    got = await client.get_candles(cand, 60, timeout=10)
                except Exception:
                    got = []
                if len(got) >= MIN_CANDLES:
                    chosen = cand
                    break
            TWIN_CACHE[b] = chosen
        return [a for a in TWIN_CACHE.values() if a]

    def reject_hook(asset, strategy, err):
        """A rejection word that means 'this twin refuses orders'
        (open_time / unexpected / market...) -> prefer the OTHER twin
        for 30 minutes. Self-correcting: if that twin also refuses,
        the hook flips preference back."""
        low = err.lower()
        if any(w in low for w in ("open_time", "unexpected", "market",
                                  "closed")):
            b = base_of(asset)
            prefer_otc[b] = "_otc" not in asset.lower()
            locked_until[(asset, strategy)] = time.time() + 1800
            log(f"REJECT FALLBACK | {asset} refused ({err[:50]}) - "
                f"preferring {'OTC' if prefer_otc[b] else 'real'} "
                f"twin for {b}")

    global REJECT_HOOK
    REJECT_HOOK = reject_hook

    async def refresh_pool():
        nonlocal assets_pool, last_pool_refresh
        last_pool_refresh = time.time()
        if not uni_enabled:
            assets_pool = list(cfg["assets"])
            return
        pool = await resolve_twins()
        if not pool:
            log("UNIVERSE | no tradeable pairs right now (all markets "
                "closed?) - keeping previous pool and watching")
            return
        if pool != assets_pool:
            dark = [b for b, a in TWIN_CACHE.items() if not a]
            log(f"UNIVERSE | trading: " + ", ".join(pool))
            if dark:
                log("UNIVERSE | dark (both twins closed): " + ", ".join(dark))
            tg.notify("QX UNIVERSE | " + ", ".join(pool))

    def on_result(strategy, asset, result):
        if result is None:
            state["trades"] += 1
            return
        state["trades"] += 1
        state["pnl"] += result.profit
        if result.status == "WIN":
            state["wins"] += 1
        elif result.status == "LOSS":
            state["losses"] += 1
        else:
            state["draws"] += 1
        tg.notify(f"CLOSE | {strategy} | {asset} | {result.status} "
                  f"{result.profit:+.2f} | day: {state['trades']} trades, "
                  f"${state['pnl']:+.2f}")
        if not state["halted"]:
            if state["pnl"] <= -abs(limits["daily_loss_limit"]):
                state["halted"] = True
                state["halt_reason"] = "daily loss limit"
                log("HALT | daily loss limit reached")
                tg.notify(f"HALT | daily loss limit "
                          f"-${limits['daily_loss_limit']} reached. "
                          "No new trades until tomorrow. Bot keeps watching.")
            elif state["trades"] >= limits["max_trades"]:
                state["halted"] = True
                state["halt_reason"] = "daily trade cap"
                log("HALT | daily trade cap reached")
                tg.notify(f"HALT | {limits['max_trades']} trades done for "
                          "today. No new trades until tomorrow.")

    try:
        while True:
            try:
                if os.path.exists(cfg.get("guardian", {})
                                  .get("stop_file", "STOP")):
                    log("STOP file found - shutting down gracefully")
                    tg.notify("pp: STOP file - engine halted by user")
                    break

                if not client.connected:
                    log("Connecting...")
                    await client.connect()
                    log("Checking account mode...")
                    if not await wait_for_demo(client, minutes=3):
                        log("Still LIVE after 3 minutes - halting.")
                        tg.notify("pp: could not reach DEMO - halted")
                        break
                    try:
                        bal = await client.get_balance(timeout=15.0)
                    except POError:
                        bal = client._balance
                    log(f"CONNECTED | DEMO | mode={client.mode} | "
                        f"balance=${bal:.2f}")
                    tg.notify(f"pp ONLINE | DEMO | balance ${bal:.2f} | "
                              f"{len(cfg['assets'])} assets | "
                              f"{', '.join(strategies)}")
                    retry_wait = 10

                    # BOOT SELF-TEST: prove candle flow before trusting
                    probe = await client.get_candles("GBPUSD", 60,
                                                     timeout=15.0)
                    if len(probe) >= MIN_CANDLES and bal > 0:
                        log("SELF-TEST PASS | candles + balance OK")
                        tg.notify("pp self-test PASS: candles + balance OK")
                    else:
                        log(f"SELF-TEST WARN | candles={len(probe)} "
                            f"balance={bal:.2f}")
                        tg.notify("pp self-test WARNING: data may be stale")

                if not await client.refresh_demo_flag():
                    log("LIVE MODE detected - bot halted.")
                    tg.notify("pp: LIVE mode detected - halted")
                    break

                # staleness watchdog
                idle = time.time() - getattr(client, "last_data_at", 0)
                wd = int(cfg.get("guardian", {})
                         .get("watchdog_no_data_seconds", 120))
                if client.last_data_at and idle > wd \
                        and time.time() - last_watchdog_alert > 600:
                    last_watchdog_alert = time.time()
                    log(f"WATCHDOG | no market data for {int(idle)}s")
                    tg.notify(f"pp WATCHDOG: no market data for "
                              f"{int(idle)}s - check the Chrome window")

                if uni_enabled and \
                        time.time() - last_pool_refresh > uni_refresh:
                    await refresh_pool()

                for asset in assets_pool:
                    for sname, scfg in strategies.items():
                        period = int(scfg["period"])
                        key = (asset, period)
                        now = time.time()

                        # fetch only when a new candle could exist (0.93)
                        if now - last_fetch.get(key, 0) < period * 0.93:
                            continue
                        candles = await client.get_candles(asset, period)
                        last_fetch[key] = time.time()
                        if len(candles) < MIN_CANDLES:
                            continue

                        closed = candles[:-1]
                        latest = closed[-1].timestamp
                        if latest == last_candle_ts.get(key):
                            continue
                        last_candle_ts[key] = latest

                        direction, info = EVALUATORS[sname](
                            closed, scfg["params"])
                        if sname == "rsi_1m":
                            if direction is None and info is not None:
                                last3 = " ".join(
                                    f"{c.close:.5f}" for c in closed[-3:])
                                log(f"RSI | {asset} | candle {latest} | "
                                    f"RSI={info:.1f} closes={last3}")
                        if direction is None:
                            continue
                        if state["halted"] or remote["halted"]:
                            continue

                        nb = guards.news_block_reason(NEWS_EVENTS, asset)
                        if nb:
                            log(f"SKIP | news | {asset} | {nb}")
                            continue
                        if now < locked_until.get((asset, sname), 0):
                            continue
                        if ACTIVE.get(sname, 0) >= scfg["max_concurrent"]:
                            continue

                        if uni_enabled:
                            p = client.payouts.get(asset, 0.0)
                            if p and p < uni_min:
                                log(f"SKIP | {sname} | {asset} | payout "
                                    f"{p:.0f}% < {uni_min:.0f}%")
                                continue

                        detail = str(info)
                        locked_until[(asset, sname)] = (
                            now + scfg["cooldown_seconds"]
                            + scfg["duration"])
                        ACTIVE[sname] = ACTIVE.get(sname, 0) + 1
                        log(f"SIGNAL | {sname} | {asset} | "
                            f"{'BUY' if direction == 'CALL' else 'SELL'} | "
                            f"{detail}")
                        tg.notify(f"SIGNAL | {sname} | {asset} | "
                                  f"{'BUY' if direction == 'CALL' else 'SELL'} "
                                  f"| {detail}")
                        task = asyncio.create_task(run_trade(
                            client, sname, asset, direction, scfg["amount"],
                            scfg["duration"], detail, on_result))
                        task.add_done_callback(lambda _t: None)

                await asyncio.sleep(cfg["scan_interval_seconds"])

            except POAuthError as e:
                log(f"AUTH FAILED | {e} | retry in 30s")
                _session["drops"] += 1
                await asyncio.sleep(30)
            except (POError, OSError) as e:
                log(f"CONNECTION ISSUE | {e}")
                _session["drops"] += 1
                log(f"Retry in {retry_wait}s...")
                await asyncio.sleep(retry_wait)
                retry_wait = min(retry_wait * 2, 300)
                try:
                    await client.disconnect()
                except Exception:
                    pass
            except KeyboardInterrupt:
                break
            except Exception as e:
                log(f"UNEXPECTED ERROR | {e}")
                await asyncio.sleep(retry_wait)

        log("Bot stopped.")
        tg.notify("pp: engine stopped")
        try:
            await client.disconnect()
        except Exception:
            pass
    finally:
        release_lock()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
