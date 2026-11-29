"""
test_bot.py v4 - pp MULTI-STRATEGY ENGINE with Guardian (DEMO ONLY).
Pocket Option only.
Strategy 1 only: Stochastic + ZigZag + Keltner (2-min)
Each strategy fetches its own candles.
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
from po_client_video import (POClient, POError, POAuthError, POOrderError,
                             wait_for_demo)
from video_reversal_strategy import VideoReversalStrategy, VideoReversalConfig
from rsi import (calculate_rsi, sma, parabolic_sar, ma_cross_recent,
                 ema, rsi, macd, stochastic, awesome_oscillator, aroon,
                 vortex, keltner_channel, momentum, cci)

CONFIG_FILE = "config_video_strategy.json"
TRADE_LOG = "trade_log.csv"
LIMITS_FILE = "limits.txt"
LOCK_FILE = "pp.lock"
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



def log_candle_pull(strategy, asset, period, num_candles, timestamp):
    """Log every candle pull to a dedicated file."""
    line = f"[{datetime.now():%H:%M:%S}] {strategy} | {asset} | period={period} | candles={num_candles} | ts={timestamp}"
    try:
        with open(f"candle_pulls_{datetime.now():%Y-%m-%d}.txt", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load_config():
    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def sanity_check(cfg):
    errors = []
    if not cfg.get("assets") and not cfg.get("universe", {}).get("enabled"):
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
                pass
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
        try:
            screenshot_path = await client.capture_trade_screenshot(
                asset, direction, order.request_id, period=30)
            if screenshot_path:
                log(f"TRADE SCREENSHOT | {strategy} | {asset} | "
                    f"{screenshot_path}")
            else:
                reason = (getattr(client, "last_screenshot_error", "")
                          or "no screenshot returned")
                log(f"TRADE SCREENSHOT SKIPPED | {strategy} | {asset} | "
                    f"{reason}")
        except Exception as screenshot_error:
            log(f"TRADE SCREENSHOT FAILED | {strategy} | {asset} | "
                f"{screenshot_error}")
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
        log_trade([f"{datetime.now():%Y-%m-%d}",
                   f"{datetime.now():%H:%M:%S}",
                   strategy, asset, label, amount, "FAILED", "0.00", "0",
                   detail])
        on_result(strategy, asset, None)
    finally:
        ACTIVE[strategy] = max(0, ACTIVE.get(strategy, 1) - 1)


ACTIVE = {}


# -------------------------------------------------------------------- guardian

def new_day_state():
    return {"date": datetime.now().strftime("%Y-%m-%d"), "pnl": 0.0,
            "trades": 0, "wins": 0, "losses": 0, "draws": 0,
            "halted": False, "halt_reason": "", "reported": False}


async def guardian_clock(state, limits, cfg, get_client):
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
    if "video_reversal_2m" not in strategies:
        raise SystemExit("Enable video_reversal_2m in config_video_strategy.json")
    unsupported = set(strategies) - {"video_reversal_2m"}
    if unsupported:
        raise SystemExit("This update currently supports video_reversal_2m only; "
                         "other enabled strategies: " + ", ".join(sorted(unsupported)))
    video_scfg = strategies["video_reversal_2m"]
    video_period = int(video_scfg["period"])
    video_duration = int(video_scfg["duration"])
    if video_period != 30 or video_duration != 120:
        raise SystemExit("video_reversal_2m requires period=30 and duration=120")
    raw_params = dict(video_scfg.get("params", {}))
    valid_params = set(VideoReversalConfig.__dataclass_fields__)
    video_params = {k: v for k, v in raw_params.items() if k in valid_params}
    video_params.pop("candle_period_seconds", None)
    video_params.pop("expiry_seconds", None)
    video_engine = VideoReversalStrategy(VideoReversalConfig(
        candle_period_seconds=video_period,
        expiry_seconds=video_duration,
        **video_params))
    state = new_day_state()
    client = POClient("")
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

    log("=" * 58)
    log("PP MULTI-STRATEGY ENGINE v4 | GUARDIAN | DEMO ONLY")
    log("strategies: " + ", ".join(strategies))
    uni_cfg = cfg.get("universe", {})
    if uni_cfg.get("enabled"):
        max_assets = uni_cfg.get("max_assets")
        cap_label = (f"max {max_assets} pairs" if max_assets
                     else "no asset-count cap")
        configured_min = float(uni_cfg.get("min_payout", 70))
        payout_label = (f">={configured_min:.0f}% payout"
                        if configured_min > 0 else "no payout filter")
        log(f"universe: {uni_cfg.get('types', ['currency'])}, "
            f"{payout_label}, {cap_label}")
    else:
        log("assets: " + str(len(cfg["assets"])) + " currency pairs")
    log(f"limits: daily loss -${limits['daily_loss_limit']} | "
        f"max {limits['max_trades']} trades/day "
        f"(edit via {LIMITS_FILE})")
    log("=" * 58)

    retry_wait = 10
    last_candle_ts = {}
    last_eval_reason = {}
    candle_cache = {}
    last_fetch = {}
    locked_until = {}
    last_watchdog_alert = 0.0
    uni = cfg.get("universe", {})
    uni_enabled = bool(uni.get("enabled"))
    uni_min = float(uni.get("min_payout", 70))
    uni_types = uni.get("types", ["currency"])
    raw_uni_max = uni.get("max_assets")
    uni_max = int(raw_uni_max) if raw_uni_max else None
    uni_refresh = float(uni.get("refresh_seconds", 300))
    assets_pool = list(cfg.get("assets") or [])
    last_pool_refresh = 0.0

    def refresh_pool():
        nonlocal assets_pool, last_pool_refresh
        last_pool_refresh = time.time()
        if not uni_enabled:
            assets_pool = list(cfg.get("assets") or [])
            return
        cands = client.get_universe(uni_min, uni_types)
        pool = [a for a, payout, _t in cands if payout >= uni_min]
        if uni_max is not None:
            pool = pool[:uni_max]
        if not pool:
            log("UNIVERSE | no currency assets reported - "
                "no assets will be scanned; retrying shortly")
            assets_pool = []
            last_pool_refresh = time.time() - max(0, uni_refresh - 15)
            return
        if pool != assets_pool:
            selection = (f"selected {len(pool)} currency assets with no payout filter: "
                         if uni_min <= 0 else
                         f"selected {len(pool)} currency assets >= {uni_min:.0f}%: ")
            log("UNIVERSE | " + selection + ", ".join(pool))
            tg.notify("UNIVERSE update | " + selection + ", ".join(pool))
        assets_pool = pool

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
                    asset_mode = ("dynamic currency universe" if
                                  cfg.get("universe", {}).get("enabled")
                                  else f"{len(cfg.get('assets') or [])} assets")
                    tg.notify(f"pp ONLINE | DEMO | balance ${bal:.2f} | "
                              f"{asset_mode} | "
                              f"{', '.join(strategies)}")
                    retry_wait = 10

                    probe = await client.get_candles("EURUSD_otc", 30,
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
                    refresh_pool()

                for asset in assets_pool:
                    for sname, scfg in strategies.items():
                        period = int(scfg["period"])
                        key = (asset, sname, period)
                        now = time.time()
                        direction = None

                        if sname == "video_reversal_2m":
                            # Refresh OHLC regularly, but evaluate every scan
                            # using the latest live tick and cached forming bar.
                            fetch_interval = max(
                                1.0, min(float(cfg.get(
                                    "video_strategy_poll_seconds", 5)),
                                    period * 0.5))
                            if (key not in candle_cache or
                                    now - last_fetch.get(key, 0) >= fetch_interval):
                                candles = await client.get_candles(asset, period)
                                candle_cache[key] = candles
                                last_fetch[key] = time.time()
                                if candles:
                                    log_candle_pull(sname, asset, period,
                                                    len(candles),
                                                    candles[-1].timestamp)
                            candles = candle_cache.get(key, [])
                            if len(candles) < 66:
                                continue
                            # Match the previous bot convention: last returned
                            # candle is treated as forming; confirm on demo feed.
                            closed, forming = candles[:-1], candles[-1]
                            if not closed:
                                continue
                            live_price = client.live_ticks.get(asset)
                            received_at = client.live_tick_at.get(asset)
                            tick_age = (time.time() - received_at
                                        if received_at is not None else None)
                            payout = client.payouts.get(asset)
                            payout_text = (f"{payout:.1f}%"
                                           if payout is not None else "missing")
                            signal = video_engine.update(
                                asset, closed, forming, live_price,
                                tick_age, payout)
                            latest = closed[-1].timestamp
                            reason = video_engine.last_rejection.get(
                                asset, "armed/watch")
                            if (latest != last_candle_ts.get(key) or
                                    reason != last_eval_reason.get(key) or
                                    signal is not None):
                                eval_reason = "signal ready" if signal else reason
                                log(f"EVAL | {sname} | {asset} | period={period} | "
                                    f"closed={len(closed)} | result="
                                    f"{signal.direction if signal else 'none'} | "
                                    f"{eval_reason} | feed_payout={payout_text}")
                                last_candle_ts[key] = latest
                                last_eval_reason[key] = reason
                            if signal is None:
                                continue
                            direction = signal.direction
                            if signal.setup_audit is not None:
                                audit_candle, kc_upper, kc_middle, kc_lower = signal.setup_audit
                                if direction == "PUT":
                                    touch_check = audit_candle.high >= kc_upper
                                    touch_rule = "setup_high>=KC_upper"
                                else:
                                    touch_check = audit_candle.low <= kc_lower
                                    touch_rule = "setup_low<=KC_lower"
                                audit_text = (
                                    f"setup_OHLC={audit_candle.open:.8g}/"
                                    f"{audit_candle.high:.8g}/{audit_candle.low:.8g}/"
                                    f"{audit_candle.close:.8g}; "
                                    f"KC_upper/mid/lower={kc_upper:.8g}/"
                                    f"{kc_middle:.8g}/{kc_lower:.8g}; "
                                    f"{touch_rule}={touch_check}")
                                log(f"SETUP AUDIT | {asset} | "
                                    f"setup_ts={signal.setup_timestamp} | "
                                    f"{audit_text}")
                            else:
                                audit_text = "setup_audit=unavailable"
                            if signal.stoch_audit is not None:
                                (cross_ts, prev_k, prev_d,
                                 cross_k, cross_d) = signal.stoch_audit
                                if direction == "PUT":
                                    stoch_pass = (prev_k >= prev_d and
                                                  cross_k < cross_d and
                                                  cross_k > 80 and cross_d > 80)
                                    stoch_rule = "bearish_cross_and_both_above_80"
                                else:
                                    stoch_pass = (prev_k <= prev_d and
                                                  cross_k > cross_d and
                                                  cross_k < 20 and cross_d < 20)
                                    stoch_rule = "bullish_cross_and_both_below_20"
                                stoch_text = (
                                    f"stoch_cross_ts={cross_ts}; "
                                    f"prev_K/D={prev_k:.2f}/{prev_d:.2f}; "
                                    f"cross_K/D={cross_k:.2f}/{cross_d:.2f}; "
                                    f"{stoch_rule}={stoch_pass}")
                                log(f"STOCH AUDIT | {asset} | {stoch_text}")
                            else:
                                stoch_text = "stoch_audit=unavailable"
                            payout_display = (f"{signal.payout_pct:.0f}%"
                                              if signal.payout_pct > 0 else "unknown")
                            detail = (f"{signal.reason}; setup="
                                      f"{signal.setup_timestamp}; pivot="
                                      f"{signal.zigzag_pivot_timestamp}; "
                                      f"entry_bar={signal.entry_candle_timestamp}; "
                                      f"expiry={video_duration}s; "
                                      f"payout={payout_display}; "
                                      f"ATR-ratio={signal.volatility_ratio:.2f}; "
                                      f"{audit_text}; {stoch_text}")
                        else:
                            # No other strategy evaluator is enabled in the
                            # supplied bot/config. Fail closed if one appears.
                            log(f"UNSUPPORTED STRATEGY | {sname} | skipped")
                            continue

                        if direction is None:
                            continue
                        if state["halted"] or remote["halted"]:
                            continue

                        nb = guards.news_block_reason(NEWS_EVENTS, asset)
                        if nb:
                            log(f"SKIP | news | {asset} | {nb}")
                            continue
                        if now < locked_until.get((asset, sname), 0):
                            log(f"SKIP | cooldown | {sname} | {asset} | "
                                f"until={locked_until[(asset, sname)]:.0f}")
                            continue
                        if ACTIVE.get(sname, 0) >= scfg["max_concurrent"]:
                            log(f"SKIP | max_concurrent | {sname} | {asset} | "
                                f"active={ACTIVE.get(sname, 0)} | "
                                f"max={scfg['max_concurrent']}")
                            continue

                        if uni_enabled and uni_min > 0:
                            p = client.payouts.get(asset, 0.0)
                            if p and p < uni_min:
                                log(f"SKIP | {sname} | {asset} | payout "
                                    f"{p:.0f}% < {uni_min:.0f}%")
                                continue

                        # Recheck the account mode immediately before an order.
                        if not await client.refresh_demo_flag():
                            log("DEMO check failed immediately before order; halted.")
                            tg.notify("pp: DEMO check failed before order - halted")
                            await client.disconnect()
                            return

                        locked_until[(asset, sname)] = (
                            now + int(scfg.get("cooldown_seconds", 120))
                            + video_duration)
                        ACTIVE[sname] = ACTIVE.get(sname, 0) + 1
                        label = "BUY" if direction == "CALL" else "SELL"
                        log(f"SIGNAL | {sname} | {asset} | {label} | {detail}")
                        tg.notify(f"SIGNAL | {sname} | {asset} | {label} | {detail}")
                        task = asyncio.create_task(run_trade(
                            client, sname, asset, direction,
                            scfg["amount"], video_duration, detail, on_result))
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
