"""
test_trades_qx.py - QUOTEX ORDER PIPELINE TEST (DEMO ONLY).

Places 10 x $1 random-direction trades, 60s each. Availability-safe:
picks the first candidate pair that returns live candles, re-checks
before every trade, and switches pairs visibly if one goes dark.

    python test_trades_qx.py
"""
import asyncio
import csv
import os
import random
import sys
import time
from datetime import datetime

from qx_client import QXClient, QXError, QXAuthError, QXOrderError, wait_for_demo

CANDIDATES = ["GBPUSD", "EURUSD", "EURUSD_otc", "GBPUSD_otc",
              "AUDUSD_otc", "NZDUSD_otc", "USDJPY_otc"]
AMOUNT = 1.0
DURATION = 60
TRADES = 10
GAP_SECONDS = 3
LOG = "trade_log_qx.csv"


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def log_row(row):
    new = not os.path.exists(LOG)
    with open(LOG, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["date", "time", "asset", "direction", "amount",
                        "status", "profit", "detail"])
        w.writerow(row)


async def pick_asset(client, exclude=()):
    """First candidate with live candle history."""
    for asset in CANDIDATES:
        if asset in exclude:
            continue
        try:
            got = await client.get_candles(asset, 60, timeout=15)
        except Exception:
            got = []
        if len(got) >= 30:
            return asset
    return None


async def main():
    client = QXClient(debug_frames=True)
    log("Connecting to Quotex (browser relay)...")
    try:
        await client.connect()
    except QXAuthError as e:
        log(f"AUTH FAILED: {e}")
        sys.exit(1)

    client._debug_until = time.time() + 900   # trace order frames all run

    if not await wait_for_demo(client, minutes=3):
        log("Not in DEMO - halting.")
        return

    try:
        bal0 = await client.get_balance(timeout=30.0)
    except QXError:
        bal0 = client._balance
    log(f"BALANCE BEFORE: ${bal0:.2f}")

    current = await pick_asset(client)
    if not current:
        log("No candidate pair has live candles - cannot test now.")
        await client.disconnect()
        sys.exit(1)
    log(f"Placing {TRADES} trades, ${AMOUNT}, {DURATION}s | "
        f"asset: {current} (first with live candles)")
    log("")

    results = []
    i = 1
    retries_on_dark = 0
    while i <= TRADES:
        if not client.connected:
            log("connection lost - reconnecting...")
            try:
                await client.connect()
                if not await wait_for_demo(client, minutes=3):
                    log("Not in DEMO after reconnect - halting.")
                    return
            except Exception as e:
                log(f"reconnect failed: {e} - skipping")
                results.append("SKIPPED")
                i += 1
                continue

        # availability gate: current pair must still have live candles
        try:
            check = await client.get_candles(current, 60, timeout=10)
        except Exception:
            check = []
        if len(check) < 30:
            log(f"{current} went dark - looking for another pair...")
            nxt = await pick_asset(client, exclude=(current,))
            if nxt:
                log(f"switched to {nxt}")
                current = nxt
            else:
                retries_on_dark += 1
                if retries_on_dark > 3:
                    log("no pairs available after retries - skipping")
                    results.append("SKIPPED")
                    i += 1
                    retries_on_dark = 0
                    continue
                log("no pair available - waiting 30s and retrying...")
                await asyncio.sleep(30)
                continue
        retries_on_dark = 0

        direction = "CALL" if random.random() < 0.5 else "PUT"
        label = "BUY" if direction == "CALL" else "SELL"
        log(f"TRADE {i}/{TRADES} | {current} | {label} ${AMOUNT} "
            f"(optionType {'100' if '_otc' in current.lower() else '1'}, "
            f"expiry-aligned)")
        try:
            order = await client.place_order(current, AMOUNT, direction,
                                             DURATION)
            if order.status == "UNCONFIRMED":
                log("  UNCONFIRMED within 20s - watching for the result...")
            else:
                log(f"  OPEN | id={order.request_id} "
                    f"server={order.server_id or '-'}")
            result = await client.check_win(order.request_id,
                                            timeout=DURATION + 90)
            note = " (late confirm)" if order.status == "UNCONFIRMED" else ""
            log(f"  -> {result.status} {result.profit:+.2f}{note}")
            log_row([f"{datetime.now():%Y-%m-%d}",
                     f"{datetime.now():%H:%M:%S}",
                     current, label, AMOUNT,
                     result.status, f"{result.profit:+.2f}",
                     f"req={order.request_id}"])
            results.append(result.status)
            i += 1
        except QXOrderError as e:
            log(f"  -> REJECTED: {e}")
            log_row([f"{datetime.now():%Y-%m-%d}",
                     f"{datetime.now():%H:%M:%S}",
                     current, label, AMOUNT, "REJECTED", "0.00",
                     str(e)[:200]])
            results.append("REJECTED")
            i += 1
        except Exception as e:
            log(f"  -> ERROR: {type(e).__name__}: {e}")
            results.append("ERROR")
            i += 1
        if i <= TRADES:
            await asyncio.sleep(GAP_SECONDS)

    wins = results.count("WIN")
    losses = results.count("LOSS")
    draws = results.count("DRAW")
    rejects = results.count("REJECTED")
    unknowns = results.count("UNKNOWN")
    fails = results.count("ERROR")
    skipped = results.count("SKIPPED")
    log("")
    log("=" * 55)
    log(f"DONE | {len(results)} attempts | WIN {wins} | LOSS {losses} | "
        f"DRAW {draws} | REJECTED {rejects} | UNKNOWN {unknowns} | "
        f"ERROR {fails} | SKIPPED {skipped}")
    try:
        bal1 = await client.get_balance(timeout=30.0)
    except QXError:
        bal1 = client._balance
    log(f"BALANCE AFTER: ${bal1:.2f} (delta {bal1 - bal0:+.2f})")
    await client.disconnect()
    if rejects == 0 and fails == 0 and (wins + losses + draws) > 0:
        log("QX ORDER PIPELINE: OK - engine cleared for Quotex trading.")
    else:
        log("QX ORDER PIPELINE: ISSUES FOUND - details above and in "
            "trade_log_qx.csv")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
