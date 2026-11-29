"""
test_trades.py - Order pipeline test. Places TRADES random small trades
(DEMO ONLY) and reports confirmation + results for each one.

    python test_trades.py
"""

import asyncio
import os
import random
import sys
from datetime import datetime

from po_client import POClient, POError, POAuthError, POOrderError, wait_for_demo

ASSET = "EURUSD_otc"
AMOUNT = 1.0
DURATION = 30        # seconds per trade
TRADES = 10
GAP_SECONDS = 3      # pause between trades


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


async def main():
    ssid = ""
    if os.path.exists("po_token.txt"):
        ssid = open("po_token.txt", "r", encoding="utf-8").read().strip()

    client = POClient(ssid, debug_frames=True)
    log("Connecting...")
    await client.connect()

    if not await wait_for_demo(client, minutes=3):
        log("Not in DEMO mode - test halted.")
        return

    try:
        bal0 = await client.get_balance(timeout=15.0)
    except POError:
        bal0 = client._balance
    log(f"BALANCE BEFORE: ${bal0:.2f}")
    log(f"Placing {TRADES} trades on {ASSET}, ${AMOUNT}, {DURATION}s each...")
    log("")

    results = []
    for i in range(1, TRADES + 1):
        if not client.connected:
            log("connection lost (session expired?) - reconnecting...")
            try:
                await client.connect()
                if not await wait_for_demo(client, minutes=3):
                    log("Not in DEMO after reconnect - halting.")
                    return
            except Exception as e:
                log(f"reconnect failed: {e} - skipping this trade")
                results.append("SKIPPED")
                await asyncio.sleep(10)
                continue
        direction = "CALL" if random.random() < 0.5 else "PUT"
        label = "BUY" if direction == "CALL" else "SELL"
        log(f"TRADE {i}/{TRADES} | {ASSET} | {label} ${AMOUNT}")
        try:
            order = await client.place_order(ASSET, AMOUNT, direction, DURATION)
            if order.status == "UNCONFIRMED":
                log("  unconfirmed - watching for result anyway...")
            result = await client.check_win(order.request_id,
                                            timeout=DURATION + 90)
            log(f"  -> {result.status} {result.profit:+.2f}")
            results.append(result.status)
        except POOrderError as e:
            log(f"  -> FAILED: {e}")
            results.append("FAILED")
        if i < TRADES:
            await asyncio.sleep(GAP_SECONDS)

    wins = results.count("WIN")
    losses = results.count("LOSS")
    draws = results.count("DRAW")
    fails = results.count("FAILED")
    unknowns = results.count("UNKNOWN")
    skipped = results.count("SKIPPED")

    log("")
    log("=" * 55)
    log(f"DONE | placed {len(results)} | WIN {wins} | LOSS {losses} | "
        f"DRAW {draws} | FAILED {fails} | UNKNOWN {unknowns} | "
        f"SKIPPED {skipped}")
    try:
        bal1 = await client.get_balance(timeout=15.0)
    except POError:
        bal1 = client._balance
    log(f"BALANCE AFTER: ${bal1:.2f} (delta {bal1 - bal0:+.2f})")
    await client.disconnect()
    if fails == 0:
        log("ORDER PIPELINE: OK - bot is cleared for launch.")
    else:
        log("ORDER PIPELINE: PROBLEMS - send me this output.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print("FAILED:", type(e).__name__, "-", e)
        print("Copy this whole message and send it to me.")
        sys.exit(1)
