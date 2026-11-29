"""
test_connection.py - SMOKE TEST. No trading.

Connects, prints balance and candles. If the candle request gets no answer,
it runs a 20-second diagnostic that prints every raw server message so the
exact response format can be identified.

    python test_connection.py
"""

import asyncio
import json
import os
import sys
import time
from datetime import datetime

from po_client import POClient, POAuthError, POError, wait_for_demo

TOKEN_FILE = "po_token.txt"
ASSET = "EURUSD_otc"


async def candle_diagnostic(client):
    print("")
    print("No candles received. Running 20-second diagnostic...")
    print("Copy ALL the [frame] lines below and send them to me.")
    print("")
    client.debug_frames = True
    now = int(time.time())
    try:
        await client._send('42["changeSymbol",' + json.dumps(
            {"asset": ASSET, "period": 60}) + "]")
        print(f"[diag] sent changeSymbol for {ASSET} 60s", flush=True)
    except Exception as e:
        print(f"[diag] changeSymbol send failed: {e}", flush=True)
    await asyncio.sleep(10)
    try:
        await client._send(
            '42["loadHistoryPeriod",{"asset":"%s","from":%d,"to":%d,'
            '"time":60,"mode":"task"}]' % (ASSET, now - 3600, now))
        print("[diag] sent loadHistoryPeriod", flush=True)
    except Exception as e:
        print(f"[diag] loadHistoryPeriod send failed: {e}", flush=True)
    await asyncio.sleep(10)
    print("[diag] done. Copy the [frame] lines above.", flush=True)


async def main():
    ssid = ""
    if os.path.exists(TOKEN_FILE):
        ssid = open(TOKEN_FILE, "r", encoding="utf-8").read().strip()

    client = POClient(ssid)
    print("Connecting to Pocket Option...", flush=True)
    await client.connect()

    if not await wait_for_demo(client, minutes=3):
        print("Still LIVE after 3 minutes - giving up.")
        print("Next run: switch to DEMO in the Chrome window FIRST.")
        await client.disconnect()
        sys.exit(1)

    try:
        bal = await client.get_balance(timeout=15.0)
    except POError:
        bal = client._balance
    print(f"BALANCE: ${bal:.2f} | demo={client.is_demo} | mode={client.mode}",
          flush=True)

    candles = await client.get_candles(ASSET, 60)
    print(f"CANDLES for {ASSET}: {len(candles)} received", flush=True)

    if not candles:
        await candle_diagnostic(client)
        await client.disconnect()
        print("DIAGNOSTIC MODE - send me the [frame] lines.", flush=True)
        return

    for c in candles[-5:]:
        print(f"  {datetime.fromtimestamp(c.timestamp):%H:%M}  "
              f"O={c.open:.5f}  H={c.high:.5f}  L={c.low:.5f}  C={c.close:.5f}",
              flush=True)

    await client.disconnect()
    print("SMOKE TEST PASSED - client works. You can now run test_bot.py",
          flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except POAuthError as e:
        print("AUTH FAILED:", e)
        print("If the browser relay timed out: log in (DEMO) in the Chrome")
        print("window it opened, then run again.")
        sys.exit(1)
    except Exception as e:
        print("FAILED:", type(e).__name__, "-", e)
        print("Copy this whole message and send it to me.")
        sys.exit(1)
