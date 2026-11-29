"""test_connection_qx.py - QUOTEX smoke test. No trading.

Tries several pairs - OTC availability varies - and uses the first one
the platform answers for.

    python test_connection_qx.py
"""
import asyncio
import sys
from datetime import datetime

from qx_client import QXClient, QXAuthError, wait_for_demo

CANDIDATES = ["EURUSD_otc", "EURUSD", "GBPUSD_otc", "GBPUSD",
              "AUDUSD_otc", "NZDUSD_otc", "USDJPY_otc"]


async def main():
    client = QXClient(debug_frames=True)
    print("Connecting to Quotex (browser relay)...", flush=True)
    try:
        await client.connect()
    except QXAuthError as e:
        print("AUTH FAILED:", e)
        sys.exit(1)

    if not await wait_for_demo(client, minutes=3):
        print("Not in DEMO - halting.")
        await client.disconnect()
        sys.exit(1)

    try:
        bal = await client.get_balance(timeout=30.0)
    except Exception:
        bal = client._balance
    print(f"BALANCE: ${bal:.2f} | demo={client.is_demo}", flush=True)

    candles, used = [], None
    for asset in CANDIDATES:
        print(f"trying candles for {asset}...", flush=True)
        got = await client.get_candles(asset, 60, timeout=20)
        if got:
            candles, used = got, asset
            break
    print(f"CANDLES for {used}: {len(candles)} received", flush=True)
    for c in candles[-5:]:
        print(f"  {datetime.fromtimestamp(c.timestamp):%H:%M}  "
              f"O={c.open:.5f}  H={c.high:.5f}  L={c.low:.5f}  "
              f"C={c.close:.5f}", flush=True)

    print(f"payout map: {len(client.payouts)} assets known", flush=True)
    for a, p, t in client.get_universe(0.0, None)[:10]:
        print(f"  {a:<16} {p:.0f}%  {t}", flush=True)

    await client.disconnect()
    if candles:
        print("QX SMOKE TEST PASSED", flush=True)
    else:
        print("QX SMOKE TEST INCOMPLETE - no candles from any candidate "
              "pair (check the Chrome window: is the terminal fully "
              "loaded? does the asset list show prices?)", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
