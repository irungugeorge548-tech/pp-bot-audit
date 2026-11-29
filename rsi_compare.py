"""
rsi_compare.py - Compare bot RSI vs what the platform is showing.
Run it while the engine is stopped.  (pp / Pocket Option version)
"""

import asyncio
from datetime import datetime

from po_client import POClient, POAuthError
from rsi import calculate_rsi

ASSET = "NZDUSD_otc"          # change if you want another pair
PERIOD = 14


def rsi_series(closes, period=14):
    """RSI value for EVERY position (None until enough data)."""
    out = [None] * len(closes)
    if len(closes) < period + 1:
        return out
    gains, losses = [], []
    for i in range(1, len(closes)):
        ch = closes[i] - closes[i - 1]
        gains.append(max(ch, 0.0))
        losses.append(max(-ch, 0.0))
    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period
    out[period] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
        out[i + 1] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)
    return out


async def main():
    client = POClient("")
    try:
        await client.connect()
    except POAuthError as e:
        print("AUTH FAILED:", e)
        print("Make sure the Chrome window is in DEMO mode.")
        return

    print(f"\nRequesting 1-minute candles for {ASSET}...")
    candles = await client.get_candles(ASSET, 60, timeout=20)
    await client.disconnect()

    if not candles or len(candles) < PERIOD + 5:
        print(f"Not enough candles ({0 if not candles else len(candles)})")
        return

    # candles arrive sorted oldest->newest (v11). Use closed only,
    # exactly like the bot does.
    closed = candles[:-1]
    closes = [c.close for c in closed]
    rsi_values = rsi_series(closes, period=PERIOD)

    print("\n" + "=" * 70)
    print(f"Last 10 CLOSED candles + Bot RSI for {ASSET}")
    print("=" * 70)
    print(f"{'Time':<10} {'Close':<12} {'Bot RSI':<10}")
    print("-" * 70)
    for i in range(-10, 0):
        c = closed[i]
        rsi = rsi_values[i]
        t = datetime.fromtimestamp(c.timestamp).strftime("%H:%M")
        rsi_txt = f"{rsi:.2f}" if rsi is not None else "None"
        print(f"{t:<10} {c.close:<12.5f} {rsi_txt:<10}")

    print("\n" + "=" * 70)
    print("INSTRUCTIONS:")
    print(f"1. Open the Pocket Option chart for the same pair ({ASSET})")
    print("2. Set timeframe to 1 minute (M1)")
    print("3. Hover the LAST CLOSED candle and read the chart's RSI(14)")
    print("4. Compare it with the last Bot RSI above - they should match")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
