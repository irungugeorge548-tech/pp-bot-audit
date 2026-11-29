"""
Strategy evaluators for the 10 Pocket Option strategies.
Paste the relevant eval_ functions into test_bot.py and test_bot_qx.py
under the EVALUATORS section.

Each function signature:
    def eval_<name>(closed: List[Candle], params: dict) -> Tuple[Optional[str], str]:
        Returns ("CALL"/"PUT", detail) or (None, reason)
"""

from typing import List, Optional, Tuple
# Assume Candle and indicators are imported from rsi.py

def eval_ema200_rsi_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    """Strategy 1: EMA 200 + RSI"""
    if len(closed) < 201:
        return None, "warmup"
    ema_vals = ema(closed, 200)
    rsi_vals = rsi(closed, 14)
    if ema_vals is None or rsi_vals is None or ema_vals[-1] is None or rsi_vals[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ema_vals[-1] and rsi_vals[-1] < 30:
        return "CALL", f"price>{ema_vals[-1]:.5f} RSI={rsi_vals[-1]:.1f}"
    if price < ema_vals[-1] and rsi_vals[-1] > 70:
        return "PUT", f"price<{ema_vals[-1]:.5f} RSI={rsi_vals[-1]:.1f}"
    return None, "no_signal"

def eval_momentum_cci_ema_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    """Strategy 10: Momentum 13 + CCI 18 + EMA 28"""
    if len(closed) < 30:
        return None, "warmup"
    mom = momentum(closed, 13)
    cci_vals = cci(closed, 18)
    ema28 = ema(closed, 28)
    if any(x is None for x in [mom, cci_vals, ema28]) or any(x[-1] is None for x in [mom, cci_vals, ema28]):
        return None, "indicator_none"

    # Scenario 2 style (most common in video)
    # EMA crosses red candle + next red close + Momentum down + CCI oversold
    last = closed[-1]
    prev = closed[-2]
    if last.close < last.open and prev.close < prev.open:  # two red candles
        if ema28[-2] is not None and prev.high > ema28[-2] > prev.low:  # crossed previous
            if mom[-1] < 0 and cci_vals[-1] < -100:
                return "PUT", f"EMA cross + mom={mom[-1]:.4f} CCI={cci_vals[-1]:.1f}"
    return None, "no_confluence"

# Add the other 8 evaluators here following the same pattern.
# Full implementations for Strategies 2-9 will be completed based on prior extractions.
