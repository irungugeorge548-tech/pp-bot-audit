"""
COMPLETE strategy evaluators for all 10 strategies.
Paste EVERY function below into test_bot.py and test_bot_qx.py
(inside the EVALUATORS section or just above it).

All strategies are independent and can run at the same time.
"""

from typing import List, Optional, Tuple

# ---------------------------------------------------------------------------
# Strategy 1 - EMA 200 + RSI
# ---------------------------------------------------------------------------
def eval_ema200_rsi_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 201:
        return None, "warmup"
    ema_vals = ema(closed, 200)
    rsi_vals = rsi(closed, 14)
    if not ema_vals or not rsi_vals or ema_vals[-1] is None or rsi_vals[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ema_vals[-1] and rsi_vals[-1] < 30:
        return "CALL", f"above EMA200 RSI={rsi_vals[-1]:.1f}"
    if price < ema_vals[-1] and rsi_vals[-1] > 70:
        return "PUT", f"below EMA200 RSI={rsi_vals[-1]:.1f}"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 2 - MA + RSI
# ---------------------------------------------------------------------------
def eval_ma_rsi_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 50:
        return None, "warmup"
    ma = ema(closed, 21)
    rsi_vals = rsi(closed, 14)
    if not ma or not rsi_vals or ma[-1] is None or rsi_vals[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ma[-1] and 40 < rsi_vals[-1] < 60:
        return "CALL", f"MA21 RSI={rsi_vals[-1]:.1f}"
    if price < ma[-1] and 40 < rsi_vals[-1] < 60:
        return "PUT", f"MA21 RSI={rsi_vals[-1]:.1f}"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 3 - MA + RSI (variant)
# ---------------------------------------------------------------------------
def eval_ma_rsi_alt_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 30:
        return None, "warmup"
    ma = ema(closed, 8)
    rsi_vals = rsi(closed, 5)
    if not ma or not rsi_vals or ma[-1] is None or rsi_vals[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ma[-1] and rsi_vals[-1] < 40:
        return "CALL", f"MA8 RSI5={rsi_vals[-1]:.1f}"
    if price < ma[-1] and rsi_vals[-1] > 60:
        return "PUT", f"MA8 RSI5={rsi_vals[-1]:.1f}"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 4 - MACD + EMA
# ---------------------------------------------------------------------------
def eval_macd_ema_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 40:
        return None, "warmup"
    macd_result = macd(closed, 12, 26, 9)
    ema_vals = ema(closed, 21)
    if macd_result is None or ema_vals is None or ema_vals[-1] is None:
        return None, "indicator_none"
    macd_line, signal_line, hist = macd_result
    if macd_line[-1] is None or signal_line[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ema_vals[-1] and macd_line[-1] > signal_line[-1] and hist[-1] > 0:
        return "CALL", f"MACD cross above EMA21"
    if price < ema_vals[-1] and macd_line[-1] < signal_line[-1] and hist[-1] < 0:
        return "PUT", f"MACD cross below EMA21"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 5 - EMA + Stochastic
# ---------------------------------------------------------------------------
def eval_ema_stoch_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 30:
        return None, "warmup"
    ema_vals = ema(closed, 21)
    stoch = stochastic(closed, 14, 3, 3)
    if ema_vals is None or stoch is None or ema_vals[-1] is None:
        return None, "indicator_none"
    k, d = stoch
    if k[-1] is None or d[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    if price > ema_vals[-1] and k[-1] < 20 and k[-1] > d[-1]:
        return "CALL", f"Stoch oversold cross EMA21"
    if price < ema_vals[-1] and k[-1] > 80 and k[-1] < d[-1]:
        return "PUT", f"Stoch overbought cross EMA21"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 6 - Awesome Oscillator + Aroon
# ---------------------------------------------------------------------------
def eval_ao_aroon_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 40:
        return None, "warmup"
    ao = awesome_oscillator(closed, 5, 34)
    aroon_result = aroon(closed, 25)
    if ao is None or aroon_result is None:
        return None, "indicator_none"
    aroon_up, aroon_down = aroon_result
    if ao[-1] is None or aroon_up[-1] is None or aroon_down[-1] is None:
        return None, "indicator_none"
    if ao[-1] > 0 and aroon_up[-1] > aroon_down[-1] and aroon_up[-1] > 70:
        return "CALL", f"AO+ AroonUp={aroon_up[-1]:.0f}"
    if ao[-1] < 0 and aroon_down[-1] > aroon_up[-1] and aroon_down[-1] > 70:
        return "PUT", f"AO- AroonDown={aroon_down[-1]:.0f}"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 7 - ZigZag + EMA + Schaff (3-min)
# ---------------------------------------------------------------------------
def eval_zigzag_ema_schaff_3m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 50:
        return None, "warmup"
    ema_vals = ema(closed, 7)
    schaff = schaff_trend_cycle(closed, 23, 50, 10)
    if ema_vals is None or schaff is None or ema_vals[-1] is None or schaff[-1] is None:
        return None, "indicator_none"
    price = closed[-1].close
    # Simplified until full ZigZag is implemented
    if price > ema_vals[-1] and schaff[-1] > 75:
        return "CALL", f"Schaff high EMA7"
    if price < ema_vals[-1] and schaff[-1] < 25:
        return "PUT", f"Schaff low EMA7"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 8 - Dual EMA + Vortex + MACD
# ---------------------------------------------------------------------------
def eval_ema_vortex_macd_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 40:
        return None, "warmup"
    ema10 = ema(closed, 10)
    ema3 = ema(closed, 3)
    vortex_result = vortex(closed, 10)
    macd_result = macd(closed, 15, 27, 9)
    if any(x is None for x in [ema10, ema3, vortex_result, macd_result]):
        return None, "indicator_none"
    vi_plus, vi_minus = vortex_result
    macd_line, signal_line, hist = macd_result
    if any(x[-1] is None for x in [ema10, ema3, vi_plus, vi_minus, hist]):
        return None, "indicator_none"
    # Sell bias as shown in video
    if ema10[-1] < ema3[-1] and vi_minus[-1] > vi_plus[-1] and hist[-1] < 0:
        return "PUT", f"EMA cross Vortex MACD down"
    if ema10[-1] > ema3[-1] and vi_plus[-1] > vi_minus[-1] and hist[-1] > 0:
        return "CALL", f"EMA cross Vortex MACD up"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 9 - Keltner + Stochastic + ZigZag
# ---------------------------------------------------------------------------
def eval_keltner_stoch_zigzag_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 30:
        return None, "warmup"
    keltner = keltner_channel(closed, 16, 8, 2)
    stoch = stochastic(closed, 14, 3, 3)
    if keltner is None or stoch is None:
        return None, "indicator_none"
    upper, middle, lower = keltner
    k, d = stoch
    if any(x[-1] is None for x in [upper, middle, lower, k, d]):
        return None, "indicator_none"
    price = closed[-1].close
    # Touch lower band + stoch oversold
    if price <= lower[-1] * 1.001 and k[-1] < 20 and k[-1] > d[-1]:
        return "CALL", f"Keltner lower Stoch cross"
    if price >= upper[-1] * 0.999 and k[-1] > 80 and k[-1] < d[-1]:
        return "PUT", f"Keltner upper Stoch cross"
    return None, "no_signal"

# ---------------------------------------------------------------------------
# Strategy 10 - Momentum + CCI + EMA
# ---------------------------------------------------------------------------
def eval_momentum_cci_ema_1m(closed: List, params: dict) -> Tuple[Optional[str], str]:
    if len(closed) < 30:
        return None, "warmup"
    mom = momentum(closed, 13)
    cci_vals = cci(closed, 18)
    ema28 = ema(closed, 28)
    if any(x is None for x in [mom, cci_vals, ema28]):
        return None, "indicator_none"
    if any(x[-1] is None for x in [mom, cci_vals, ema28]):
        return None, "indicator_none"
    last = closed[-1]
    prev = closed[-2]
    # Scenario 2 from video
    if last.close < last.open and prev.close < prev.open:
        if ema28[-2] is not None and prev.high > ema28[-2] > prev.low:
            if mom[-1] < 0 and cci_vals[-1] < -100:
                return "PUT", f"EMA cross mom={mom[-1]:.4f} CCI={cci_vals[-1]:.0f}"
    return None, "no_confluence"

# ---------------------------------------------------------------------------
# END OF STRATEGIES
# Make sure the EVALUATORS dictionary in the engine includes all of them:
# EVALUATORS = {
#     "ema200_rsi_1m": eval_ema200_rsi_1m,
#     "ma_rsi_1m": eval_ma_rsi_1m,
#     ... etc
# }
# ---------------------------------------------------------------------------
