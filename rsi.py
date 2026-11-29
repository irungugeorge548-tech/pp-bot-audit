"""
rsi.py - Wilder RSI + SMA + Parabolic SAR.
Shared by all strategy modules.
"""


def calculate_rsi(closes, period=14):
    """closes: list of floats (oldest -> newest). Returns last RSI or None."""
    if not closes or len(closes) < period + 1:
        return None

    gains = []
    losses = []
    for i in range(1, len(closes)):
        change = closes[i] - closes[i - 1]
        gains.append(max(change, 0.0))
        losses.append(max(-change, 0.0))

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def sma(values, period):
    """Simple moving average. Returns list aligned with values; None until
    the first full window exists."""
    out = [None] * len(values)
    if len(values) < period:
        return out
    window_sum = sum(values[:period])
    out[period - 1] = window_sum / period
    for i in range(period, len(values)):
        window_sum += values[i] - values[i - period]
        out[i] = window_sum / period
    return out


def parabolic_sar(candles, step=0.02, max_af=0.3):
    """Standard Parabolic SAR. candles: list with .high/.low attributes.
    Returns list of SAR values aligned with candles."""
    n = len(candles)
    if n < 2:
        return [None] * n
    sar = [None] * n
    up = True
    af = step
    ep = candles[0].high
    sar[0] = candles[0].low
    for i in range(1, n):
        prev = sar[i - 1]
        if up:
            val = prev + af * (ep - prev)
            lo = min(candles[i - 1].low, candles[max(0, i - 2)].low)
            if val > lo:
                val = lo
            if candles[i].high > ep:
                ep = candles[i].high
                af = min(af + step, max_af)
            if candles[i].low < val:
                up = False
                val = ep
                ep = candles[i].low
                af = step
        else:
            val = prev + af * (ep - prev)
            hi = max(candles[i - 1].high, candles[max(0, i - 2)].high)
            if val < hi:
                val = hi
            if candles[i].low < ep:
                ep = candles[i].low
                af = min(af + step, max_af)
            if candles[i].high > val:
                up = True
                val = ep
                ep = candles[i].high
                af = step
        sar[i] = val
    return sar


def ma_cross_recent(fast, slow, lookback):
    """Find the most recent crossover of fast over slow within `lookback`
    candles (counting back from the last element).
    Returns ("UP"|"DOWN", age_in_candles) or (None, None)."""
    n = len(fast)
    for age in range(1, lookback + 1):
        i = n - age
        if i < 1:
            break
        f0, f1 = fast[i - 1], fast[i]
        s0, s1 = slow[i - 1], slow[i]
        if f0 is None or s0 is None or f1 is None or s1 is None:
            continue
        if f0 <= s0 and f1 > s1:
            return "UP", age
        if f0 >= s0 and f1 < s1:
            return "DOWN", age
    return None, None

# ==================== NEW INDICATORS ====================

def ema(candles, period):
    """Exponential Moving Average."""
    if len(candles) < period:
        return None
    closes = [c.close for c in candles]
    multiplier = 2 / (period + 1)
    ema_values = [sum(closes[:period]) / period]
    for close in closes[period:]:
        ema_values.append((close - ema_values[-1]) * multiplier + ema_values[-1])
    return [None] * (period - 1) + ema_values

def rsi(candles, period=14):
    """Relative Strength Index."""
    if len(candles) < period + 1:
        return None
    closes = [c.close for c in candles]
    gains = []
    losses = []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i-1]
        gains.append(max(diff, 0))
        losses.append(max(-diff, 0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    rsi_values = []
    if avg_loss == 0:
        rsi_values.append(100)
    else:
        rs = avg_gain / avg_loss
        rsi_values.append(100 - (100 / (1 + rs)))
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        if avg_loss == 0:
            rsi_values.append(100)
        else:
            rs = avg_gain / avg_loss
            rsi_values.append(100 - (100 / (1 + rs)))
    return [None] * period + rsi_values

def macd(candles, fast=12, slow=26, signal=9):
    """Returns (macd_line, signal_line, histogram)"""
    ema_fast = ema(candles, fast)
    ema_slow = ema(candles, slow)
    if ema_fast is None or ema_slow is None:
        return None
    macd_line = []
    for f, s in zip(ema_fast, ema_slow):
        if f is None or s is None:
            macd_line.append(None)
        else:
            macd_line.append(f - s)
    valid_macd = [m for m in macd_line if m is not None]
    if len(valid_macd) < signal:
        return None
    signal_candles = [type('C', (), {'close': m})() for m in valid_macd]
    signal_ema = ema(signal_candles, signal)
    if signal_ema is None:
        return None
    offset = len(macd_line) - len(signal_ema)
    signal_line = [None] * offset + signal_ema
    histogram = []
    for m, s in zip(macd_line, signal_line):
        if m is None or s is None:
            histogram.append(None)
        else:
            histogram.append(m - s)
    return macd_line, signal_line, histogram

def stochastic(candles, k_period=14, d_period=3, smooth=3):
    """Returns (%K, %D)"""
    if len(candles) < k_period:
        return None
    k_values = []
    for i in range(k_period - 1, len(candles)):
        window = candles[i - k_period + 1:i + 1]
        highest = max(c.high for c in window)
        lowest = min(c.low for c in window)
        if highest == lowest:
            k_values.append(50)
        else:
            k_values.append(100 * (candles[i].close - lowest) / (highest - lowest))
    if len(k_values) < smooth:
        return None
    smoothed_k = []
    for i in range(smooth - 1, len(k_values)):
        smoothed_k.append(sum(k_values[i - smooth + 1:i + 1]) / smooth)
    if len(smoothed_k) < d_period:
        return None
    d_values = []
    for i in range(d_period - 1, len(smoothed_k)):
        d_values.append(sum(smoothed_k[i - d_period + 1:i + 1]) / d_period)
    offset = len(candles) - len(d_values)
    return [None] * offset + smoothed_k[-len(d_values):], [None] * offset + d_values

def awesome_oscillator(candles, fast=5, slow=34):
    if len(candles) < slow:
        return None
    medians = [(c.high + c.low) / 2 for c in candles]
    def sma_local(data, period):
        return [sum(data[i-period+1:i+1]) / period if i >= period-1 else None for i in range(len(data))]
    sma_fast = sma_local(medians, fast)
    sma_slow = sma_local(medians, slow)
    ao = []
    for f, s in zip(sma_fast, sma_slow):
        if f is None or s is None:
            ao.append(None)
        else:
            ao.append(f - s)
    return ao

def aroon(candles, period=25):
    if len(candles) < period:
        return None
    up = []
    down = []
    for i in range(period - 1, len(candles)):
        window = candles[i - period + 1:i + 1]
        highest_idx = max(range(len(window)), key=lambda j: window[j].high)
        lowest_idx = min(range(len(window)), key=lambda j: window[j].low)
        aroon_up = 100 * (period - (period - 1 - highest_idx)) / period
        aroon_down = 100 * (period - (period - 1 - lowest_idx)) / period
        up.append(aroon_up)
        down.append(aroon_down)
    offset = len(candles) - len(up)
    return [None] * offset + up, [None] * offset + down

def vortex(candles, period=14):
    if len(candles) < period + 1:
        return None
    vi_plus = []
    vi_minus = []
    for i in range(period, len(candles)):
        tr = 0
        vm_plus = 0
        vm_minus = 0
        for j in range(i - period + 1, i + 1):
            tr += max(candles[j].high - candles[j].low,
                      abs(candles[j].high - candles[j-1].close),
                      abs(candles[j].low - candles[j-1].close))
            vm_plus += abs(candles[j].high - candles[j-1].low)
            vm_minus += abs(candles[j].low - candles[j-1].high)
        if tr == 0:
            vi_plus.append(0)
            vi_minus.append(0)
        else:
            vi_plus.append(vm_plus / tr)
            vi_minus.append(vm_minus / tr)
    offset = len(candles) - len(vi_plus)
    return [None] * offset + vi_plus, [None] * offset + vi_minus

def keltner_channel(candles, ema_period=20, atr_period=10, multiplier=2.0):
    middle = ema(candles, ema_period)
    if middle is None:
        return None
    atrs = []
    for i in range(1, len(candles)):
        tr = max(candles[i].high - candles[i].low,
                 abs(candles[i].high - candles[i-1].close),
                 abs(candles[i].low - candles[i-1].close))
        atrs.append(tr)
    if len(atrs) < atr_period:
        return None
    atr_sma = []
    for i in range(atr_period - 1, len(atrs)):
        atr_sma.append(sum(atrs[i-atr_period+1:i+1]) / atr_period)
    offset = len(candles) - len(atr_sma)
    upper = []
    lower = []
    for i, m in enumerate(middle):
        if m is None or i < offset:
            upper.append(None)
            lower.append(None)
        else:
            a = atr_sma[i - offset]
            upper.append(m + multiplier * a)
            lower.append(m - multiplier * a)
    return upper, middle, lower

def momentum(candles, period=10):
    if len(candles) < period + 1:
        return None
    mom = [None] * period
    for i in range(period, len(candles)):
        mom.append(candles[i].close - candles[i - period].close)
    return mom

def cci(candles, period=20):
    if len(candles) < period:
        return None
    typical = [(c.high + c.low + c.close) / 3 for c in candles]
    cci_vals = [None] * (period - 1)
    for i in range(period - 1, len(typical)):
        window = typical[i - period + 1:i + 1]
        sma_val = sum(window) / period
        mad = sum(abs(x - sma_val) for x in window) / period
        if mad == 0:
            cci_vals.append(0)
        else:
            cci_vals.append((typical[i] - sma_val) / (0.015 * mad))
    return cci_vals
