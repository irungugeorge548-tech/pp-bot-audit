"""Video-derived reversal strategy plug-in (signal logic only; no order execution).

Designed for Pocket Option 30-second OHLC candles and 120-second expiry.
The presenter leaves several operational details unspecified; explicit bot choices
are documented in VideoReversalConfig and in the companion specification.

IMPORTANT: This module does not connect to a broker or place trades. The caller
must pass CLOSED candles separately from the currently FORMING candle, plus a
fresh live tick and its age. If those inputs are unavailable/stale, no entry is
returned.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from statistics import median
from typing import Dict, Iterable, List, Optional, Sequence, Tuple
import math


@dataclass(frozen=True)
class Candle:
    timestamp: int
    open: float
    high: float
    low: float
    close: float


@dataclass(frozen=True)
class Signal:
    asset: str
    direction: str  # "PUT" or "CALL"
    setup_timestamp: int
    entry_candle_timestamp: int
    reason: str
    payout_pct: float
    volatility_ratio: float
    zigzag_pivot_timestamp: int
    setup_audit: Optional[Tuple[Candle, float, float, float]] = None
    stoch_audit: Optional[Tuple[int, float, float, float, float]] = None


@dataclass
class VideoReversalConfig:
    # Video settings
    candle_period_seconds: int = 30
    expiry_seconds: int = 120
    stoch_k_period: int = 13
    stoch_d_period: int = 3
    stoch_smooth: int = 3
    stoch_overbought: float = 80.0
    stoch_oversold: float = 20.0
    keltner_ema_period: int = 18
    keltner_atr_period: int = 11
    keltner_multiplier: float = 2.0
    zigzag_deviation: int = 6
    zigzag_depth: int = 12
    zigzag_backstep: int = 4
    minimum_payout_pct: float = 70.0

    # Explicit implementation choices, not values specified by the presenter.
    crossover_window_bars: int = 1  # touch bar or the immediately following bar
    max_confirmation_bars: int = 2  # first or second bar after setup
    max_live_tick_age_seconds: float = 3.0
    high_volatility_atr_ratio: float = 1.5  # ATR14 / median prior ATR14(50)
    volatility_atr_period: int = 14
    volatility_baseline_bars: int = 50
    # Pocket Option/FX point-size defaults; pass per-asset overrides where needed.
    default_tick_size: float = 0.00001
    jpy_tick_size: float = 0.001
    tick_size_by_asset: Dict[str, float] = field(default_factory=dict)


@dataclass
class _AssetState:
    last_processed_timestamp: Optional[int] = None
    last_signal_timestamp: Optional[int] = None
    last_touch_put: Optional[int] = None
    last_touch_call: Optional[int] = None
    last_cross_put: Optional[int] = None
    last_cross_call: Optional[int] = None
    pending: Optional[Tuple[str, int, int]] = None  # (direction, setup_ts, pivot_ts)
    pending_stoch_audit: Optional[Tuple[int, float, float, float, float]] = None


class VideoReversalStrategy:
    """Stateful, causal signal detector. No networking or order placement."""

    name = "video_reversal_2m"

    def __init__(self, config: Optional[VideoReversalConfig] = None):
        self.config = config or VideoReversalConfig()
        self._states: Dict[str, _AssetState] = {}
        self.last_rejection: Dict[str, str] = {}

    def update(
        self,
        asset: str,
        closed_candles: Sequence[object],
        forming_candle: Optional[object],
        live_price: Optional[float],
        live_tick_age_seconds: Optional[float],
        payout_pct: Optional[float],
    ) -> Optional[Signal]:
        """Consume updated data and return a signal only when entry triggers.

        `closed_candles` must contain confirmed bars only, oldest first.
        `forming_candle` must be the live, unfinished bar (if available).
        Entry is triggered when a fresh live price first moves opposite its
        forming-candle open within the configured confirmation window. A closed
        bar must never be passed as `forming_candle`.
        """
        state = self._states.setdefault(asset, _AssetState())
        bars = _normalize_candles(closed_candles)
        if len(bars) < max(60, self.config.keltner_ema_period + self.config.keltner_atr_period + 5):
            self.last_rejection[asset] = "warmup: need at least 60 closed candles"
            return None
        try:
            payout_value = float(payout_pct) if payout_pct is not None else None
        except (TypeError, ValueError):
            payout_value = None
        if payout_value is None or not math.isfinite(payout_value):
            if self.config.minimum_payout_pct > 0:
                state.pending = None
                state.pending_stoch_audit = None
                self.last_rejection[asset] = "payout missing from client feed"
                return None
            payout_value = 0.0
        if payout_value < self.config.minimum_payout_pct:
            state.pending = None
            state.pending_stoch_audit = None
            self.last_rejection[asset] = (
                f"payout {payout_value:.1f}% below "
                f"{self.config.minimum_payout_pct:.0f}% minimum")
            return None

        # Process each newly closed bar once, in order. The detector never uses
        # bars newer than the bar currently being evaluated.
        start = 0
        if state.last_processed_timestamp is not None:
            start = next((i for i, c in enumerate(bars)
                          if c.timestamp > state.last_processed_timestamp), len(bars))
        if state.last_processed_timestamp is None:
            # Prime history without generating retrospective entries.
            state.last_processed_timestamp = bars[-1].timestamp
        else:
            for i in range(start, len(bars)):
                self._process_closed_bar(asset, bars, i, state, payout_value)
                state.last_processed_timestamp = bars[i].timestamp

        # A setup may have been armed while processing a newly closed bar.
        # Evaluate live entry only on a distinct later forming candle.
        if state.pending is None:
            return None
        direction, setup_ts, pivot_ts = state.pending
        if forming_candle is None or live_price is None or live_tick_age_seconds is None:
            self.last_rejection[asset] = "pending setup: live candle/tick unavailable"
            return None
        if not math.isfinite(float(live_price)) or live_tick_age_seconds > self.config.max_live_tick_age_seconds:
            self.last_rejection[asset] = "pending setup: stale/invalid live tick"
            return None
        forming = _normalize_candle(forming_candle)
        period = self.config.candle_period_seconds
        bars_after = (forming.timestamp - setup_ts) // period
        if forming.timestamp <= setup_ts:
            self.last_rejection[asset] = "pending setup: forming bar is not later than setup"
            return None
        if bars_after > self.config.max_confirmation_bars:
            state.pending = None
            state.pending_stoch_audit = None
            self.last_rejection[asset] = "expired: no reversal within confirmation window"
            return None
        if bars_after < 1:
            return None

        # Operational interpretation of “the next candle confirms”: do not wait
        # for close; enter when the fresh live price first crosses the forming
        # bar's open in the reversal direction. Caller executes only in DEMO.
        started_reversal = (
            float(live_price) < forming.open if direction == "PUT"
            else float(live_price) > forming.open
        )
        if not started_reversal:
            self.last_rejection[asset] = "waiting for live reversal to start"
            return None

        atrs = _atr_sma(bars, self.config.volatility_atr_period)
        ratio = _volatility_ratio(atrs, self.config.volatility_baseline_bars)
        if ratio is None or ratio > self.config.high_volatility_atr_ratio:
            state.pending = None
            state.pending_stoch_audit = None
            self.last_rejection[asset] = "high volatility or insufficient ATR baseline"
            return None

        setup_audit = None
        setup_index = next((j for j, candle in enumerate(bars)
                            if candle.timestamp == setup_ts), None)
        if setup_index is not None:
            setup_bars = bars[:setup_index + 1]
            kc_upper, kc_middle, kc_lower = _keltner(
                setup_bars, self.config.keltner_ema_period,
                self.config.keltner_atr_period, self.config.keltner_multiplier)
            values = (kc_upper[-1], kc_middle[-1], kc_lower[-1])
            if all(value is not None and math.isfinite(float(value))
                   for value in values):
                setup_audit = (bars[setup_index], float(values[0]),
                               float(values[1]), float(values[2]))

        stoch_audit = state.pending_stoch_audit
        state.pending = None
        state.pending_stoch_audit = None
        state.last_signal_timestamp = setup_ts
        self.last_rejection.pop(asset, None)
        return Signal(
            asset=asset,
            direction=direction,
            setup_timestamp=setup_ts,
            entry_candle_timestamp=forming.timestamp,
            reason=("upper Keltner touch + bearish Stochastic cross + confirmed "
                    "causal ZigZag high + live reversal" if direction == "PUT" else
                    "lower Keltner touch + bullish Stochastic cross + confirmed "
                    "causal ZigZag low + live reversal"),
            payout_pct=payout_value,
            volatility_ratio=ratio,
            zigzag_pivot_timestamp=pivot_ts,
            setup_audit=setup_audit,
            stoch_audit=stoch_audit,
        )

    def _process_closed_bar(
        self, asset: str, bars: Sequence[Candle], i: int,
        state: _AssetState, payout_pct: float,
    ) -> None:
        cfg = self.config
        if i < max(cfg.stoch_k_period + cfg.stoch_smooth + cfg.stoch_d_period,
                   cfg.keltner_ema_period + cfg.keltner_atr_period, 2):
            return
        # Indicators calculated only through the current closed bar.
        upto = bars[:i + 1]
        upper, _middle, lower = _keltner(
            upto, cfg.keltner_ema_period, cfg.keltner_atr_period,
            cfg.keltner_multiplier)
        k_line, d_line = _stochastic(
            upto, cfg.stoch_k_period, cfg.stoch_d_period, cfg.stoch_smooth)
        c = bars[i]
        if upper[i] is None or lower[i] is None or k_line[i] is None or d_line[i] is None:
            return
        if c.high >= upper[i]:
            state.last_touch_put = c.timestamp
        if c.low <= lower[i]:
            state.last_touch_call = c.timestamp

        if i > 0 and k_line[i - 1] is not None and d_line[i - 1] is not None:
            # Video-chart interpretation: green %K below red %D for Put;
            # green %K above red %D for Call. Direction is inferred from examples.
            put_cross = (k_line[i - 1] >= d_line[i - 1]
                         and k_line[i] < d_line[i]
                         and k_line[i] > cfg.stoch_overbought
                         and d_line[i] > cfg.stoch_overbought)
            call_cross = (k_line[i - 1] <= d_line[i - 1]
                          and k_line[i] > d_line[i]
                          and k_line[i] < cfg.stoch_oversold
                          and d_line[i] < cfg.stoch_oversold)
            if put_cross:
                state.last_cross_put = c.timestamp
            if call_cross:
                state.last_cross_call = c.timestamp

        for direction in ("PUT", "CALL"):
            touch_ts = state.last_touch_put if direction == "PUT" else state.last_touch_call
            cross_ts = state.last_cross_put if direction == "PUT" else state.last_cross_call
            if touch_ts is None or cross_ts is None:
                continue
            separation = abs(touch_ts - cross_ts) // cfg.candle_period_seconds
            if separation > cfg.crossover_window_bars:
                continue
            pivot_ts = _confirmed_pivot_timestamp(
                bars, i, direction, cfg, _tick_size(asset, cfg))
            if pivot_ts is None:
                continue
            pivot_distance = abs(pivot_ts - touch_ts) // cfg.candle_period_seconds
            if pivot_distance > 1:
                continue
            setup_age_bars = (c.timestamp - touch_ts) // cfg.candle_period_seconds
            if setup_age_bars < 0 or setup_age_bars > cfg.crossover_window_bars:
                continue
            if state.last_signal_timestamp == touch_ts:
                continue
            # High-volatility filter is a chosen measurable proxy, not specified
            # in the video. Fail closed if its baseline is not available.
            atrs = _atr_sma(upto, cfg.volatility_atr_period)
            ratio = _volatility_ratio(atrs, cfg.volatility_baseline_bars)
            if ratio is None:
                self.last_rejection[asset] = "insufficient ATR baseline"
                continue
            if ratio > cfg.high_volatility_atr_ratio:
                self.last_rejection[asset] = "high volatility filter"
                continue
            if payout_ts_or_none(payout_pct, cfg.minimum_payout_pct):
                # Anchor expiry to the touch, not late pivot confirmation: the
                # reversal must start within the next configured candles.
                cross_index = next((j for j, candle in enumerate(upto)
                                    if candle.timestamp == cross_ts), None)
                stoch_audit = None
                if cross_index is not None and cross_index > 0:
                    values = (k_line[cross_index - 1], d_line[cross_index - 1],
                              k_line[cross_index], d_line[cross_index])
                    if all(value is not None and math.isfinite(float(value))
                           for value in values):
                        stoch_audit = (
                            cross_ts, float(values[0]), float(values[1]),
                            float(values[2]), float(values[3]))
                state.pending = (direction, touch_ts, pivot_ts)
                state.pending_stoch_audit = stoch_audit
                self.last_rejection.pop(asset, None)
                # A setup is consumed once armed; prevent an old event from
                # triggering a second entry later.
                if direction == "PUT":
                    state.last_touch_put = None
                    state.last_cross_put = None
                else:
                    state.last_touch_call = None
                    state.last_cross_call = None
                return


def payout_ts_or_none(payout_pct: float, minimum: float) -> bool:
    return payout_pct is not None and payout_pct >= minimum


def _normalize_candle(obj: object) -> Candle:
    if isinstance(obj, Candle):
        c = obj
    elif isinstance(obj, dict):
        c = Candle(int(obj.get("timestamp", obj.get("time"))),
                   float(obj["open"]), float(obj["high"]),
                   float(obj["low"]), float(obj["close"]))
    else:
        c = Candle(int(getattr(obj, "timestamp")), float(getattr(obj, "open")),
                   float(getattr(obj, "high")), float(getattr(obj, "low")),
                   float(getattr(obj, "close")))
    vals = (c.open, c.high, c.low, c.close)
    if not all(math.isfinite(v) for v in vals) or c.high < c.low:
        raise ValueError(f"invalid candle: {c}")
    return c


def _normalize_candles(items: Sequence[object]) -> List[Candle]:
    bars = [_normalize_candle(x) for x in items]
    bars.sort(key=lambda c: c.timestamp)
    out: List[Candle] = []
    seen = set()
    for c in bars:
        if c.timestamp not in seen:
            seen.add(c.timestamp)
            out.append(c)
    return out


def _ema(values: Sequence[float], period: int) -> List[Optional[float]]:
    out: List[Optional[float]] = [None] * len(values)
    if len(values) < period:
        return out
    current = sum(values[:period]) / period
    out[period - 1] = current
    alpha = 2.0 / (period + 1)
    for i in range(period, len(values)):
        current = alpha * values[i] + (1.0 - alpha) * current
        out[i] = current
    return out


def _atr_sma(bars: Sequence[Candle], period: int) -> List[Optional[float]]:
    n = len(bars)
    out: List[Optional[float]] = [None] * n
    if n <= period:
        return out
    tr = [0.0] * n
    for i in range(1, n):
        tr[i] = max(bars[i].high - bars[i].low,
                    abs(bars[i].high - bars[i - 1].close),
                    abs(bars[i].low - bars[i - 1].close))
    for i in range(period, n):
        out[i] = sum(tr[i - period + 1:i + 1]) / period
    return out


def _keltner(bars: Sequence[Candle], ema_period: int, atr_period: int,
             multiplier: float):
    mid = _ema([c.close for c in bars], ema_period)
    atr = _atr_sma(bars, atr_period)
    upper: List[Optional[float]] = [None] * len(bars)
    lower: List[Optional[float]] = [None] * len(bars)
    for i, (m, a) in enumerate(zip(mid, atr)):
        if m is not None and a is not None:
            upper[i] = m + multiplier * a
            lower[i] = m - multiplier * a
    return upper, mid, lower


def _stochastic(bars: Sequence[Candle], k_period: int, d_period: int, smooth: int):
    n = len(bars)
    raw: List[Optional[float]] = [None] * n
    for i in range(k_period - 1, n):
        w = bars[i - k_period + 1:i + 1]
        hi, lo = max(c.high for c in w), min(c.low for c in w)
        raw[i] = 50.0 if hi == lo else 100.0 * (bars[i].close - lo) / (hi - lo)
    k: List[Optional[float]] = [None] * n
    for i in range(k_period + smooth - 2, n):
        win = [raw[j] for j in range(i - smooth + 1, i + 1)]
        if all(v is not None for v in win):
            k[i] = sum(win) / smooth
    d: List[Optional[float]] = [None] * n
    for i in range(k_period + smooth + d_period - 3, n):
        win = k[i - d_period + 1:i + 1]
        if all(v is not None for v in win):
            d[i] = sum(win) / d_period
    return k, d


def _volatility_ratio(atrs: Sequence[Optional[float]], baseline_bars: int) -> Optional[float]:
    valid = [x for x in atrs if x is not None and x > 0]
    if len(valid) < baseline_bars + 1:
        return None
    current = valid[-1]
    baseline = median(valid[-baseline_bars - 1:-1])
    if baseline <= 0:
        return None
    return current / baseline


def _tick_size(asset: str, cfg: VideoReversalConfig) -> float:
    if asset in cfg.tick_size_by_asset:
        return cfg.tick_size_by_asset[asset]
    return cfg.jpy_tick_size if "JPY" in asset.upper() else cfg.default_tick_size


def _confirmed_pivot_timestamp(
    bars: Sequence[Candle], current_i: int, direction: str,
    cfg: VideoReversalConfig, tick_size: float,
) -> Optional[int]:
    """Causal, confirmed swing approximation using only candles <= current_i.

    Candidate pivots are recent (within `backstep` bars), are extrema over the
    preceding `depth` bars, remain unbroken, and have reversed by `deviation`
    price points. This is a transparent bot approximation, not a claim to clone
    Pocket Option's undocumented ZigZag implementation.
    """
    oldest = max(0, current_i - cfg.zigzag_backstep)
    threshold = cfg.zigzag_deviation * tick_size
    for p in range(current_i - 1, oldest - 1, -1):
        start = max(0, p - cfg.zigzag_depth + 1)
        prior = bars[start:p + 1]
        later = bars[p + 1:current_i + 1]
        if not prior or not later:
            continue
        if direction == "PUT":
            pivot = bars[p].high
            if pivot < max(c.high for c in prior):
                continue
            if any(c.high > pivot for c in later):
                continue
            if pivot - bars[current_i].close < threshold:
                continue
        else:
            pivot = bars[p].low
            if pivot > min(c.low for c in prior):
                continue
            if any(c.low < pivot for c in later):
                continue
            if bars[current_i].close - pivot < threshold:
                continue
        return bars[p].timestamp
    return None
