"""
Builds OHLCV candles from a raw trade stream.
Supports any timeframe defined in config.TIMEFRAMES.
"""

import time
import config


def _period_start_ms(ts_ms: int, interval_s: int) -> int:
    """Return the opening timestamp (ms) for the candle that contains *ts_ms*."""
    interval_ms = interval_s * 1000
    return (ts_ms // interval_ms) * interval_ms


class CandleBuilder:
    """Accumulates trades into OHLCV candles for a single timeframe."""

    def __init__(self, timeframe: str = config.DEFAULT_TIMEFRAME):
        self.set_timeframe(timeframe)

    def set_timeframe(self, timeframe: str):
        _, self._interval_s = config.TIMEFRAMES[timeframe]
        self._timeframe = timeframe
        self._current: dict | None = None

    @property
    def timeframe(self) -> str:
        return self._timeframe

    def process_trade(self, trade: dict) -> tuple[dict | None, dict]:
        """
        Feed a raw Hyperliquid trade dict.

        Returns (completed_candle_or_None, current_candle).
        A *completed_candle* is returned when the trade crosses into a new period.
        """
        ts_ms = int(trade["time"])
        price = float(trade["px"])
        size = float(trade["sz"])
        side = trade.get("side", "B")   # "B" = buy, "A" = sell

        period = _period_start_ms(ts_ms, self._interval_s)
        period_s = period // 1000  # lightweight-charts uses seconds

        completed = None

        if self._current is None or period_s != self._current["time"]:
            # New candle period
            if self._current is not None:
                completed = dict(self._current)
            self._current = {
                "time": period_s,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": size,
            }
        else:
            # Update existing candle
            self._current["high"] = max(self._current["high"], price)
            self._current["low"] = min(self._current["low"], price)
            self._current["close"] = price
            self._current["volume"] += size

        return completed, dict(self._current)

    def current_candle(self) -> dict | None:
        return dict(self._current) if self._current else None

    def seed(self, candle: dict):
        """Seed the builder with a historical candle so live trades continue it."""
        self._current = {
            "time": candle["time"],
            "open": candle["open"],
            "high": candle["high"],
            "low": candle["low"],
            "close": candle["close"],
            "volume": candle.get("volume", 0),
        }
