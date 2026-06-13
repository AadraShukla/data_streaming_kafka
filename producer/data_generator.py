"""Generates realistic synthetic stock tick data using a geometric Brownian motion model."""

import random
import uuid
from datetime import datetime, timezone
from typing import Optional

from config.config import SYMBOLS, INITIAL_PRICES


class StockDataGenerator:
    """
    Simulates OHLCV tick data for a basket of stock symbols using a random-walk
    price model (geometric Brownian motion with configurable drift and volatility).
    """

    def __init__(
        self,
        symbols: list[str] = SYMBOLS,
        initial_prices: dict[str, float] = INITIAL_PRICES,
        volatility: float = 0.0015,
        drift: float = 0.00002,
    ):
        self.symbols = symbols
        self.prices = dict(initial_prices)
        self.volatility = volatility
        self.drift = drift

    def _next_price(self, symbol: str) -> float:
        """Advance price one tick via GBM."""
        shock = random.gauss(self.drift, self.volatility)
        self.prices[symbol] *= (1 + shock)
        return self.prices[symbol]

    def generate_tick(self, symbol: Optional[str] = None) -> dict:
        """Return a single OHLCV tick dict ready for JSON serialisation."""
        if symbol is None:
            symbol = random.choice(self.symbols)

        mid = self._next_price(symbol)
        spread = mid * 0.0005          # 0.05 % bid-ask spread
        half = spread / 2

        open_px  = round(mid + random.uniform(-half, half), 4)
        close_px = round(mid + random.uniform(-half, half), 4)
        high_px  = round(max(open_px, close_px) + random.uniform(0, half), 4)
        low_px   = round(min(open_px, close_px) - random.uniform(0, half), 4)
        volume   = random.randint(100, 8000)

        return {
            "trade_id":  str(uuid.uuid4()),
            "symbol":    symbol,
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "open":      open_px,
            "high":      high_px,
            "low":       low_px,
            "close":     close_px,
            "volume":    volume,
        }

    def generate_burst(self, n: int = 10) -> list[dict]:
        """Generate n ticks across random symbols."""
        return [self.generate_tick() for _ in range(n)]
