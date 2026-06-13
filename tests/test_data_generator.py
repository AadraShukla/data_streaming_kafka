import pytest
from producer.data_generator import StockDataGenerator
from config.config import SYMBOLS


@pytest.fixture
def gen():
    return StockDataGenerator()


def test_tick_has_required_fields(gen):
    tick = gen.generate_tick()
    for field in ("trade_id", "symbol", "timestamp", "open", "high", "low", "close", "volume"):
        assert field in tick, f"Missing field: {field}"


def test_tick_symbol_in_valid_set(gen):
    for _ in range(50):
        tick = gen.generate_tick()
        assert tick["symbol"] in SYMBOLS


def test_ohlcv_invariants(gen):
    for _ in range(100):
        t = gen.generate_tick()
        assert t["high"] >= t["open"],  "high < open"
        assert t["high"] >= t["close"], "high < close"
        assert t["low"]  <= t["open"],  "low > open"
        assert t["low"]  <= t["close"], "low > close"
        assert t["high"] >= t["low"],   "high < low"
        assert t["volume"] > 0,         "volume <= 0"


def test_specific_symbol(gen):
    tick = gen.generate_tick("AAPL")
    assert tick["symbol"] == "AAPL"


def test_generate_burst_length(gen):
    burst = gen.generate_burst(20)
    assert len(burst) == 20


def test_prices_positive(gen):
    for _ in range(50):
        t = gen.generate_tick()
        assert t["close"] > 0
        assert t["open"] > 0


def test_timestamp_format(gen):
    import re
    tick = gen.generate_tick()
    pattern = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z"
    assert re.match(pattern, tick["timestamp"]), f"Bad timestamp: {tick['timestamp']}"
