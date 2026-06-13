"""Kafka producer: streams synthetic stock ticks to the configured topic."""

import json
import logging
import signal
import sys
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from config.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_RAW, PRODUCE_INTERVAL_MS, SYMBOLS
from producer.data_generator import StockDataGenerator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)


def _build_producer(retries: int = 10, delay: float = 2.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=3,
                linger_ms=5,
                batch_size=16384,
            )
            log.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d). Retrying in %.0fs...", attempt, retries, delay)
            time.sleep(delay)
            delay = min(delay * 1.5, 30)
    raise RuntimeError(f"Could not connect to Kafka after {retries} attempts.")


def _delivery_report(metadata, _exception=None) -> None:
    if _exception:
        log.error("Delivery failed: %s", _exception)


def run(ticks_per_symbol: int = 0) -> None:
    """
    Stream ticks to Kafka indefinitely (ticks_per_symbol=0) or until
    each symbol has emitted ticks_per_symbol messages (useful for tests).
    """
    producer = _build_producer()
    generator = StockDataGenerator()
    interval_s = PRODUCE_INTERVAL_MS / 1000.0

    counters = {sym: 0 for sym in SYMBOLS}
    total = 0

    def _shutdown(sig, frame):
        log.info("Shutting down producer (sent %d ticks total).", total)
        producer.flush()
        producer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    log.info(
        "Producing to topic '%s' at ~%.0f ticks/sec (interval=%dms).",
        KAFKA_TOPIC_RAW,
        1000 / PRODUCE_INTERVAL_MS,
        PRODUCE_INTERVAL_MS,
    )

    while True:
        for symbol in SYMBOLS:
            if ticks_per_symbol and counters[symbol] >= ticks_per_symbol:
                continue

            tick = generator.generate_tick(symbol)
            producer.send(
                KAFKA_TOPIC_RAW,
                key=symbol,
                value=tick,
            )
            counters[symbol] += 1
            total += 1

        if total % 500 == 0:
            log.info("Sent %d ticks total. Latest prices: %s",
                     total,
                     {s: f"${generator.prices[s]:.2f}" for s in SYMBOLS})

        if ticks_per_symbol and all(v >= ticks_per_symbol for v in counters.values()):
            break

        time.sleep(interval_s)

    producer.flush()
    producer.close()
    log.info("Producer finished. Total ticks sent: %d", total)


if __name__ == "__main__":
    run()
