import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_QUOTES = "freight.rates.quotes"
TOPIC_FX = "market.fx.eurusd"
TOPIC_ALERTS = "freight.risk.alerts"
TOPIC_DLQ = "freight.rates.dlq"
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "change-me")
SUBSCRIBER_URL = os.getenv("SUBSCRIBER_URL", "http://localhost:9000/alerts")
# Risk rule: v1 scored quarterly values against an 8-quarter rolling window.
# The stream emits 12 ticks per quarter, so the same 2-year lookback is 96 ticks.
# Thresholds are recalibrated for tick granularity (12x finer sampling than v1):
# quarterly watch 1.5 / breach 2.5 -> tick-level 2.5 / 3.5. Both env-tunable.
Z_WATCH = float(os.getenv("Z_WATCH", "2.5"))
Z_BREACH = float(os.getenv("Z_BREACH", "3.5"))
WINDOW_N = int(os.getenv("WINDOW_N", "96"))
DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/stream.duckdb")
CALIB_CSV = os.getenv("CALIB_CSV", "data/prices_tidy_6.csv")
