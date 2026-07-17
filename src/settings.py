import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_QUOTES = "freight.rates.quotes"
TOPIC_FX = "market.fx.eurusd"
TOPIC_ALERTS = "freight.risk.alerts"
TOPIC_DLQ = "freight.rates.dlq"
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "change-me")
SUBSCRIBER_URL = os.getenv("SUBSCRIBER_URL", "http://localhost:9000/alerts")
Z_WATCH = float(os.getenv("Z_WATCH", "1.5"))
Z_BREACH = float(os.getenv("Z_BREACH", "2.5"))
WINDOW_N = int(os.getenv("WINDOW_N", "8"))
DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/stream.duckdb")
CALIB_CSV = os.getenv("CALIB_CSV", "data/prices_tidy_6.csv")
