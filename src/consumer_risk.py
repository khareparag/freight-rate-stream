"""Consume rate quotes, score rolling z-risk, emit alerts, sink to DuckDB."""
import json
from collections import defaultdict, deque
from statistics import mean, stdev

import duckdb
import httpx
from confluent_kafka import Consumer, Producer

from . import settings
from .schemas import RateQuote, RiskAlert
from .webhook_sign import sign

windows: dict[tuple, deque] = defaultdict(lambda: deque(maxlen=settings.WINDOW_N))


def score(key: tuple, quote: RateQuote) -> RiskAlert | None:
    w = windows[key]
    if len(w) >= settings.WINDOW_N // 2 and len(w) >= 3:
        m, s = mean(w), stdev(w)
        if s > 0:
            z = (quote.value - m) / s
            sev = "breach" if abs(z) >= settings.Z_BREACH else (
                "watch" if abs(z) >= settings.Z_WATCH else None)
            if sev:
                w.append(quote.value)
                return RiskAlert(
                    market=quote.market, mode=quote.mode,
                    window_n=len(w), zscore=round(z, 3),
                    threshold=settings.Z_BREACH if sev == "breach" else settings.Z_WATCH,
                    current_value=quote.value, baseline_mean=round(m, 3),
                    baseline_std=round(s, 4), severity=sev,
                    source_event_id=quote.event_id,
                )
    w.append(quote.value)
    return None


def main():
    consumer = Consumer({
        "bootstrap.servers": settings.KAFKA_BOOTSTRAP,
        "group.id": "risk-scorer", "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})
    db = duckdb.connect(settings.DUCKDB_PATH)
    db.execute("""CREATE TABLE IF NOT EXISTS quotes(
        event_id VARCHAR, occurred_at VARCHAR, source VARCHAR, market VARCHAR,
        mode VARCHAR, value DOUBLE)""")
    db.execute("""CREATE TABLE IF NOT EXISTS alerts(
        event_id VARCHAR, occurred_at VARCHAR, market VARCHAR, mode VARCHAR,
        zscore DOUBLE, severity VARCHAR, source_event_id VARCHAR)""")
    consumer.subscribe([settings.TOPIC_QUOTES])

    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            quote = RateQuote.model_validate_json(msg.value())
        except Exception:
            producer.produce(settings.TOPIC_DLQ, value=msg.value())
            continue
        db.execute("INSERT INTO quotes VALUES (?,?,?,?,?,?)", [
            quote.event_id, quote.occurred_at, quote.source,
            quote.market, quote.mode, quote.value])
        alert = score((quote.market, quote.mode), quote)
        if alert:
            body = alert.model_dump_json()
            producer.produce(settings.TOPIC_ALERTS,
                             key=f"{alert.market}.{alert.mode}".encode(),
                             value=body.encode())
            db.execute("INSERT INTO alerts VALUES (?,?,?,?,?,?,?)", [
                alert.event_id, alert.occurred_at, alert.market, alert.mode,
                alert.zscore, alert.severity, alert.source_event_id])
            try:  # outbound webhook, HMAC-signed
                httpx.post(settings.SUBSCRIBER_URL, content=body, headers={
                    "Content-Type": "application/json",
                    "X-Signature": sign(body)}, timeout=5.0)
            except httpx.HTTPError:
                pass  # alert stays on the topic; delivery is at-least-once via replay


if __name__ == "__main__":
    main()
