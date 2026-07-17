"""Consume rate quotes, score rolling z-risk, emit alerts, sink to DuckDB.

Sink writes are batched (one transaction per SINK_BATCH events or SINK_FLUSH_S
seconds): per-event autocommit throttled the consumer below the producer rate.
Scoring, alert publish and outbound webhooks stay per-event and immediate.
"""
import json
import signal
import time
from collections import defaultdict, deque
from statistics import mean, stdev

import duckdb
import httpx
from confluent_kafka import Consumer, Producer

from . import settings
from .schemas import RateQuote, RiskAlert, now_iso
from .webhook_sign import sign

windows: dict[tuple, deque] = defaultdict(lambda: deque(maxlen=settings.WINDOW_N))

SINK_BATCH = 500
SINK_FLUSH_S = 0.5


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
    webhook = httpx.Client(timeout=5.0)  # persistent connection to the subscriber
    db = duckdb.connect(settings.DUCKDB_PATH)
    db.execute("""CREATE TABLE IF NOT EXISTS quotes(
        event_id VARCHAR, occurred_at VARCHAR, consumed_at VARCHAR, source VARCHAR,
        market VARCHAR, mode VARCHAR, value DOUBLE, src_date VARCHAR)""")
    db.execute("""CREATE TABLE IF NOT EXISTS alerts(
        event_id VARCHAR, occurred_at VARCHAR, market VARCHAR, mode VARCHAR,
        zscore DOUBLE, severity VARCHAR, source_event_id VARCHAR)""")
    consumer.subscribe([settings.TOPIC_QUOTES])

    state = {"running": True}
    signal.signal(signal.SIGTERM, lambda *_: state.update(running=False))
    signal.signal(signal.SIGINT, lambda *_: state.update(running=False))

    q_buf: list[list] = []
    a_buf: list[list] = []
    last_flush = time.monotonic()

    def flush_sink():
        nonlocal last_flush
        if q_buf or a_buf:
            db.execute("BEGIN TRANSACTION")
            if q_buf:
                db.executemany(
                    "INSERT INTO quotes VALUES (?,?,?,?,?,?,?,?)", q_buf)
            if a_buf:
                db.executemany(
                    "INSERT INTO alerts VALUES (?,?,?,?,?,?,?)", a_buf)
            db.execute("COMMIT")
            q_buf.clear()
            a_buf.clear()
        last_flush = time.monotonic()

    while state["running"]:
        msg = consumer.poll(0.2)
        if msg is None or msg.error():
            if time.monotonic() - last_flush >= SINK_FLUSH_S:
                flush_sink()
            continue
        try:
            quote = RateQuote.model_validate_json(msg.value())
        except Exception:
            producer.produce(settings.TOPIC_DLQ, value=msg.value())
            producer.poll(0)
            continue
        q_buf.append([
            quote.event_id, quote.occurred_at, now_iso(), quote.source,
            quote.market, quote.mode, quote.value,
            (quote.meta or {}).get("src_date")])
        alert = score((quote.market, quote.mode), quote)
        if alert:
            body = alert.model_dump_json()
            producer.produce(settings.TOPIC_ALERTS,
                             key=f"{alert.market}.{alert.mode}".encode(),
                             value=body.encode())
            producer.poll(0)
            a_buf.append([
                alert.event_id, alert.occurred_at, alert.market, alert.mode,
                alert.zscore, alert.severity, alert.source_event_id])
            try:  # outbound webhook, HMAC-signed
                webhook.post(settings.SUBSCRIBER_URL, content=body, headers={
                    "Content-Type": "application/json",
                    "X-Signature": sign(body)})
            except httpx.HTTPError:
                pass  # alert stays on the topic; delivery is at-least-once via replay
        if len(q_buf) >= SINK_BATCH or time.monotonic() - last_flush >= SINK_FLUSH_S:
            flush_sink()

    flush_sink()
    producer.flush(5)
    consumer.close()
    db.close()  # clean checkpoint so the sink opens read-only for measurement


if __name__ == "__main__":
    main()
