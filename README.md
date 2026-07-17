# Freight Rate Stream

Event-driven extension of the [EU Freight Rate Risk Monitor](https://github.com/khareparag/freight-rate-risk-monitor):
the published batch study, rebuilt as a streaming pipeline. Real Eurostat SPPI values replay
as an event stream, a consumer scores rate risk in motion with rolling z-scores, and alerts
leave as Kafka events plus HMAC-signed webhooks.

Stack: Kafka API (Redpanda), Python, FastAPI, pydantic contracts, DuckDB, Docker Compose.

![Architecture](docs/architecture.md) | [Demo GIF](docs/demo.gif)

## Quickstart (under 10 minutes, Docker Desktop required)

    cp .env.example .env
    make up        # broker, console (:8080), webhook API (:8000/docs), consumer, receiver, live FX feed
    make demo      # replay 2019-2022; watch the 2020 air spike fire breach alerts
    make test      # pytest inside the container, no host Python needed
    make measure   # metrics from the DuckDB sink -> data/metrics.json

No make (plain PowerShell / cmd):

    copy .env.example .env
    docker compose up -d --build
    docker compose run --rm producer
    docker compose run --rm --no-deps consumer pytest -q
    docker compose stop consumer
    docker compose run --rm --no-deps consumer python -m scripts.measure
    docker compose start consumer

Watch alerts arrive: Redpanda Console at http://localhost:8080 (topic freight.risk.alerts),
receiver log via `make logs` (or `docker compose logs -f receiver`).
Rerun from zero: `make reset` (drops broker state, consumer offsets and the DuckDB sink).

## The one honest sentence

I turned my published freight-rate study into an event-driven monitor: streaming ingest,
live z-score risk scoring, bi-directional webhooks. Simulation is labeled simulation:
tick noise is calibrated to the study's published CVs, never passed off as market data.

## Measured on this machine

[MEASURE AT BUILD: events/sec sustained | p50/p95 produce-to-alert latency | alerts fired
on 2019-2022 replay vs quiet-window count]

## Topics

freight.rates.quotes | market.fx.eurusd | freight.risk.alerts | freight.rates.dlq

## How it fits together

    src/producer_sim.py    SPPI replay, CV-calibrated ticks -> freight.rates.quotes
    src/producer_fx.py     ECB daily EURUSD poll (live feed) -> market.fx.eurusd
    src/webhook_app.py     FastAPI inbound webhook (HMAC verified) -> freight.rates.quotes
    src/consumer_risk.py   rolling z-score, 8-quarter window -> freight.risk.alerts + DuckDB + signed outbound webhooks
    src/receiver_demo.py   demo subscriber, verifies webhook signatures
    src/schemas.py         versioned pydantic event contracts, invalid events -> DLQ

Full picture with delivery semantics: [docs/architecture.md](docs/architecture.md).

## Risk rule, faithful to the study

v1 scored each quarter against a rolling 8-quarter window. The stream emits 12 ticks per
quarter, so the same 2-year lookback becomes a 96-tick window. Thresholds are recalibrated
for the 12x finer sampling (quarterly watch 1.5 / breach 2.5 becomes tick-level 2.5 / 3.5),
so the streaming system reproduces the study's selectivity instead of flagging tick noise.
Replay validation: the 2020 air-freight shock fires breach alerts where the study's charts
show the spike; a quiet-window replay (2015-2018) stays near zero. All four values are
env-tunable (.env).

## Limits, stated up front

Single-broker dev setup, not a production deployment. Quarterly source data, tick
interpolation is synthetic. Rate index proxies (H51 includes passenger air). Project-level
evidence of event-driven engineering, presented as exactly this.
