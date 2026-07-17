# Freight Rate Stream

Event-driven extension of the [EU Freight Rate Risk Monitor](https://github.com/khareparag/freight-rate-risk-monitor):
the published batch study, rebuilt as a streaming pipeline. Real Eurostat SPPI values replay
as an event stream, a consumer scores rate risk in motion with rolling z-scores, and alerts
leave as Kafka events plus HMAC-signed webhooks.

Stack: Kafka API (Redpanda), Python, FastAPI, pydantic contracts, DuckDB, Docker Compose.

## Quickstart (under 10 minutes)
    cp .env.example .env
    make up        # broker, console (:8080), webhook API (:8000/docs), consumer, receiver
    make demo      # replay 2019-2022; watch the 2020 air spike fire breach alerts
    make test

## The one honest sentence
I turned my published freight-rate study into an event-driven monitor: streaming ingest,
live z-score risk scoring, bi-directional webhooks. Simulation is labeled simulation:
tick noise is calibrated to the study's published CVs, never passed off as market data.

## Measured on this machine
[MEASURE AT BUILD: events/sec sustained | p50/p95 produce-to-alert latency | alerts fired
on 2019-2022 replay vs quiet-window count]

## Topics
freight.rates.quotes | market.fx.eurusd | freight.risk.alerts | freight.rates.dlq

## Limits, stated up front
Single-broker dev setup, not a production deployment. Quarterly source data, tick
interpolation is synthetic. Rate index proxies (H51 includes passenger air). Project-level
evidence of event-driven engineering, presented as exactly this.
