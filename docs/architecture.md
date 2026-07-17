# Architecture

```mermaid
flowchart LR
    SIM[producer_sim<br/>SPPI replay, CV-calibrated ticks] -->|freight.rates.quotes| K[(Redpanda<br/>Kafka API)]
    ECB[producer_fx<br/>ECB daily EURUSD] -->|market.fx.eurusd| K
    WH[webhook_app FastAPI<br/>POST /webhooks/rates/inbound<br/>HMAC verified] -->|freight.rates.quotes| K
    K -->|consume| C[consumer_risk<br/>rolling z-score, 8-quarter window]
    C -->|freight.risk.alerts| K
    C -->|invalid events| DLQ[(freight.rates.dlq)]
    C --> DB[(DuckDB sink<br/>quotes + alerts)]
    C -->|signed outbound webhook| R[receiver_demo<br/>signature check]
    DB -.-> V1[v1 monitor stats<br/>calibration + backtest truth]
```

Read path for an interviewer: real study data enters as an event stream, every event is
schema-validated, risk is scored in motion with the same z-score method the published
study used at rest, alerts leave the system both as events and as signed webhooks.

Delivery semantics: at-least-once. Failed webhook deliveries are non-fatal; alerts remain
on freight.risk.alerts for replay. Validation failures go to the DLQ, never dropped silently.
