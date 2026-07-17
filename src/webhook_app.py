"""Bi-directional webhook layer.

Inbound: carriers (simulated) POST rate updates; normalized to RateQuote and published.
Outbound: consumer_risk dispatches signed RiskAlert webhooks to subscribers.
OpenAPI docs at /docs.
"""
from confluent_kafka import Producer
from fastapi import FastAPI, Header, HTTPException, Request

from . import settings
from .schemas import InboundCarrierRate, RateQuote
from .webhook_sign import verify

app = FastAPI(title="Freight Rate Stream Webhooks", version="1.0")
producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/webhooks/rates/inbound", status_code=202)
async def inbound_rate(payload: InboundCarrierRate, request: Request,
                       x_signature: str = Header(default="")):
    raw = await request.body()
    if not verify(raw, x_signature):
        raise HTTPException(status_code=401, detail="bad signature")
    quote = RateQuote(source="webhook-inbound", market=payload.market,
                      mode=payload.mode, value=payload.offered_rate_index,
                      meta={"carrier_id": payload.carrier_id,
                            "valid_until": payload.valid_until})
    producer.produce(settings.TOPIC_QUOTES,
                     key=f"{quote.market}.{quote.mode}".encode(),
                     value=quote.model_dump_json().encode())
    producer.flush()
    return {"accepted": quote.event_id}
