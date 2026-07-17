"""Event contracts. Version every schema; validate at both ends."""
from datetime import datetime, timezone
from typing import Literal, Optional
from uuid import uuid4
from pydantic import BaseModel, Field

MARKETS = ("DE", "IT", "ES", "NL", "PL", "FR")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class RateQuote(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: Literal["rate.quote"] = "rate.quote"
    schema_version: Literal["1.0"] = "1.0"
    occurred_at: str = Field(default_factory=now_iso)
    source: Literal["sim-replay-sppi", "webhook-inbound"]
    market: Literal["DE", "IT", "ES", "NL", "PL", "FR"]
    mode: Literal["air", "road"]
    index_base: Literal["2021=100"] = "2021=100"
    value: float
    currency: Literal["EUR"] = "EUR"
    meta: Optional[dict] = None


class FxRate(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: Literal["fx.rate"] = "fx.rate"
    schema_version: Literal["1.0"] = "1.0"
    occurred_at: str = Field(default_factory=now_iso)
    source: Literal["ecb-daily"] = "ecb-daily"
    pair: Literal["EURUSD"] = "EURUSD"
    value: float


class RiskAlert(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: Literal["risk.alert"] = "risk.alert"
    schema_version: Literal["1.0"] = "1.0"
    occurred_at: str = Field(default_factory=now_iso)
    market: str
    mode: str
    rule: Literal["zscore_rolling"] = "zscore_rolling"
    window_n: int
    zscore: float
    threshold: float
    current_value: float
    baseline_mean: float
    baseline_std: float
    severity: Literal["watch", "breach"]
    source_event_id: str


class InboundCarrierRate(BaseModel):
    """Payload accepted on POST /webhooks/rates/inbound."""
    carrier_id: str
    market: Literal["DE", "IT", "ES", "NL", "PL", "FR"]
    mode: Literal["air", "road"]
    offered_rate_index: float
    valid_until: str
