import pytest
from pydantic import ValidationError

from src.schemas import RateQuote, RiskAlert


def test_rate_quote_roundtrip():
    q = RateQuote(source="sim-replay-sppi", market="DE", mode="air", value=101.3)
    q2 = RateQuote.model_validate_json(q.model_dump_json())
    assert q2.value == 101.3 and q2.event_type == "rate.quote"


def test_bad_market_rejected():
    with pytest.raises(ValidationError):
        RateQuote(source="sim-replay-sppi", market="XX", mode="air", value=1.0)
