from src.consumer_risk import score, windows
from src.schemas import RateQuote


def q(v):
    return RateQuote(source="sim-replay-sppi", market="DE", mode="air", value=v)


def test_spike_fires_breach():
    windows.clear()
    key = ("DE", "air")
    for v in [100, 100.5, 99.8, 100.2, 100.1]:
        assert score(key, q(v)) is None
    alert = score(key, q(140.0))
    assert alert is not None and alert.severity == "breach"
