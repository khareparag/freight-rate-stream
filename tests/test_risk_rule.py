from src import settings
from src.consumer_risk import score, windows
from src.schemas import RateQuote


def q(v):
    return RateQuote(source="sim-replay-sppi", market="DE", mode="air", value=v)


def test_spike_fires_breach(monkeypatch):
    monkeypatch.setattr(settings, "WINDOW_N", 8)
    windows.clear()
    key = ("DE", "air")
    for v in [100, 100.5, 99.8, 100.2, 100.1]:
        assert score(key, q(v)) is None
    alert = score(key, q(140.0))
    assert alert is not None and alert.severity == "breach"
    assert alert.zscore > settings.Z_BREACH


def test_no_alert_during_warmup():
    windows.clear()
    key = ("DE", "air")
    # fewer than WINDOW_N // 2 observations: never alert, even on a wild value
    for v in [100, 100.1, 99.9]:
        assert score(key, q(v)) is None
    assert score(key, q(500.0)) is None
