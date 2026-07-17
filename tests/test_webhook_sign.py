from src.webhook_sign import sign, verify


def test_sign_verify_roundtrip():
    body = '{"severity": "breach", "zscore": 3.1}'
    assert verify(body.encode(), sign(body))


def test_tampered_body_rejected():
    sig = sign('{"severity": "breach"}')
    assert not verify(b'{"severity": "watch"}', sig)
