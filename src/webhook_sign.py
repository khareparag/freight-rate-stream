import hashlib
import hmac

from . import settings


def sign(body: str) -> str:
    return hmac.new(settings.WEBHOOK_SECRET.encode(), body.encode(),
                    hashlib.sha256).hexdigest()


def verify(body: bytes, signature: str) -> bool:
    expect = hmac.new(settings.WEBHOOK_SECRET.encode(), body,
                      hashlib.sha256).hexdigest()
    return hmac.compare_digest(expect, signature)
