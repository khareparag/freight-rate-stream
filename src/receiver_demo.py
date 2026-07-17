"""Demo subscriber: receives outbound alert webhooks, verifies signature, prints."""
import json
import uvicorn
from fastapi import FastAPI, Header, Request

from .webhook_sign import verify

app = FastAPI(title="Demo Alert Receiver")


@app.post("/alerts")
async def alerts(request: Request, x_signature: str = Header(default="")):
    raw = await request.body()
    ok = verify(raw, x_signature)
    evt = json.loads(raw)
    print(f"[receiver] sig_ok={ok} {evt['severity'].upper()} "
          f"{evt['market']}/{evt['mode']} z={evt['zscore']}")
    return {"received": True, "signature_valid": ok}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9000)
