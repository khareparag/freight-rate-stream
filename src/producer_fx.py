"""Poll ECB daily euro reference rate (real feed, no API key) -> market.fx.eurusd."""
import time
import xml.etree.ElementTree as ET

import httpx
from confluent_kafka import Producer

from . import settings
from .schemas import FxRate

ECB_URL = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml"


def fetch_usd() -> float:
    xml = httpx.get(ECB_URL, timeout=10.0, follow_redirects=True).text
    root = ET.fromstring(xml)
    for cube in root.iter("{http://www.ecb.int/vocabulary/2002-08-01/eurofxref}Cube"):
        if cube.get("currency") == "USD":
            return float(cube.get("rate"))
    raise RuntimeError("USD rate not found")


def main(poll_seconds: int = 3600):
    producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})
    while True:
        try:
            evt = FxRate(value=fetch_usd())
            producer.produce(settings.TOPIC_FX, value=evt.model_dump_json().encode())
            producer.flush()
            print(f"fx published {evt.value}")
            time.sleep(poll_seconds)
        except Exception as e:  # network hiccup: log, back off, keep the loop alive
            print(f"fx fetch failed: {e}; retry in 60s")
            time.sleep(60)


if __name__ == "__main__":
    main()
