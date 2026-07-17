"""Replay the real SPPI series as an event stream.

Real quarterly index values (v1 study, prices_tidy_6.csv) are emitted in order per
(market, mode). Between quarters, tick-level noise is interpolated, calibrated to the
market's published CV (v1 results_6.json). This is a labeled simulation for pipeline
development, not market tick data.
"""
import argparse
import json
import random
import time

import pandas as pd
from confluent_kafka import Producer

from . import settings
from .schemas import RateQuote

CALIB_CV = {  # from v1 results_6.json, cv_by_geo
    ("DE", "air"): 0.148, ("DE", "road"): 0.0992,
    ("IT", "air"): 0.2821, ("IT", "road"): 0.0529,
    ("ES", "air"): 0.1081, ("ES", "road"): 0.0791,
    ("NL", "air"): 0.0859, ("NL", "road"): 0.0988,
    ("PL", "air"): 0.1196, ("PL", "road"): 0.1672,
    ("FR", "air"): 0.186, ("FR", "road"): 0.0741,
}
TICKS_PER_QUARTER = 12
SIM_SEED = 42


def load_series(path: str, replay: str | None) -> pd.DataFrame:
    df = pd.read_csv(path)
    # v1 tidy columns: date (quarter end), geo, mode, value
    df = df.rename(columns={"geo": "market"})
    if replay:
        y0, y1 = replay.split("-")
        df = df[df["date"].str[:4].between(y0, y1)]
    return df.sort_values("date")


def ticks(row_value: float, next_value: float, cv: float, rng: random.Random):
    """Interpolate quarterly step into ticks with CV-scaled noise."""
    for i in range(TICKS_PER_QUARTER):
        base = row_value + (next_value - row_value) * i / TICKS_PER_QUARTER
        noise = rng.gauss(0, cv * base * 0.05)
        yield round(base + noise, 3)


def produce_safe(producer: Producer, topic: str, key: bytes, value: bytes):
    """Produce with local-queue backpressure instead of BufferError crashes."""
    while True:
        try:
            producer.produce(topic, key=key, value=value)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.5)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--speed", type=int, default=50,
                    help="events per second; 0 = unthrottled")
    ap.add_argument("--replay", type=str, default=None, help="e.g. 2019-2022")
    args = ap.parse_args()

    rng = random.Random(SIM_SEED)
    producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP})
    df = load_series(settings.CALIB_CSV, args.replay)

    sent = 0
    t0 = time.monotonic()
    for (market, mode), g in df.groupby(["market", "mode"], sort=True):
        rows = list(zip(g["date"].tolist(), g["value"].tolist()))
        cv = CALIB_CV.get((market, mode), 0.1)
        for (d0, v0), (_d1, v1) in zip(rows, rows[1:]):
            for tick in ticks(v0, v1, cv, rng):
                evt = RateQuote(
                    source="sim-replay-sppi", market=market, mode=mode,
                    value=tick,
                    meta={"sim_seed": SIM_SEED, "calib_cv": cv, "src_date": d0},
                )
                produce_safe(
                    producer, settings.TOPIC_QUOTES,
                    key=f"{market}.{mode}".encode(),
                    value=evt.model_dump_json().encode(),
                )
                sent += 1
                if args.speed > 0 and sent % args.speed == 0:
                    producer.flush()
                    time.sleep(1)
    producer.flush()
    elapsed = time.monotonic() - t0
    print(json.dumps({
        "sent": sent,
        "elapsed_s": round(elapsed, 2),
        "producer_events_per_sec": round(sent / elapsed, 1) if elapsed > 0 else None,
        "replay": args.replay,
    }))


if __name__ == "__main__":
    main()
