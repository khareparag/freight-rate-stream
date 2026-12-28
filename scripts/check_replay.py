"""Compare the last 2019-2022 replay with the published one. Run after scripts.measure.

Only the seeded results are compared. Throughput and latency depend on the machine.
"""
import json
import sys

KEYS = ["quotes_total", "alerts_total", "alerts_by_severity",
        "breaches_by_src_year", "breaches_by_market_mode"]


def main():
    with open("data/metrics.json") as f:
        got = json.load(f)
    with open("docs/metrics/replay_2019-2022.json") as f:
        want = json.load(f)
    bad = [k for k in KEYS if got[k] != want[k]]
    for k in bad:
        print(f"{k}: got {got[k]}, published {want[k]}")
    print("replay differs" if bad else "replay matches the published run")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
