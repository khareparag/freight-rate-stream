"""Measure pipeline metrics from the DuckDB sink. Run AFTER a replay finished and
the consumer caught up (make measure stops the consumer first to release the lock).

Reports measured values only. Nothing here is estimated.
"""
import json
import os

import duckdb

DB = os.getenv("DUCKDB_PATH", "data/stream.duckdb")
OUT = os.getenv("METRICS_OUT", "data/metrics.json")


def one(db, sql):
    return db.execute(sql).fetchone()


def connect():
    try:
        return duckdb.connect(DB, read_only=True)
    except duckdb.Error:  # WAL pending after an unclean stop: open read-write once
        duckdb.connect(DB).close()
        return duckdb.connect(DB, read_only=True)


def main():
    db = connect()
    m = {}

    m["quotes_total"] = one(db, "SELECT count(*) FROM quotes")[0]
    m["quotes_by_source"] = dict(db.execute(
        "SELECT source, count(*) FROM quotes GROUP BY 1 ORDER BY 1").fetchall())

    row = one(db, """
        SELECT epoch_ms(max(CAST(consumed_at AS TIMESTAMPTZ)))
             - epoch_ms(min(CAST(consumed_at AS TIMESTAMPTZ)))
        FROM quotes""")
    wall_ms = row[0] or 0
    m["consume_wall_seconds"] = round(wall_ms / 1000, 2)
    m["events_per_sec_sustained"] = (
        round(m["quotes_total"] / (wall_ms / 1000), 1) if wall_ms > 0 else None)

    row = one(db, """
        SELECT quantile_cont(lag_ms, 0.50), quantile_cont(lag_ms, 0.95), max(lag_ms)
        FROM (SELECT epoch_ms(CAST(consumed_at AS TIMESTAMPTZ))
                   - epoch_ms(CAST(occurred_at AS TIMESTAMPTZ)) AS lag_ms FROM quotes)""")
    m["ingest_lag_ms"] = {"p50": row[0], "p95": row[1], "max": row[2]}

    m["alerts_total"] = one(db, "SELECT count(*) FROM alerts")[0]
    m["alerts_by_severity"] = dict(db.execute(
        "SELECT severity, count(*) FROM alerts GROUP BY 1 ORDER BY 1").fetchall())

    row = one(db, """
        SELECT quantile_cont(lat_ms, 0.50), quantile_cont(lat_ms, 0.95)
        FROM (SELECT epoch_ms(CAST(a.occurred_at AS TIMESTAMPTZ))
                   - epoch_ms(CAST(q.occurred_at AS TIMESTAMPTZ)) AS lat_ms
              FROM alerts a JOIN quotes q ON a.source_event_id = q.event_id)""")
    m["produce_to_alert_latency_ms"] = {"p50": row[0], "p95": row[1]}

    m["breaches_by_src_year"] = dict(db.execute("""
        SELECT substr(q.src_date, 1, 4) AS yr, count(*)
        FROM alerts a JOIN quotes q ON a.source_event_id = q.event_id
        WHERE a.severity = 'breach' AND q.src_date IS NOT NULL
        GROUP BY 1 ORDER BY 1""").fetchall())

    m["breaches_by_market_mode"] = {
        f"{r[0]}/{r[1]}": r[2] for r in db.execute("""
        SELECT market, mode, count(*) FROM alerts
        WHERE severity = 'breach' GROUP BY 1, 2 ORDER BY 3 DESC""").fetchall()}

    text = json.dumps(m, indent=2)
    print(text)
    try:
        with open(OUT, "w") as f:
            f.write(text + "\n")
    except OSError:
        pass


if __name__ == "__main__":
    main()
