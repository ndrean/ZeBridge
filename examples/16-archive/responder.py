#!/usr/bin/env python3
"""The responder: one tenant's readings, answered from Parquet plus the live stream.

    manifest (NATS KV) ── files ──▶ local cache ──┐
                                                   ├─▶ DuckDB view `readings` ─▶ zb.serve handlers
    stream READINGS_<tenant> after covers_up_to ─▶ hot tail ┘

It holds nothing durable. At start it reads the manifest, fetches the Parquet files it names
(once: they never change; with --days, only the period's, by their max_ms) and follows the
stream from `covers_up_to + 1` into the hot tail.
When the archiver moves the manifest (read by exact key every 10 s), the new files join
the view and the hot rows they cover leave it: a reading is counted once, from Parquet or
from the tail, never both.

Questions, on query.<tenant>.<name>:

    count                         {"rows", "archived", "hot", "held", "covers_up_to", "files"}
                                  (held: rows the hot tail keeps in memory)
    per_minute {"kind", "minutes": 10}   {"columns", "rows"}: count and average per minute
    latest     {"kind"}           {"columns", "rows"}: each sensor's last reading
    export     {"sensor_id", "hours": 1} {"csv"}: one sensor's average per minute, a column per kind

    NATS_URL=… python3 examples/16-archive/responder.py --tenant acme --creds readings-acme.creds

One credential, `bridge --mint-responder --name readings-acme --tenant acme`: it answers
the questions and reads acme's readings and manifests. NATS_CREDS, when set, is used for
the stream and the manifest instead (a stack whose responder grants predate readings).
"""
import argparse, asyncio, csv, io, os, pathlib, sys, threading, time

import duckdb
import nats
from nats.js.api import ConsumerConfig, DeliverPolicy

import common
from zebridge import ZeBridge


MANIFEST_S = float(os.environ.get("ZB_MANIFEST_S", "10"))   # shorter in the scenarios


class Readings:
    """The DuckDB side: Parquet files + hot tail, behind one view, under one lock."""

    def __init__(self, cache: pathlib.Path, days: float | None = None):
        self.cache, self.days = cache, days
        self.db = duckdb.connect()
        self.lock = threading.Lock()
        self.files: list[pathlib.Path] = []
        self.covers = 0
        self.archived = 0
        with self.lock:
            self.db.execute(f"CREATE TABLE hot ({common.COLUMNS})")
            self.view()

    def view(self):
        # Resent readings (same sensor, kind, sensor time) count once, the latest one kept.
        parquet = f"SELECT * FROM read_parquet({[str(f) for f in self.files]!r})" if self.files else \
            f"SELECT * FROM hot WHERE false"
        self.db.execute(f"""CREATE OR REPLACE VIEW readings AS
            SELECT * FROM ({parquet} UNION ALL SELECT * FROM hot WHERE stream_seq > {self.covers})
            QUALIFY row_number() OVER (PARTITION BY sensor_id, kind, sensor_ts ORDER BY stream_seq DESC) = 1""")

    def manifest(self, m: dict):
        # With --days, only the files holding a reading of that period: a file's max_ms says so
        # without opening it. A file written before the bounds existed has none and is kept.
        # shortcut: a file that leaves the period stays in the cache folder; prune it there before years of history.
        floor = time.time() * 1000 - self.days * 86_400_000 if self.days else None
        wanted = [f for f in m["files"] if floor is None or f.get("max_ms", floor) >= floor]
        files = common.fetch_files(wanted, self.cache)   # outside the lock: may download
        with self.lock:
            self.files, self.covers = files, m["covers_up_to"]
            self.archived = sum(f["rows"] for f in wanted)
            self.db.execute(f"DELETE FROM hot WHERE stream_seq <= {self.covers}")
            self.view()

    def add(self, rows: list[dict]):
        with self.lock:
            self.db.executemany(
                # The archive's conversion (layout.utc_ts): a hot row and its Parquet copy must hold
                # the same instant, or the view counts a reading twice across the boundary.
                f"INSERT INTO hot VALUES (?, ?, ?, ?, {common.utc_ts('?')}, {common.utc_ts('?')}, ?)",
                [(r["tenant"], r["sensor_id"], r["kind"], r["value"], r["sensor_ms"], r["received_ms"], r["stream_seq"]) for r in rows])

    def query(self, sql: str, params=()) -> dict:
        with self.lock:
            cur = self.db.execute(sql, params)
            cols = [d[0] for d in cur.description]
            rows = [[v.isoformat() if hasattr(v, "isoformat") else v for v in r] for r in cur.fetchall()]
        return {"columns": cols, "rows": rows}


async def follow(r: Readings, tenant: str, creds: str, ready: threading.Event):
    """Manifest first, then the stream after it; a new manifest revision moves the boundary."""
    nc = await common.connect(os.environ.get("NATS_CREDS") or creds)
    js = nc.jetstream()
    stream = common.stream_for(tenant)
    info = await common.stream_when_there(js, tenant)
    m, rev = await common.read_manifest(nc, tenant)
    if m:
        await asyncio.to_thread(r.manifest, m)
    start = max(r.covers + 1, info.state.first_seq)
    if m and info.state.first_seq > r.covers + 1:   # an empty stream past the archive is a hole too
        print(f"⚠️ the stream starts at {info.state.first_seq}, the archive covers up to {r.covers}: a hole", flush=True)
    sub = await js.subscribe(common.subject_filter(tenant), stream=stream, ordered_consumer=True,
                             config=ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=start))
    print(f"responder {tenant}: {len(r.files)} file(s) up to {r.covers}, the stream from {start}", flush=True)
    ready.set()

    async def manifests():
        # Polled, not watched: a watch is a consumer on the bucket, which could follow
        # every tenant's keys; a direct get of one exact key is all the grant allows. Every 10 s:
        # it only frees the hot rows a new file covers, and each read brings the whole manifest
        # (once a second cost the hub 17 GB in half a day, 2026-12-30).
        seen = rev
        while True:
            await asyncio.sleep(MANIFEST_S)
            try:
                m, now = await common.read_manifest(nc, tenant)
            except Exception as e:
                print(f"manifest: {e}", flush=True)
                continue
            if m and now != seen:
                seen = now
                await asyncio.to_thread(r.manifest, m)
                print(f"manifest: {len(r.files)} file(s), covers up to {r.covers}", flush=True)

    # Its failure is the follower's (a file the new manifest names cannot be fetched): a task's
    # exception is otherwise kept until someone asks, and the responder answered from the old files.
    watching = asyncio.create_task(manifests())
    batch = []
    while True:
        if watching.done():
            watching.result()
        try:
            msg = await sub.next_msg(timeout=0.2)
            row = common.reading(msg)
            # Already in a file: a first start follows the stream from its beginning while the
            # archiver catches up, and inserting what the view filters out cost minutes and memory.
            if row is not None and row["stream_seq"] > r.covers:
                batch.append(row)
            if len(batch) < 1000:
                continue
        except nats.errors.TimeoutError:
            pass
        if batch:
            r.add(batch)
            batch = []


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tenant", required=True)
    ap.add_argument("--creds", required=True, help="a responder's creds (bridge --mint-responder): answers the questions")
    ap.add_argument("--queue", default="readings")
    ap.add_argument("--cache", default="/var/cache/zb-readings", help="the Parquet files, fetched once")
    ap.add_argument("--days", type=float, help="serve only files with a reading in the last DAYS days (default: all)")
    a = ap.parse_args()

    url = common.nats_url()   # before anything: a container must name its server
    # The cache holds the fetched files and libzb's own small database: a tenant with no
    # archive yet fetches nothing, and libzb could not open its file in a missing folder.
    pathlib.Path(a.cache).mkdir(parents=True, exist_ok=True)
    r = Readings(pathlib.Path(a.cache), a.days)
    ready = threading.Event()
    failed: list = []

    def run_follow():
        try:
            asyncio.run(follow(r, a.tenant, a.creds, ready))
        except BaseException as e:
            if ready.is_set():
                # After the start the main thread is in zb.wait() and never looks again: stop here,
                # so systemd starts a responder that follows (Restart=always). Until 2026-12-28 the hub's
                # answered for a day from readings that no longer moved.
                print(f"🔴 the follower stopped: {type(e).__name__}: {e}", flush=True)
                os._exit(1)
            failed.append(e)   # said by the main thread, which then stops
            ready.set()

    # A dead follower must stop the responder WITH its reason: answering from a replica that
    # no longer moves would be wrong, and "did not answer in 60 s" hid an S3 refusal once.
    threading.Thread(target=run_follow, daemon=True, name="follow").start()
    ready.wait()
    if failed:
        e = failed[0]
        sys.exit(e.code if isinstance(e, SystemExit) else f"🔴 the stream or the archive's files could not be read: {type(e).__name__}: {e}")

    def own(tenant: str):
        if tenant != a.tenant:   # one responder per tenant: never answer another's data
            raise PermissionError(f"this responder serves {a.tenant}, not {tenant}")

    def count(q: dict, tenant: str):
        own(tenant)
        rows, hot = r.query(f"SELECT count(*), count(*) FILTER (WHERE stream_seq > {r.covers}) FROM readings")["rows"][0]
        held = r.query("SELECT count(*) FROM hot")["rows"][0][0]
        return {"rows": rows, "archived": rows - hot, "hot": hot, "held": held, "covers_up_to": r.covers, "files": len(r.files)}

    def per_minute(q: dict, tenant: str):
        own(tenant)
        return r.query("SELECT date_trunc('minute', sensor_ts) AS minute, count(*) AS n, round(avg(value), 3) AS avg "
                       "FROM readings WHERE kind = ? AND sensor_ts >= now() - to_minutes(?) GROUP BY 1 ORDER BY 1",
                       (q["kind"], int(q.get("minutes", 10))))

    def latest(q: dict, tenant: str):
        own(tenant)
        return r.query("SELECT sensor_id, arg_max(value, sensor_ts) AS value, max(sensor_ts) AS sensor_ts "
                       "FROM readings WHERE kind = ? GROUP BY 1 ORDER BY 1", (q["kind"],))

    def export(q: dict, tenant: str):
        # A report as a driver would send it: a line per minute, a column per kind, archive and
        # hot tail alike (the view). Pivoted here, not by DuckDB's PIVOT: its kinds would be read
        # by a first query outside the parameters.
        own(tenant)
        hours = min(max(int(q.get("hours", 1)), 1), 24 * 31)
        long = r.query("SELECT strftime(date_trunc('minute', sensor_ts) AT TIME ZONE 'UTC', '%Y-%m-%d %H:%M') AS minute, "
                       "kind, round(avg(value), 2) FROM readings WHERE sensor_id = ? AND sensor_ts >= now() - to_hours(?) "
                       "GROUP BY 1, 2 ORDER BY 1", (str(q["sensor_id"]), hours))["rows"]
        kinds = sorted({k for _, k, _ in long})
        table: dict[str, dict] = {}
        for minute, kind, avg in long:
            table.setdefault(minute, {})[kind] = avg
        out = io.StringIO()
        w = csv.writer(out, lineterminator="\n")
        w.writerow(["minute_utc", *kinds])
        w.writerows([m, *(row.get(k, "") for k in kinds)] for m, row in table.items())
        return {"csv": out.getvalue()}

    with ZeBridge(nats_url=url, creds_path=a.creds, ca_file=os.environ.get("NATS_TLS_CA"),
                  db_path=str(pathlib.Path(a.cache) / "zb.sqlite3"), client_id=f"readings-{a.tenant}", heartbeat_ms=0) as zb:
        n = zb.serve([a.tenant], {"count": count, "per_minute": per_minute, "latest": latest, "export": export}, queue=a.queue)
        print(f"answering count, per_minute, latest, export on query.{a.tenant}.<name> ({n} subject(s))", flush=True)
        zb.wait()


if __name__ == "__main__":
    main()
