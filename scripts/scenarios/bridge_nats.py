#!/usr/bin/env python3
"""What the bridge does when NATS goes away, and when it is told to stop: the contract, played.

The rule behind every case: PostgreSQL is told an LSN only after NATS has acknowledged it, so a
bridge that waits and a bridge that stops lose nothing; the replication slot replays what was not
acknowledged. NATS is "back" when a publish is acknowledged again; there is no other health check.

  A  started before NATS     the bridge waits at boot (no limit, backoff 100 ms → 5 s) and starts
                             when NATS answers. A supervisor's restart therefore never loops.
  B  NATS away, no writes    the ring does not move, the bridge waits as long as NATS is away.
  C  NATS away under writes  publishes wait (one tenant or two); the ring holds the events; when
                             NATS is back they are delivered by the same process.
  D  SIGTERM, NATS up        the flush thread drains the ring, the last acknowledged LSN goes to
                             PostgreSQL, exit 0; one-tenant and two-tenant batches.
  E  SIGTERM, NATS down      the bridge exits 0 anyway (it used to hang in a reconnect loop with
                             one-tenant batches); the next start replays the slot, replica exact.
  F  ring full 30 s          the WAL reader has had no free slot for 30 s: the bridge stops with
                             exit 1. A supervisor starts it at once, NATS still down: it waits at
                             boot (A), then the slot replays, replica exact.

Nothing restarts a stopped bridge but its supervisor (Compose `restart: unless-stopped`, systemd
`Restart=on-failure`): F shows that supervisor's restart is all recovery needs.

A libzb client follows tenant t_a and is the witness: after each case its replica must equal
PostgreSQL. Needs psql and nats-server, a ReleaseSafe bridge, a ReleaseFast libzb, and a PostgreSQL superuser
at 127.0.0.1:${ZB_TEST_PG_PORT:-5432}. Private stack; about 5 minutes.
"""
import asyncio, itertools, os, pathlib, sys, tempfile, threading, time

import zb  # noqa: F401  (environment checks)
import recreate_recovery as rr
from recreate_recovery import T, Client, Js, Stack, check

SMALL_RING = "1024"     # fills in about 25 s at this feed rate
seq = itertools.count()


async def until(pred, budget):
    t0 = time.monotonic()
    while time.monotonic() - t0 < budget:
        if pred(): return round(time.monotonic() - t0, 1)
        await asyncio.sleep(0.25)


class Feed:
    """A row every 50 ms; with two_lanes both tenants in one transaction, so the batch spans two
    lanes and takes the async PubAck window instead of the one-lane publish."""
    def __init__(self, s, two_lanes):
        self.s, self.two, self.stop = s, two_lanes, threading.Event()
        self.t = threading.Thread(target=self.run); self.t.start()

    def run(self):
        while not self.stop.is_set():
            i = next(seq)
            rows = f"('f-{i}', 't_a', 'feed')" + (f", ('g-{i}', 't_b', 'feed')" if self.two else "")
            self.s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES {rows}")
            time.sleep(0.05)

    def end(self):
        self.stop.set(); self.t.join()


async def run(tmp):
    s = Stack(tmp, "bn", 20, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    c = None
    conf = str(tmp / f"{s.name}.conf")

    def nats_down():
        p = s.procs.pop("nats"); p.terminate(); p.wait()

    def nats_up():
        s.spawn("nats", ["nats-server", "-c", conf], dict(os.environ))
        s.wait_log("nats", "Server is ready")

    def nats_up_later(secs):
        threading.Thread(target=lambda: (time.sleep(secs), nats_up())).start()

    def blog(label):
        return open(s.log(label), errors="replace").read()

    want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731

    async def exact(what):
        final = want()
        secs = await until(lambda: c.rows() == final, 90)
        check(f"{what}: replica exact ({secs} s)", secs is not None)

    def sigterm(label, budget):
        p = s.procs.pop(label); t0 = time.monotonic(); p.terminate()
        try: return p.wait(timeout=budget), round(time.monotonic() - t0, 1)
        except Exception: p.kill(); p.wait(); return None, budget

    try:
        s.start({"dev-a": "t_a", "dev-b": "t_b"})
        s.create_table({"t_a": 200, "t_b": 10}, "a")

        # ── A: started before NATS ─────────────────────────────────────────────
        nats_down(); nats_up_later(10)
        bridge = s.bridge_up()
        check("A: a bridge started before NATS waits for it, then starts", "NATS unavailable at" in blog(bridge))
        js = await Js().open(s)
        check("A: the tenant mapping is published", await js.tenants_ready(s.creds))
        await js.close()
        c = Client(s, "witness", "dev-a", "t_a"); c.start()
        await exact("A: the witness seeded")

        # ── B: NATS away, nothing written ──────────────────────────────────────
        nats_down(); await asyncio.sleep(45)
        check("B: NATS away 45 s with no writes: the bridge waits (the ring never moved)",
              s.procs[bridge].poll() is None and "Ring buffer full" not in blog(bridge))
        nats_up()
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-b', 't_a', 'x')")
        await exact("B: NATS back, the same bridge publishes")

        # ── C: NATS away under writes, one tenant then two ─────────────────────
        for two in (False, True):
            kind = "two-tenant" if two else "one-tenant"
            f = Feed(s, two); await asyncio.sleep(2)
            nats_down(); await asyncio.sleep(20)
            check(f"C: NATS away 20 s under {kind} writes: the bridge waits", s.procs[bridge].poll() is None)
            nats_up(); await asyncio.sleep(2); f.end()
            await exact(f"C: NATS back, {kind} rows delivered by the same process")

        # ── D: SIGTERM with NATS up ────────────────────────────────────────────
        for two in (False, True):
            kind = "two-tenant" if two else "one-tenant"
            f = Feed(s, two); await asyncio.sleep(3)
            label = bridge
            rc, secs = sigterm(bridge, 30); f.end()
            check(f"D: SIGTERM under {kind} writes, NATS up: drained, exit {rc} in {secs} s",
                  rc == 0 and "Flush thread completed - all events published" in blog(label))
            bridge = s.bridge_up()
            await exact(f"D: restarted after the {kind} stop")

        # ── E: SIGTERM with NATS down ──────────────────────────────────────────
        for two in (False, True):
            kind = "two-tenant" if two else "one-tenant"
            f = Feed(s, two); await asyncio.sleep(2)
            nats_down(); await asyncio.sleep(5)
            rc, secs = sigterm(bridge, 30); f.end()
            check(f"E: SIGTERM under {kind} writes, NATS down: exit {rc} in {secs} s", rc == 0)
            nats_up(); bridge = s.bridge_up()
            await exact(f"E: restarted, the slot replayed what NATS never acknowledged ({kind})")

        # ── F: ring full 30 s, then a supervisor's restart ─────────────────────
        s.procs.pop(bridge).terminate()
        s.env["RING_BUFFER_COUNT"] = SMALL_RING
        bridge = s.bridge_up()
        f = Feed(s, True); await asyncio.sleep(2)
        nats_down()
        rc = None
        for _ in range(120):
            await asyncio.sleep(1)
            rc = s.procs[bridge].poll()
            if rc is not None: break
        check(f"F: ring of {SMALL_RING} full for 30 s: the bridge stops with exit {rc}",
              rc == 1 and "FATAL: ring full for >30s" in blog(bridge))
        s.procs.pop(bridge)
        nats_up_later(10)           # the supervisor restarts the bridge at once, NATS still down
        bridge = s.bridge_up()
        check("F: restarted with NATS down, it waited at boot", "NATS unavailable at" in blog(bridge))
        f.end()
        await exact("F: the slot replayed")
        check("the witness: the same process throughout", c.exited() is None)
    finally:
        if c: c.stop()
        s.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="zb-bn-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:400]}", False)
    sys.exit(1 if rr.failed else 0)
