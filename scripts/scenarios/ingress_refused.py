#!/usr/bin/env python3
"""One write PostgreSQL refuses does not slow down the writes around it, and a write alone is three round trips.

A refused write used to send its whole batch through one write at a time, several round trips each: with PostgreSQL
30 ms away, 200 writes took half a minute because of one. PostgreSQL is put far away here (50 ms a round trip, or
ZB_TEST_PG_DELAY_MS), and 200 writes wait in NATS for the bridge:

  A  all good: how long they take
  B  two of them refused by a CHECK: those two are rejected, the 198 others are written once each, in order, and the
     whole takes a few round trips more than A
  C  the refusal comes only at COMMIT (a deferred constraint), which does not say whose it is: the same, found by halves, in a few seconds
  D  writes sent one at a time: each under four round trips, its verdict included

A private stack; needs a PostgreSQL superuser at 127.0.0.1, nats-server and a built bridge.
ZB_BRIDGE_BIN runs another bridge: one from before the change fails B, C and D.
"""
import asyncio, os, pathlib, statistics, sys, tempfile, time, uuid

os.environ["ZB_TEST_PG_DELAY_MS"] = RTT = os.environ.get("ZB_TEST_PG_DELAY_MS") or "50"

import msgpack, nats

import recreate_recovery as rr
import zb
from recreate_recovery import Js, Stack, check, note

N, WHO = 200, "ing"
SUB = zb.TOPOLOGY["subjects"]


def body(key, n, note_):
    return msgpack.packb({"key": {"id": key}, "data": {"id": key, "n": n, "note": note_}, "client_id": "c1",
                          "version": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})


async def run(s):
    s.start({WHO: "_default"})
    s.sql("CREATE TABLE ing_row (id uuid PRIMARY KEY, n int, note text CHECK (note <> 'refused'), updated_at timestamptz NOT NULL DEFAULT now());"
          "CREATE TABLE ran (id uuid, at bigserial);"
          "CREATE FUNCTION ran() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS $$ BEGIN INSERT INTO ran VALUES (NEW.id); RETURN NEW; END $$;"
          "CREATE TRIGGER ran AFTER INSERT ON ing_row FOR EACH ROW EXECUTE FUNCTION ran();"
          # refused only at COMMIT
          "CREATE FUNCTION late() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.note = 'late' THEN RAISE EXCEPTION 'late' USING ERRCODE = '23514'; END IF; RETURN NULL; END $$;"
          "CREATE CONSTRAINT TRIGGER late AFTER INSERT ON ing_row DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION late();"
          "SELECT * FROM zebridge_enable('public.ing_row', public_reason => 'ingress fixture', writable => true, version_col => 'updated_at', "
          "allow_physical_deletes => true, generations => false, publication => 'rr_pub', dry_run => false)")
    if b := os.environ.get("ZB_BRIDGE_BIN"): s.bridge_bin = b
    s.env.update(ZB_INGRESS_LANES="1", MUTATION_RATE_PER_PRINCIPAL="100000", MUTATION_RATE_BURST="100000")
    label = s.bridge_up(); s.wait_log(label, "Ready! Pulling mutations")
    look = await Js().open(s)
    check("the tenant mapping is published", await look.tenants_ready(s.creds)); await look.close()
    nc = await nats.connect(s.url, user_credentials=s.creds[WHO], inbox_prefix=f"_INBOX.{WHO}".encode())
    js, verdicts = nc.jetstream(domain="hub"), {}

    async def verdict(m):
        d = zb.decode(m.data)
        if d.get("status"): verdicts.setdefault(m.subject.split(".", 2)[2], (d["status"], time.monotonic()))
    await nc.subscribe(f"{SUB['mutation_ack_prefix']}.{WHO}.>", cb=verdict)
    await nc.flush()
    subject = zb.subject(SUB["mutations_prefix"], WHO, "ing_row") + ".insert"

    async def send(key, n, note_):
        mid = f"zb1-t{int(time.time() * 1000)}-INSERT-c1-ing_row-k1-{uuid.uuid4().hex}-v"
        await js.publish(subject, body(key, n, note_), headers={"Nats-Msg-Id": mid}, timeout=5)
        return mid

    async def answered(mids, budget):
        end = time.monotonic() + budget
        while time.monotonic() < end and not all(m in verdicts for m in mids): await asyncio.sleep(.01)
        return sum(m in verdicts for m in mids)

    await answered([await send(str(uuid.uuid4()), 0, "warm")], 30)

    async def case(name, bad):
        nonlocal label
        s.bridge_down(label)
        keys = [str(uuid.uuid4()) for _ in range(N)]
        mids = [await send(k, i, bad if bad and i in (70, 140) else name) for i, k in enumerate(keys)]
        label = s.bridge_up()
        n = await answered(mids, 120)
        ids = ",".join(f"'{k}'" for k in keys)
        times = sorted(verdicts[m][1] for m in mids if m in verdicts)
        took = times[-1] - t_ready(times)
        good = [k for i, k in enumerate(keys) if not (bad and i in (70, 140))]
        rows = s.sql(f"SELECT id FROM ing_row JOIN ran USING (id) WHERE id IN ({ids}) ORDER BY at").split()
        ran = s.sql(f"SELECT count(*), count(DISTINCT id) FROM ran WHERE id IN ({ids})")
        refused = [i for i, m in enumerate(mids) if verdicts.get(m, ("",))[0] not in ("accepted", "applied")]
        check(f"{name}: {n} verdicts of {N}, refused: {refused}", n == N and refused == ([70, 140] if bad else []))
        check(f"{name}: the others are written once each, in order ({ran})", rows == good and ran == f"{len(good)}|{len(good)}")
        return took

    # from the first verdict: the start of the bridge is not what is measured
    t_ready = lambda times: times[0]  # noqa: E731
    a = await case("A", None); note(f"A: {a:.2f} s")
    for name, bad, trips in (("B", "refused", 40), ("C", "late", 200)):   # C: halves, about 8 tries for each of the two
        t = await case(name, bad)
        check(f"{name}: {t:.2f} s from the first verdict to the last", t < a + trips * float(RTT) / 1000)

    took = []
    for _ in range(20):
        t = time.monotonic(); mid = await send(str(uuid.uuid4()), 0, "one")
        await answered([mid], 20); took.append(verdicts[mid][1] - t)
    trips = statistics.median(took) * 1000 / float(RTT)
    check(f"D: one write alone, verdict included: {statistics.median(took) * 1000:.0f} ms, {trips:.1f} round trips", trips < 4)
    await nc.close()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-refused-") as d:
        s = Stack(pathlib.Path(d), f"ir{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try: asyncio.run(run(s))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
        finally: s.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
