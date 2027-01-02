#!/usr/bin/env python3
"""One bridge per database (DEPLOYMENT): a second one refuses to start, whatever its slot and publication.

The running bridge holds a session advisory lock on its replication connection. On a private stack:

  1. a bridge with its own slot, on its own publication or on the same one, stops with the reason and the running
     bridge's slot, and leaves no replication slot behind (it would keep WAL for ever);
  2. a spare with the same publication and slot is refused as before, and takes over as soon as the first is killed;
  3. two bridges started together, both past the check before either streams: one is left.
"""
import asyncio, pathlib, signal, sys, tempfile, time
import zb
import recreate_recovery as rr
from recreate_recovery import Stack, check, port, T

WHY = "another bridge already serves this database"


def start(stack, label, pub, slot):
    stack.spawn(label, [str(stack.bridge_bin), "--pub", pub, "--slot", slot, "--port", str(port())], stack.env)
    return stack.procs[label]


def ended(p, timeout=40):
    end = time.monotonic() + timeout
    while p.poll() is None and time.monotonic() < end: time.sleep(0.2)
    return p.poll()


def text(stack, label):
    return open(stack.log(label), errors="replace").read()


async def last_seq(stack):
    nc = await rr.nats.connect(stack.url, user_credentials=stack.bridge_creds, inbox_prefix=b"_INBOX.bridge")
    try: return (await nc.jetstream(domain="hub").stream_info("CDC_acme")).state.last_seq
    finally: await nc.close()


def published(stack, n):
    """A row written now reaches the tenant's stream."""
    before = asyncio.run(last_seq(stack))
    stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('live-{n}', 'acme', 'x')")
    for _ in range(60):
        if asyncio.run(last_seq(stack)) > before: return True
        time.sleep(0.5)
    return False


def run(stack):
    stack.start({"alice": "acme"})
    stack.create_table({"acme": 5}, "a")
    stack.sql("SELECT count(*) FROM zebridge_create_publication('other_pub')")
    first, slot = stack.bridge_up(), stack.name + "_slot"

    for label, pub in (("other", "other_pub"), ("samepub", "rr_pub")):
        p = start(stack, label, pub, f"{stack.name}_{label}")
        code, said = ended(p), text(stack, label)
        check(f"1. a second bridge on {pub}, its own slot: exit {code}, names the running one's slot", code not in (None, 0) and WHY in said and f"slot '{slot}'" in said)
    left = stack.sql(f"SELECT string_agg(slot_name, ' ') FROM pg_replication_slots WHERE slot_name LIKE '{stack.name}%'")
    check(f"1. no slot left behind ({left})", left == slot)
    check("1. the running bridge is not disturbed: a row is published", stack.procs[first].poll() is None and published(stack, 1))

    spare = start(stack, "spare", "rr_pub", slot)
    code = ended(spare)
    check(f"2. a spare on the same slot waits its turn: exit {code}", code not in (None, 0) and "HELD by another bridge" in text(stack, "spare"))
    stack.procs[first].send_signal(signal.SIGKILL)
    t0 = time.monotonic()
    second = stack.bridge_up()
    took = time.monotonic() - t0
    check(f"2. the first killed, the spare streams after {took:.1f} s and publishes", published(stack, 2))
    stack.bridge_down(second)

    pair = {l: start(stack, l, p, s) for l, p, s in (("raceA", "rr_pub", slot), ("raceB", "other_pub", stack.name + "_race"))}
    end = time.monotonic() + 60
    while all(p.poll() is None for p in pair.values()) and time.monotonic() < end: time.sleep(0.2)
    time.sleep(3)
    alive = [l for l, p in pair.items() if p.poll() is None]
    lost = [l for l in pair if l not in alive]
    check(f"3. two started together: {alive} left, {lost} refused",
          len(alive) == 1 and WHY in text(stack, lost[0]) and "Replication started successfully" in text(stack, alive[0]))


def main():
    with tempfile.TemporaryDirectory(prefix="zb-one-bridge-") as d:
        stack = Stack(pathlib.Path(d), "one", 120, {})
        try: run(stack)
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:500]}", False)
        finally:
            for label in [l for l in stack.procs if l != "nats"]: stack.bridge_down(label)
            # Slots of this test's own: a database with one cannot be dropped.
            stack.sql(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE '{stack.name}%'", "postgres")
            stack.stop()
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("one bridge per database: a second one refuses to start, a spare on the same slot takes over")
    return 0


if __name__ == "__main__":
    sys.exit(main())
