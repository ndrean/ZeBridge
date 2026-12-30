#!/usr/bin/env python3
"""How long the replication loop is held by changes that make the bridge ask PostgreSQL something.

The loop is one thread: while it waits for an answer, every tenant's rows wait behind it. On a local
PostgreSQL a question costs nothing and nobody sees it. On 2026-12-30, 4,000 accesses removed at once held
a hub 0.16 s each, ten minutes in all: one connection was opened for each.

So the bridge reaches PostgreSQL through a relay (netem.py) that makes each round trip 30 ms, and the cost
of a change is counted in round trips, which does not depend on the machine or on the distance. For each
kind of change: N of them, each its own transaction, then one ordinary row; how much later than alone does
that row reach NATS?

Usage:  python scripts/scenarios/pg_distance.py        (ZB_TEST_PG_DELAY_MS: another round trip)
Any scenario on a private stack (recreate_recovery.Stack) takes ZB_TEST_PG_DELAY_MS too.
Needs a PostgreSQL superuser at 127.0.0.1:${ZB_TEST_PG_PORT:-5432}, nats-server and zig-out/bin/bridge.
"""
import os, pathlib, sys, tempfile, time

import recreate_recovery as rr
from recreate_recovery import Stack, T, note

os.environ.setdefault("ZB_TEST_PG_DELAY_MS", "30")
RTT = float(os.environ["ZB_TEST_PG_DELAY_MS"]) / 1000
N = 50


def published(stack):
    return stack.metrics()["bridge_cdc_events_published_total"]


def arrival(stack, statements, rows=0):
    """Seconds from the commit of `statements` to the marker row that follows them being in NATS.
    `rows`: how many of the statements are published rows themselves."""
    time.sleep(1)
    before = published(stack)
    stack.sql("\n".join(statements) + f"\nINSERT INTO public.{T} (id, tenant_id, note) VALUES (gen_random_uuid()::text, 'acme', 'marker');")
    t = time.monotonic()
    while published(stack) < before + rows + 1:
        if time.monotonic() - t > 120: raise RuntimeError("the marker row never reached NATS")
        time.sleep(.01)
    return time.monotonic() - t


def held(stack, label, statements, most, rows=0):
    alone = sorted(arrival(stack, []) for _ in range(5))[2]
    trips = (arrival(stack, statements, rows) - alone) / len(statements) / RTT
    rr.check(f"{label}: {trips:.1f} round trips each, at most {most} ({len(statements)} hold replication {trips * RTT * len(statements):.1f} s)", trips <= most)


def run(stack):
    stack.create_table({"acme": 1}, "a-")
    label = stack.bridge_up()
    arrival(stack, [])
    note(f"PostgreSQL {RTT * 1000:.0f} ms away")
    held(stack, "ordinary rows", [f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('r-{i}', 'acme', 'x');" for i in range(N)], .2, rows=N)
    held(stack, "accesses opened", [f"INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('p-{i}', 'acme');" for i in range(N)], 2)
    held(stack, "accesses closed", [f"DELETE FROM zebridge_user_tenants WHERE principal = 'p-{i}';" for i in range(N)], 2)
    # Not counted as published: no stream, nobody is mapped to these tenants. What they cost is NATS's answer.
    held(stack, "first rows of new tenants", [f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('t-{i}', 'tenant-{i}', 'x');" for i in range(N)], .5)
    held(stack, "columns added", [f"ALTER TABLE public.{T} ADD COLUMN c{i} text;" for i in range(10)], 12)
    stack.bridge_down(label)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        stack = Stack(pathlib.Path(tmp), "pd", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try:
            stack.start({"seed-user": "acme"})
            run(stack)
        finally: stack.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
