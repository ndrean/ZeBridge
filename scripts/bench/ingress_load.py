#!/usr/bin/env python3
"""Ingress load for scripts/bench/ingress.py: sensor_events inserts through NATS, verdicts timed.

The rows are 09-event's (examples/09-event/sensors.py); what varies is the write's ID and fate:

    legacy   Nats-Msg-Id = the reading's UUID hex, as sensors.py sends it
    zb1      a zb1 ID as libzb and zb-client-ts build it (escaped, framed, about 130 bytes)
    dup      phase 1 sends zb1 writes; after --dup-wait-s (past the duplicate window) phase 2
             resends the very same messages, which only the bridge itself can recognise
    reject   a --reject-share of the writes carries an unknown column: refused, and in a
             batch it fails the whole transaction, so the bridge replays that batch one by one
    single   one zb1 write at a time, each waiting for its own verdict: every write takes
             the listener's single-message path, so its latency is that path's alone

With --identities the writers are enrolled clients (storm.py enroll), one connection each, and the rows storm_items':
storm/send.py runs several such processes against a hub.

One JSON line on stdout at the end: sent, publish errors, verdicts by status, and verdict
latency percentiles (phase 2 apart for `dup`).
"""
import argparse, asyncio, collections, datetime, json, logging, math, pathlib, random, time, uuid

import msgpack
import nats

TABLE = "sensor_events"


def _uuid7():
    """RFC 9562 version 7 (48-bit milliseconds, then random), for Pythons before 3.14's uuid.uuid7."""
    r = int.from_bytes(random.randbytes(10), "big")
    return uuid.UUID(int=(time.time_ns() // 1_000_000) << 80 | 0x7 << 76 | (r >> 68 & 0xFFF) << 64 | 0b10 << 62 | (r & (1 << 62) - 1))


uuid7 = getattr(uuid, "uuid7", _uuid7)


def iso(ts):
    return datetime.datetime.fromtimestamp(ts, datetime.UTC).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def comp(s):
    """One message-ID component, escaped as the cores do (A-Z a-z 0-9 _ : pass, else ~HH)."""
    return "".join(chr(b) if b < 0x80 and (chr(b).isalnum() or chr(b) in "_:") else f"~{b:02X}" for b in s.encode())


def zb1_id(created_ms, client, key, version, table=TABLE):
    return f"zb1-t{created_ms}-INSERT-{comp(client)}-{comp(table)}-k1-{comp(key)}-{comp(version)}"


class Phase:
    def __init__(self):
        self.sent = 0
        self.errors = 0
        self.verdicts = {}
        self.ack_ms = []

    def summary(self):
        ms = sorted(self.ack_ms)
        p = lambda q: round(ms[min(len(ms) - 1, int(q * len(ms)))], 2) if ms else None
        return {"sent": self.sent, "publish_errors": self.errors, "verdicts": self.verdicts,
                "ack_p50_ms": p(.5), "ack_p90_ms": p(.9), "ack_p99_ms": p(.99), "ack_max_ms": p(1), "acks": len(ms)}


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", default="")
    ap.add_argument("--creds", default="")
    ap.add_argument("--principal", default="bob")
    ap.add_argument("--tenant", default="globex")
    ap.add_argument("--variant", choices=("legacy", "zb1", "dup", "reject", "single"), required=True)
    ap.add_argument("--rate", type=float, required=True, help="writes per second offered by this process")
    ap.add_argument("--seconds", type=float, required=True)
    ap.add_argument("--first-id", type=int, default=0)
    ap.add_argument("--workers", type=int, default=100, help="concurrent publishers, as sensors are")
    ap.add_argument("--reject-share", type=float, default=0.02)
    ap.add_argument("--dup-wait-s", type=float, default=8.0)
    ap.add_argument("--principals", default="", help="comma-separated principals, one connection each (creds in --creds-dir)")
    ap.add_argument("--creds-dir", default="")
    ap.add_argument("--identities", type=pathlib.Path, help="a directory of enrolled identities: one connection each, rows in storm_items")
    ap.add_argument("--offset", type=int, default=0, help="the first identity of this process")
    ap.add_argument("--count", type=int, default=25)
    ap.add_argument("--tenants", type=int, default=1, help="the identities' tenants, dealt out as ramp.py does: <tenant>-0000, …")
    ap.add_argument("--ordered", action="store_true", help="with --identities: a parent and its child at once, each naming the device's newest unanswered write, as the client libraries do; storm_items needs a column `parent` referencing its id")
    ap.add_argument("--late-parent", type=float, default=0, help="with --ordered: the parent leaves that many seconds after its child, which waits for it on the hub, and so does all that device writes next")
    ap.add_argument("--resend", type=float, default=0, help="seconds without a verdict after which a write is sent again, the same message, until it has one (an outbox's job): for a run in which services are killed")
    a = ap.parse_args()
    if not a.identities and not (a.url and a.creds):
        ap.error("--url and --creds, or --identities")
    if a.identities and a.variant != "zb1":
        ap.error("--identities goes with --variant zb1")

    logging.getLogger("asyncio").setLevel(logging.ERROR)  # a TLS warning per connection closed
    phases = [Phase(), Phase()]
    sent_at, answered, last = {}, {}, [0.0]
    tails, chained = {}, [0]
    # --resend: message ID → when it is due again, the delay after that one, what, whose. As libzb's outbox: at most 128
    # unanswered writes a device (the others wait at home), and a delay that doubles up to a minute.
    owed, resent, out, WINDOW = {}, [0], collections.Counter(), 128

    async def on_verdict(m):
        mid = m.subject.rsplit(".", 1)[-1]  # an ID never holds a dot
        if mid in answered:
            answered[mid].set()
        if mid in owed:
            out[owed.pop(mid)[3] % len(conns)] -= 1
        entry = sent_at.pop(mid, None)
        if entry is None:
            return  # another process's write
        t, ph = entry
        last[0] = time.monotonic()
        who = m.subject.split(".", 1)[1].rsplit(".", 1)[0]
        if tails.get(who) == mid:
            del tails[who]  # settled: the next write has nobody to wait for
        phases[ph].ack_ms.append((time.monotonic() - t) * 1000)
        try:
            status = json.loads(m.data).get("status", "?")
        except Exception:
            status = "unreadable"
        phases[ph].verdicts[status] = phases[ph].verdicts.get(status, 0) + 1

    # Writers spread over principals: one connection each, as devices are. Receipts are
    # grouped per principal, so how many principals share a batch matters.
    table = "storm_items" if a.identities else TABLE
    if a.identities:
        from nats.aio.client import RawCredentials
        ids = [json.loads(p.read_text()) for p in sorted(a.identities.glob("*.identity"))[a.offset:a.offset + a.count]]
        devices = [(d["principal"], ",".join(d.get("nats_urls") or [d["nats_url"]]), RawCredentials(d["creds"])) for d in ids]
    else:
        names = [x for x in a.principals.split(",") if x] or [a.principal]
        devices = [(name, a.url, f"{a.creds_dir}/{name}.creds" if a.principals else a.creds) for name in names]
    async def quiet(_e):
        pass  # a server that is being killed: the connection comes back by itself

    conns, held = [], {}
    for name, url, creds in devices:
        async def back(who=len(conns)):  # as the library does: what has no verdict is sent again on reconnecting
            held[who] = time.monotonic() + 5 * random.random()  # one moment for the whole device: its writes keep their order
            for mid, (_, delay, body, w) in list(owed.items()):
                if w % len(conns) == who:
                    owed[mid] = (held[who], delay, body, w)

        keep = {"max_reconnect_attempts": -1, "error_cb": quiet, "reconnected_cb": back} if a.resend else {}
        servers = url.split(",")
        servers = servers[len(conns) % len(servers):] + servers[:len(conns) % len(servers)]  # devices spread over the members
        if a.resend:  # each notices within 15 s that its member's machine has vanished
            keep |= {"dont_randomize": True, "ping_interval": 5, "max_outstanding_pings": 2}
        nc = await nats.connect(servers, **keep, user_credentials=creds, inbox_prefix=f"_INBOX.{name}".encode())
        await nc.subscribe(f"mutation_ack.{name}.*", cb=on_verdict)
        conns.append((name, nc, nc.jetstream()))
    period = a.workers / a.rate * (2 if a.ordered else 1)  # a turn is two writes, a parent and its child
    sent_log = []  # (msg_id, body) for the dup variant's phase 2

    async def publish(ph, mid, body, w=0):
        name, nc, js = conns[w % len(conns)]
        sent_at[mid] = (time.monotonic(), ph)
        if a.resend and (not nc.is_connected or time.monotonic() < held.get(w % len(conns), 0) + 1.5):
            # away, or not yet sent again: a new write waits behind the older ones, as in the library's outbox
            owed[mid] = (held.get(w % len(conns), 0) if nc.is_connected else time.monotonic() + a.resend, a.resend * 2, body, w)
            phases[ph].sent += 1
            return
        if a.resend:
            owed[mid] = (time.monotonic() + a.resend, a.resend * 2, body, w)
            phases[ph].sent += 1
        try:
            await js.publish(f"mutation.{name}.{table}.insert", body, headers={"Nats-Msg-Id": mid})
            phases[ph].sent += not a.resend
        except Exception:
            phases[ph].errors += 1
            if not a.resend:
                sent_at.pop(mid, None)

    async def resender():
        while True:
            await asyncio.sleep(1)
            late = [(mid, *o) for mid, o in owed.items() if time.monotonic() > o[0]]  # oldest first
            going = []
            for mid, _, delay, body, w in late:
                name, nc, js = conns[w % len(conns)]
                if mid not in owed or not nc.is_connected:
                    continue
                owed[mid] = (time.monotonic() + delay + random.random(), min(delay * 2, 60), body, w)
                resent[0] += 1
                going.append(js.publish(f"mutation.{name}.{table}.insert", body, headers={"Nats-Msg-Id": mid}))
            await asyncio.gather(*going, return_exceptions=True)  # started in order; what fails is still owed

    parents = set()  # parents on their way: a task nobody holds may be collected

    async def after(seconds, what):
        await asyncio.sleep(seconds)
        await what

    async def worker(w, until):
        sid = a.first_id + w
        k, t0 = 0, time.monotonic() + random.uniform(0, period)
        while True:
            due = t0 + k * period
            if due >= until:
                return
            await asyncio.sleep(max(0.0, due - time.monotonic()))
            k += 1
            while a.resend and out[w % len(conns)] + 2 > WINDOW:
                await asyncio.sleep(.05)
            eid, now = uuid7(), time.time()
            row = {"event_id": str(eid), "tenant_id": a.tenant, "sensor_id": sid, "kind": "temperature",
                   "value": round(21 + 2 * math.cos(now), 3), "updated_at": iso(now)}
            if a.variant == "reject" and random.random() < a.reject_share:
                row["no_such_column"] = 1
            client = f"sensor-{sid}"
            if a.identities:
                who = w % len(conns)
                client, t = conns[who][0], a.tenant if a.tenants == 1 else f"{a.tenant}-{(a.offset + who) % a.tenants:04d}"
                pair = []
                for rid, parent in ((f"s-{eid}", None), (f"s-{eid}-c", f"s-{eid}")) if a.ordered else ((f"s-{eid}", None),):
                    row = {"id": rid, "tenant_id": t, "note": "light", "updated_at": iso(now)} | ({"parent": parent} if parent else {})
                    write, ms = {"key": {"id": rid}, "data": row, "version": row["updated_at"], "client_id": client}, int(now * 1000)
                    if a.ordered:
                        before = tails.get(client)
                        chained[0] += before is not None
                        write |= {"ordering": 1, "predecessor": before}
                        ms = max(ms, int(before.split("-")[1][1:]) if before else 0)  # never dated before the write it follows
                    mid = zb1_id(ms, client, rid, row["updated_at"], table)
                    if a.ordered:
                        tails[client] = mid
                    out[who] += 1
                    pair.append(publish(0, mid, msgpack.packb(write), w))
                if a.late_parent and a.ordered:
                    parents.add(p := asyncio.ensure_future(after(a.late_parent, pair.pop(0)))); p.add_done_callback(parents.discard)
                await asyncio.gather(*pair)  # started in order: the parent is on the wire first
                continue
            body = msgpack.packb({"key": {"event_id": row["event_id"]}, "data": row, "version": row["updated_at"], "client_id": client})
            mid = eid.hex if a.variant == "legacy" else zb1_id(int(now * 1000), client, row["event_id"], row["updated_at"])
            if a.variant == "dup":
                sent_log.append((mid, body, w))
            await publish(0, mid, body, w)

    async def settle(ph, timeout=30):
        end = time.monotonic() + timeout
        while time.monotonic() < end and sum(phases[ph].verdicts.values()) < phases[ph].sent:
            await asyncio.sleep(.1)

    async def single(until):
        while time.monotonic() < until:
            eid, now = uuid7(), time.time()
            row = {"event_id": str(eid), "tenant_id": a.tenant, "sensor_id": a.first_id, "kind": "temperature",
                   "value": round(21 + 2 * math.cos(now), 3), "updated_at": iso(now)}
            client = f"sensor-{a.first_id}"
            body = msgpack.packb({"key": {"event_id": row["event_id"]}, "data": row, "version": row["updated_at"], "client_id": client})
            mid = zb1_id(int(now * 1000), client, row["event_id"], row["updated_at"])
            answered[mid] = asyncio.Event()
            await publish(0, mid, body)
            try:
                await asyncio.wait_for(answered[mid].wait(), 10)
            except asyncio.TimeoutError:
                pass
            answered.pop(mid, None)

    start = time.monotonic()
    again = asyncio.create_task(resender()) if a.resend else None
    if a.variant == "single":
        await single(start + a.seconds)
    else:
        await asyncio.gather(*(worker(w, start + a.seconds) for w in range(a.workers)))
    sent_s = time.monotonic() - start
    await settle(0, 600 if a.resend else 30)
    if again:
        again.cancel()
    result = {"variant": a.variant, "offered_per_s": a.rate, "seconds": a.seconds, "phase1": phases[0].summary(),
              "sent_s": round(sent_s, 2), "answered_s": round(last[0] - start, 2), "chained": chained[0], "resent": resent[0]}
    if a.variant == "dup":
        await asyncio.sleep(a.dup_wait_s)  # past the duplicate window: only the bridge can tell
        resend_start = time.monotonic()
        chunk = max(1, len(sent_log) // a.workers)

        async def resend(part):
            for i, (mid, body, w) in enumerate(part):
                due = resend_start + (i * a.workers) / a.rate
                await asyncio.sleep(max(0.0, due - time.monotonic()))
                await publish(1, mid, body, w)  # the same principal: a receipt is per principal

        await asyncio.gather(*(resend(sent_log[i:i + chunk]) for i in range(0, len(sent_log), chunk)))
        await settle(1)
        result["phase2_duplicates"] = phases[1].summary()
    result["unverdicted"] = len(sent_at)
    print(json.dumps(result), flush=True)
    for _, nc, _ in conns:
        await nc.drain()


if __name__ == "__main__":
    asyncio.run(main())
