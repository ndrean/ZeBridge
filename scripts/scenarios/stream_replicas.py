#!/usr/bin/env python3
"""NATS_REPLICAS: the hub's streams in a three-member NATS cluster keep that many copies.

A private stack (recreate_recovery.Stack: its own database and identities) whose NATS is a
cluster of three nats-servers on this machine, one JetStream domain, routes between them.

  R1  no NATS_REPLICAS: the bridge creates every stream, KV bucket and object store with one copy
  R2  the bridge restarted with NATS_REPLICAS=3: every stream that already exists now has 3
      copies (the boot pass), each with two current followers
  R3  a tenant mapped while the bridge runs: its new streams are made with 3 copies at once
  R4  NATS_REPLICAS=3 against a lone nats-server: the bridge refuses to start, and says why
      (JetStream's StreamReplicasNotSupported at the first stream it makes)
  R5  NATS_REPLICAS=nine: refused before anything is touched
  R6  the bridge and admission are given the three servers (NATS_URL, a list) and the one they dial
      first is killed: a write still gets its verdict and lands in PostgreSQL, its change reaches the
      CDC stream, and both processes stay up (R6_ONE_URL=1 gives them that one server only: the
      control, which fails)
  R7  the member that leads a tenant's CDC stream dies (not the one the bridge dials) while rows are
      written: the stream is leaderless until the survivors elect one, and the bridge's publishes
      meet "no stream" meanwhile. Measured: the election's length, the bridge's retries; expected:
      the bridge stays up and every row reaches the stream

Usage:  python scripts/scenarios/stream_replicas.py [R7]   (R7: that case alone)

Needs what recreate_recovery.py needs (PostgreSQL superuser at 127.0.0.1:5432, nats-server,
a built bridge; ZB_BRIDGE_BIN picks another). Cleans up its databases and servers.
"""
import asyncio, os, pathlib, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import nats
from recreate_recovery import Stack, check, port, BRIDGE, T
from gc_isolation import PRINCIPAL, TENANT, Writer, present, version_ago

FAILS = []
NODES = 3


def ok(label, cond, detail=""):
    if not cond:
        FAILS.append(label)
    check(f"{label}{' — ' + detail if detail and not cond else ''}", cond)


class ClusterStack(Stack):
    """Stack with its nats-server replaced by three clustered ones; the bridge dials the first.
    Each member keeps its own copy of the account (a full resolver, as the generated conf has)."""
    resolver_interval = "2m"

    def start(self, tenants):
        self.tenants_at_start = tenants
        real_spawn, real_wait = self.spawn, self.wait_log
        self.spawn = lambda label, args, env: None          # Stack.start's single server: not started
        self.wait_log = lambda label, text, timeout=90: None
        try:
            super().start(tenants)
        finally:
            self.spawn, self.wait_log = real_spawn, real_wait
        conf = (self.tmp / f"{self.name}.conf").read_text()
        head = conf[:conf.index('\nhost: "127.0.0.1"')]
        clients = [port() for _ in range(NODES)]
        routes = [port() for _ in range(NODES)]
        route_list = ", ".join(f'"nats-route://127.0.0.1:{r}"' for r in routes)
        for i in range(NODES):
            path = self.tmp / f"{self.name}-n{i}.conf"
            path.write_text(head + f'\nserver_name: n{i}\nhost: "127.0.0.1"\nport: {clients[i]}\n'
                            f'jetstream {{ domain: hub, store_dir: "{self.tmp}/{self.name}-js{i}" }}\n'
                            f'cluster {{ name: zbc, host: "127.0.0.1", port: {routes[i]}, no_advertise: true, routes: [{route_list}] }}\n'
                            f'resolver: {{ type: full, dir: "{self.tmp}/{self.name}-jwt{i}", allow_delete: false, interval: "{self.resolver_interval}" }}\n')
            self.spawn(f"nats{i}", ["nats-server", "-c", str(path)], dict(os.environ))
        self.ident = self.tmp / f"{self.name}-id"
        for i in range(NODES):
            self.wait_log(f"nats{i}", "Server is ready")
        self.urls = [f"nats://127.0.0.1:{c}" for c in clients]
        self.url = self.urls[0]
        self.env = dict(self.env, NATS_URL=self.url)
        # JetStream needs a metadata leader before a stream can be made
        end = time.monotonic() + 60
        # Every member, not one: a bridge started when only the leader knew itself met
        # ClusterNoPeers making its first 3-copy stream.
        while not all("metadata leader" in open(self.log(f"nats{i}"), errors="replace").read().replace("no metadata leader", "") for i in range(NODES)):
            if time.monotonic() > end: raise RuntimeError("the cluster elected no JetStream metadata leader")
            time.sleep(0.5)


async def replicas(stack):
    """{stream: (replicas, current followers)} for every stream of the account."""
    nc = await nats.connect(stack.url, user_credentials=stack.bridge_creds, connect_timeout=5)
    try:
        js = nc.jetstream(domain="hub")
        out = {}
        for name in await js.streams_info():
            c = name.cluster
            followers = [r for r in (c.replicas or []) if r.current] if c else []
            out[name.config.name] = (name.config.num_replicas, len(followers))
        return out
    finally:
        await nc.close()


async def cdc_messages(stack, url):
    # -1 while the stream has no leader (an election after a member's death): not an answer.
    n = await js_call(url, stack.bridge_creds, lambda nc, js: js.stream_info(f"CDC_{TENANT}"), timeout=5)
    return n.state.messages if n else -1


async def own_member_dies(s):
    s.start({PRINCIPAL: TENANT})
    s.create_table({TENANT: 1}, "r6-")
    one = os.environ.get("R6_ONE_URL") == "1"
    s.env = dict(s.env, NATS_REPLICAS="3", MUTATION_ADMISSION="1", NATS_URL=s.urls[0] if one else ",".join(s.urls))
    s.spawn("admission", [str(BRIDGE), "--mutation-ingress"], s.env)
    s.wait_log("admission", "mutation admission ready")
    b = s.bridge_up()
    s.url = s.urls[1]                      # the scenario's own connections: a member that stays
    w = await Writer().open(s)
    try:
        v = await w.verdict(await w.insert("r6-before", version_ago(s, "2 seconds")), timeout=30)
        ok("R6 before: a write is applied", (v or {}).get("status") == "accepted", f"{v}")
        before = await cdc_messages(s, s.urls[1])
        s.procs["nats0"].kill(); s.procs["nats0"].wait()
        try:
            # Resent while the cluster elects new leaders for what n0 led (3.6–8.8 s measured,
            # past nats-py's 5 s publish timeout), as a client's outbox would.
            v = await w.verdict(await w.insert("r6-after", version_ago(s, "1 second"), resend_for=30), timeout=60)
        except Exception as e:             # nobody took the write: admission lost its only server
            v = {"error": f"{type(e).__name__}: {e}"}
        ok("R6 n0 dead: a write still gets its verdict", (v or {}).get("status") == "accepted", f"{v}")
        ok("R6 and lands in PostgreSQL", present(s, "r6-after"))
        end = time.monotonic() + 30
        while await cdc_messages(s, s.urls[1]) <= before and time.monotonic() < end:
            await asyncio.sleep(1)
        ok("R6 its change reaches the CDC stream", await cdc_messages(s, s.urls[1]) > before)
        for label in ("admission", b):
            text = open(s.log(label), errors="replace").read()
            ok(f"R6 {label} is still running", s.procs[label].poll() is None and "FATAL" not in text, text[-600:])
    finally:
        await w.close()


async def js_call(url, creds, fn, timeout=2):
    """One JetStream call on a fresh connection; None when it fails (a leaderless stream times out)."""
    try:
        nc = await nats.connect(url, user_credentials=creds, connect_timeout=3, max_reconnect_attempts=0)
    except Exception:
        return None
    try:
        return await fn(nc, nc.jetstream(domain="hub", timeout=timeout))
    except Exception:
        return None
    finally:
        await nc.close()


async def cdc_leader_dies(s):
    stream = f"CDC_{TENANT}"
    s.start({PRINCIPAL: TENANT})
    s.create_table({TENANT: 1}, "r7-")
    s.env = dict(s.env, NATS_REPLICAS="3", NATS_URL=",".join(s.urls))
    b = s.bridge_up()
    leader = lambda url: js_call(url, s.bridge_creds, lambda nc, js: js.stream_info(stream))
    # The leader must not be n0, the member the bridge is connected to: losing that one is an
    # outage (the transport reconnects, no retry budget spent), which is R6's case, not this one.
    for _ in range(20):
        info = await leader(s.urls[1])
        name = info.cluster.leader if info and info.cluster else None
        if name and name != "n0": break
        if name == "n0":
            await js_call(s.urls[1], s.bridge_creds, lambda nc, js: nc.request(f"$JS.hub.API.STREAM.LEADER.STEPDOWN.{stream}", b"", timeout=5))
        await asyncio.sleep(1)
    ok("R7 setup: the CDC stream is led by a member the bridge is not connected to", name not in (None, "n0"), f"leader {name}")
    if name in (None, "n0"): return
    dead = int(name[1:])
    survivor = s.urls[3 - dead]                     # the member that is neither n0 nor the leader
    before = info.state.messages

    rows, stop = [], asyncio.Event()

    async def write():
        i = 0
        while not stop.is_set():
            i += 1
            rid = f"r7-w{i:04d}"
            await asyncio.to_thread(s.sql, f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('{rid}', '{TENANT}', 'r7')")
            rows.append(rid)
            await asyncio.sleep(0.1)

    writer = asyncio.create_task(write())
    await asyncio.sleep(3)
    s.procs[f"nats{dead}"].kill(); s.procs[f"nats{dead}"].wait()
    killed = time.monotonic()
    elected = None
    while time.monotonic() - killed < 30:
        info = await leader(survivor)
        if info and info.cluster and info.cluster.leader and info.cluster.leader != name:
            elected = time.monotonic() - killed
            break
        await asyncio.sleep(0.2)
    await asyncio.sleep(max(0, 22 - (time.monotonic() - killed)))
    stop.set(); await writer

    # Rows, not messages: a backlog is published several events to a message (encodeGroup).
    async def ids_on_stream(nc, js):
        last = (await js.stream_info(stream)).state.last_seq
        found = set()
        for seq in range(before + 1, last + 1):
            m = await js.get_msg(stream, seq)
            found.update(x.decode() for x in __import__("re").findall(rb"r7-w\d{4}", m.data or b""))
        return found
    end = time.monotonic() + 60
    found = set()
    while time.monotonic() < end:
        found = await js_call(survivor, s.bridge_creds, ids_on_stream, timeout=5) or found
        if found >= set(rows): break
        await asyncio.sleep(2)
    missing = sorted(set(rows) - found)
    got = len(set(rows) & found)
    text = open(s.log(b), errors="replace").read()
    attempts = [int(a) for a in __import__("re").findall(r"NATS publish failed \(attempt (\d+)/", text)]
    print(f"  R7 measured: {stream} led by {name}, killed; new leader after "
          f"{'%.1f s' % elected if elected is not None else 'no election within 30 s'}; "
          f"bridge publish failures {len(attempts)}, highest attempt {max(attempts, default=0)}, "
          f"\"no stream\" answers {text.count('NoStreamResponse')}, waits as unavailable {text.count('NATS unavailable')}; "
          f"{got}/{len(rows)} rows on the stream")
    ok("R7 the bridge stays up through the election", s.procs[b].poll() is None and "Exhausted retries" not in text,
       text[text.find('FATAL') - 300:text.find('FATAL') + 300] if "FATAL" in text else text[-600:])
    ok("R7 every row written reaches the CDC stream", not missing, f"{got}/{len(rows)}, missing {missing[:5]}{'…' if len(missing) > 5 else ''}")


def wait_for(fn, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = fn()
        if v: return v
        time.sleep(1)
    return fn()


def main():
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb_repl_"))
    if sys.argv[1:] == ["R7"]:
        return r7(tmp)
    tenants = {"alice": "acme", "bob": "globex"}

    # ── R1–R3: a three-member cluster ──────────────────────────────────────────
    s = ClusterStack(tmp, "repl", 3600, {})
    try:
        s.start(tenants)
        s.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('zb_sensors', 'acme')")
        b = s.bridge_up()
        r = asyncio.run(replicas(s))
        for want in ("CDC_PUBLIC", "CDC_acme", "MUTATIONS", "VERDICTS", "KV_generations", "READINGS_acme"):
            ok(f"R1 {want} exists", want in r, f"streams: {sorted(r)}")
        ok("R1 without NATS_REPLICAS every stream has one copy", r and all(n == 1 for n, _ in r.values()),
           f"{ {k: v for k, v in r.items() if v[0] != 1} }")
        s.bridge_down(b)

        s.env = dict(s.env, NATS_REPLICAS="3")
        b = s.bridge_up()
        log = open(s.log(b), errors="replace").read()
        ok("R2 the boot pass says what it changed", "CDC_acme replicas 1 → 3" in log)
        r = wait_for(lambda: (lambda x: x if all(f == 2 for _, f in x.values()) else None)(asyncio.run(replicas(s))), 60) \
            or asyncio.run(replicas(s))
        ok("R2 every existing stream now has 3 copies", r and all(n == 3 for n, _ in r.values()),
           f"{ {k: v for k, v in r.items() if v[0] != 3} }")
        ok("R2 each with two current followers", all(f == 2 for _, f in r.values()),
           f"{ {k: v for k, v in r.items() if v[1] != 2} }")

        s.sql("INSERT INTO zebridge_user_tenants VALUES ('carol', 'initech');")
        r = wait_for(lambda: (lambda x: x if "CDC_initech" in x else None)(asyncio.run(replicas(s))), 90) or {}
        ok("R3 a tenant mapped at runtime gets its stream", "CDC_initech" in r, f"streams: {sorted(r)}")
        ok("R3 made with 3 copies at once", r.get("CDC_initech", (0,))[0] == 3, f"CDC_initech: {r.get('CDC_initech')}")
    finally:
        s.stop()

    # ── R4–R5: a lone nats-server ──────────────────────────────────────────────
    lone = Stack(tmp, "repl1", 3600, {})
    try:
        lone.start(tenants)
        # R4: a fresh server refuses the first stream the bridge makes (JetStream's own error);
        # one whose streams already exist refuses the boot pass. Either way the cause is named.
        for label, value, expect in (("R4", "3", ("StreamReplicasNotSupported", "could not be brought to NATS_REPLICAS=3")),
                                     ("R5", "nine", ("NATS_REPLICAS must be a number",))):
            lone.env = dict(lone.env, NATS_REPLICAS=value)
            lone.bridges += 1
            name = f"bridge{lone.bridges}"
            lone.spawn(name, [str(BRIDGE), "--pub", "rr_pub", "--slot", lone.name + "_slot", "--port", str(port())], lone.env)
            try:
                code = lone.procs[name].wait(timeout=60)
            except subprocess.TimeoutExpired:
                lone.procs[name].kill(); code = None
            text = open(lone.log(name), errors="replace").read()
            ok(f"{label} NATS_REPLICAS={value} on a lone server: the bridge stops", code not in (None, 0), f"exit {code}")
            ok(f"{label} and says why", any(e in text for e in expect), text[-600:])
    finally:
        lone.stop()

    # ── R6: the member the bridge and admission dial first dies ────────────────
    s6 = ClusterStack(tmp, "repl6", 3600, {})
    try:
        asyncio.run(own_member_dies(s6))
    finally:
        s6.stop()

    r7(tmp)


def r7(tmp):
    s7 = ClusterStack(tmp, "repl7", 3600, {})
    try:
        asyncio.run(cdc_leader_dies(s7))
    finally:
        s7.stop()
    print(f"\n{'PASS' if not FAILS else 'FAIL: ' + ', '.join(FAILS)}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
