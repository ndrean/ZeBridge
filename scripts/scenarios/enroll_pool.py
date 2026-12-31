#!/usr/bin/env python3
"""/enroll and /renew on pooled writer connections (src/writer_pool.zig).

Both used to dial PostgreSQL on every request. Now the connections stay open between
requests, so this checks what a kept connection could get wrong, on a private stack:

  A. sequential renewals share one connection; a burst of PERMITS all answer, on at most
     PERMITS connections; a minute unused closes them
  B. every kept connection killed by the server: the next renewals answer 200, not an error
  C. nothing is cached: a revocation, a purge request, a lost membership each refuse the very
     next renewal (a JWT minted after a revocation would outlive it at NATS); a key never
     enrolled is refused too, and a new membership is in the next JWT
  D. PostgreSQL not answering is not a refusal: an invites table locked for longer than the
     statement timeout gives 503 and leaves the code unspent; the code then works, once,
     whatever the number of simultaneous attempts
  E. a writer role still limited to 20 (an older init SQL): the bridge serves 18 at once and
     says so
  F. the bridge's own questions, asked in the replication loop: 100 new mappings ask PostgreSQL
     nothing (only a principal whose ban NATS retains is asked about: has it a revoked key?), and
     as many removed at once (was a purge asked for?) share one connection; that connection
     killed, the next mapping is published and a revoked principal's ban is still not lifted;
     NATS silent when it is asked: no ban is lifted, and the log says so

Usage:  python scripts/scenarios/enroll_pool.py
Needs a PostgreSQL superuser at 127.0.0.1:${ZB_TEST_PG_PORT:-5432}, with max_connections of
at least 60, nats-server and zig-out/bin/bridge.
"""
import base64, concurrent.futures, json, os, pathlib, signal, subprocess, sys, tempfile, time, urllib.error, urllib.parse, urllib.request

import nkeys

import recreate_recovery as rr
from recreate_recovery import Stack, note

PERMITS = 32          # Config.Http.max_concurrent_enrolls
PURGE = "it asks them to delete their local data"   # the ban's log line
IDLE_SECONDS = 60     # Config.Http.enroll_pg_idle_seconds


def check(ok, label):
    rr.check(label, ok)


def new_key():
    kp = nkeys.from_seed(nkeys.encode_seed(os.urandom(32), nkeys.PREFIX_BYTE_USER))
    return kp, kp.public_key.decode()


def get(stack, path, **params):
    url = f"http://127.0.0.1:{stack.http_port}{path}?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=30) as r: return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        with e: return e.code, json.loads(e.read())
    except Exception as e: return type(e).__name__, {}


def renew(stack, key):
    kp, pub = key
    ts = int(time.time())
    sig = base64.urlsafe_b64encode(kp.sign(f"zebridge-renew:{pub}:{ts}".encode())).rstrip(b"=").decode()
    return get(stack, "/renew", user_pubkey=pub, ts=ts, sig=sig)


def tags(body):
    part = body["jwt"].split(".")[1]
    return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))["nats"].get("tags", [])


def enrolled(stack, name, tenant="acme"):
    key = new_key()
    stack.sql(f"INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('{name}', '{tenant}');"
              f"INSERT INTO zebridge_principal_keys (user_pubkey, principal, tenant_id) VALUES ('{key[1]}', '{name}', '{tenant}');")
    return key


def writers(stack):
    return int(stack.sql(f"SELECT count(*) FROM pg_stat_activity WHERE usename = '{stack.name}_w'"))


def at_once(n, f):
    with concurrent.futures.ThreadPoolExecutor(n) as ex: return list(ex.map(f, range(n)))


def arm(stack):
    """The bridge signs enrollments: the client signing key of this stack's own account."""
    store = (stack.tmp / f"{stack.name}-id" / "operator.store").read_text()
    keys = dict(l.split("=", 1) for l in store.splitlines() if "=" in l and not l.startswith("#"))
    stack.env.update(ZB_SIGNING_SEED=keys["SK_CLIENT_SEED"], ZB_INGRESS_LANES="1",
                     ZB_ACCOUNT_PUB=nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode())


def run(stack):
    label = stack.bridge_up()
    base = writers(stack)
    dev = enrolled(stack, "dev1")

    note("A. one connection, then a burst, then none")
    got = [renew(stack, dev)[0] for _ in range(20)]
    check(got == [200] * 20 and writers(stack) == base + 1, f"20 renewals in a row answered on one connection ({writers(stack) - base} open)")
    got = at_once(PERMITS, lambda _: renew(stack, dev)[0])
    n = writers(stack) - base
    check(got == [200] * PERMITS and 1 <= n <= PERMITS, f"{PERMITS} at once all answered, on {n} connections: {({c: got.count(c) for c in set(got)})}")

    note("B. connections killed by the server")
    stack.sql(f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE usename = '{stack.name}_w'")
    got = at_once(8, lambda _: renew(stack, dev)[0])
    check(got == [200] * 8, f"the next 8 renewals answered: {got}")

    note("C. read live")
    stack.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('dev1', 'beta')")
    status, body = renew(stack, dev)
    check(status == 200 and any("beta" in t for t in tags(body)) and any("acme" in t for t in tags(body)), f"a new membership is in the next JWT: {tags(body) if body else status}")
    gone = enrolled(stack, "dev2")
    check(renew(stack, gone)[0] == 200, "dev2 renews")
    stack.sql("UPDATE zebridge_principal_keys SET revoked_at = now() WHERE principal = 'dev2'")
    status, body = renew(stack, gone)
    check(status == 403 and "purge" not in body, f"revoked: the very next renewal is refused ({status})")
    stack.sql("INSERT INTO zebridge_purges (principal) VALUES ('dev2')")
    status, body = renew(stack, gone)
    check(status == 403 and body.get("purge") is True, "revoked with a purge: the answer says so")
    left = enrolled(stack, "dev3")
    stack.sql("DELETE FROM zebridge_user_tenants WHERE principal = 'dev3'")
    status, body = renew(stack, left)
    check(status == 403 and "membership" in body["error"], "no membership left: refused")
    check(renew(stack, new_key())[0] == 403, "a key never enrolled: refused")

    note("D. no answer is not a refusal")
    stack.sql("INSERT INTO zebridge_invites (code, principal, tenant_id) VALUES ('enroll-pool-000001', 'dev4', 'acme')")
    key = new_key()
    lock = subprocess.Popen([*stack.psql, "-d", stack.name], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)
    lock.stdin.write("BEGIN; LOCK TABLE zebridge_invites; SELECT pg_sleep(8);\n"); lock.stdin.close()
    time.sleep(1)
    t0 = time.monotonic()
    status, _ = get(stack, "/enroll", code="enroll-pool-000001", user_pubkey=key[1])
    check(status == 503 and time.monotonic() - t0 < 7, f"invites locked: {status} after {time.monotonic() - t0:.1f} s")
    lock.wait()
    check(stack.sql("SELECT used_at IS NULL FROM zebridge_invites WHERE code = 'enroll-pool-000001'") == "t", "and the code is not spent")
    got = at_once(PERMITS, lambda _: get(stack, "/enroll", code="enroll-pool-000001", user_pubkey=key[1])[0])
    check(sorted(got) == [200] + [403] * (PERMITS - 1), f"then {PERMITS} attempts at once redeem it once: {({c: got.count(c) for c in set(got)})}")
    check(renew(stack, key)[0] == 200, "the enrolled key renews")
    stack.sql("INSERT INTO zebridge_invites (code, principal, tenant_id) VALUES ('enroll-pool-000002', 'dev4', 'beta')")
    t0 = time.monotonic()
    status, body = get(stack, "/enroll", code="enroll-pool-000002", user_pubkey=new_key()[1])
    took = time.monotonic() - t0
    check(status == 200 and all(any(x in t for t in tags(body)) for x in ("acme", "beta")), f"a second invite for dev4 joins: both tenants are in its JWT ({took * 1000:.0f} ms)")

    note("F. one connection for the mappings")
    sessions = lambda: int(stack.sql(f"SELECT pg_stat_get_db_sessions(oid) FROM pg_database WHERE datname = '{stack.name}'"))
    logged = lambda: open(stack.log(label), errors="replace").read()

    def mapped(prefix, n):
        t = time.monotonic()
        while logged().count(f"published to KV: '{prefix}") < n and time.monotonic() - t < 60: time.sleep(.1)
        return logged().count(f"published to KV: '{prefix}") >= n, time.monotonic() - t
    time.sleep(2); before = sessions()
    stack.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) SELECT 'fleet-' || i, 'acme' FROM generate_series(1, 100) i")
    done, took = mapped("fleet-", 100)
    time.sleep(2); opened = sessions() - before
    check(done and opened < 40, f"100 mappings through the replication loop in {took:.1f} s; {opened} sessions opened in the database, everyone's included")
    asked = stack.sql(f"SELECT count(*) FROM pg_stat_activity WHERE datname = '{stack.name}' AND query LIKE '%revoked_at IS NOT NULL)::text' AND pid <> pg_backend_pid()")
    check(asked == "0", f"none of them had a ban: PostgreSQL was not asked about a revoked key ({asked} connection(s) had been)")
    before, t = sessions(), time.monotonic()
    stack.sql("INSERT INTO zebridge_purges (principal) VALUES ('fleet-50'); DELETE FROM zebridge_user_tenants WHERE principal LIKE 'fleet-%' AND principal <> 'fleet-1'")
    banned = lambda: [l for l in logged().splitlines() if "'fleet-" in l and "revoked — the ban is on" in l]
    while len(banned()) < 99 and time.monotonic() - t < 60: time.sleep(.1)
    took = time.monotonic() - t; time.sleep(2); opened = sessions() - before
    check(len(banned()) == 99 and opened < 40, f"99 mappings removed at once in {took:.1f} s; {opened} sessions opened in the database, everyone's included")
    check([l.split("'")[1] for l in banned() if PURGE in l] == ["fleet-50"], "and only the principal whose purge was asked for is told to purge")
    stack.sql(f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = '{stack.name}' AND query LIKE '%zebridge_purges WHERE principal = $1)::text' AND pid <> pg_backend_pid()")
    stack.sql("DELETE FROM zebridge_user_tenants WHERE principal IN ('dev2', 'fleet-1')")
    # Whose ban the bridge kept. dev2 may be there already: far from PostgreSQL, C revokes its key before
    # the bridge has asked about its first mapping.
    kept = lambda: [l.split("'")[1] for l in logged().splitlines() if "mapped again, but it has a revoked key" in l]
    before = len(kept())
    # The database refuses to map a revoked name again: the bridge's own check is for a row that got past it.
    stack.sql("ALTER TABLE zebridge_user_tenants DISABLE TRIGGER zebridge_refuse_revoked_mapping_t;"
              "INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('after-kill', 'acme'), ('dev2', 'acme'), ('fleet-1', 'acme');"
              "ALTER TABLE zebridge_user_tenants ENABLE TRIGGER zebridge_refuse_revoked_mapping_t")
    check(mapped("after-kill", 1)[0], "its connection killed: the next mapping is published")
    t = time.monotonic()
    while len(kept()) == before and time.monotonic() - t < 20: time.sleep(.2)
    check(kept()[before:] == ["dev2"], "and a principal with a revoked key keeps its ban")
    while "'fleet-1' mapped again — the ban" not in logged() and time.monotonic() - t < 20: time.sleep(.2)
    check("'fleet-1' mapped again — the ban" in logged() and set(kept()) == {"dev2"}, "nobody else does: fleet-1, unmapped and mapped again, has its ban lifted")

    # fleet-2 is banned. NATS falls silent for 7 s: past the question's 5 s, back before a delete sent after it would give up.
    nats_pid = stack.procs["nats"].pid
    os.kill(nats_pid, signal.SIGSTOP)
    try:
        stack.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('fleet-2', 'acme')")
        time.sleep(7)
    finally: os.kill(nats_pid, signal.SIGCONT)
    t = time.monotonic()
    while "'fleet-2' mapped, but NATS did not say" not in logged() and time.monotonic() - t < 20: time.sleep(.2)
    check("'fleet-2' mapped, but NATS did not say" in logged(), "NATS silent: the bridge says it does not know whether fleet-2 is banned")
    stack.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('after-silence', 'acme')")
    check(mapped("after-silence", 1)[0] and "'fleet-2' mapped again" not in logged(), "NATS back: mappings are published again, and fleet-2's ban was left in place")

    note(f"A, the end: {IDLE_SECONDS} s unused")
    time.sleep(IDLE_SECONDS * 1.25 + 5)
    check(writers(stack) == base, f"{writers(stack) - base} connections left open")
    check(renew(stack, dev)[0] == 200, "and the next renewal opens one")
    stack.bridge_down(label)

    note("E. a writer role still limited to 20")
    stack.sql(f'ALTER ROLE "{stack.name}_w" CONNECTION LIMIT 20')
    label = stack.bridge_up()
    text = open(stack.log(label), errors="replace").read()
    check("serving 18 enrollment(s) at once" in text, "the bridge says it serves 18 at once")
    check([renew(stack, dev)[0] for _ in range(3)] == [200] * 3, "and renews")
    stack.bridge_down(label)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        stack = Stack(pathlib.Path(tmp), "ep", 5, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try:
            stack.start({"seed-user": "acme"})
            arm(stack)
            run(stack)
        finally: stack.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
