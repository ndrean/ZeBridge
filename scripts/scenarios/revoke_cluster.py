#!/usr/bin/env python3
"""A revocation reaches every member of a NATS cluster, not only the server whose conf was amended.

A private stack (stream_replicas.ClusterStack: three clustered nats-servers, each with its own
full resolver, as the generated conf has). No bridge runs: `bridge --revoke --key` is given
SYS_SEED and NATS_URL (the three members) and sends the new account JWT on $SYS.REQ.CLAIMS.UPDATE.

  C1  a client user connects to each of the three members
  C2  member 2 stopped; the revocation run through member 0's conf: stored by 2 of the 3 listed,
      and the command says so
  C3  the revoked user's live session on member 1 is closed, and a new connection is refused on
      members 0 and 1
  C4  member 2, restarted with its old conf, refuses the user within the resolver's interval
  C5  a second revocation run from member 1's conf (whose preload predates the first) keeps the
      first: both users are refused on every member
  F1  the push cannot reach NATS: the command says so and exits 1, the members still run the old
      account; run again with NATS reachable, the revocation is stored by all three
  F2  a crash half way through writing the conf (the bridge fault build, ZB_TEST_WRITE_CRASH):
      the conf is the one before, whole, and nats-server accepts it; the run after it succeeds.
      An ordinary build ignores the hook
  C6  --rotate-client-key run on member 0's conf with NATS_URL: a user the old key signed is refused
      on every member, and both revocations hold

F2 needs the bridge fault build: zig build -Doptimize=ReleaseFast -Dtest-faults=true -p zig-out-faults
(ZB_FAULT_BRIDGE_BIN picks another).

RC_NO_PUSH=1 runs it without SYS_SEED (the control: the conf of member 0 alone is amended and
nothing is reloaded, so C2 and C3 fail).

Usage:  python scripts/scenarios/revoke_cluster.py
Needs what recreate_recovery.py needs (PostgreSQL superuser at 127.0.0.1:5432 for the stack's
database, nats-server, a built bridge; ZB_BRIDGE_BIN picks another). Cleans up after itself.
"""
import asyncio, base64, json, os, pathlib, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import nats, nkeys
from recreate_recovery import check, BRIDGE, FAULT_BRIDGE, FAULT_BRIDGE_BUILD, port
from rotate_client_key import client_creds
from stream_replicas import ClusterStack, NODES
from gc_isolation import PRINCIPAL, TENANT

FAILS = []


def ok(label, cond, detail=""):
    if not cond:
        FAILS.append(label)
    check(f"{label}{' — ' + detail if detail and not cond else ''}", cond)


def user_pub(creds_text):
    jwt = creds_text.split("-----BEGIN NATS USER JWT-----\n", 1)[1].split("\n", 1)[0]
    claims = jwt.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4)))["sub"]


async def _quiet(e):
    pass


async def accepted(url, creds):
    """True when a new connection with these creds is let in."""
    try:
        nc = await nats.connect(url, user_credentials=str(creds), connect_timeout=3, allow_reconnect=False,
                                max_reconnect_attempts=0, error_cb=_quiet)
    except Exception:
        return False
    await nc.close()
    return True


async def until(fn, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if await fn(): return True
        await asyncio.sleep(0.5)
    return False


def revoke(s, keys, account, conf, key, bridge=BRIDGE, url=None, **extra):
    env = {k: v for k, v in os.environ.items() if k not in ("ADMIN_DATABASE_URL", "SYS_SEED", "OPERATOR_SEED", "ZB_TEST_WRITE_CRASH")}
    env.update(OPERATOR_SEED=keys["OPERATOR_SEED"], ZB_ACCOUNT_PUB=account, NATS_URL=url or ",".join(s.urls), NATS_TLS_CA="", **extra)
    if os.environ.get("RC_NO_PUSH") != "1":
        env["SYS_SEED"] = keys["SYS_SEED"]
    r = subprocess.run([str(bridge), "--revoke", "--key", key, "--conf", str(conf)], env=env, capture_output=True, text=True, timeout=60)
    return r.returncode, r.stdout + r.stderr


async def scenario(s):
    s.start({PRINCIPAL: TENANT})
    keys = dict(l.split("=", 1) for l in (s.ident / "operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
    account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
    creds = []
    for n in ("victim1", "victim2", "bystander", "victim4", "victim5", "victim6"):
        path = s.tmp / f"{s.name}-{n}.creds"
        path.write_text(client_creds(keys["SK_CLIENT_SEED"], account, n, TENANT))
        creds.append(path)
    v1, v2, v3, v4, v5, v6 = creds

    ok("C1 the user connects to each member", all([await accepted(u, v1) for u in s.urls]))

    closed = asyncio.Event()
    async def on_closed(): closed.set()
    live = await nats.connect(s.urls[1], user_credentials=str(v1), allow_reconnect=False, max_reconnect_attempts=0,
                              closed_cb=on_closed, error_cb=_quiet)

    s.procs["nats2"].terminate(); s.procs["nats2"].wait(timeout=15)
    rc, out = revoke(s, keys, account, s.tmp / f"{s.name}-n0.conf", user_pub(v1.read_text()))
    ok("C2 the revocation is stored by the two members that run", rc == 0 and "stored by 2 server(s), 3 listed" in out, out[-500:])

    async def is_closed(): return closed.is_set()
    ok("C3 the live session on member 1 is closed", await until(is_closed, 10))
    ok("C3 a new connection is refused on members 0 and 1", not await accepted(s.urls[0], v1) and not await accepted(s.urls[1], v1))
    if not live.is_closed: await live.close()

    s.spawn("nats2", ["nats-server", "-c", str(s.tmp / f"{s.name}-n2.conf")], dict(os.environ))
    s.wait_log("nats2", "Server is ready")
    refused = await until(lambda: _refused(s.urls[2], v1), 60)
    ok(f"C4 member 2, back with its old conf, refuses the user within the resolver's interval ({s.resolver_interval})", refused)

    rc, out = revoke(s, keys, account, s.tmp / f"{s.name}-n1.conf", user_pub(v2.read_text()))
    ok("C5 the second revocation is stored by all three", rc == 0 and f"stored by {NODES} server(s)" in out, out[-500:])
    ok("C5 the second user is refused on every member", await until(lambda: _none_accept(s.urls, v2), 10))
    ok("C5 the first stays refused on every member (run from a conf whose preload predates it)", await _none_accept(s.urls, v1))

    # F1: NATS out of reach for the push
    conf0 = s.tmp / f"{s.name}-n0.conf"
    rc, out = revoke(s, keys, account, conf0, user_pub(v4.read_text()), url=f"nats://127.0.0.1:{port()}")
    ok("F1 a push that cannot reach NATS exits 1 and says so", rc == 1 and "could not send the new account to NATS" in out, out[-400:])
    ok("F1 the members still run the old account (the user connects)", await accepted(s.urls[1], v4))
    rc, out = revoke(s, keys, account, conf0, user_pub(v4.read_text()))
    ok("F1 run again with NATS reachable: stored by all three", rc == 0 and f"stored by {NODES} server(s)" in out, out[-400:])
    ok("F1 the user is refused on every member", await until(lambda: _none_accept(s.urls, v4), 10))

    # F2: a crash half way through writing the conf
    before = conf0.read_bytes()
    rc, out = revoke(s, keys, account, conf0, user_pub(v5.read_text()), ZB_TEST_WRITE_CRASH=conf0.name)
    ok("F2 an ordinary build ignores the crash hook", rc == 0 and conf0.read_bytes() != before, out[-400:])
    if not FAULT_BRIDGE.exists():
        ok(f"F2 {FAULT_BRIDGE} exists ({FAULT_BRIDGE_BUILD})", False)
    else:
        before = conf0.read_bytes()
        rc, out = revoke(s, keys, account, conf0, user_pub(v6.read_text()), bridge=FAULT_BRIDGE, ZB_TEST_WRITE_CRASH=conf0.name)
        ok("F2 the fault build stops half way through the write", rc == 86, f"exit {rc}: {out[-300:]}")
        ok("F2 the conf is the one before, whole", conf0.read_bytes() == before, f"{len(conf0.read_bytes())} bytes, was {len(before)}")
        t = subprocess.run(["nats-server", "-t", "-c", str(conf0)], capture_output=True, text=True)
        ok("F2 nats-server accepts it", t.returncode == 0, (t.stdout + t.stderr)[-300:])
        rc, out = revoke(s, keys, account, conf0, user_pub(v6.read_text()), bridge=FAULT_BRIDGE)
        ok("F2 the run after the crash succeeds", rc == 0 and f"stored by {NODES} server(s)" in out, out[-400:])
        ok("F2 that user is refused on every member", await until(lambda: _none_accept(s.urls, v6), 10))

    ok("C6 before the rotation, the old key's user connects to every member", all([await accepted(u, v3) for u in s.urls]))
    member0 = s.tmp / "member0"
    member0.mkdir()
    (member0 / "nats-server.conf").write_text((s.tmp / f"{s.name}-n0.conf").read_text())
    env = {k: v for k, v in os.environ.items() if k not in ("SYS_SEED", "OPERATOR_SEED")}
    env.update(NATS_URL=",".join(s.urls), NATS_TLS_CA="")
    r = subprocess.run([str(BRIDGE), "--init-nats", "--rotate-client-key", "--dir", str(member0), "--store", str(s.ident / "operator.store")],
                       env=env, capture_output=True, text=True, timeout=60)
    out = r.stdout + r.stderr
    ok("C6 the rotation is stored by all three", r.returncode == 0 and f"stored by {NODES} server(s)" in out, out[-500:])
    ok("C6 the old key's user is refused on every member", await until(lambda: _none_accept(s.urls, v3), 10))
    ok("C6 both revocations hold", await _none_accept(s.urls, v1) and await _none_accept(s.urls, v2))


async def _refused(url, creds):
    return not await accepted(url, creds)


async def _none_accept(urls, creds):
    return not any([await accepted(u, creds) for u in urls])


def main():
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb_revoke_cluster_"))
    print(f"bridge under test: {BRIDGE}")
    s = ClusterStack(tmp, "rcl", 3600, {})
    s.resolver_interval = "5s"
    try:
        asyncio.run(scenario(s))
    finally:
        s.stop()
    print(f"\n{'PASS' if not FAILS else 'FAIL: ' + ', '.join(FAILS)}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
