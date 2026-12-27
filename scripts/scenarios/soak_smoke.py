#!/usr/bin/env python3
"""storm/soak.py on a private stack, in minutes instead of a week.

Disposable PostgreSQL database, operator-mode nats-server, admission and a bridge serving
/enroll (hub_fallback_stage2.Stack). storm_items is enabled (storm/setup.sql) with 300 rows
in tenant `soak`; 6 clients enroll through `storm.py enroll`, then soak.py runs 3 checks a
minute apart at 4 writes a second, reopening 2 readers (one cold) before each.

  A  every check: all replicas equal to the writer, every verdict applied
  B  the writer's md5 is PostgreSQL's (the README's query, on the database)
  C  a replica that lost rows is caught: a closed reader's replica has rows deleted under
     it, and soak.py's check reports it (the check can fail)

Needs a built bridge and libzb (ZB_LIBZB), PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import asyncio, json, os, pathlib, sqlite3, subprocess, sys, tempfile

import zb
from hub_fallback_stage2 import BRIDGE, LIBRARY, Stack, port

STORM = zb.ROOT / "storm"
PG_MD5 = ("SELECT md5(string_agg(id || ':' || note, ',' ORDER BY id COLLATE \"C\")) FROM storm_items "
          "WHERE tenant_id = 'soak' AND deleted_at IS NULL")


class Fixture(Stack):
    async def start(self):
        await super().start()
        self.procs["bridge"].terminate()
        self.procs["bridge"].wait(timeout=15)
        ident = self.tmp / f"{self.name}-id"
        keys = dict(l.split("=", 1) for l in (ident / "operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
        import nkeys
        account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
        self.sql("\\set pub hf2_pub\n\\set tenant soak\n\\set rows 300\n" + (STORM / "setup.sql").read_text())
        self.storm_rows = self.sql("SELECT count(*) FROM storm_items WHERE tenant_id = 'storm'")
        self.env.update(ZB_SIGNING_SEED=keys["SK_CLIENT_SEED"], ZB_ACCOUNT_PUB=account, ENROLL_NATS_URL=self.url,
                        ENROLL_JWT_TTL_SECONDS="86400")
        self.http = port()
        self.spawn("bridge", [str(BRIDGE), "--pub", "hf2_pub", "--slot", self.name + "_slot", "--port", str(self.http)], self.env)
        await self.wait_log("bridge", "Ready! Pulling mutations")


def soak(tmp, ids, bridge, out, extra=()):
    env = dict(os.environ, ZB_LIB=str(LIBRARY))
    return subprocess.run([sys.executable, str(STORM / "soak.py"), "run", str(ids), "--bridge", bridge, "--clients", "6",
                           "--rate", "4", "--check-every", "60", "--reopen", "2", "--settle", "60", "--dbs", str(tmp / "dbs"),
                           "--out", str(out), *extra], env=env, capture_output=True, text=True, timeout=900)


async def main():
    fails = []

    def check(ok, label):
        print(("ok   " if ok else "FAIL ") + label, flush=True)
        if not ok:
            fails.append(label)

    with tempfile.TemporaryDirectory(prefix="zb-soak-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)
        try:
            await s.start()
            bridge = f"http://127.0.0.1:{s.http}"
            codes = tmp / "codes.txt"
            codes.write_text(s.sql("SELECT zebridge_invite('soak-' || lpad(i::text, 4, '0'), 'soak', interval '1 day') FROM generate_series(1, 6) AS i") + "\n")
            ids = tmp / "ids"
            subprocess.run([sys.executable, str(STORM / "storm.py"), "enroll", str(codes), str(ids), "--bridge", bridge],
                           env=dict(os.environ, ZB_LIB=str(LIBRARY)), check=True, capture_output=True, text=True)
            check(len(list(ids.glob("*.identity"))) == 6, "6 identities enrolled")
            check(s.storm_rows == "0" and s.sql("SELECT count(*) FROM storm_items WHERE id LIKE 'soak-%'") == "300",
                  "setup.sql -v tenant=soak -v rows=300: 300 soak rows, no storm rows")

            out = tmp / "soak.jsonl"
            r = soak(tmp, ids, bridge, out, ["--duration", "170"])
            print(r.stdout, r.stderr[-2000:], sep="")
            lines = [json.loads(l) for l in out.read_text().splitlines()] if out.exists() else []
            check(r.returncode == 0 and len(lines) == 3, f"A  soak.py: 3 checks, exit 0 (got {len(lines)}, rc {r.returncode})")
            check(all(not l.get("disagree") and "failed" not in l for l in lines), "A  every replica equal to the writer at each check")
            check(bool(lines) and set(lines[-1]["outcomes"]) == {"applied"} and lines[-1]["writes"] > 300,
                  f"A  only applied verdicts, over 300 writes ({lines[-1]['outcomes'] if lines else None})")
            check(bool(lines) and lines[-1]["md5"] == s.sql(PG_MD5), "B  the writer's md5 is PostgreSQL's")

            # C: rows deleted under a closed reader; reopen ALL readers warm is not needed: the
            # check reopens 2 random readers, so damage all 5 and keep the writer's.
            for i in range(1, 6):
                db = sqlite3.connect(tmp / "dbs" / f"{i:04d}.db")
                db.execute("DELETE FROM storm_items WHERE id IN (SELECT id FROM storm_items WHERE tenant_id = 'soak' LIMIT 3)")
                db.commit()
                db.close()
            out2 = tmp / "soak2.jsonl"
            r = soak(tmp, ids, bridge, out2, ["--duration", "60", "--settle", "20"])
            print(r.stdout[-1500:])
            bad = [json.loads(l) for l in out2.read_text().splitlines()] if out2.exists() else []
            check(r.returncode == 1 and bool(bad) and bool(bad[0].get("disagree")) and bool(bad[0].get("sample", {}).get("missing")),
                  f"C  damaged replicas are reported (rc {r.returncode}, {bad[0].get('disagree') if bad else None})")
        finally:
            s.stop()
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
