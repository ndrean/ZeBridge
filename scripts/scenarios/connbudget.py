#!/usr/bin/env python3
"""The connection budget — policy, never trust (NOTES: 2026-08-26).

The bridge may claim at most reader+writer role-limit connections of PostgreSQL's
max_connections, BY CONSTRUCTION: `ALTER ROLE … CONNECTION LIMIT` in the init
templates, 32 permits on /enroll and /renew, timeouts on their connections. Every one of
those is a setting someone can change — so this scenario re-derives the whole
claim from the LIVE system:

  1. both role limits EXIST (not -1) and their sum leaves the cluster real
     headroom (< half of max_connections);
  2. the writer limit BITES: opening sleeper connections as bridge_writer runs
     into "too many connections for role" at the ceiling — the rule is enforced
     by PG, not by our prose;
  3. a burst on /enroll is answered within budget — every answer a 403 (a bogus code,
     processed) or a 503 (refused at the permit), never a failure for want of a
     connection — and /metrics answers 200 DURING the burst. Since the permits hold
     pooled writer connections (0.3.4), a bogus code is refused in milliseconds and a
     burst rarely fills the pool, so 503s are counted, not required;
  4. skipped gracefully when enrollment is not armed (no ZB_SIGNING_SEED bridge).

⚠️ Step 2 briefly saturates the writer role's slots (a few seconds of pg_sleep):
the live mutation listener may see one refused reconnect attempt during it — by
design, that is exactly the ceiling working.

Usage:  python scripts/scenarios/connbudget.py   (admin ZB_PSQL; the long-running bridge,
        zb.http_base(); DATABASE_WRITER_URL from .env.bridge for the bite test)
"""

import concurrent.futures
import os
import re
import subprocess
import urllib.request

import nkeys

import zb

HTTP = os.environ.get("ZB_BRIDGE_HTTP") or zb.http_base()
PSQL_BIN = zb.PSQL.split()[0]   # the same psql binary the harness uses, not whatever is on PATH

PERMITS = 32    # Config.Http.max_concurrent_enrolls
BURST = PERMITS + 12   # over the permits, under the connection cap (80) with /metrics beside it


def http_status(path: str, timeout: float = 5) -> int:
    try:
        with urllib.request.urlopen(HTTP + path, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return 0


def main():
    failed = 0

    # ── 1. the limits exist and leave headroom ────────────────────────────────
    rows = zb.psql("SELECT rolname||'|'||rolconnlimit FROM pg_roles "
                   "WHERE rolname IN ('bridge_reader','bridge_writer') ORDER BY 1").splitlines()
    limits = dict(r.split("|") for r in rows if "|" in r)
    max_conn = int(zb.psql("SELECT setting FROM pg_settings WHERE name='max_connections'"))
    reader, writer = int(limits.get("bridge_reader", -1)), int(limits.get("bridge_writer", -1))
    if reader > 0 and writer > 0:
        zb.ok(f"role budgets exist: reader={reader}, writer={writer} (of max_connections={max_conn})")
    else:
        zb.bad(f"a role budget is UNLIMITED: reader={reader}, writer={writer} — "
               "a bridge bug may eat the whole cluster. ALTER ROLE … CONNECTION LIMIT.")
        failed += 1
    if 0 < reader + writer < max_conn // 2:
        zb.ok(f"headroom holds: bridge's worst case {reader + writer} ≪ {max_conn} "
              f"({max_conn - reader - writer} left for everyone else)")
    else:
        zb.bad(f"budget too large: {reader}+{writer} vs max_connections={max_conn}")
        failed += 1

    # ── 1b. coherence: the writer budget must FIT its own consumers ───────────
    # one connection per mutation listener lane (ZB_INGRESS_LANES, the bridge's
    # setting; 1 when unset) + the sweeper's reserved slot (1) + the 32 enroll
    # permits. A limit below that lets an enrollment burst starve edge writes, or
    # the lanes the sweeper — the drift only this check (and the bridge's boot 🔌
    # warning) sees. The template's 45 fits the maximum, 8 lanes.
    lanes = max(1, min(8, int(os.environ.get("ZB_INGRESS_LANES", "1") or 1)))
    needs = lanes + 1 + PERMITS
    if writer > 0 and writer < needs:
        zb.bad(f"writer limit {writer} < {needs} ({lanes} ingress lane(s) + sweeper + {PERMITS} enroll permits) — "
               "an enroll burst can starve edge writes, or the lanes the sweeper")
        failed += 1
    elif writer > 0:
        zb.ok(f"writer budget fits its consumers: {writer} ≥ {needs} ({lanes} ingress lane(s) + sweeper + {PERMITS} enroll permits)")

    # ── 2. the writer ceiling BITES ───────────────────────────────────────────
    # DATABASE_WRITER_URL is what .env.bridge carries; a run without it cannot prove
    # the ceiling and must say FAIL, not skip — a skipped bite test is how a
    # `CONNECTION LIMIT -1` regression would sail through this battery.
    wurl = os.environ.get("DATABASE_WRITER_URL", "")
    if writer > 0 and wurl:
        m = re.match(r"postgres(?:ql)?://([^:]+):([^@]+)@([^:/]+):?(\d*)/(\w+)", wurl)
        if m:
            user, pw, host, port, db = m.groups()
            procs = [subprocess.Popen(
                [PSQL_BIN, "-h", host, "-p", port or "5432", "-U", user, "-d", db,
                 "-Atc", "SELECT pg_sleep(4)"],
                env={**os.environ, "PGPASSWORD": pw},
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            ) for _ in range(writer + 2)]
            errs = [p.communicate()[1].decode() for p in procs]
            refused = sum("too many connections for role" in e for e in errs)
            if refused >= 1:
                zb.ok(f"the ceiling bites: {refused} of {writer + 2} sleepers refused "
                      f"with 'too many connections for role' — PG enforces the budget")
            else:
                zb.bad(f"opened {writer + 2} writer connections and NONE was refused — "
                       "the CONNECTION LIMIT is not enforcing")
                failed += 1
        else:
            zb.bad("DATABASE_WRITER_URL is set but unparseable (expected postgres://user:pw@host:port/db) — "
                   "the bite test cannot run, and an untested ceiling is a failure, not a skip")
            failed += 1
    elif writer > 0:
        zb.bad("DATABASE_WRITER_URL absent — the bite test cannot run. "
               "`set -a && . ./.env.bridge && set +a` before this scenario")
        failed += 1

    # ── 3. the enroll permit pool + telemetry under flood ─────────────────────
    # A real user key: since 26f5ef3 a key that does not decode is a 400, before the code is looked up.
    user = nkeys.from_seed(nkeys.encode_seed(os.urandom(32), nkeys.PREFIX_BYTE_USER)).public_key.decode()
    probe = http_status("/enroll?code=" + "0" * 32 + "&user_pubkey=" + user)
    if probe == 404:
        print("  ⓘ  enrollment not armed on this bridge (no ZB_SIGNING_SEED) — permit test skipped")
    elif probe == 0:
        zb.bad(f"bridge HTTP unreachable at {HTTP}")
        failed += 1
    else:
        def bogus(_):
            return http_status("/enroll?code=" + os.urandom(16).hex() + "&user_pubkey=" + user, timeout=10)
        with concurrent.futures.ThreadPoolExecutor(max_workers=BURST + 1) as ex:
            futs = [ex.submit(bogus, i) for i in range(BURST)]
            metrics_during = http_status("/metrics", timeout=10)
            codes = sorted(f.result() for f in futs)
        n503, n403 = codes.count(503), codes.count(403)
        if n403 >= 1 and n403 + n503 == len(codes):
            zb.ok(f"permit pool holds: burst of {BURST} → {n403}×403 (processed within budget), "
                  f"{n503}×503 (refused AT the permit)")
        else:
            zb.bad(f"burst of {BURST} answered {codes} — expected only 403s and 503s; anything else is a "
                   "request that failed for want of a writer connection")
            failed += 1
        if metrics_during == 200:
            zb.ok("/metrics answered 200 DURING the burst — telemetry survives an enroll flood")
        else:
            zb.bad(f"/metrics returned {metrics_during} during the burst")
            failed += 1

    print("PASS" if failed == 0 else f"FAIL ({failed})")
    return failed


async def main_async():
    return main()


zb.run(main_async)
