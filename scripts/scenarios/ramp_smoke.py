#!/usr/bin/env python3
"""storm/ramp.py on a private stack, in minutes: soak_smoke's fixture (tenant `soak`), 110 clients in 3 processes.

  A  60 then 110 clients, held, cut off once (this nats-server is killed and started again: `ss -K` is
     Linux only): every client opens, comes back and holds the writer's rows, PostgreSQL's
  B  a replica that lost rows under its client ends the run, and is named
  B2 55 writers in two processes: the rate asked for, a verdict for every write, PostgreSQL holds them all
  B3 a row the bridge applied and PostgreSQL then lost ends the run, and is named
  C  a silent guard ends the run, and every connection with it
  D  the guard stops the run when a number of the hub passes its limit, and not before; it asks again when the
     connection to the hub drops
  E  rising rates, every replica compared with PostgreSQL's own rows (the guard carries them); the rate that
     cannot be followed ends the run as its result, not as a failure
  F  a damaged client 0 is the one named: it is no longer what the others are compared with
  G  20 tenants, a writer and a reader in each: every replica holds its own tenant's rows, timed there
  H  a neighbour's row in one replica ends the run, and the replica is named

Needs a built bridge and libzb (ZB_LIBZB), PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import asyncio, json, os, pathlib, shlex, sqlite3, subprocess, sys, tempfile, time, urllib.request

import zb
from hub_fallback_stage2 import LIBRARY, port
from soak_smoke import PG_MD5, STORM, Fixture

ENV = dict(os.environ, ZB_LIB=str(LIBRARY))
RAMP = [sys.executable, str(STORM / "ramp.py")]


async def main():
    fails = []

    def check(ok, label):
        (zb.ok if ok else zb.bad)(label)
        if not ok:
            fails.append(label)

    with tempfile.TemporaryDirectory(prefix="zb-ramp-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)
        try:
            await s.start()
            # A real hub's cap (nats_init.zig): with nats-server's own, 1000, the runs below fill a stream. Read
            # from A's restart on, with the monitor C counts connections at.
            http, conf = port(), tmp / f"{s.name}.conf"
            conf.write_text(conf.read_text().replace("jetstream {", "jetstream { limits { default_max_consumers: 20000 },") + f'http: "127.0.0.1:{http}"\n')
            bridge, ids = f"http://127.0.0.1:{s.http}", tmp / "ids"
            (tmp / "codes.txt").write_text(s.sql("SELECT zebridge_invite('soak-' || lpad(i::text, 4, '0'), 'soak', interval '1 day') FROM generate_series(1, 110) AS i") + "\n")
            subprocess.run([sys.executable, str(STORM / "storm.py"), "enroll", str(tmp / "codes.txt"), str(ids), "--bridge", bridge, "--parallel", "8"],
                           env=ENV, check=True, capture_output=True, text=True)
            check(len(list(ids.glob("*.identity"))) == 110, "110 identities enrolled")

            def ramp(name, *extra, ids=ids):
                return subprocess.Popen([*RAMP, "run", str(ids), "--bridge", bridge, "--tenant", "soak", "--rate", "4", "--settle", "20",
                                         "--dbs", str(tmp / name), "--logs", str(tmp / (name + "-logs")), "--out", str(tmp / (name + ".jsonl")), *extra],
                                        env=ENV, stdout=open(tmp / (name + ".log"), "w"), stderr=subprocess.STDOUT)

            def lines(name):
                f = tmp / (name + ".jsonl")
                return [json.loads(l) for l in f.read_text().splitlines()] if f.exists() else []

            async def ended(p, seconds):
                end = time.monotonic() + seconds
                while p.poll() is None and time.monotonic() < end:
                    await asyncio.sleep(.2)
                if p.poll() is None:
                    p.terminate()
                    return None
                return p.returncode

            async def said(name, words, seconds):
                end = time.monotonic() + seconds
                while words not in (tmp / (name + ".log")).read_text() and time.monotonic() < end:
                    await asyncio.sleep(.2)

            def connected():
                return json.load(urllib.request.urlopen(f"http://127.0.0.1:{http}/varz"))["connections"]

            # A
            flag = tmp / "cut"
            p = ramp("a", "--steps", "60,110", "--period", "20", "--hold", "1", "--cut-after", "3", "--cut-cmd", f"touch {flag}", "--trim", "5")
            while not flag.exists() and p.poll() is None:
                await asyncio.sleep(.1)
            if flag.exists():
                s.procs["nats"].kill()
                s.procs["nats"].wait()
                s.spawn("nats", ["nats-server", "-c", str(conf)], dict(os.environ))
            rc, got = await ended(p, 120), lines("a")
            print((tmp / "a.log").read_text())
            check(rc == 0 and [(l["clients"], l["disagree_count"]) for l in got] == [(60, 0), (110, 0), (110, 0)], f"A  three periods, every replica equal (exit {rc})")
            cut = got[-1].get("cut") if got else None
            check(bool(cut) and (cut["back"], cut["never"]) == (109, 0), f"A  109 readers back after the cut ({cut})")
            lat = got[1]["latency_s"] if len(got) > 1 else None
            check(bool(lat) and lat["arrivals"] > 109 * 20 and lat["not_arrived"] == 0 and set(got[-1]["outcomes"]) == {"applied"},
                  f"A  only applied verdicts, every write timed at every reader ({lat})")
            check(bool(got) and got[-1]["md5"] == s.sql(PG_MD5), "A  the writer's md5 is PostgreSQL's")

            logs = {f.name: f.stat().st_size >> 10 for f in (tmp / "a").glob("*.db-wal")}
            writer, readers = logs.pop("00000.db-wal", 0), sorted(logs.values())   # the writer's outbox is in its replica too
            check(len(readers) >= 109 and readers[-1] < 4096 and writer < 16384,
                  f"A  the write-ahead logs stay small (readers: median {readers[len(readers) // 2]} KB, largest {readers[-1]} KB; the writer {writer} KB)")

            # B: client 70 is in the second process
            p = ramp("b", "--steps", "110", "--period", "15", "--hold", "3", "--no-cut", "--settle", "5")
            await said("b", "opened", 60)
            await asyncio.sleep(2)
            db = sqlite3.connect(tmp / "b" / "00070.db", timeout=10)
            db.execute("DELETE FROM storm_items WHERE id IN (SELECT id FROM storm_items WHERE tenant_id = 'soak' AND deleted_at IS NULL LIMIT 40)")
            db.commit()
            db.close()
            rc, got = await ended(p, 90), lines("b")
            check(rc == 1 and [l["disagree"] for l in got] == [[70]], f"B  the damaged replica ends the run, named (exit {rc}, {[l['disagree'] for l in got]})")

            # B2
            p = ramp("b2", "--steps", "110", "--period", "30", "--hold", "1", "--no-cut", "--writers", "55", "--rate", "40")
            rc, got = await ended(p, 150), lines("b2")
            print((tmp / "b2.log").read_text())
            check(rc == 0 and [(l["disagree_count"], l["wrong"], l["no_verdict"], l["write_errors"]) for l in got] == [(0, 0, 0, 0)] * 2,
                  f"B2 55 writers, every replica equal, no write without its verdict (exit {rc})")
            check(bool(got) and set(got[-1]["outcomes"]) == {"applied"} and got[-1]["writes_s"] > 36 and got[-1]["latency_s"]["not_arrived"] == 0,
                  f"B2 40 writes a second asked, {[l['writes_s'] for l in got]} made; verdicts in {[l.get('verdict_s') for l in got]}")
            check(bool(got) and got[-1]["md5"] == s.sql(PG_MD5), "B2 client 0's md5 is PostgreSQL's")

            # B3: the database's own hand, on a live row of a writer
            p = ramp("b3", "--steps", "60", "--period", "20", "--hold", "2", "--no-cut", "--settle", "5", "--writers", "30", "--rate", "5")
            await said("b3", "opened", 60)
            await asyncio.sleep(6)
            s.sql("UPDATE storm_items SET note = 'not the writer''s', updated_at = now() + interval '1 hour' WHERE id IN "
                  "(SELECT id FROM storm_items WHERE id LIKE 'r-%' AND deleted_at IS NULL ORDER BY updated_at DESC LIMIT 1)")
            rc, got = await ended(p, 90), lines("b3")
            check(rc == 1 and bool(got) and got[-1]["wrong"] == 1, f"B3 one row not as its writer left it ends the run (exit {rc}, {got and (got[-1]['wrong'], got[-1]['wrong_sample'])})")

            # C
            beat = tmp / "guard"
            beat.touch()
            p = ramp("c", "--steps", "60", "--period", "60", "--hold", "3", "--no-cut", "--guard", str(beat), "--guard-age", "12")
            await said("c", "opened", 60)
            before, t = connected(), time.monotonic()
            rc = await ended(p, 40)
            check(rc == 1 and "the guard is silent" in (tmp / "c.log").read_text() and time.monotonic() - t < 20, f"C  a silent guard ends the run (exit {rc})")
            await asyncio.sleep(1)
            left = connected()
            check(before >= 60 and left == before - 60, f"C  its 60 connections went with it ({before}, then {left})")

            # D
            good = dict(free_mb=9000, slow=0, consumers=100, nats="a", bridge="b")
            (tmp / "hub.txt").write_text("\n".join(json.dumps(x) for x in (good, good, dict(good, free_mb=3000), good)) + "\n")
            r = subprocess.run([*RAMP, "guard", "--retries", "2", "--retry-wait", "0.1", "--sampler", f"cat {tmp}/hub.txt", "--touch-cmd", f"echo x >> {tmp}/touched", "--stop-cmd", f"touch {tmp}/stopped",
                                "--out", str(tmp / "hub.csv")], capture_output=True, text=True, timeout=30)
            check(r.returncode == 1 and (tmp / "touched").read_text().count("x") == 2 and (tmp / "stopped").exists() and "3000 MB" in r.stdout,
                  f"D  two good readings, then the stop ({r.stdout.strip()})")
            n = tmp / "calls"   # the first connection drops in the middle of a line, the second has a full hub
            (tmp / "one.txt").write_text(json.dumps(good) + "\n" + json.dumps(good)[:20])
            r = subprocess.run([*RAMP, "guard", "--retries", "2", "--retry-wait", "0.1", "--sampler",
                                f"echo x >> {n}; [ $(wc -l < {n}) -gt 1 ] && tail -n 2 {tmp}/hub.txt || cat {tmp}/one.txt",
                                "--touch-cmd", "true", "--stop-cmd", f"touch {tmp}/stopped2", "--out", str(tmp / "hub2.csv")], capture_output=True, text=True, timeout=30)
            check(r.returncode == 1 and "asking again" in r.stdout and (tmp / "stopped2").exists(), f"D  asked again after a dropped connection ({r.stdout.strip()})")

            # E and F, with a guard: client 0's rows are not asked for, PostgreSQL's are
            def watched(name, truth, *extra, ids=ids, writers=20):
                beat = tmp / f"{name}-guard"
                beat.touch()
                g = subprocess.Popen([*RAMP, "guard", "--sampler", f"while echo '{json.dumps(good)}'; do sleep 1; done", "--stop-cmd", "true", "--tenant", "soak",
                                      "--touch-cmd", f"touch {beat}; cat {beat}.ask 2>/dev/null", "--truth", truth,
                                      "--answer-cmd", f"cat > {beat}.part && mv {beat}.part {beat}.truth && rm -f {beat}.ask", "--out", str(tmp / f"{name}.csv")],
                                     stdout=open(tmp / f"{name}-guard.log", "w"), start_new_session=True)
                return ramp(name, "--no-cut", "--writers", str(writers), "--truth", "--guard", str(beat), *extra, ids=ids), g

            psql = shlex.join([*s.psql, "-d", s.name])
            once = f"[ -e {tmp}/asked ] || {{ touch {tmp}/asked; echo down >&2; exit 1; }}; {psql}"   # PostgreSQL away at the first question
            p, g = watched("e", once, "--steps", "60", "--period", "12", "--hold", "5", "--rate", "10,40,4000")
            rc, got = await ended(p, 120), lines("e")
            os.killpg(g.pid, 15)
            log = (tmp / "e.log").read_text()
            print(log)
            check(rc == 0 and [(l["rate"], l["disagree_count"], l["wrong"]) for l in got] == [(10, 0, 0), (40, 0, 0), (4000, 0, 0)] and "■ the limit: 4000 writes/s" in log and "Held: 40/s" in log,
                  f"E  three rates, the last one not followed, every replica PostgreSQL's (exit {rc}, {[(l['rate'], l['writes_s'], l.get('verdict_s')) for l in got]})")
            check(bool(got) and got[-1]["md5"] == s.sql(PG_MD5) and "PostgreSQL does not answer: down" in (tmp / "e-guard.log").read_text(), "E  the md5 is PostgreSQL's; a question it did not answer is asked again")
            p, g = watched("f", psql, "--steps", "60", "--period", "15", "--hold", "3", "--settle", "8")
            await said("f", "opened", 60)
            await asyncio.sleep(2)
            db = sqlite3.connect(tmp / "f" / "00000.db", timeout=10)
            db.execute("DELETE FROM storm_items WHERE id IN (SELECT id FROM storm_items WHERE id LIKE 'soak-%' AND deleted_at IS NULL LIMIT 40)")
            db.commit()
            db.close()
            rc, got = await ended(p, 90), lines("f")
            os.killpg(g.pid, 15)
            check(rc == 1 and [l["disagree"] for l in got] == [[0]] and "differ from PostgreSQL" in (tmp / "f.log").read_text(),
                  f"F  client 0, damaged, is the one named (exit {rc}, {[l['disagree'][:5] for l in got]})")

            # G and H: client i is in tenant i modulo 20, as compose-hub.sh's `tenants` enrolls them
            many = tmp / "many"
            s.sql("INSERT INTO storm_items (id, tenant_id, note) SELECT format('soak-%s-%s', lpad(t::text, 4, '0'), i), 'soak-' || lpad(t::text, 4, '0'), 'n' || i "
                  "FROM generate_series(0, 19) AS t, generate_series(1, 5) AS i")
            (tmp / "many.txt").write_text(s.sql("SELECT zebridge_invite('many-' || lpad(i::text, 4, '0'), 'soak-' || lpad((i % 20)::text, 4, '0'), interval '1 day') FROM generate_series(0, 39) AS i") + "\n")
            t = time.monotonic()
            subprocess.run([sys.executable, str(STORM / "storm.py"), "enroll", str(tmp / "many.txt"), str(many), "--bridge", bridge, "--parallel", "8"],
                           env=ENV, check=True, capture_output=True, text=True)
            print(f"  40 enrolled in 20 new tenants in {time.monotonic() - t:.1f} s")
            p, g = watched("g", psql, "--steps", "40", "--tenants", "20", "--period", "20", "--hold", "1", "--rate", "20", ids=many)
            rc, got = await ended(p, 150), lines("g")
            os.killpg(g.pid, 15)
            print((tmp / "g.log").read_text())
            check(rc == 0 and [(l["disagree_count"], l["wrong"], l["no_verdict"]) for l in got] == [(0, 0, 0)] * 2 and set(got[-1]["outcomes"]) == {"applied"},
                  f"G  20 tenants, every replica its own tenant's rows (exit {rc})")
            lat = got[-1]["latency_s"] if got else None
            check(bool(lat) and lat["not_arrived"] == 0 and 300 < lat["arrivals"] <= got[-1]["writes"], f"G  each write timed once, at its tenant's reader ({lat}, {got and got[-1]['writes']} writes)")
            p, g = watched("h", psql, "--steps", "40", "--tenants", "20", "--period", "15", "--hold", "3", "--settle", "8", ids=many)
            await said("h", "opened", 60)
            await asyncio.sleep(2)
            db = sqlite3.connect(tmp / "h" / "00027.db", timeout=10)
            db.execute("CREATE TEMP TABLE n AS SELECT * FROM storm_items LIMIT 1")
            db.execute("UPDATE n SET id = 'soak-0008-1', tenant_id = 'soak-0008'")
            db.execute("INSERT INTO storm_items SELECT * FROM n")
            db.commit()
            db.close()
            rc, got = await ended(p, 90), lines("h")
            os.killpg(g.pid, 15)
            check(rc == 1 and [l["disagree"] for l in got] == [[27]] and got[-1]["sample"]["extra"] == ["soak-0008-1"],
                  f"H  the replica with a neighbour's row is named (exit {rc}, {[(l['disagree'][:5], l.get('sample')) for l in got]})")
        finally:
            s.stop()
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
