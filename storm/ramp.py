#!/usr/bin/env python3
"""A ramp against a hub: N libzb clients (the published `zebridge` package) in one tenant, added in
steps, held, cut off once all together, and compared with the writer at the end of every period.
Run it through ramp.sh, which watches the hub and stops this when the hub is in trouble (README "Ramp").

  ramp.py run IDS --bridge URL [--steps 500,1000,1500,2000] [--period 900] [--hold 7] [--guard FILE]
      On the load machine. Client 0 writes as the soak's does (soak.py). Every period: the step's
      clients are opened together, then the writes flow, then they pause and every replica must hold
      the writer's rows. In the first hold period every NATS connection of this machine is cut
      (`ss -K` on the NATS port only) and each client is timed back. One JSON line per period in --out,
      and this machine's CPU, disk waits and memory every 10 s in machine.csv beside it.
      A failed check, clients that cannot open, or a --guard file not touched for --guard-age seconds
      end the run and every connection with it.

  ramp.py guard --hub SSH --gen SSH [--min-free-mb 4096] --out hub.csv
      On the Mac. Reads the hub's numbers every 10 s (it changes nothing there) and touches the load
      machine's guard file while they are good. A limit passed stops the run at once; a guard that
      dies, or a Mac that sleeps, stops it too, by silence.
"""
import argparse, bisect, json, math, os, pathlib, queue, resource, shutil, signal, sqlite3, subprocess, sys, threading, time
from datetime import datetime, timezone

HERE = pathlib.Path(__file__).resolve().parent
PER_PROCESS = 50   # libzb holds at most 64 clients per process (storm.py)
BUCKET = 0.01      # the latency histogram, in seconds


class Abort(Exception):
    pass


def say(text):
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {text}", flush=True)


# ── one process's clients: commands on stdin, one JSON answer each on stdout ─────────────────────
def delays(sent, steady, seen):
    """Seconds from each write of `steady` to its arrival, None for one that never came. `sent`: every write of
    the period; `seen`: (time, changes received) of one client, all of them in by now. Paired from the last one
    back: a client that joined in the middle missed the first. The first change seen after a write is not its
    own once writes follow each other faster than they arrive (10 a second read 0.03 s for 0.14)."""
    came, wanted = [t for t, n in seen for _ in range(n)], set(steady)
    out = []
    for back, w in enumerate(reversed(sent), 1):
        if w in wanted:
            out.append(came[-back] - w if back <= len(came) and came[-back] >= w else None)
    return out


def worker(args):
    from soak import TABLE, Soak   # these need the zebridge package; the guard does not
    from zebridge import ZeBridge

    class Slice(Soak):
        def __init__(self):
            super().__init__(argparse.Namespace(ids=args.ids, clients=args.count, dbs=args.dbs, tenant=args.tenant,
                                                bridge=args.bridge, rate=args.rate))
            self.idents = sorted(pathlib.Path(args.ids).glob("*.identity"))[args.offset:args.offset + args.count]
            self.seen, self.sent = [[] for _ in range(args.count)], []

        def open(self, i):
            writer = args.offset + i == 0

            def on_change(r):
                if r.get("applied"):
                    self.seen[i].append((time.time(), r["applied"]))
                for o in (r.get("outcomes") or []) if writer else []:
                    self.outcomes[o.get("outcome")] += 1

            def on_error(_e):
                self.errors["client"] += 1   # its words are in the worker's log

            t = time.monotonic()
            c = ZeBridge(bridge_url=args.bridge, tables=[TABLE], identity_path=str(self.idents[i]),
                         db_path=str(self.dbs / f"{args.offset + i:05d}.db"), on_change=on_change, on_error=on_error)
            if writer:
                mutate = c.mutate

                def timed(*a, **k):
                    self.sent.append(time.time())   # before the call: a slow mutate() must not shorten the latency
                    return mutate(*a, **k)
                c.mutate = timed
            self.clients[i] = c
            return time.monotonic() - t

        def do(self, m):
            up = [i for i, c in enumerate(self.clients) if c]
            if m["do"] == "open":
                took, failed = [], []

                def one(i):
                    try:
                        took.append(self.open(i))
                    except Exception as e:
                        failed.append(f"client {args.offset + i}: {e}")
                new = [threading.Thread(target=one, args=(i,)) for i in range(m["n"]) if not self.clients[i]]
                for t in new:
                    t.start()
                for t in new:
                    t.join()
                return {"took": took, "failed": failed}
            if m["do"] == "write":   # the writer's process only
                self.paused.clear()
                if not getattr(self, "started", False):
                    self.started = True
                    threading.Thread(target=self.writer, daemon=True).start()
                return {}
            if m["do"] == "pause":
                self.paused.set()
                time.sleep(1)   # the write in hand is queued
                sent, self.sent = self.sent, []
                return {"sent": sent}
            if m["do"] == "live":   # the writer's rows, once its own verdicts are in
                md5, rows = self.live(0)
                return {"md5": md5, "rows": len(rows), "outcomes": dict(self.outcomes), "errors": dict(self.errors)}
            if m["do"] == "rows":
                return {"rows": self.live(m["client"] - args.offset)[1]}
            if m["do"] == "latency":
                hist, lost = {}, 0
                for i in up:
                    if args.offset + i == 0:
                        continue
                    for d in delays(m["sent"], m["steady"], self.seen[i]):
                        if d is None:
                            lost += 1
                        else:
                            hist[int(d / BUCKET)] = hist.get(int(d / BUCKET), 0) + 1
                return {"hist": hist, "lost": lost}
            if m["do"] == "back":    # seconds from the cut to the first change received of those written after it
                out = []
                for i in up:
                    k = bisect.bisect_left(self.seen[i], (m["first"],))
                    if args.offset + i:
                        out.append(self.seen[i][k][0] - m["cut"] if k < len(self.seen[i]) else None)
                return {"back": out}
            if m["do"] == "check":
                behind, end = up, time.monotonic() + m["settle"]
                while True:
                    behind = [i for i in behind if self.live(i)[0] != m["md5"]]
                    if not behind or time.monotonic() > end:
                        break
                    time.sleep(1)
                for s in self.seen:
                    s.clear()
                return {"behind": [args.offset + i for i in behind], "errors": self.errors["client"]}
            raise ValueError(m["do"])

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (65536 if hard == resource.RLIM_INFINITY else min(hard, 65536), hard))
    s = Slice()
    for line in sys.stdin:
        try:
            answer = s.do(json.loads(line))
        except Exception as e:
            answer = {"error": f"{type(e).__name__}: {e}"}
        print(json.dumps(answer), flush=True)
    os._exit(0)   # the parent is gone: every connection with it


# ── this machine's own figures: when clients fall behind, was it the load machine or the hub? ───────
MACHINE = ("at", "clients", "cpu_pct", "disk_idle_pct", "steal_pct", "cpu_wait_pct", "disk_wait_pct", "free_mb", "load")


def counters(proc):
    """Linux's running totals: CPU ticks (all, idle, idle with a disk request out, taken by the host), and the
    microseconds in which some task waited for a CPU, or for the disk (/proc/pressure; None on a kernel without it)."""
    t = [int(v) for v in (proc / "stat").read_text().splitlines()[0].split()[1:9]]

    def waited(what):
        try:
            return int((proc / "pressure" / what).read_text().splitlines()[0].rsplit("total=", 1)[1])
        except OSError:
            return None
    return {"all": sum(t), "idle": t[3], "disk": t[4], "steal": t[7], "cpu_wait": waited("cpu"), "disk_wait": waited("io")}


def machine_line(proc, before, now, seconds):
    """One line of machine.csv (MACHINE, without `at` and `clients`): percentages of the time since `before`."""
    ticks = max(1, now["all"] - before["all"])

    def share(k):
        return round(100 * (now[k] - before[k]) / ticks, 1)

    def waited(k):
        return "" if now[k] is None or before[k] is None else round((now[k] - before[k]) / (seconds * 1e4), 1)
    free = next(l for l in (proc / "meminfo").read_text().splitlines() if l.startswith("MemAvailable"))
    return [round(100 - share("idle") - share("disk") - share("steal"), 1), share("disk"), share("steal"), waited("cpu_wait"), waited("disk_wait"),
            int(free.split()[1]) // 1024, float((proc / "loadavg").read_text().split()[0])]


# ── the run ──────────────────────────────────────────────────────────────────────────────────────
class Ramp:
    def __init__(self, args):
        self.args, self.workers, self.answers, self.stopped, self.clients = args, [], queue.Queue(), None, 0
        self.steps = [int(s) for s in args.steps.split(",")]
        self.logs = pathlib.Path(args.logs)
        self.logs.mkdir(parents=True, exist_ok=True)

    def alive(self):
        if self.stopped:
            raise Abort(self.stopped)
        if self.args.guard:
            try:
                age = time.time() - os.stat(self.args.guard).st_mtime
            except FileNotFoundError:
                age = math.inf
            if age > self.args.guard_age:
                raise Abort(f"the guard is silent ({age:.0f} s): nobody watches the hub")
        if shutil.disk_usage(self.logs).free < 2 << 30:
            raise Abort("less than 2 GB left on this machine's disk")

    def trim(self):
        """Every --trim seconds, the replicas' write-ahead logs go back into their databases. libzb leaves that to
        SQLite at 10,000 pages of 16 KB: 160 MB a client, reached in about an hour at one write a second. 4,000
        clients write 150 MB/s of it, and filled a 50 GB disk in minutes. PASSIVE never holds a client up, and only
        a log that exists is touched: a database being created must find nobody else on it. From this process, which
        has no libzb: two copies of SQLite in one process break each other's locks. Two connections checkpointing one
        file can corrupt it in SQLite before 3.51.3 (sqlite.org/wal.html, "The WAL-Reset Bug"): here each file is
        checkpointed every --trim seconds and written every second, not twice with no write between."""
        while True:
            time.sleep(self.args.trim)
            for wal in pathlib.Path(self.args.dbs).glob("*.db-wal"):
                try:
                    if wal.stat().st_size < 1 << 20:
                        continue
                    db = sqlite3.connect(f"file:{str(wal)[:-4]}?mode=rw", uri=True, timeout=0)
                    try:
                        db.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    finally:
                        db.close()
                except (OSError, sqlite3.Error):
                    pass   # busy or gone: the next pass

    def machine(self, proc=pathlib.Path("/proc")):
        """Every 10 s, a line of machine.csv, beside --out."""
        with open(pathlib.Path(self.args.out).with_name("machine.csv"), "w") as f:
            f.write(",".join(MACHINE) + "\n")
            before, t = counters(proc), time.monotonic()
            while True:
                time.sleep(10)
                now, u = counters(proc), time.monotonic()
                f.write(",".join(str(v) for v in [int(time.time()), self.clients, *machine_line(proc, before, now, u - t)]) + "\n")
                f.flush()
                before, t = now, u

    def wait(self, seconds):
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            self.alive()
            time.sleep(min(1, left))

    def spawn(self, offset):
        a = self.args
        p = subprocess.Popen([sys.executable, __file__, "worker", a.ids, "--offset", str(offset), "--count", str(min(PER_PROCESS, self.steps[-1] - offset)),
                              "--bridge", a.bridge, "--tenant", a.tenant, "--rate", str(a.rate), "--dbs", a.dbs],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=open(self.logs / f"w{offset:05d}.log", "w"), text=True)
        k = len(self.workers)
        self.workers.append((offset, p))

        def read():
            for line in p.stdout:
                self.answers.put((k, json.loads(line)))
            self.answers.put((k, {"error": f"the process of clients {offset}+ ended"}))
        threading.Thread(target=read, daemon=True).start()

    def ask(self, which, message):
        """The same command (or one per worker) to `which`, together; their answers, in order."""
        for k in which:
            m = message(k) if callable(message) else message
            try:
                self.workers[k][1].stdin.write(json.dumps(m) + "\n")
                self.workers[k][1].stdin.flush()
            except BrokenPipeError:
                raise Abort(f"the process of clients {self.workers[k][0]}+ ended")
        got = {}
        while len(got) < len(which):
            self.alive()
            try:
                k, a = self.answers.get(timeout=1)
            except queue.Empty:
                continue
            if "error" in a:
                raise Abort(a["error"])
            got[k] = a
        return [got[k] for k in which]

    def cut(self):
        ident = json.loads(sorted(pathlib.Path(self.args.ids).glob("*.identity"))[0].read_text())
        port = int(ident["nats_url"].split(",")[0].rsplit(":", 1)[1].strip("/"))
        cmd = self.args.cut_cmd or f"ss -K state established '( dport = :{port} )' >/dev/null"
        t = time.time()
        if subprocess.run(cmd, shell=True).returncode:
            raise Abort(f"the cut failed: {cmd}")
        return t

    def period(self, n, target, cut):
        a, line = self.args, {"period": n, "at": datetime.now(timezone.utc).isoformat(), "clients": target}
        start, self.clients = time.monotonic(), target
        while len(self.workers) * PER_PROCESS < target:
            self.spawn(len(self.workers) * PER_PROCESS)
        every = range(len(self.workers))
        opened = self.ask(every, lambda k: {"do": "open", "n": min(PER_PROCESS, target - self.workers[k][0])})
        took, failed = sorted(t for o in opened for t in o["took"]), [f for o in opened for f in o["failed"]]
        line["opened"], line["open_failed"] = len(took), failed[:5]
        if took:
            line["open_s"] = {"median": round(took[len(took) // 2], 2), "slowest": round(took[-1], 2)}
            say(f"{target} clients: {len(took)} opened, median {took[len(took) // 2]:.1f} s, slowest {took[-1]:.1f} s, {len(failed)} failed")
        if len(failed) > target * 0.02:
            raise Abort(f"{len(failed)} clients could not open, e.g. {failed[0]}")
        joined = time.time()
        self.ask([0], {"do": "write"})
        at = None
        if cut:
            self.wait(a.cut_after)
            at = self.cut()
            say("cut: every NATS connection of this machine")
        self.wait(max(0, a.period - (time.monotonic() - start)))
        sent = self.ask([0], {"do": "pause"})[0]["sent"]
        self.wait(5)   # the last writes arrive, their verdicts too
        if at:
            after = [w for w in sent if w > at + 1]
            back = [b for x in self.ask(every, {"do": "back", "cut": at, "first": after[0]}) for b in x["back"]] if after else []
            ok = sorted(b for b in back if b is not None)
            line["cut"] = {"back": len(ok), "never": len(back) - len(ok)}
            if ok:
                line["cut"].update(median_s=round(ok[len(ok) // 2], 1), p95_s=round(ok[int(len(ok) * .95)], 1), slowest_s=round(ok[-1], 1))
            say(f"back after the cut: {line['cut']}")
        # writes made while clients opened or came back measure that, not the steady state
        steady = [w for w in sent if w > joined + 2 and not (at and at - 2 < w < at + 60)]
        hist, lost = {}, 0
        for x in self.ask(every, {"do": "latency", "sent": sent, "steady": steady}):
            lost += x["lost"]
            for b, c in x["hist"].items():
                hist[int(b)] = hist.get(int(b), 0) + c
        total = sum(hist.values())

        def pct(p):
            run = 0
            for b in sorted(hist):
                run += hist[b]
                if run >= total * p:
                    return round((b + 1) * BUCKET, 2)
        line["writes"] = len(sent)
        line["latency_s"] = {"median": pct(.5), "p95": pct(.95), "p99": pct(.99), "arrivals": total, "not_arrived": lost}
        live = self.ask([0], {"do": "live"})[0]
        t = time.monotonic()
        checks = self.ask(every, {"do": "check", "md5": live["md5"], "settle": a.settle})
        behind = [i for c in checks for i in c["behind"]]
        line.update(rows=live["rows"], md5=live["md5"], outcomes=live["outcomes"], settle_s=round(time.monotonic() - t, 1),
                    disagree=behind[:20], disagree_count=len(behind), client_errors=sum(c["errors"] for c in checks))
        if behind:   # how the first one differs
            want, got = self.ask([0], {"do": "rows", "client": 0})[0]["rows"], self.ask([behind[0] // PER_PROCESS], {"do": "rows", "client": behind[0]})[0]["rows"]
            line["sample"] = {"client": behind[0], "missing": sorted(set(want) - set(got))[:10], "extra": sorted(set(got) - set(want))[:10],
                              "differ": {k: [want[k], got[k]] for k in sorted(set(want) & set(got)) if want[k] != got[k]}}
        with open(a.out, "a") as f:
            f.write(json.dumps(line) + "\n")
        say(f"{'✗' if behind else '✓'} period {n}: {target - len(failed) - len(behind)}/{target - len(failed)} replicas equal in {line['settle_s']} s, "
            f"{len(sent)} writes, verdicts {live['outcomes']}, latency median {pct(.5)} s, p95 {pct(.95)} s")
        if behind:
            raise Abort(f"{len(behind)} replica(s) differ from the writer, e.g. client {behind[0]}: their files are kept in {a.dbs}")

    def run(self):
        have = len(list(pathlib.Path(self.args.ids).glob("*.identity")))
        if have < self.steps[-1] or self.steps != sorted(self.steps) or self.steps[0] < 2:
            sys.exit(f"--steps {self.args.steps}: rising numbers from 2, at most the {have} identities in {self.args.ids}")
        for s in (signal.SIGTERM, signal.SIGINT):
            signal.signal(s, lambda *_: setattr(self, "stopped", "stopped by a signal"))
        if self.args.trim:
            threading.Thread(target=self.trim, daemon=True).start()
        if sys.platform == "linux":
            threading.Thread(target=self.machine, daemon=True).start()
        plan = [(t, False) for t in self.steps] + [(self.steps[-1], i == 0 and not self.args.no_cut) for i in range(self.args.hold)]
        say(f"▶ {self.steps} then {self.args.hold} hold period(s), {self.args.period:.0f} s each: about {len(plan) * self.args.period / 60:.0f} min")
        try:
            for n, (target, cut) in enumerate(plan, 1):
                self.period(n, target, cut)
            say("■ done, every check passed")
            return 0
        except Abort as e:
            say(f"✗ ended early: {e}")
            return 1
        finally:
            for _, p in self.workers:
                p.kill()   # its sockets close with it; the clients are throwaway


# ── the watch, from the Mac ──────────────────────────────────────────────────────────────────────
SAMPLER = r'''
import json, subprocess, time, urllib.request
def get(p): return json.load(urllib.request.urlopen("http://127.0.0.1:8222/" + p, timeout=5))
def unit(u, k): return subprocess.run(["systemctl", "show", u, "-p", k, "--value"], capture_output=True, text=True).stdout.strip()
def rss(u):
    try: return int(next(l for l in open(f"/proc/{unit(u, 'MainPID')}/status") if l.startswith("VmRSS")).split()[1]) // 1024
    except Exception: return 0
while True:
    v, j = get("varz"), get("jsz?streams=1")
    mem = dict(l.split(":") for l in open("/proc/meminfo"))
    print(json.dumps({"at": int(time.time()), "free_mb": int(mem["MemAvailable"].split()[0]) // 1024, "load": float(open("/proc/loadavg").read().split()[0]),
        "nats_mb": rss("nats"), "bridge_mb": rss("zebridge"), "connections": v["connections"], "slow": v["slow_consumers"], "out_bytes": v["out_bytes"],
        "consumers": max([s["state"]["consumer_count"] for a in j.get("account_details", []) for s in a["stream_detail"]], default=0),
        "nats": unit("nats", "InvocationID"), "bridge": unit("zebridge", "InvocationID")}), flush=True)
    time.sleep(10)
'''


def guard(args):
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3"]

    def numbers():
        """The hub's, for as long as the run lasts: a connection that drops is opened again, and meanwhile nothing
        touches the guard file (the clients stop after --guard-age)."""
        for again in range(args.retries + 1):
            if again:
                say("the hub's numbers stopped: asking again")
                time.sleep(args.retry_wait)
            hub = subprocess.Popen(["sh", "-c", args.sampler] if args.sampler else [*ssh, args.hub, "python3 -I -u -"],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            try:
                hub.stdin.write("" if args.sampler else SAMPLER)
                hub.stdin.close()
            except BrokenPipeError:
                pass   # refused at once: its output ends too
            for line in hub.stdout:
                try:
                    yield json.loads(line)
                except ValueError:
                    pass   # cut in the middle of a line

    def gen(cmd):
        return subprocess.run(["sh", "-c", cmd] if args.sampler else [*ssh, args.gen, cmd], timeout=30).returncode
    first, out = None, open(args.out, "a")
    for s in numbers():
        if first is None:
            first = s
            out.write(",".join(s) + "\n")
        out.write(",".join(str(v) for v in s.values()) + "\n")
        out.flush()
        bad = [w for w, b in ((f"{s['free_mb']} MB of memory left, under {args.min_free_mb}", s["free_mb"] < args.min_free_mb),
                              ("NATS reports slow consumers", s["slow"] > first["slow"]),
                              (f"{s['consumers']} consumers on one stream, over {args.max_consumers}", s["consumers"] > args.max_consumers),
                              ("nats-server restarted", s["nats"] != first["nats"]), ("the bridge restarted", s["bridge"] != first["bridge"])) if b]
        if bad:
            say("✗ the hub: " + "; ".join(bad) + " — stopping the clients")
            gen(args.stop_cmd)
            return 1
        try:
            gen(args.touch_cmd)
        except subprocess.TimeoutExpired:
            say("the load machine does not answer")
    say("✗ no more numbers from the hub: the clients stop by themselves")
    return 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r, w, g = sub.add_parser("run"), sub.add_parser("worker"), sub.add_parser("guard")
    for p in (r, w):
        p.add_argument("ids"); p.add_argument("--bridge", required=True); p.add_argument("--tenant", default="ramp")
        p.add_argument("--rate", type=float, default=1.0, help="writes a second (client 0)")
        p.add_argument("--dbs", default=str(HERE / "ramp-run"))
    r.add_argument("--steps", default="500,1000,1500,2000")
    r.add_argument("--period", type=float, default=900, help="seconds of a step, and of a hold period")
    r.add_argument("--hold", type=int, default=7, help="periods at the last step")
    r.add_argument("--settle", type=float, default=120, help="seconds every replica has to reach the writer's rows")
    r.add_argument("--no-cut", action="store_true")
    r.add_argument("--cut-after", type=float, default=120, help="seconds into the first hold period")
    r.add_argument("--cut-cmd", default="", help="instead of ss -K (ramp_smoke.py)")
    r.add_argument("--guard", default="", help="end when this file is older than --guard-age seconds")
    r.add_argument("--guard-age", type=float, default=90)
    r.add_argument("--trim", type=float, default=30, help="seconds between two passes over the replicas' write-ahead logs (0: never)")
    r.add_argument("--logs", default=str(HERE / "ramp-logs")); r.add_argument("--out", default="ramp.jsonl")
    w.add_argument("--offset", type=int, required=True); w.add_argument("--count", type=int, required=True)
    g.add_argument("--hub", default=""); g.add_argument("--gen", default=""); g.add_argument("--out", default="hub.csv")
    g.add_argument("--min-free-mb", type=int, default=4096); g.add_argument("--max-consumers", type=int, default=15000, help="the fullest stream's; nats-server refuses more at 20000")
    g.add_argument("--touch-cmd", default="touch ramp/guard"); g.add_argument("--stop-cmd", default="sudo systemctl stop ramp")
    g.add_argument("--retries", type=int, default=1000, help="times the connection to the hub is opened again"); g.add_argument("--retry-wait", type=float, default=5)
    g.add_argument("--sampler", default="", help="a local command instead of the hub (ramp_smoke.py)")
    a = ap.parse_args()
    sys.exit({"run": lambda: Ramp(a).run(), "worker": lambda: worker(a), "guard": lambda: guard(a)}[a.cmd]())


if __name__ == "__main__":
    main()
