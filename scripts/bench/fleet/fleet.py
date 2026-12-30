#!/usr/bin/env python3
"""How many trucks one NATS server and one bridge carry: simulated fleets of growing size.

For each size: a private stack (PostgreSQL and NATS in containers, the bridge on this machine),
zones (tenants) of --per trucks, every truck connected, each reporting its position every
--every seconds, so a zone's change reaches all of its trucks. Then:

  connect     every truck dials and opens its consumers (--concurrency at once, per process)
  live        the changes for --secs at each --load multiple of the normal rate; every delivery
              timed from the moment the UPDATE is written to its receipt, and counted per truck
  reconnect   every truck drops and dials again while the server still holds the old consumers
  restart     NATS restarted under half a minute of normal load

Last, a line fitted through the sizes that ran gives NATS's memory per truck and CPU per
delivery, and projects --project trucks. A projection, not a measurement: README.md says what
it cannot see.

    zig build -Doptimize=ReleaseFast
    scripts/scenarios/.venv/bin/python scripts/bench/fleet/fleet.py --sizes 4000,8000,16000

Needs Docker, psql, nats-server and Go (or Docker builds it), and the scenarios' venv. A benchmark,
never part of run.py. --json FILE keeps the numbers.
"""
import argparse, collections, json, os, pathlib, random, shutil, subprocess, sys, tempfile, time, urllib.request, uuid

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scenarios"))
from recreate_recovery import Stack, port  # noqa: E402

SHARD = 20000          # trucks per process: a container has about 28,000 ports towards one server
PG, NATS = "postgres:18.7-alpine", "nats:2.15-alpine"
CONSUMER = {"file": "state on disk, the server's default on a file stream", "mem": "state in memory (mem_storage)",
            "memnoack": "in memory, no acknowledgement (no client does this)"}


def sh(*a, ok=True):
    r = subprocess.run(a, capture_output=True, text=True)
    if ok and r.returncode: raise RuntimeError(f"{' '.join(a[:4])}: {r.stderr.strip()[-600:]}")
    return r.stdout.strip()


def build():
    env = dict(os.environ, CGO_ENABLED="0", GOOS="linux", GOARCH=sh("docker", "version", "-f", "{{.Server.Arch}}"))
    if shutil.which("go"): subprocess.run(["go", "build", "-o", "fleet-linux", "."], cwd=HERE, env=env, check=True)
    else: sh("docker", "run", "--rm", "-v", f"{HERE}:/s", "-w", "/s", "-e", "CGO_ENABLED=0", "golang:1.27-alpine", "go", "build", "-o", "fleet-linux", ".")


def usage(name):
    """A container's CPU seconds and its main process's memory in MB."""
    o = sh("docker", "exec", name, "sh", "-c", "grep usage_usec /sys/fs/cgroup/cpu.stat; grep VmRSS /proc/1/status").split()
    return int(o[1]) / 1e6, int(o[3]) // 1024


def until(pred, budget, what):
    end = time.monotonic() + budget
    while time.monotonic() < end:
        try:
            if pred(): return
        except (OSError, ValueError): pass
        time.sleep(0.5)
    raise RuntimeError(f"{what}: not within {budget} s")


class Trucks:
    """The simulated trucks, in as many processes as their number needs."""
    def __init__(self, fl, size, per, seed, account, url, mode):
        self.ps, self.names = [], []
        for k, first in enumerate(range(0, size, SHARD)):
            name = f"{fl}-trucks{k}"
            cfg = json.dumps(dict(Seed=seed, Account=account, First=first, Last=min(size, first + SHARD), Per=per))
            self.names.append(name)
            self.ps.append(subprocess.Popen(["docker", "run", "-i", "--rm", "--name", name, "--network", fl, "--ulimit", "nofile=200000:200000",
                                             "-e", "MODE=" + mode, "-e", "FLEET", "-v", f"{HERE}:/f:ro", "alpine", "/f/fleet-linux", url],
                                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=dict(os.environ, FLEET=cfg)))

    def ask(self, line):
        for p in self.ps: p.stdin.write(line + "\n"); p.stdin.flush()
        return [json.loads(p.stdout.readline() or '{"errs":{"a truck process died":1}}') for p in self.ps]

    def cpu(self): return sum(usage(n)[0] for n in self.names)


def errors(answers):
    c = collections.Counter()
    for a in answers: c.update(a["errs"])
    return dict(c.most_common(3))


def percentiles(hist):
    n, out, seen = sum(hist.values()), {}, 0
    want = [("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99), ("max_ms", 1)]
    for ms in sorted(hist):
        seen += hist[ms]
        while want and seen >= want[0][1] * n: out[want.pop(0)[0]] = ms
    return out


def run_size(a, size, tmp):
    fl = "zbfleet" + uuid.uuid4().hex[:6]
    zones, pg, result = -(-size // a.per), port(), dict(trucks=size, live=[])
    st = trucks = None
    try:
        sh("docker", "network", "create", fl)
        sh("docker", "run", "-d", "--name", fl + "-pg", "-p", f"127.0.0.1:{pg}:5432", "-e", "POSTGRES_HOST_AUTH_METHOD=trust", PG,
           "postgres", "-c", "wal_level=logical", "-c", "max_connections=200")
        until(lambda: subprocess.run(["docker", "exec", fl + "-pg", "pg_isready", "-h", "127.0.0.1", "-q"]).returncode == 0, 60, "PostgreSQL")
        st = Stack(tmp, f"fleet{size}", 60, {"CDC_MAX_BYTES": str(16 << 20), "READINGS_MAX_BYTES": str(1 << 20)}, pg)
        st.start({"driver": "zone0000"})

        # The stack's own nats-server only proved the configuration; the one measured runs on Linux.
        p = st.procs.pop("nats"); p.terminate(); p.wait()
        conf, mon, tcp = tmp / f"{st.name}.conf", port(), st.url.rsplit(":", 1)[1]
        text, js = conf.read_text(), f"{tmp}/{st.name}-js"
        head = "jetstream { domain: hub,"
        assert head in text and js in text
        conf.write_text(text.replace(head, f"http: {mon}\njetstream {{ limits {{ default_max_consumers: {a.cap} }}\n max_file_store: 500GB\n domain: hub,")
                        .replace(js, "/js").replace("127.0.0.1", "0.0.0.0"))
        sh("docker", "run", "-d", "--name", fl + "-nats", "--network", fl, "--ulimit", "nofile=500000:500000", "-p", f"127.0.0.1:{tcp}:{tcp}",
           "-p", f"127.0.0.1:{mon}:{mon}", "-v", "/js", "-v", f"{conf}:/c.conf:ro", NATS, "nats-server", "-c", "/c.conf")
        def get(path): return json.load(urllib.request.urlopen(f"http://127.0.0.1:{mon}/{path}", timeout=30))
        def nats_ready(): until(lambda: get("healthz")["status"] == "ok", 120, "NATS")
        def streams():
            return {s["name"]: s["state"]["consumer_count"] for x in get("jsz?streams=true&accounts=true&limit=200").get("account_details", []) for s in x.get("stream_detail") or []}
        nats_ready()

        st.sql("CREATE TABLE public.positions (id text PRIMARY KEY, tenant_id text NOT NULL, lat float8, lon float8, note text,"
               " updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
               "SELECT count(*) FROM zebridge_enable('public.positions'::regclass, writable => true, tenant_col => 'tenant_id', version_col => 'updated_at',"
               " tombstone_col => 'deleted_at', publication => 'rr_pub', dry_run => false);"
               f"INSERT INTO zebridge_user_tenants SELECT 't' || lpad(i::text, 6, '0'), 'zone' || lpad((i / {a.per})::text, 4, '0') FROM generate_series(0, {size - 1}) i;"
               "INSERT INTO positions (id, tenant_id, lat, lon, note) SELECT principal, tenant_id, 48.8, 2.3, '-' FROM zebridge_user_tenants WHERE principal ~ '^t[0-9]{6}$';")
        br = st.bridge_up()
        until(lambda: sum(s.startswith("CDC_zone") for s in streams()) >= zones, 60 + zones, "the zones' streams")
        time.sleep(15)   # the first snapshots
        keys = dict(l.split("=", 1) for l in (tmp / f"{st.name}-id/operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
        import nkeys
        account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
        trucks = Trucks(fl, size, a.per, keys["SK_CLIENT_SEED"], account, f"nats://{fl}-nats:{tcp}", a.consumer)
        skew = max(abs(x["now"] - time.time() * 1000) for x in trucks.ask("stats"))
        if skew > 100: print(f"  ⚠️ the container's clock is {skew:.0f} ms from this machine's: the delays carry it")

        def dial(what):
            c0, t0 = usage(fl + "-nats")[0], time.time()
            r = trucks.ask(f"{what} {a.concurrency}")
            c1, mb = usage(fl + "-nats")
            got = dict(ok=sum(x.get("ok", 0) for x in r), last_s=round(time.time() - t0, 1), nats_mb=mb, nats_cpu_s=round(c1 - c0, 1),
                       public_consumers=streams().get("CDC_PUBLIC"), errors=errors(r))
            print(f"  {what:9} {got['ok']} of {size} in {got['last_s']} s; NATS {mb} MB, {got['nats_cpu_s']} CPU-s; CDC_PUBLIC holds {got['public_consumers']} consumers {got['errors'] or ''}", flush=True)
            return got
        result["idle_mb"] = usage(fl + "-nats")[1]
        result["connect"] = dial("connect")
        if result["connect"]["ok"] < size: return result

        def live(rate, secs, tag, midway=None):
            trucks.ask("stats")
            w = subprocess.Popen([*st.psql, "-d", st.name], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)
            w.stdin.write("SET synchronous_commit = off;\n")
            sent, k, fired = collections.Counter(), 0, False
            n0, g0, t0 = usage(fl + "-nats")[0], trucks.cpu(), time.time()
            while (now := time.time()) - t0 < secs:
                for _ in range(int((now - t0) * rate) - k):
                    i = random.randrange(size); sent[f"zone{i // a.per:04d}"] += 1; k += 1
                    w.stdin.write(f"UPDATE positions SET lat = {random.random() * 90:.5f}, note = 't={int(time.time() * 1000)}', updated_at = clock_timestamp() WHERE id = 't{i:06d}';\n")
                w.stdin.flush()
                if midway and not fired and now - t0 > secs / 4: midway(); fired = True
                time.sleep(0.02)
            took = time.time() - t0
            w.stdin.close()
            (n1, mb), g1 = usage(fl + "-nats"), trucks.cpu()
            w.wait(); wrote = time.time() - t0
            time.sleep(25 if midway else 5)
            r = trucks.ask("stats")
            hist, low = collections.Counter(), {}
            for x in r:
                hist.update({int(m): n for m, n in (x.get("hist") or {}).items()})
                for z, (lo, _) in (x.get("per") or {}).items(): low[z] = min(lo, low.get(z, lo))
            due = sum(n * min(a.per, size - int(z[4:]) * a.per) for z, n in sent.items())
            rows = sum(x.get("rows", 0) for x in r)
            got = dict(rate=rate, deliveries_s=round(rows / took), delivered=rows, due=due, short_zones=sum(low.get(z, 0) < n for z, n in sent.items()),
                       **percentiles(hist), nats_cores=round((n1 - n0) / took, 2), trucks_cores=round((g1 - g0) / took, 2), nats_mb=mb,
                       bridge_alive=st.procs[br].poll() is None, errors=errors(r))
            if midway: del got["nats_cores"]   # the count began again with the server
            got["kept_up"] = got["short_zones"] == 0 and got["bridge_alive"] and got.get("p95_ms", 1 << 30) < a.slo_ms
            print(f"  {tag:9} {rate}/s → {got['deliveries_s']}/s delivered, {'every truck got every change' if not got['short_zones'] else str(got['short_zones']) + ' zone(s) short'}; "
                  f"median {got.get('p50_ms')} ms, p95 {got.get('p95_ms')}, p99 {got.get('p99_ms')}; NATS {'' if midway else str(got['nats_cores']) + ' cores, '}{mb} MB; trucks {got['trucks_cores']} cores"
                  f"{'' if got['bridge_alive'] else '; THE BRIDGE STOPPED'}{'' if wrote < took + 2 else f'; PostgreSQL needed {wrote:.0f} s for {took:.0f} s of writes'} {got['errors'] or ''}", flush=True)
            return got
        for load in a.load:
            result["live"].append(live(max(1, round(size / a.every * load)), a.secs, f"live ×{load:g}"))
            if not result["live"][-1]["kept_up"]: break
        result["reconnect"] = dial("reopen")
        if result["live"][0]["kept_up"] and result["reconnect"]["ok"] == size:
            time.sleep(10)
            def bounce(): sh("docker", "restart", fl + "-nats"); nats_ready()
            result["restart"] = live(max(1, round(size / a.every)), 40, "restart", bounce)
            r = trucks.ask("recovery")
            result["restart"].update(back=sum(x.get("back", 0) for x in r), last_back_s=max(x.get("last_s", 0) for x in r))
            print(f"            {result['restart']['back']} of {size} trucks back, the last {result['restart']['last_back_s']:.0f} s after losing NATS", flush=True)
        return result
    finally:
        if trucks:
            for p in trucks.ps: p.kill()
        if st: st.stop()
        mine = sh("docker", "ps", "-aq", "--filter", f"name=^{fl}-", ok=False).split()
        if mine: sh("docker", "rm", "-fv", *mine, ok=False)
        sh("docker", "network", "rm", fl, ok=False)


def project(a, results):
    """NATS's memory against trucks, and its CPU against trucks and deliveries, from what ran."""
    good = [r for r in results if r["live"] and r["live"][0]["kept_up"]]
    if len(good) < 2: return print("\nToo few sizes kept up to project from.")
    xs, ys = [r["trucks"] for r in good], [r["live"][0]["nats_mb"] for r in good]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    cores = [r["live"][0]["nats_cores"] / r["trucks"] for r in good]
    print(f"\nPer truck at its normal rate: {slope * 1024:.0f} KB of NATS memory; per 1,000 trucks: {min(cores) * 1000:.2f} to {max(cores) * 1000:.2f} cores")
    for n in a.project:
        print(f"Projected for {n:,} trucks on one NATS server: {(my + slope * (n - mx)) / 1024:.0f} GB, {min(cores) * n:.0f} to {max(cores) * n:.0f} cores, "
              f"{n // a.per:,} zones, {n / a.every:,.0f} changes/s, {n / a.every * a.per:,.0f} deliveries/s")


def main():
    nums = lambda kind: lambda s: [kind(x) for x in s.split(",")]  # noqa: E731
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sizes", type=nums(int), default=[4000, 8000, 16000])
    ap.add_argument("--per", type=int, default=100, help="trucks per zone")
    ap.add_argument("--every", type=float, default=10, help="seconds between a truck's positions")
    ap.add_argument("--load", type=nums(float), default=[1, 2, 4], help="multiples of the normal rate")
    ap.add_argument("--secs", type=int, default=30)
    ap.add_argument("--slo-ms", type=int, default=2000, help="a p95 over this is not keeping up")
    ap.add_argument("--cap", type=int, default=200000, help="default_max_consumers")
    ap.add_argument("--concurrency", type=int, default=400)
    ap.add_argument("--consumer", choices=CONSUMER, default="mem", help="; ".join(f"{k}: {v}" for k, v in CONSUMER.items()))
    ap.add_argument("--project", type=nums(int), default=[80000])
    ap.add_argument("--json")
    a = ap.parse_args()
    build()
    print(sh("docker", "info", "-f", "Docker: {{.NCPU}} CPUs, {{.MemTotal}} bytes of memory"), flush=True)
    results = []
    for size in a.sizes:
        print(f"\n{size:,} trucks, {-(-size // a.per)} zones of {a.per}, a position every {a.every:g} s", flush=True)
        with tempfile.TemporaryDirectory(prefix="zb-fleet-") as tmp:
            try: results.append(run_size(a, size, pathlib.Path(tmp).resolve()))
            except RuntimeError as e:
                print(f"  stopped: {e}", flush=True)
                break
        if not results[-1]["live"] or not results[-1]["live"][0]["kept_up"]:
            print("  the normal rate was not kept up with: no larger size is tried", flush=True)
            break
    if a.json: pathlib.Path(a.json).write_text(json.dumps(results, indent=1))
    project(a, results)


if __name__ == "__main__":
    main()
