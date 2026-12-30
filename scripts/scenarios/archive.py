#!/usr/bin/env python3
"""Readings to Parquet, and a responder over Parquet + the live stream (examples/16-archive).

Sensors publish on `sensors.<tenant>.<sensor>.<kind>`; the stream READINGS_<tenant> keeps them. The
archiver writes them to Parquet in S3, then moves the manifest (NATS KV) forward. The
responder answers from the Parquet files the manifest names plus the stream after it.

  A  everything published is archived once: the Parquet rows equal the readings sent;
  B  an archiver killed between the upload and the manifest loses nothing and duplicates
     nothing: the next one covers the same readings again, and resent readings (same sensor,
     same time) are kept once;
  C  two archivers at once: the second one's manifest write fails on the revision, it stops;
  D  the stream pruned past the archive: the archiver refuses to start, rather than leave a
     hole nobody sees;
  E  the responder counts every reading once while the boundary moves: new readings show in
     the hot tail, and after the archiver's flush they are counted from Parquet instead;
  F  started before its tenant's stream exists, the archiver says it waits (no traceback),
     and archives as soon as the stream appears;
  G  the responder too: started before its stream, it waits, then answers;
  H  a remote S3_ENDPOINT without AWS_ACCESS_KEY_ID: a one-line refusal naming the variable,
     never the local dev keys (a misspelled variable fell back to them, silently);
  I  a responder whose files cannot be fetched stops with THAT error, not with "did not
     answer in 60 s";
  J  readings a file already holds never enter the responder's hot tail: the manifest moves
     ahead of what the stream has delivered (a first start while the archiver catches up);
  K  a responder already answering whose follower fails (a new manifest names a file the store
     does not hold) stops with that reason, for systemd to start it again: it went on answering
     from readings that no longer moved (the hub, 2026-12-27).

Needs: the dev stack (NATS), local S3 (SeaweedFS on 127.0.0.1:8333, keys in
~/.config/zebridge/s3.json), boto3 and duckdb in the venv.

Usage:  scripts/scenarios/.venv/bin/python scripts/scenarios/archive.py [--fetch-bin PATH] [--archiver-bin zig-out/bin/bridge_archiver]
"""
import argparse, asyncio, json, os, pathlib, subprocess, sys, time

import nats
import zb

REPO = pathlib.Path(__file__).resolve().parents[2]
EX = REPO / "examples" / "16-archive"
sys.path.insert(0, str(EX))
import common  # noqa: E402

TENANT = "_default"
NC: list = []
PY = sys.executable
ARCHIVER_OPTIONS = []
ENV = dict(os.environ, ZB_MANIFEST_S="1", NATS_URL=zb.nats_server(), NATS_CREDS=zb.creds_for("bridge"),
           PYTHONPATH=str(REPO / "zb-python" / "src"))


ARCHIVER_BIN = None   # --archiver-bin: the native bridge_archiver in archiver.py's place (same options, codes, lines)


def archiver(*extra, wait=True):
    head = [ARCHIVER_BIN] if ARCHIVER_BIN else [PY, str(EX / "archiver.py")]
    opts = [] if ARCHIVER_BIN else ARCHIVER_OPTIONS   # the native archiver reads in-process: no fetcher
    cmd = [*head, "--tenant", TENANT, "--flush-s", "1", "--exit-when-idle", "3", *opts, *extra]
    if not wait:
        return subprocess.Popen(cmd, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    r = subprocess.run(cmd, env=ENV, capture_output=True, text=True, timeout=120)
    return r.returncode, r.stdout + r.stderr


async def publish(js, n: int, start_ts: int, resend: int = 0) -> int:
    """n readings, one ms apart, over 10 sensors; then `resend` of them again (same ts)."""
    for i in range(n):
        await js.publish(f"sensors.{TENANT}.s{i % 10}.temperature",
                         json.dumps({"value": 20 + i % 7, "ts_ms": start_ts + i}).encode())
    for i in range(resend):
        await js.publish(f"sensors.{TENANT}.s{i % 10}.temperature",
                         json.dumps({"value": 20 + i % 7, "ts_ms": start_ts + i}).encode())
    return n


async def manifest() -> dict | None:
    return (await common.read_manifest(NC[0], TENANT))[0]


async def parquet_rows() -> int:
    m = await manifest()
    if not m:
        return 0
    files = common.fetch_files(m["files"], pathlib.Path("/private/tmp/claude-501/archive-check"))
    import duckdb
    return duckdb.execute(f"SELECT count(*) FROM read_parquet({[str(f) for f in files]!r})").fetchone()[0]


async def main() -> int:
    ok = True

    def check(good, label):
        nonlocal ok
        ok &= bool(good)
        print(f"{'✓' if good else '✗'} {label}", flush=True)

    nc = await nats.connect(zb.nats_server(), user_credentials=zb.creds_for("bridge"))
    js = nc.jetstream()
    await common.ensure_for_tests(js, TENANT)   # what the bridge makes at boot
    NC.append(nc)
    await common.reset_tenant(js, TENANT)   # a clean slate: manifest, files, stream subjects
    t0 = int(time.time() * 1000)
    sent = 0

    # A
    sent += await publish(js, 3000, t0)
    code, out = archiver()
    m = await manifest()
    rows = await parquet_rows()
    check(code == 0 and rows == sent, f"A {sent} readings sent, {rows} in Parquet ({len(m['files']) if m else 0} file(s)), archiver exit {code}")
    if code != 0:
        print(out[-2000:])

    # B
    sent += await publish(js, 500, t0 + 3000, resend=50)
    before = await manifest()
    code, out = archiver("--crash-after-upload")
    after = await manifest()
    check(code == 9 and after == before, f"B1 killed after the upload (exit {code}): the manifest did not move")
    code, out = archiver()
    rows = await parquet_rows()
    check(code == 0 and rows == sent, f"B2 the next archiver: {rows} rows in Parquet for {sent} distinct readings (50 resent, kept once)")

    # C
    a1 = archiver("--flush-s", "2", "--exit-when-idle", "6", wait=False)
    a2 = archiver("--flush-s", "2", "--exit-when-idle", "6", wait=False)
    await asyncio.sleep(2)
    sent += await publish(js, 200, t0 + 4000)
    codes = sorted([a1.wait(60), a2.wait(60)])
    rows = await parquet_rows()
    check(codes == [0, 3] and rows == sent, f"C two archivers: exits {codes} (3 = the revision refused it), {rows} rows for {sent}")

    # E (before D, which prunes the stream)
    resp = subprocess.Popen([PY, str(EX / "responder.py"), "--tenant", TENANT, "--queue", "archiveprobe",
                             "--creds", zb.creds_for("pois"), "--cache", "/private/tmp/claude-501/archive-resp"],
                            env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    asker = await nats.connect(zb.nats_server(), user_credentials=zb.creds_for("omar"), inbox_prefix=b"_INBOX.omar")

    async def count():
        for _ in range(30):
            try:
                r = await asker.request(f"query.{TENANT}.count", b"{}", timeout=2)
                return common.decode_answer(r.data)
            except (nats.errors.NoRespondersError, nats.errors.TimeoutError):
                await asyncio.sleep(1)
        return {}

    try:
        a = await count()
        check(a.get("rows") == sent and a.get("hot") == 0, f"E1 the responder from Parquet: {a}")
        sent += await publish(js, 100, t0 + 5000)
        await asyncio.sleep(1)
        a = await count()
        check(a.get("rows") == sent and a.get("hot") == 100, f"E2 100 new readings, in the hot tail: {a}")
        code, _ = archiver()
        for _ in range(20):
            a = await count()
            if a.get("hot") == 0:
                break
            await asyncio.sleep(0.5)
        check(code == 0 and a.get("rows") == sent and a.get("hot") == 0, f"E3 after the flush, from Parquet, counted once: {a}")
    finally:
        await asker.close()
        resp.terminate()
        out = resp.communicate(timeout=10)[0]
        if not ok:
            print(out[-3000:])

    # D
    await publish(js, 20, t0 + 6000)
    stream = common.stream_for(TENANT)
    info = await js.stream_info(stream)
    await js.purge_stream(stream, seq=info.state.last_seq)
    code, out = archiver()
    check(code == 4, f"D the stream pruned past the archive: archiver exit {code} — {out.strip().splitlines()[-1] if out.strip() else ''}")

    # F
    early = "zzwait"
    try:
        await js.delete_stream(common.stream_for(early))
    except Exception:
        pass
    p = archiver("--tenant", early, "--exit-when-idle", "4", wait=False)   # the last --tenant wins
    await asyncio.sleep(3)
    await common.ensure_for_tests(js, early)
    await common.reset_tenant(js, early)
    await js.publish(f"sensors.{early}.s1.temperature", b"21.5")
    out = p.communicate(timeout=60)[0]
    check(p.returncode == 0 and "waiting for" in out and "Traceback" not in out and "flushed 1 reading" in out,
          f"F started before its stream: waited, then archived (exit {p.returncode})")
    if p.returncode != 0 or "Traceback" in out:
        print(out[-1500:])
    await common.reset_tenant(js, early)
    await js.delete_stream(common.stream_for(early))

    # G
    # zzwait is no dev principal's tenant: the bridge's creds stand in for its responder
    # and its client (the grants themselves are readings_roles.py's).
    resp = subprocess.Popen([PY, str(EX / "responder.py"), "--tenant", early, "--queue", "waitprobe",
                             "--creds", zb.creds_for("bridge"), "--cache", "/private/tmp/claude-501/archive-wait"],
                            env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    await asyncio.sleep(3)
    await common.ensure_for_tests(js, early)
    await js.publish(f"sensors.{early}.s1.temperature", b"7")
    asker = await nats.connect(zb.nats_server(), user_credentials=zb.creds_for("bridge"))
    a = {}
    for _ in range(40):
        try:
            a = common.decode_answer((await asker.request(f"query.{early}.count", b"{}", timeout=2)).data)
            break
        except Exception:
            await asyncio.sleep(1)
    await asker.close()
    resp.terminate()
    out = resp.communicate(timeout=10)[0]
    check(a.get("rows") == 1 and "waiting for" in out and "Traceback" not in out,
          f"G a responder started before its stream: waited, then answered {a}")
    if a.get("rows") != 1:
        print(out[-1500:])
    await common.reset_tenant(js, early)
    await js.delete_stream(common.stream_for(early))

    # J
    # Without the skip the covered readings were inserted, then hidden by the view: right
    # answers, but minutes of CPU and 700 MB on the hub's first start (held = 1001 here).
    skip = "zzskip"
    await common.ensure_for_tests(js, skip)
    await common.reset_tenant(js, skip)
    resp = subprocess.Popen([PY, str(EX / "responder.py"), "--tenant", skip, "--queue", "skipprobe",
                             "--creds", zb.creds_for("bridge"), "--cache", "/private/tmp/claude-501/archive-skip"],
                            env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    asker = await nats.connect(zb.nats_server(), user_credentials=zb.creds_for("bridge"))

    async def ask(until, tries=40):
        a = {}
        for _ in range(tries):
            try:
                a = common.decode_answer((await asker.request(f"query.{skip}.count", b"{}", timeout=2)).data)
                if until(a):
                    break
            except Exception:
                pass
            await asyncio.sleep(0.5)
        return a

    try:
        await ask(lambda a: "rows" in a)   # following its empty stream, no manifest yet
        _, rev = await common.read_manifest(nc, skip)
        await common.write_manifest(js, skip, {"covers_up_to": 1000, "files": [], "schema": 1}, rev)
        await ask(lambda a: a.get("covers_up_to") == 1000)
        for i in range(1001):   # 1..1000 covered by the manifest, 1001 not
            await js.publish(f"sensors.{skip}.s{i % 10}.temperature", str(i).encode())
        a = await ask(lambda a: a.get("rows") == 1)   # 1001 delivered: everything before it was too
        check(a.get("rows") == 1 and a.get("hot") == 1 and a.get("held") == 1,
              f"J readings the archive covers stay out of the hot tail: {a}")
    finally:
        await asker.close()
        resp.terminate()
        out = resp.communicate(timeout=10)[0]
        if not ok:
            print(out[-1500:])
    await common.reset_tenant(js, skip)
    await js.delete_stream(common.stream_for(skip))

    # K
    late = "zzlate"
    await common.ensure_for_tests(js, late)
    await common.reset_tenant(js, late)
    resp = subprocess.Popen([PY, str(EX / "responder.py"), "--tenant", late, "--queue", "lateprobe",
                             "--creds", zb.creds_for("bridge"), "--cache", "/private/tmp/claude-501/archive-late"],
                            env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    asker = await nats.connect(zb.nats_server(), user_credentials=zb.creds_for("bridge"))
    answered = False
    try:
        for _ in range(40):
            try:
                answered = "rows" in common.decode_answer((await asker.request(f"query.{late}.count", b"{}", timeout=2)).data)
                if answered:
                    break
            except Exception:
                pass
            await asyncio.sleep(0.5)
        _, rev = await common.read_manifest(nc, late)
        missing = {"key": f"{late}/{common.TABLE}/2026-12-28/{1:012d}-{1:012d}.parquet", "bytes": 1234, "rows": 1, "first_seq": 1, "last_seq": 1}
        await common.write_manifest(js, late, {"covers_up_to": 1, "files": [missing], "schema": 1}, rev)
        try:
            code = resp.wait(timeout=60)
        except subprocess.TimeoutExpired:
            code = None
    finally:
        await asker.close()
        if resp.poll() is None:
            resp.terminate()
        out = resp.communicate(timeout=10)[0]
    said = [l for l in out.splitlines() if "follower stopped" in l]
    check(answered and code not in (None, 0) and said,
          f"K a late follower failure stops the responder: answered first {answered}, exit {code} — {(said or [''])[0][:110]}")
    if not ok:
        print(out[-1500:])
    await common.reset_tenant(js, late)
    await js.delete_stream(common.stream_for(late))

    # H
    env_h = {k: v for k, v in ENV.items() if not k.startswith("AWS_")}
    env_h.update(S3_ENDPOINT="https://example.r2.cloudflarestorage.com", AWS_ACCESS_KEY_ID_TYPO="x")
    r = subprocess.run([PY, "-c", "import common; common.s3()"], cwd=EX, env=env_h, capture_output=True, text=True, timeout=30)
    said = (r.stdout + r.stderr).strip().splitlines()[-1:] or [""]
    check(r.returncode != 0 and "AWS_ACCESS_KEY_ID" in said[0] and "Traceback" not in r.stderr,
          f"H a remote endpoint without keys: {said[0][:120]}")

    # I (the default tenant's manifest names files; this endpoint answers nothing)
    await publish(js, 10, t0 + 9000)
    archiver()
    env_i = dict(ENV, S3_ENDPOINT="http://127.0.0.1:9", AWS_ACCESS_KEY_ID="x", AWS_SECRET_ACCESS_KEY="y")
    t = time.time()
    r = subprocess.run([PY, str(EX / "responder.py"), "--tenant", TENANT, "--queue", "failprobe", "--creds", zb.creds_for("pois"),
                        "--cache", "/private/tmp/claude-501/archive-fail"], env=env_i, capture_output=True, text=True, timeout=120)
    last = (r.stdout + r.stderr).strip().splitlines()[-1:] or [""]
    check(r.returncode != 0 and "did not answer" not in last[0] and time.time() - t < 50,
          f"I files unreachable: exit {r.returncode} in {time.time() - t:.0f} s — {last[0][:120]}")

    await common.reset_tenant(js, TENANT)
    await nc.close()
    import shutil
    for d in ("archive-check", "archive-resp", "archive-wait", "archive-fail", "archive-skip", "archive-late"):
        shutil.rmtree(f"/private/tmp/claude-501/{d}", ignore_errors=True)
    return 0 if ok else 1


def configure_archive(argv=None):
    """Pass the native fetcher to every subprocess, including the crash and competing writers."""
    global ARCHIVER_OPTIONS, ARCHIVER_BIN
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fetch-bin", help="path to bridge_readings_fetch (or set ZB_READINGS_FETCH)")
    parser.add_argument("--archiver-bin", help="run the native bridge_archiver (zig-out/bin/bridge_archiver) instead of archiver.py")
    args = parser.parse_args(argv)
    ARCHIVER_OPTIONS = []
    ARCHIVER_BIN = args.archiver_bin
    if args.fetch_bin:
        ARCHIVER_OPTIONS += ["--fetch-bin", args.fetch_bin]
    return args


if __name__ == "__main__":
    configure_archive()
    sys.exit(asyncio.run(main()))
