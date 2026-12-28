#!/usr/bin/env python3
"""The Python side of the readings path (zb_archiver.env.connect: the responder, the Python archiver)
reconnects after a NATS outage longer than nats-py's default patience (60 attempts, 2 s apart).

On 2026-12-27 the hub's nats-server was down 5 minutes: the responder's libzb connection came back,
its nats-py one had closed for good, and it answered for a day from readings that no longer moved.

  A  connected, the server stopped for 130 s, then started again on the same port: the
     connection is back within 30 s, and a message published after it arrives.

A private nats-server (no auth, a free port, a temporary folder); nothing else is needed.

Usage:  scripts/scenarios/.venv/bin/python scripts/scenarios/nats_py_reconnect.py [--down 130] [--src zb-archiver/src]
"""
import argparse, asyncio, pathlib, shutil, socket, subprocess, sys, tempfile, time

REPO = pathlib.Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def server(port: int, d: pathlib.Path) -> subprocess.Popen:
    p = subprocess.Popen(["nats-server", "-a", "127.0.0.1", "-p", str(port), "-l", str(d / "nats.log")])
    for _ in range(50):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return p
        except OSError:
            time.sleep(0.1)
    sys.exit(f"🔴 nats-server did not listen on {port}")


async def run(a) -> int:
    sys.path.insert(0, str(pathlib.Path(a.src).resolve()))   # this tree's env.py, not an installed copy
    from zb_archiver import env
    d = pathlib.Path(tempfile.mkdtemp(prefix="zb-natspy-"))
    port = free_port()
    url = f"nats://127.0.0.1:{port}"
    srv = server(port, d)
    ok = True
    try:
        nc = await env.connect(None, url)
        got = asyncio.Queue()
        async def on(m):
            got.put_nowait(m.data)
        await nc.subscribe("probe", cb=on)
        await nc.flush()
        srv.terminate(); srv.wait()
        print(f"   server stopped; {a.down} s down (nats-py's default gives up after about 120 s)", flush=True)
        await asyncio.sleep(a.down)
        srv = server(port, d)
        t = time.monotonic()
        while not nc.is_connected and time.monotonic() - t < 30:
            await asyncio.sleep(0.5)
        back = nc.is_connected
        data = None
        if back:
            await nc.publish("probe", b"after")
            await nc.flush()
            try:
                data = await asyncio.wait_for(got.get(), 5)
            except asyncio.TimeoutError:
                pass
        good = back and data == b"after"
        print(f"{'ok  ' if good else 'FAIL'} A after {a.down} s down: connected {back} "
              f"({'closed for good' if nc.is_closed else 'not closed'}), a message after it {'arrived' if data else 'did not arrive'}", flush=True)
        ok &= good
        if not nc.is_closed:
            await nc.close()
    finally:
        srv.terminate(); srv.wait()
        shutil.rmtree(d, ignore_errors=True)
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--down", type=int, default=130, help="seconds the server stays down (default 130: past nats-py's 120)")
    ap.add_argument("--src", default=str(REPO / "zb-archiver" / "src"), help="where zb_archiver is imported from")
    sys.exit(asyncio.run(run(ap.parse_args())))


if __name__ == "__main__":
    main()
