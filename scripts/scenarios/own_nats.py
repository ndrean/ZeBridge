#!/usr/bin/env python3
"""A NATS of a scenario's own (a generated `--init-nats operator` config on port 14225), with the admission service and
libzb loaded: shared by `jwt_renew.py` and `standby.py`. Not a scenario."""
import ctypes
import json
import os
import pathlib
import subprocess
import time

import zb

BRIDGE = pathlib.Path(os.environ.get("ZB_BRIDGE_BIN", zb.ROOT / "zig-out/bin/bridge"))
LIBZB = pathlib.Path(os.environ.get("ZB_LIBZB", zb.ROOT / "libzb/zig-out/lib" / ("libzbcore.dylib" if os.uname().sysname == "Darwin" else "libzbcore.so")))
NATS_PORT = 14225
NATS_URL = f"nats://127.0.0.1:{NATS_PORT}"

lib = ctypes.CDLL(str(LIBZB))
lib.zb_free.argtypes = [ctypes.c_void_p]
lib.zb_client_connect.restype, lib.zb_client_connect.argtypes = ctypes.c_uint64, [ctypes.c_char_p]
for name, extra in (("sync", []), ("poll", [ctypes.c_uint64]),
                    ("query", [ctypes.c_char_p, ctypes.c_char_p]),
                    ("mutate", [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p])):
    f = getattr(lib, f"zb_client_{name}")
    f.restype, f.argtypes = ctypes.c_void_p, [ctypes.c_uint64] + extra
lib.zb_client_close.argtypes = [ctypes.c_uint64]


def take(p) -> dict:
    try:
        return json.loads(ctypes.string_at(p).decode())
    finally:
        lib.zb_free(p)


def start_stack(tmp: str) -> tuple[subprocess.Popen, dict]:
    subprocess.run([str(BRIDGE), "--init-nats", "operator"], cwd=tmp, capture_output=True, check=True)
    gen = os.path.join(tmp, "zb-nats")
    conf = os.path.join(gen, "nats-server.conf")
    text = open(conf).read().replace("port: 4222", f"port: {NATS_PORT}") \
        .replace("port: 8222", "port: 18225").replace("port: 8080", "port: 18083")
    open(conf, "w").write(text)
    genv = dict(line.split("=", 1) for line in open(os.path.join(gen, "." + "env.nats")).read().splitlines()
                if "=" in line and not line.startswith("#"))
    ns = subprocess.Popen(["nats-server", "-c", conf], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and subprocess.run(["nc", "-z", "127.0.0.1", str(NATS_PORT)],
                                                         capture_output=True).returncode:
        time.sleep(0.2)
    return ns, genv


def stack_env(genv: dict, **extra) -> dict:
    """The private stack's environment. Admission is set here, never inherited: the dev
    stack's shell exports MUTATION_ADMISSION=1, and a bridge that consumes the admission
    queue with no ingress in front of it leaves every client write unanswered."""
    return dict(os.environ, NATS_URL=NATS_URL, NATS_CREDS=genv["NATS_CREDS"], NATS_TLS_CA="", NATS_JS_DOMAIN="",
                ZB_SIGNING_SEED=genv["ZB_SIGNING_SEED"], ZB_ACCOUNT_PUB=genv["ZB_ACCOUNT_PUB"], MUTATION_ADMISSION="1",
                GENERATIONS_ENABLED="1", GENERATION_CADENCE_SECONDS="10", LOG_LEVEL="info", **extra)


def start_admission(tmp: str, env: dict) -> subprocess.Popen:
    """The production write path in front of the bridges: `bridge --mutation-ingress`."""
    log = os.path.join(tmp, "admission.log")
    p = subprocess.Popen([str(BRIDGE), "--mutation-ingress"], env=env, stdout=subprocess.DEVNULL, stderr=open(log, "w"))
    if not wait_log(log, "mutation admission ready", 30):
        raise RuntimeError("mutation admission never became ready:\n" + open(log, errors="replace").read()[-1500:])
    return p


def stop(p: subprocess.Popen | None) -> None:
    if p is None:
        return
    p.terminate()
    try:
        p.wait(timeout=15)
    except subprocess.TimeoutExpired:
        p.kill()


def wait_log(path: str, needle: str, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if needle in open(path, errors="replace").read():
            return True
        time.sleep(0.5)
    return False
