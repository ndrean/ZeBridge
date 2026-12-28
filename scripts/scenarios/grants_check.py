#!/usr/bin/env python3
"""The account's client grants against the bridge's (`bridge --init-nats --check`, `--diagnose`).

A release that adds a client grant leaves a running hub's account behind: until `--init-nats --update`
re-signs it, a client's read the grant covers is refused, and the client sees a timeout. On a fresh
operator identity (no server, a scratch database for the doctor):

  1. the identity as minted: --check exits 0, --diagnose says the grants are this bridge's;
  2. the account re-signed by the same operator ONE client grant short (an older release): --check
     exits 3 naming --update, --diagnose counts one finding more, with the 🔴;
  3. --update with the store on standard input (as upgrade.yml sends it): --check exits 0 again, the
     doctor is back to its baseline, and the store file is untouched.

Usage: scripts/scenarios/.venv/bin/python scripts/scenarios/grants_check.py
ZB_BRIDGE_BIN: another bridge binary (the mutation proof: one without the check fails 1–3).
"""
import base64, json, os, pathlib, re, subprocess, tempfile, uuid
import nkeys
import zb

BRIDGE = os.environ.get("ZB_BRIDGE_BIN", str(zb.ROOT / "zig-out/bin/bridge"))
PG_PORT = os.environ.get("ZB_PG_PORT", "5432")
GRANT = "$JS.API.DIRECT.GET.CDC_PUBLIC"  # a client grant every release has had: dropping it is "older"
failed = 0


def check(label, ok, detail=""):
    global failed
    print(("  ✓ " if ok else "  ✗ ") + label + (f"\n      {detail}" if detail and not ok else ""), flush=True)
    failed += not ok


def b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def b64e(b):
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def older_account(conf, operator_seed):
    """The conf with the ZEBRIDGE account re-signed by its operator, one client grant short."""
    for m in re.finditer(r": (ey[\w.-]+)", conf):
        head, body, _ = m.group(1).split(".")
        claims = json.loads(b64d(body))
        if claims.get("name") != "ZEBRIDGE":
            continue
        client = next(k for k in claims["nats"]["signing_keys"] if k["role"] == "client")
        client["template"]["pub"]["allow"].remove(GRANT)
        claims["iat"] -= 1
        signing = head + "." + b64e(json.dumps(claims, separators=(",", ":")).encode())
        sig = nkeys.from_seed(operator_seed).sign(signing.encode())
        return conf.replace(m.group(1), signing + "." + b64e(sig))
    raise SystemExit("no ZEBRIDGE account in the conf")


def main():
    d = pathlib.Path(tempfile.mkdtemp(prefix="zb_grants_"))
    db = f"zb_grants_{uuid.uuid4().hex[:6]}"
    psql = [zb._psql_binary(), "-X", "-h", "127.0.0.1", "-p", PG_PORT, "-U", "postgres", "-Atq", "-d", "postgres"]
    url = f"postgres://postgres@127.0.0.1:{PG_PORT}/{db}"
    conf_path = d / "nats-server.conf"
    store_path = d / "operator.store"
    env = dict(os.environ, DATABASE_READER_URL=url, DATABASE_WRITER_URL=url, NATS_ACCOUNT_CONF=str(conf_path))

    def grants_check():
        r = subprocess.run([BRIDGE, "--init-nats", "--check", "--dir", str(d)], capture_output=True, text=True, timeout=30)
        return r.returncode, (r.stdout + r.stderr).strip()

    def diagnose():
        r = subprocess.run([BRIDGE, "--diagnose", "--pub", "p", "--slot", "s"], env=env, capture_output=True, text=True, timeout=120)
        out = r.stdout + r.stderr
        m = re.search(r"DIAGNOSE: (\d+) finding", out)
        return (int(m.group(1)) if m else 0), [l for l in out.splitlines() if "account's" in l]

    try:
        subprocess.run([BRIDGE, "--init-nats", "operator", "--dir", str(d)], check=True, capture_output=True, timeout=60)
        subprocess.run(psql + ["-c", f'CREATE DATABASE "{db}"'], check=True)

        rc, out = grants_check()
        base, lines = diagnose()
        check("1. as minted: --check exits 0", rc == 0, out)
        check("1. as minted: --diagnose says the grants are this bridge's", any("✅" in l for l in lines), "\n      ".join(lines))

        store = store_path.read_bytes()
        seed = next(l.split("=", 1)[1] for l in store.decode().splitlines() if l.startswith("OPERATOR_SEED="))
        conf_path.write_text(older_account(conf_path.read_text(), seed.encode()))
        rc, out = grants_check()
        n, lines = diagnose()
        check("2. one grant short: --check exits 3 and names --update", rc == 3 and "--init-nats --update" in out, f"rc={rc} {out}")
        check("2. one grant short: --diagnose has one finding more, with the 🔴", n == base + 1 and any("🔴" in l and "--update" in l for l in lines),
              f"{n} against {base}: " + "\n      ".join(lines))

        # This scratch conf has no server: with a NATS_URL (.env.bridge's), --update sends the account
        # to that one with the scratch operator's key and exits 1 when refused (since 8eef2bc).
        conf_only = {k: v for k, v in os.environ.items() if k != "NATS_URL"}
        r = subprocess.run([BRIDGE, "--init-nats", "--update", "--dir", str(d), "--store", "-"], input=store, env=conf_only,
                           capture_output=True, timeout=60)
        rc, out = grants_check()
        n, lines = diagnose()
        check("3. --update --store - re-signs it", r.returncode == 0, (r.stdout + r.stderr).decode()[-400:])
        check("3. then --check exits 0 and the doctor is back to its baseline", rc == 0 and n == base and not any("🔴" in l for l in lines),
              f"rc={rc} {out}; {n} against {base}")
        check("3. the store file is untouched", store_path.read_bytes() == store)
    finally:
        subprocess.run(psql + ["-c", f'DROP DATABASE IF EXISTS "{db}"'], capture_output=True)
        subprocess.run(["rm", "-rf", str(d)])
    print(f"\n{'✅ all passed' if not failed else f'🔴 {failed} failed'}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
