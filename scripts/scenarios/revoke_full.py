"""FULL revocation: the read door cut NOW, not at expiry (NOTES §10cm).

    scripts/scenarios/run.py live -k revoke_full    (own generated stack, shifted ports)

NATS has no per-JWT revoke command; the mechanism is the `revocations` map inside the
account JWT, operator-signed. `bridge --revoke <p> --conf <nats-server.conf>` with
OPERATOR_SEED escalates to it: the map is rebuilt from `zebridge_principal_keys`
(PostgreSQL is the source of truth — later revocations compose, never un-revoke), the
account JWT is re-signed and spliced in place, and on reload the live session is
KICKED and the dead token refused. Fully isolated here: its own --init-nats operator
stack on shifted ports; the live broker is never touched.

  1. generated stack boots; a live sub runs on the generated bridge.creds
  2. partial revoke (no OPERATOR_SEED): keys stamped, escalation hint printed
  3. full revoke (+seed +--conf): map written, conf amended
  4. HUP → the LIVE session is kicked; a reconnect gets Authorization Violation
"""
import base64
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import zb  # noqa: E402

BRIDGE = zb.ROOT / "zig-out" / "bin" / "bridge"
PORT = 14223
PRINCIPAL = "fullrev_probe"
KEY_PRINCIPAL = "keyrev_probe"   # an enrolled device revoked by its key alone
ADMIN_URL = "postgres://postgres@127.0.0.1:5432/postgres"


def main() -> int:
    failed = 0
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="zb-revoke-full-"))
    ns = sub = None
    try:
        subprocess.run([str(BRIDGE), "--init-nats", "operator"], cwd=tmp, capture_output=True, check=True)
        conf = tmp / "zb-nats" / "nats-server.conf"
        c = conf.read_text().replace("port: 4222", f"port: {PORT}") \
                            .replace("port: 8222", "port: 18223").replace("port: 8080", "port: 18081")
        conf.write_text(c)
        env_text = (tmp / "zb-nats" / ".env.nats").read_text()
        store = tmp / "zb-nats" / "operator.store"  # the offline seeds, never in .env.nats
        op_seed = re.search(r"^OPERATOR_SEED=(SO[A-Z0-9]+)", store.read_text(), re.M).group(1)
        acct = re.search(r"^ZB_ACCOUNT_PUB=(A[A-Z0-9]+)", env_text, re.M).group(1)
        creds = tmp / "zb-nats" / "creds" / "bridge.creds"
        jwt = re.search(r"JWT-----\n(ey[^\n]+)", creds.read_text()).group(1)
        seg = jwt.split(".")[1]
        upub = json.loads(base64.urlsafe_b64decode(seg + "==" * (-len(seg) % 4)))["sub"]

        ns = subprocess.Popen(["nats-server", "-c", str(conf)],
                              stdout=open(tmp / "ns.log", "w"), stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and subprocess.run(["nc", "-z", "127.0.0.1", str(PORT)],
                                                             capture_output=True).returncode != 0:
            if ns.poll() is not None:
                zb.bad("generated server died"); return 1
            time.sleep(0.3)

        zb.psql(f"DELETE FROM public.zebridge_principal_keys WHERE principal = '{PRINCIPAL}'", quiet=True)
        zb.psql(f"INSERT INTO public.zebridge_principal_keys (user_pubkey, principal, tenant_id) "
                f"VALUES ('{upub}', '{PRINCIPAL}', 'kilo')")

        sub = subprocess.Popen(["nats", "--server", f"nats://127.0.0.1:{PORT}", "--creds", str(creds),
                                "sub", ">"], stdout=open(tmp / "sub.log", "w"), stderr=subprocess.STDOUT)
        time.sleep(2)
        if sub.poll() is not None:
            zb.bad("the live sub never connected"); return 1
        zb.ok("a live session runs on the soon-to-be-revoked key (its pubkey is on record, §10cl)")

        env = dict(os.environ); env["ADMIN_DATABASE_URL"] = ADMIN_URL
        env.pop("OPERATOR_SEED", None)
        r = subprocess.run([str(BRIDGE), "--revoke", PRINCIPAL], env=env, capture_output=True, text=True)
        outp = r.stdout + r.stderr
        if "1 key(s) marked" in outp and "OPERATOR_SEED" in outp:
            zb.ok("partial (no operator seed): the key is STAMPED and the escalation path printed — "
                  "partial is a fallback the credentials dictate, never a choice")
        else:
            zb.bad(f"partial revoke wrong: {outp[-160:]}"); failed += 1

        env["OPERATOR_SEED"] = op_seed
        env["ZB_ACCOUNT_PUB"] = acct
        r = subprocess.run([str(BRIDGE), "--revoke", PRINCIPAL, "--conf", str(conf)],
                           env=env, capture_output=True, text=True)
        outp = r.stdout + r.stderr
        if r.returncode == 0 and "FULL revocation written" in outp:
            zb.ok("full: the revocations map rebuilt from PostgreSQL, the account JWT re-signed "
                  "by the operator and spliced into the conf in place")
        else:
            zb.bad(f"full revoke failed: {outp[-260:]}"); return failed + 1

        ns.send_signal(1)  # SIGHUP: reload the amended conf
        deadline = time.monotonic() + 15
        kicked = False
        while time.monotonic() < deadline:
            if "Disconnected" in (tmp / "sub.log").read_text() or sub.poll() is not None:
                kicked = True
                break
            time.sleep(0.5)
        if kicked:
            zb.ok("on reload the LIVE session was kicked — the read door closed in seconds, not at TTL")
        else:
            zb.bad("the live session survived the reload"); failed += 1

        bare = subprocess.run(["nats", "--server", f"nats://127.0.0.1:{PORT}", "--creds", str(creds),
                               "pub", "x", "y"], capture_output=True, text=True, timeout=10)
        if bare.returncode != 0 and "Authorization" in bare.stderr + bare.stdout:
            zb.ok("and the dead token cannot come back: reconnect → Authorization Violation")
        else:
            zb.bad(f"the revoked token reconnected (rc={bare.returncode})"); failed += 1

        # An update re-signs the account: it must carry the revocations over. A domain
        # set in the store changes the grants, so the account really is re-signed.
        store.write_text(store.read_text().replace("JS_DOMAIN=\n", "JS_DOMAIN=zbtest\n"))
        r = subprocess.run([str(BRIDGE), "--init-nats", "--update"], cwd=tmp, env=zb.conf_only_env(), capture_output=True, text=True)
        outp = r.stdout + r.stderr
        if r.returncode == 0 and "re-signed" in outp and "revocations carried over: yes" in outp:
            ns.send_signal(1)
            time.sleep(1.5)
            again = subprocess.run(["nats", "--server", f"nats://127.0.0.1:{PORT}", "--creds", str(creds),
                                    "pub", "x", "y"], capture_output=True, text=True, timeout=10)
            if again.returncode != 0 and "Authorization" in again.stderr + again.stdout:
                zb.ok("--update re-signed the account and the revoked key stays refused after reload")
            else:
                zb.bad(f"--update un-revoked the key (rc={again.returncode})"); failed += 1
        else:
            zb.bad(f"--update failed: {outp[-200:]}"); failed += 1

        # --revoke --key on an ENROLLED device's key: NATS refuses the JWTs issued up to
        # the revocation, not after, so the key must also be marked in PostgreSQL, or
        # /renew hands the device a fresh JWT that NATS accepts.
        gen = subprocess.run([str(BRIDGE), "--gen-nkey"], capture_output=True, text=True).stdout
        dev_key = re.search(r"_PUB=(U[A-Z0-9]+)", gen).group(1)
        zb.psql(f"INSERT INTO public.zebridge_principal_keys (user_pubkey, principal, tenant_id) VALUES ('{dev_key}', '{KEY_PRINCIPAL}', 'kilo')")
        env_nodb = {k: v for k, v in env.items() if k != "ADMIN_DATABASE_URL"}
        r = subprocess.run([str(BRIDGE), "--revoke", "--key", dev_key, "--conf", str(conf)], env=env_nodb, capture_output=True, text=True)
        outp = r.stdout + r.stderr
        marked = zb.psql(f"SELECT revoked_at IS NOT NULL FROM public.zebridge_principal_keys WHERE user_pubkey = '{dev_key}'").strip()
        if r.returncode == 0 and "ADMIN_DATABASE_URL is not set" in outp and "ENROLLED" in outp and marked == "f":
            zb.ok("--revoke --key without ADMIN_DATABASE_URL revokes at NATS and says an enrolled device can still renew")
        else:
            zb.bad(f"--key without a database: rc={r.returncode}, marked={marked}: {outp[-200:]}"); failed += 1
        r = subprocess.run([str(BRIDGE), "--revoke", "--key", dev_key, "--conf", str(conf)], env=env, capture_output=True, text=True)
        outp = r.stdout + r.stderr
        marked = zb.psql(f"SELECT revoked_at IS NOT NULL FROM public.zebridge_principal_keys WHERE user_pubkey = '{dev_key}'").strip()
        if r.returncode == 0 and f"principal '{KEY_PRINCIPAL}'" in outp and marked == "t":
            zb.ok("--revoke --key with ADMIN_DATABASE_URL also marks the enrolled key in PostgreSQL, so /renew refuses it")
        else:
            zb.bad(f"--key with a database: rc={r.returncode}, marked={marked}: {outp[-200:]}"); failed += 1
    finally:
        zb.psql(f"DELETE FROM public.zebridge_principal_keys WHERE principal = '{KEY_PRINCIPAL}'", quiet=True)
        for pr in (sub, ns):
            if pr and pr.poll() is None:
                pr.terminate()
                try:
                    pr.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    pr.kill()
        zb.psql(f"DELETE FROM public.zebridge_principal_keys WHERE principal = '{PRINCIPAL}'", quiet=True)
        subprocess.run(["rm", "-rf", str(tmp)])
    print("PASS" if not failed else f"FAIL ({failed})")
    return failed


if __name__ == "__main__":
    sys.exit(main())
