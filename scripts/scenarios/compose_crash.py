#!/usr/bin/env python3
"""The Compose stack's NATS and HAProxy after a crash, and at a certificate's renewal.

Their start scripts (deploy/compose/scripts/nats-run.sh, haproxy-run.sh) run the server and reload it when
the certificate changes. On 2026-12-31 a crashed nats-server came back after 57 s: the script looked at it
between two sleeps of a minute. For each server, in the image compose.yml names:

  A  SIGKILL: Docker has it answering again within 10 s
  B  a new certificate is served within 75 s, by the same process (a reload, not a restart)
  C  docker stop takes less than 5 s

Usage:  python scripts/scenarios/compose_crash.py        (Docker; about 75 s)
"""
import os, pathlib, re, shutil, ssl, subprocess, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "deploy/compose/scripts"
fails = []


def check(ok, what):
    print(("✓ " if ok else "✗ ") + what, flush=True)
    if not ok: fails.append(what)


def sh(*a, ok=True):
    r = subprocess.run(a, capture_output=True, text=True)
    if ok and r.returncode: raise RuntimeError(f"{' '.join(a)}: {r.stderr.strip()}")
    return r.stdout.strip()


def certificate(d):
    sh("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "7", "-subj", "/CN=localhost", "-keyout", f"{d}/k", "-out", f"{d}/c")
    (d / "haproxy.pem").write_text((d / "c").read_text() + (d / "k").read_text())
    (d / "privkey.pem").write_text((d / "k").read_text())
    (d / "fullchain.pem").write_text((d / "c").read_text())
    for f in d.iterdir(): f.chmod(0o644)   # the images run as other users; throwaway keys


def until(what, seconds):
    t = time.monotonic()
    while time.monotonic() - t < seconds:
        if what(): return time.monotonic() - t
        time.sleep(.3)
    return None


def one(name, image, script, conf, tmp):
    d = tmp / name
    (d / "certs").mkdir(parents=True); (d / "conf").mkdir()
    certificate(d / "certs")
    for f, text in conf.items(): (d / "conf" / f).write_text(text)
    c = f"zb-crash-{name}-{os.getpid()}"

    def served():
        try: port = int(sh("docker", "port", c, "4443").splitlines()[0].rsplit(":", 1)[1])
        except Exception: return None
        try: return ssl.get_server_certificate(("127.0.0.1", port), timeout=2)
        except Exception: return None

    # not the process's number: a restarted container counts from the start again
    def started(): return sh("docker", "inspect", "-f", "{{.State.StartedAt}}", c)
    sh("docker", "run", "-d", "--name", c, "--init", "--restart", "unless-stopped", "-p", "127.0.0.1::4443", "--entrypoint", "/bin/sh",
       "-v", f"{d}/certs:/certs", "-v", f"{d}/conf:{'/etc/zebridge' if name == 'nats-server' else '/conf'}", "-v", f"{SCRIPTS}:/s:ro", image, f"/s/{script}")
    try:
        if until(served, 30) is None: raise RuntimeError(f"{name} never served: {sh('docker', 'logs', c)}")
        before = started()
        sh("docker", "exec", "-u", "0", c, "sh", "-c", f"kill -9 $(pidof {name})")
        back = until(lambda: started() != before and served(), 20)
        check(back is not None and back < 10, f"A  {name}: answering {'not within 20 s' if back is None else f'{back:.1f} s'} after a SIGKILL")
        old, before = served(), started()
        certificate(d / "certs")
        new = until(lambda: served() not in (old, None), 75)
        check(new is not None and started() == before, f"B  {name}: the new certificate served {'never' if new is None else f'after {new:.0f} s'}, without a restart")
        t = time.monotonic()
        sh("docker", "stop", c)
        check(time.monotonic() - t < 5, f"C  {name}: stopped in {time.monotonic() - t:.1f} s")
    finally:
        sh("docker", "rm", "-f", c, ok=False)


def main():
    images = dict(re.findall(r"image: ((?:nats|haproxy):\S+)()", (ROOT / "deploy/compose/compose.yml").read_text()))
    nats, haproxy = (next(i for i in images if i.startswith(p)) for p in ("nats:", "haproxy:"))
    # under the repository: Docker on a Mac shares the home folder, not always $TMPDIR
    tmp = pathlib.Path(tempfile.mkdtemp(prefix=".compose-crash-", dir=ROOT))
    try:
        with ThreadPoolExecutor() as ex:
            for f in [ex.submit(one, "nats-server", nats, "nats-run.sh", {"nats-server.conf":
                          'port: 4443\ntls { cert_file: "/certs/fullchain.pem", key_file: "/certs/privkey.pem", handshake_first: true }\n'}, tmp),
                      ex.submit(one, "haproxy", haproxy, "haproxy-run.sh", {"haproxy.cfg":
                          "defaults\n  mode http\n  timeout connect 5s\n  timeout client 5s\n  timeout server 5s\nfrontend f\n  bind :4443 ssl crt /certs/haproxy.pem\n  http-request return status 200\n"}, tmp)]:
                f.result()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
