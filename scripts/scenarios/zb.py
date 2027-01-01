"""Shared helpers for the scenario scripts.

Names come from `grammar.json`, never from literals here — the whole point of that
file is that one rename moves the bridge, `nats-init` and every client together, and a
test harness that hardcodes `cdc.` is one more place to forget.

Python because the decode side needs MessagePack and these grew out of live debugging.

The stack is the NATIVE one (`scripts/native/up.sh`: Postgres 127.0.0.1:5432, NATS
127.0.0.1:4222, JWT/operator auth with `scripts/native/creds/<principal>.creds`).
Everything below derives from that, and from `grammar.json`, `zebridge_catalogue` and
`zebridge_user_tenants` — never from literals in a scenario. Run a battery with
`scripts/scenarios/run.py`.
"""

import asyncio
import base64
import json
import os
import pathlib
import subprocess
import sys

import msgpack
import nats

ROOT = pathlib.Path(__file__).resolve().parents[2]
TOPOLOGY = json.loads((ROOT / "src" / "grammar.json").read_text())

NATS_URL = os.environ.get("NATS_URL", "nats://127.0.0.1:4222")
NKEY_SEED = os.environ.get("NATS_BRIDGE_NKEY_SEED")  # legacy; creds win when present
# The stack's state directory: its nsc store, resolver fragment and creds. Compose (ZB_NATS_CONTAINER) keeps it in
# scripts/dev/state, scripts/linux/up.sh names it with ZB_JWT_STATE, the native stack is scripts/native. Each bootstrap
# writes its creds beside its own store, so the creds of one stack never shadow another's.
JWT_STATE = (pathlib.Path(os.environ["ZB_JWT_STATE"]) if os.environ.get("ZB_JWT_STATE")
             else ROOT / "scripts" / ("dev/state" if os.environ.get("ZB_NATS_CONTAINER") else "native"))
CREDS_DIR = JWT_STATE / "creds"


def _psql_binary() -> str:
    """`ZB_PGBIN/psql` if set, else the Homebrew PostgreSQL 18 the native stack uses when
    it exists, else whatever `psql` is on PATH."""
    pgbin = os.environ.get("ZB_PGBIN")
    if pgbin:
        return str(pathlib.Path(pgbin) / "psql")
    brew = pathlib.Path("/opt/homebrew/opt/postgresql@18/bin/psql")
    return str(brew) if brew.exists() else "psql"


# How to reach psql AS ADMIN. The native stack, unless `ZB_PSQL` says otherwise — the
# docker default this used to carry made every scenario read "" from a dead
# connection and score it as "no rows".
PSQL = os.environ.get(
    "ZB_PSQL",
    f"{_psql_binary()} -h {os.environ.get('ZB_PG_HOST', '127.0.0.1')} "
    f"-p {os.environ.get('ZB_PG_PORT', '5432')} -U {os.environ.get('ZB_PG_USER', 'postgres')} -d postgres",
)


def nats_server() -> str:
    """`NATS_URL` without any userinfo — the creds file is the credential."""
    scheme, _, rest = NATS_URL.partition("://")
    address = rest.rsplit("@", 1)[-1] if "@" in rest else rest
    return f"{scheme}://{address}" if scheme else address


def tls_opts() -> dict:
    """A libzb client's `caFile` on a `tls://` stack: the CA the bridge uses
    (`NATS_TLS_CA`, relative to the repo root), so a test CA verifies; nothing otherwise."""
    ca = os.environ.get("NATS_TLS_CA")
    if not ca or not NATS_URL.startswith("tls://"):
        return {}
    path = pathlib.Path(ca)
    return {"caFile": str(path if path.is_absolute() else pathlib.Path(__file__).resolve().parents[2] / path)}


def purge_tombstones(table: str, tenant: str) -> None:
    """A scenario tenant's tombstones, removed for good as the sweeper would: the delete
    guard lets `zb.principal = zb_sweeper` through. A tenant the sweeper is not mapped to
    (one a scenario keeps unmapped on purpose) otherwise keeps them for ever, and
    `--diagnose` reports it."""
    psql(f"BEGIN; SET LOCAL zb.principal = 'zb_sweeper'; "
         f"DELETE FROM public.{table} WHERE tenant_id = '{tenant}' AND deleted_at IS NOT NULL; COMMIT;", quiet=True)


def nats_tls_args() -> list:
    """For the `nats` CLI on a `tls://` stack: `--tlsca` with the bridge's CA; none otherwise."""
    opts = tls_opts()
    return ["--tlsca", opts["caFile"]] if opts else []


def node_tls_env() -> dict:
    """For a Node process (zb-client-ts) on a `tls://` stack: Node trusts the extra CA in
    NODE_EXTRA_CA_CERTS, process-wide; nothing otherwise."""
    opts = tls_opts()
    return {"NODE_EXTRA_CA_CERTS": opts["caFile"]} if opts else {}


def principal() -> str | None:
    """Who a scenario acts as: `ZB_PRINCIPAL`, else the creds file's name
    (`scripts/native/creds/<principal>.creds`), else the URL's userinfo (legacy),
    else None. Every scenario used to carry its own copy of this — and default to
    "alice", which under creds auth published on a subject the connection was not
    allowed to use and turned every check into a timeout."""
    if os.environ.get("ZB_PRINCIPAL"):
        return os.environ["ZB_PRINCIPAL"]
    creds = os.environ.get("NATS_CREDS")
    if creds:
        return pathlib.Path(creds).stem
    rest = NATS_URL.split("://", 1)[-1]
    if "@" in rest:
        return rest.rsplit("@", 1)[0].split(":", 1)[0]
    return None


def require_principal() -> str:
    who = principal()
    if not who:
        sys.exit(
            "This scenario acts as a CLIENT principal and cannot tell which.\n"
            "  export NATS_CREDS=scripts/native/creds/omar.creds   # or alice/bob/mary/nina\n"
            "  export ZB_PRINCIPAL=omar                             # when the creds file is named otherwise"
        )
    return who


def creds_for(who: str) -> str:
    path = CREDS_DIR / f"{who}.creds"
    if not path.exists():
        sys.exit(f"no creds for '{who}': {path} — scripts/native/jwt-bootstrap.sh mints them")
    return str(path)


async def connect_as(who: str):
    """Connect as one named principal, confined exactly as a real client is."""
    # §10hm: its own inbox space, the same one libzb and the TS client use, so a
    # scenario is confined by the `_INBOX.<principal>.>` grant like a real client.
    return await nats.connect(nats_server(), user_credentials=creds_for(who),
                              inbox_prefix=f"_INBOX.{who}".encode())


def tenant_of(who: str) -> str:
    """The tenant a principal is mapped to (zebridge_user_tenants), or the open tenant."""
    out = psql(f"SELECT tenant_id FROM public.zebridge_user_tenants WHERE principal = '{who}'", quiet=True)
    return out.splitlines()[0] if out else TOPOLOGY.get("open_tenant", "_default")


def rules(table: str) -> dict:
    """The LWW columns for a table: version, tombstone, tiebreak, tenant — from
    `zebridge_catalogue`, the bridge's only rule source. Absent keys are None."""
    r = {"version": None, "tombstone": None, "tiebreak": None, "tenant": None}
    out = psql(
        "SELECT version_col::text, COALESCE(tombstone_col::text, ''), COALESCE(tiebreak_col::text, ''), "
        f"COALESCE(tenant_col::text, '') FROM public.zebridge_catalogue WHERE tbl = '{table}'", quiet=True)
    if out:
        v, t, k, tc = (out.splitlines()[0].split("|") + ["", "", "", ""])[:4]
        r.update(version=v or None, tombstone=t or None, tiebreak=k or None, tenant=tc or None)
    return r


def require_rules(table: str, *needed: str) -> dict:
    r = rules(table)
    missing = [n for n in needed if not r.get(n)]
    if missing:
        sys.exit(f"'{table}' has no {', '.join(missing)} column declared — "
                 f"zebridge_enable('{table}', ...) declares them in zebridge_catalogue")
    return r


# ─── The sweeper, on a database somebody keeps ─────────────────────────────────────
#
# A sweeper pass advances the database's GC floor, and the floor never goes down (a trigger refuses
# it: NOTES "One floor, one sweeper"). So a scenario that sweeps a database that is not its own must
# sweep at THAT database's retention — what its daemon would do anyway — and age its fixtures past
# it, never override it with a short one: the floor would stay there for good and refuse every write
# older than the override until time passed. A scenario that needs a short retention (gc_isolation,
# gc_resurrect) runs on a disposable database.

DEFAULT_GC_RETENTION_MS = 7 * 24 * 3600 * 1000   # the sweeper's own default


def gc_retention_ms() -> int:
    """The retention the stack's sweeper runs with: GC_THRESHOLD_MS, else the sweeper's default."""
    return int(os.environ.get("GC_THRESHOLD_MS") or DEFAULT_GC_RETENTION_MS)


def sweeper_env(**extra) -> dict:
    """The environment for a sweeper process: the stack's own, with no short-retention override."""
    env = {k: v for k, v in os.environ.items() if k != "GC_ALLOW_SHORT_THRESHOLD"}
    env.update({k: str(v) for k, v in extra.items()})
    return env


def ago_ms(ms: int) -> str:
    """SQL for the instant `ms` milliseconds before the server's now()."""
    return f"now() - interval '{int(ms)} milliseconds'"


def require_sweeper_free() -> None:
    """One sweeper per database: while another process holds the sweeper lock, a sweeper started here
    idles and a scenario that waits for its reap would fail without saying why. Say it."""
    held = psql("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = 23106 AND objid = 1 "
                "AND objsubid = 2 AND granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
                quiet=True)
    if held and held != "0":
        sys.exit("another sweeper holds this database's sweeper lock (a daemon of the stack?) — a sweeper started by this\n"
                 "  scenario would idle, and its reap would never come. Stop that sweeper for the run.")


def publication() -> str:
    """The publication under test — named, never guessed.

    Scenarios used to write `os.environ.get("BRIDGE_CDC_PUBLICATION", "my_pub")`,
    which is the same defaulting the bridge and `zebridge_enable` both stopped
    doing (NOTES §10ad/§10ae): a run pointed at another publication would quietly
    inspect `my_pub` instead and report on a feed nobody was testing.
    """
    return os.environ["BRIDGE_CDC_PUBLICATION"]


def subject(*parts: str) -> str:
    return ".".join(parts)


def tenants() -> list[str]:
    """The live tenant list. Tenants are DATA (zebridge_user_tenants), not config —
    grammar.json no longer carries a `tenants` key, and the bridge derives the same
    list at boot for its stream reconciliation."""
    out = psql("SELECT DISTINCT tenant_id FROM public.zebridge_user_tenants ORDER BY 1", quiet=True)
    return [t for t in out.splitlines() if t]


async def connect(inbox_as: str | None = None):
    """Connect with the credential in `NATS_CREDS` — the JWT/operator stack's one shape.

    `scripts/native/creds/bridge.creds` is the bridge's own identity (inspect streams,
    act as the bridge); `<principal>.creds` is a client, confined to `mutation.<p>.>`
    exactly as a real client is. ⚠️ A scenario that means to exercise a CLIENT's
    permissions must connect as that client (`connect_as(require_principal())`):
    connected as the bridge it passes while proving nothing, because every violation it
    exists to catch is one the bridge is allowed to perform.

    Legacy shapes, kept only for a pre-JWT server: userinfo in `NATS_URL`, or the nkey
    seed in `NATS_BRIDGE_NKEY_SEED`.
    """
    creds = os.environ.get("NATS_CREDS")
    if creds:
        if not pathlib.Path(creds).exists():
            sys.exit(f"NATS_CREDS={creds} does not exist")
        # <principal>.creds — §10hm, its own inbox space. `inbox_as`: the inbox of the principal a scenario WRITES AS while
        # connected under other credentials (the bridge's): mutation admission refuses a request whose reply inbox is not
        # `_INBOX.<the subject's principal>.…` (InvalidReplyInbox, and the publisher sees only a timeout).
        who = inbox_as or pathlib.Path(creds).stem
        return await nats.connect(nats_server(), user_credentials=creds, inbox_prefix=f"_INBOX.{who}".encode())
    if "@" in NATS_URL.split("://", 1)[-1]:
        return await nats.connect(NATS_URL)
    if not NKEY_SEED:
        sys.exit(
            "No NATS credentials.\n"
            "  export NATS_CREDS=scripts/native/creds/bridge.creds   # as the bridge\n"
            "  export NATS_CREDS=scripts/native/creds/omar.creds     # as a client principal"
        )
    return await nats.connect(NATS_URL, nkeys_seed_str=NKEY_SEED)


async def subscribe(nc, subject: str, **kw):
    """`nc.subscribe` + `nc.flush()`, and every scenario must use this one.

    nats-py only WRITES the SUB command when the event loop next yields. A scenario
    that subscribes, then does blocking work (`psql`, `wait_for_log`, `nats_cli`), then
    waits on the subscription can wait on a SUB the server has not seen yet — the
    bridge publishes to a subject nobody holds, and the check reads "unrouted". It
    bit `livebirth` the day the bridge got fast enough to pass its first checks on
    their first poll (NOTES §10cx); the other scenarios only passed because something
    in them happened to yield first. The flush makes the subscription real before
    this returns, whatever the caller does next."""
    sub = await nc.subscribe(subject, **kw)
    await nc.flush()
    return sub


def psql(sql: str, quiet: bool = False) -> str:
    """Run one statement and return stdout. Uses -tA so output is parseable."""
    res = subprocess.run(PSQL.split() + ["-tA", "-c", sql], capture_output=True, text=True)
    if res.returncode != 0 and not quiet:
        print(f"  psql failed: {res.stderr.strip()}", file=sys.stderr)
    return res.stdout.strip()


def recent_version(minutes_ago: float, micros: int = 0) -> str:
    """A version `minutes_ago` minutes before PostgreSQL's now(), in the clients' form.

    The bridge refuses a write stamped at or before the GC watermark (PROTOCOL MUST 6,
    §10km), and the watermark trails now() by GC_THRESHOLD_MS (an hour by default), so a
    fixture stamps just behind now, never on a pinned day. `micros` lets a scenario mark
    its own rows (the seconds are truncated, then these microseconds are set).
    """
    return psql(
        "SELECT to_char(date_trunc('second', now() - make_interval(mins => "
        f"{int(minutes_ago)})) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS')"
        f" || '.{int(micros):06d}Z'"
    )


def decode(data: bytes):
    """CDC events and mutation payloads are MessagePack; verdicts and KV descriptors are
    JSON. Chain objects are msgpack under zstd (a per-era dictionary) — decode those with
    the chain's dictionary, not with this."""
    try:
        return msgpack.unpackb(data, raw=False, strict_map_key=False)
    except Exception:
        return json.loads(data.decode())


def ok(msg: str):
    print(f"  \033[32m✓\033[0m {msg}")


def bad(msg: str):
    print(f"  \033[31m✗\033[0m {msg}")


def run(main):
    """Entry point: the coroutine's return value is the exit code (0 = pass)."""
    sys.exit(asyncio.run(main()) or 0)


# ─── Driving a bridge process ───────────────────────────────────────────────────
#
# The fault probes need a bridge of their own: they misconfigure it or break the
# broker under it, which no long-running instance should have to survive.

BRIDGE = ROOT / "zig-out" / "bin" / "bridge"
SWEEPER = ROOT / "zig-out" / "bin" / "bridge_sweeper"


# `--pub` comes from BRIDGE_CDC_PUBLICATION (publication(), no default): the literal
# `my_pub` this used to carry was the very defaulting the bridge stopped doing.
BRIDGE_ARGS = os.environ.get("ZB_BRIDGE_ARGS", "--slot zb_probe --port 9096").split()
if "--pub" not in BRIDGE_ARGS:
    BRIDGE_ARGS += ["--pub", os.environ.get("BRIDGE_CDC_PUBLICATION", "")]


def bridge_port() -> int:
    """The HTTP port of the bridge a scenario drives: `--port` in ZB_BRIDGE_ARGS for a
    probe, else `BRIDGE_PORT`, else the long-running bridge's 27434."""
    if "--port" in BRIDGE_ARGS:
        return int(BRIDGE_ARGS[BRIDGE_ARGS.index("--port") + 1])
    return int(os.environ.get("BRIDGE_PORT", "27434"))


def http_base(probe: bool = False) -> str:
    port = bridge_port() if probe else int(os.environ.get("BRIDGE_PORT", "27434"))
    return f"http://127.0.0.1:{port}"


def leaks_available() -> bool:
    """macOS `leaks` — the scenarios that audit memory skip loudly elsewhere."""
    import shutil
    return sys.platform == "darwin" and shutil.which("leaks") is not None


# The cluster the restart scenarios (pg_restart, sweeper_restart, matrix) stop and start. The native macOS
# stack by default; any other host says where its own is. `ZB_PG_CTL` may be a wrapper script (a Linux
# CI runs pg_ctl as the postgres user, which root cannot).
PG_CTL = os.environ.get("ZB_PG_CTL", "/opt/homebrew/opt/postgresql@18/bin/pg_ctl")
PG_DATA = os.environ.get("ZB_PGDATA", str(ROOT / "postgres-data"))
PG_LOG = os.environ.get("ZB_PG_LOG", str(ROOT / "scripts" / "native" / "postgres.log"))


def pg_opts(port: str | int | None = None) -> str:
    """The flags `scripts/native/up.sh` starts PostgreSQL with — READ FROM IT, never
    copied.

    ⚠️ Three scenarios stop and start the shared development cluster (pg_restart,
    matrix, sweeper_restart) and each carried its own transcription of these flags.
    The transcriptions were made before §10gk added the tuning four, so every run
    silently restarted the cluster on 128 MB of shared_buffers and 1 GB of max_wal_size
    — the configuration that made a 100k firehose a disk benchmark — and left it that
    way for everything that ran afterwards. Measured on this machine, hours after the
    fact: `shared_buffers = 128MB, source = configuration file`.

    `wal_level=logical` lives ONLY on the command line here (postgresql.conf keeps the
    default), so a flagless start REFUSES to boot the cluster once a logical slot
    exists. That is why this must never silently fall back to a shorter list: it raises.
    """
    import re
    if os.environ.get("ZB_PG_OPTS"):   # a host that is not the native stack gives its own flags (wal_level=logical among them)
        return os.environ["ZB_PG_OPTS"]
    text = (ROOT / "scripts" / "native" / "up.sh").read_text()
    m = re.search(r"^PG_FLAGS=\(\s*$(.*?)^\)\s*$", text, re.S | re.M)
    if not m:
        sys.exit("could not read PG_FLAGS from scripts/native/up.sh — refusing to start "
                 "PostgreSQL with a guessed configuration")
    flags = [ln.strip() for ln in m.group(1).splitlines()
             if ln.strip().startswith("-c ")]
    if not flags:
        sys.exit("PG_FLAGS in scripts/native/up.sh parsed to nothing — refusing to guess")
    # The memory flags are appended after the block, by ZB_PG_BENCH (first `PG_FLAGS+=`: bench, second: default).
    # Reading the block alone restarted the cluster on 128 MB of shared_buffers again (found 2026-12-24).
    sized = re.findall(r"^\s*PG_FLAGS\+=\((.*)\)\s*$", text, re.M)
    if len(sized) != 2:
        sys.exit("could not read the two sized PG_FLAGS+=(…) lines of scripts/native/up.sh — refusing to guess")
    flags.append(sized[0 if os.environ.get("ZB_PG_BENCH", "0") == "1" else 1].strip())
    return f"-p {port or os.environ.get('NATIVE_PG_PORT', '5432')} " + " ".join(flags)


# The compose stack (scripts/dev) runs nats-server in a container. Set to its name (`zb-dev-nats`) and the
# scenarios that kill, restart or reload the broker go through Docker instead of signalling a process.
NATS_CONTAINER = os.environ.get("ZB_NATS_CONTAINER", "")

def jwt_stack() -> dict:
    """Where jwt_expiry and revoke_midseed find the JWT stack: the account's public key, the files holding
    the operator's and the scoped client signing key's private halves, and the conf whose account JWT a
    hard revocation amends. Native: scripts/native (the conf is nats-server-jwt.conf). Compose
    (ZB_NATS_CONTAINER set): scripts/dev/state (the conf is resolver.conf, which the container's server
    includes). ZB_JWT_STATE names a state directory of that second layout. The public ids are read from resolver.conf, which `nsc generate config` writes in both
    stacks: the operator's JWT and the ZEBRIDGE account's, whose signing keys name the client key. Nothing
    is written into the scenarios, because every store mints keys of its own."""
    import re
    # ZB_JWT_STATE: a stack whose state directory is elsewhere (scripts/linux/up.sh, a plain-process stack with the
    # compose stack's layout: resolver.conf beside the store, included by the server).
    custom = os.environ.get("ZB_JWT_STATE")
    state = JWT_STATE

    def key_file(pub: str) -> pathlib.Path:
        # nsc names the file after the public key; where under the store depends on its version and on
        # XDG_DATA_HOME, so look for the name and keep the usual place for the error message
        usual = state / "nsc-store/data/nats/nsc/keys/keys" / pub[0] / pub[1:3] / f"{pub}.nk"
        if usual.exists():
            return usual
        return next(iter((state / "nsc-store").glob(f"**/{pub}.nk")), usual)

    def claims(jwt: str) -> dict:
        body = jwt.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))

    resolver = state / "resolver.conf"
    text = resolver.read_text() if resolver.exists() else ""
    op = re.search(r"^operator:\s*(ey\S+)", text, re.M)
    operator_pub = claims(op.group(1))["sub"] if op else ""
    account_pub = client_pub = ""
    for acc, jwt in re.findall(r"([A-Z2-7]{56}):\s*(ey[A-Za-z0-9_.\-]+)", text):
        c = claims(jwt)
        if c.get("name") != "ZEBRIDGE":
            continue
        account_pub = acc
        # a bootstrap run again adds another client key: the newest one whose seed is in the store
        keys = [k["key"] for k in c.get("nats", {}).get("signing_keys", []) if isinstance(k, dict) and k.get("role") == "client"]
        client_pub = next((k for k in reversed(keys) if key_file(k).exists()), keys[-1] if keys else "")
    return {
        "account_pub": account_pub,
        "client_sk_file": key_file(client_pub) if client_pub else state / "no-client-signing-key-in-resolver.conf",
        "operator_file": key_file(operator_pub) if operator_pub else state / "no-operator-in-resolver.conf",
        "conf": state / ("resolver.conf" if NATS_CONTAINER or custom else "nats-server-jwt.conf"),
    }


def another_bridge_running() -> bool:
    # The pattern must exclude `zig-out/bin/bridge_sweeper`, which is always running and
    # is not a bridge — unanchored, every owns-group scenario refused to start (measured
    # 2026-08-29). ⚠️ Anchoring it with `$` alone was WORSE and silently so: it matched
    # only a bridge started with NO arguments, and every bridge is started with `--slot`
    # and `--port`, so the guard saw nothing and the scenario ran beside the long-running
    # bridge — which is how ratelimit.py measured "no rate limit at all" (both bridges
    # drank from one workqueue). `( |$)` matches the bridge with or without arguments and
    # still stops at the sweeper's `_`.
    r = subprocess.run(["pgrep", "-f", r"zig-out/bin/bridge( |$)"], capture_output=True, text=True)
    pids = r.stdout.split()
    if not pids:
        return False
    # Admission is a gateway, not a worker consuming the mutation workqueue. An
    # admission-mode stack needs it while the scenario owns the worker bridge.
    # Inspect complete argv on macOS and Linux; never exempt a worker merely
    # because an admission process is also present.
    processes = subprocess.run(["ps", "-ww", "-p", ",".join(pids), "-o", "args="], capture_output=True, text=True)
    if processes.returncode != 0:
        return True  # cannot establish that every matching process is admission
    for command in processes.stdout.splitlines():
        # Only a program NAMED bridge: a shell whose text mentions the path (somebody building or
        # listing it) made 11 scenarios refuse to start (2026-12-31).
        args = command.split()
        if args and os.path.basename(args[0]) == "bridge" and "--mutation-ingress" not in args:
            return True
    return False


def conf_only_env() -> dict:
    """The shell's env without NATS_URL, for `bridge --init-nats --update` / `--rotate-client-key` on a
    scratch conf the scenario reloads itself: with a NATS_URL (.env.bridge's) the bridge sends the
    account to that server with the scratch operator's key and exits 1 when refused (since 8eef2bc)."""
    return {k: v for k, v in os.environ.items() if k != "NATS_URL"}


def bridge_env(**overrides) -> dict:
    """Inherit the shell's env, then override.

    DATABASE_READER_URL is required rather than assembled: the bridge dropped its
    PG_HOST/PG_USER fallback precisely so that no component quietly builds a connection
    out of parts, and a test harness that did it anyway would be testing a path that no
    longer exists.
    """
    if not os.environ.get("DATABASE_READER_URL"):
        sys.exit(
            "DATABASE_READER_URL is not set — the probes start a real bridge.\n"
            "  set -a && . ./.env.bridge && set +a\n"
            "  export NATS_CREDS=scripts/native/creds/bridge.creds"
        )
    if not os.environ.get("BRIDGE_CDC_PUBLICATION"):
        sys.exit("BRIDGE_CDC_PUBLICATION is not set — the publication is named, never guessed (NOTES §10ad)")
    env = dict(os.environ)
    env.setdefault("LOG_LEVEL", "info")
    env.update({k: v for k, v in overrides.items() if v is not None})
    return env


class Bridge:
    """A bridge subprocess with its stderr captured to a file.

    Context manager so a probe cannot leave one running when an assertion raises.
    """

    def __init__(self, log_path, **env_overrides):
        self.log_path = pathlib.Path(log_path)
        self.env = bridge_env(**env_overrides)
        self.proc = None

    def __enter__(self):
        if not BRIDGE.exists():
            sys.exit(f"{BRIDGE} not found — run `zig build -Doptimize=ReleaseSafe`")
        self.log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [str(BRIDGE), *BRIDGE_ARGS], env=self.env, stdout=subprocess.DEVNULL, stderr=self.log
        )
        return self

    def __exit__(self, *exc):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.log.close()

    def text(self) -> str:
        self.log.flush()
        return self.log_path.read_text(errors="replace")

    def wait_for_log(self, needle: str, timeout: float = 30) -> bool:
        import time

        deadline = time.time() + timeout
        while time.time() < deadline:
            if needle in self.text():
                return True
            if self.proc.poll() is not None:
                return needle in self.text()
            time.sleep(0.5)
        return False

    def wait_for_exit(self, timeout: float = 40):
        """Returns the exit code, or None if it is still running."""
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None


def _creds_principal(path: str) -> str | None:
    """The `name` claim of a .creds file's user JWT — the principal, as both clients
    derive it (principalFromCreds)."""
    try:
        text = pathlib.Path(path).read_text()
        jwt = text.split("-----BEGIN NATS USER JWT-----")[1].split("------END NATS USER JWT------")[0].strip()
        payload = jwt.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))).get("name") or None
    except Exception:
        return None


def nats_cli(*args, seed_file=None) -> subprocess.CompletedProcess:
    """Shell out to the `nats` CLI, which is the only thing that can create a stream
    with the exact config nats-init uses — nats-py's add_stream would round-trip it
    through its own defaults."""
    creds = os.environ.get("NATS_CREDS")
    if creds:
        auth = ["--creds", creds]
        # §10hm: a principal's grant covers replies under its OWN inbox prefix only
        # (`_INBOX.<principal>.>`); the CLI's default `_INBOX.` is refused, and every
        # request — a KV get included — then times out and reads as empty. Measured
        # 2026-09-25: writable, rowsize and keys read '' for every schema as omar.
        who = _creds_principal(creds)
        if who:
            auth += ["--inbox-prefix", f"_INBOX.{who}"]
    else:
        # Legacy nkey path: the seed file is a secret — 0600, and gone at exit.
        if seed_file is None:
            import atexit
            seed_file = pathlib.Path(os.environ.get("TMPDIR", "/tmp")) / f"zb_seed_{os.getpid()}.nk"
            seed_file.write_text(NKEY_SEED or "")
            seed_file.chmod(0o600)
            atexit.register(lambda: seed_file.unlink(missing_ok=True))
        auth = ["--nkey", str(seed_file)]
    # ⚠️ The server address only: userinfo in NATS_URL would win over the credential
    # and every administrative command would be denied with an opaque timeout.
    # On a tls:// stack the CLI must trust its test CA too (see tls_opts).
    tls = nats_tls_args()
    return subprocess.run(
        ["nats", "--server", nats_server(), *tls, *auth, *args],
        capture_output=True,
        text=True,
    )


def kv_bucket(bucket_key: str) -> str:
    """A KV bucket's name from grammar.json: `kv.<key>` (schemas, tenants) or the
    generations bucket, which the grammar keeps under `generations.kv`."""
    if bucket_key in TOPOLOGY.get("kv", {}):
        return TOPOLOGY["kv"][bucket_key]
    if bucket_key == "generations":
        return TOPOLOGY["generations"]["kv"]
    raise KeyError(f"no KV bucket named {bucket_key!r} in grammar.json")


def kv_get(bucket_key: str, key: str) -> str:
    """`$KV.<bucket>.<key>` raw, with `bucket_key` resolved by `kv_bucket`."""
    r = nats_cli("kv", "get", kv_bucket(bucket_key), key, "--raw")
    return r.stdout.strip() if r.returncode == 0 else ""


async def next_verdict(sub, timeout: float):
    """The next message on a `mutation_ack.<principal>.>` subscription that is not the
    bridge's membership notice (`.tenants`, sent when the principal's roster changes, so a
    scenario that maps its principals at setup receives one before its first verdict)."""
    import time
    end = time.monotonic() + timeout
    while True:
        m = await sub.next_msg(timeout=max(0.001, end - time.monotonic()))
        if not m.subject.endswith(".tenants"):
            return m


def drop_tenant_streams(*tenants: str) -> None:
    """The streams a throwaway tenant made the bridge create, removed once the scenario has
    unregistered the tenant: CDC_<t>, READINGS_<t> and the generation object store gen-<t>.
    The bridge never deletes a departed tenant's streams (that is an operator's call), and
    CDC_ and READINGS_ each reserve their max_bytes (1 GiB and 256 MiB by default): left
    behind, a few runs fill the dev server's JetStream reservation and every later stream
    creation fails with StorageResourcesExceeded. A stream that is not there is fine.

    The sweeper's membership goes first: a trigger maps `zb_sweeper` to every new tenant,
    and left behind it keeps the tenant live (every boot recreates its streams, every
    producer pass cuts its chains, and `--diagnose` reports it). Pass throwaway tenants only."""
    for t in tenants:
        psql(f"DELETE FROM public.zebridge_user_tenants WHERE principal = 'zb_sweeper' AND tenant_id = '{t}'", quiet=True)
    for t in tenants:
        # READINGS_ is topology.zig's readings_stream_prefix (not in grammar.json).
        for name in (TOPOLOGY["cdc_streams"]["tenant_prefix"] + t, "READINGS_" + t):
            nats_cli("stream", "rm", name, "-f")
        nats_cli("object", "rm", TOPOLOGY["generations"]["bucket_prefix"] + t, "-f")


def forget_table(*tables: str) -> None:
    """Purge `$KV.schemas.<table>` for a fixture a scenario is tearing down.

    ⚠️ A scenario drops its tables in a `finally:` that runs AFTER its probe bridge has
    exited, so the DROP's tombstone is published to nobody and the key stands for ever.
    Fifty-three such keys had accumulated here (2026-09-17): every client that connected
    created fifty-three local tables and waited on chains that would never be built.
    The bridge now reconciles this at boot (`reconcileDroppedSchemas`), but a scenario
    should not leave the mess for the next one to clean — and a scratch fixture deserves
    a PURGE rather than a tombstone: no client should be told a table "was dropped" when
    it only ever existed for a test.
    """
    for t in tables:
        try:
            nats_cli("kv", "del", kv_bucket("schemas"), t, "-f")
        except FileNotFoundError:
            return   # no `nats` CLI here, no broker to keep tidy: a psql-only run


def wait_for_schema(*tables: str, timeout: float = 30) -> list[str]:
    """Block until `$KV.schemas.<table>` exists for each name, or the timeout.

    ⚠️ A scenario that enables a table and connects a client IMMEDIATELY is racing the
    bridge: the descriptor is published by the catalogue reload / DDL pipeline, which
    the WAL drives, and the client reads the bucket the moment it opens. The race was
    invisible for months because a key left by the PREVIOUS run of the same scenario
    was already there — the fixture names are stable. Purge the bucket (or run on a
    fresh machine) and the client says `schema missing for <table>` instead.

    Returns the names that never appeared, so a caller can fail with a real message.
    """
    import time
    deadline = time.time() + timeout
    missing = list(tables)
    while missing and time.time() < deadline:
        missing = [t for t in missing if not kv_get("schemas", t)]
        if missing:
            time.sleep(0.5)
    return missing


def parse_tenants(value: str) -> list[str]:
    """§10fn: the `$KV.tenants.<principal>` value — a JSON array of tenants (sorted).
    "" (purged, absent) is no membership; anything else that is not an array is malformed."""
    v = (value or "").strip()
    if not v:
        return []
    arr = json.loads(v)
    if not isinstance(arr, list):
        raise ValueError(f"tenant list malformed: {v[:80]}")
    return [t for t in arr if isinstance(t, str) and t]


def kv_tenants(principal: str) -> list[str]:
    """The principal's memberships as the bucket states them."""
    return parse_tenants(kv_get("tenants", principal))


def kv_bind(js, bucket: str):
    """A KV bucket BOUND without STREAM.INFO (§10jr) — nats-py's `key_value()` asks the
    server first, and client credentials no longer hold STREAM.INFO on the key-scoped
    buckets (tenants, generations): its `subjects_filter` lists every key. Reads go by
    direct get, as the libraries do (nats.zig kvBind, nats.js Kvm.open)."""
    from nats.js.kv import KeyValue
    return KeyValue(name=bucket, stream=f"KV_{bucket}", pre=f"$KV.{bucket}.", js=js, direct=True)
