//! Command-line arguments parsing for CDC Bridge application
const std = @import("std");
const config = @import("config.zig");
const log = std.log.scoped(.args);

const usage =
    \\Usage: bridge [OPTIONS]
    \\
    \\Streams PostgreSQL logical replication (pgoutput) to NATS JetStream.
    \\
    \\Options:
    \\  --slot <NAME>   Replication slot (created if absent). REQUIRED here or as
    \\                  BRIDGE_CDC_SLOT — there is no default.
    \\  --pub <NAME>    PostgreSQL PUBLICATION to stream. REQUIRED here or as
    \\                  BRIDGE_CDC_PUBLICATION — there is no default.
    \\  --port <PORT>   HTTP telemetry port
    \\
    \\  --gen-nkey      Mint the bridge<->NATS nkey pair (seed to stdout, once)
    \\
    \\  --diagnose      Doctor, bridge stopped or running: report what it meets, write nothing
    \\
    \\  --version       Print the version and exit
    \\
    \\  --init-nats [dev|operator]  Generate the whole NATS stack, no nsc (--force overwrites)
    \\      [--dir DIR]             …where the files live on their host (default ./zb-nats)
    \\      [--port N]              …the client port (default 4222), also in NATS_URL
    \\      [--http-port N]         …the monitoring port (default 8222)
    \\      [--ws-port N]           …the WebSocket port (default 8080)
    \\      [--js-domain NAME]      …for a JetStream reached across a leaf link (conf, grants, env)
    \\
    \\  --init-nats --update        Re-sign the account after a grammar change, same keys
    \\      [--dir DIR]             …the directory holding nats-server.conf (default ./zb-nats)
    \\      [--store PATH]          …the offline seeds (default DIR/operator.store; - reads standard input)
    \\      [--js-domain NAME]      …add a domain to a running stack that has none (a first leaf)
    \\
    \\  --init-nats --check         Are the account's grants this bridge's? Exit 0 yes, 3 stale
    \\      [--dir DIR]             (run --update after an upgrade), 1 unreadable. Needs no store
    \\
    \\  --init-nats --rotate-client-key  Replace the client signing key (ZB_SIGNING_SEED leaked):
    \\                              after a NATS reload, every client JWT the old key signed is
    \\                              refused, and devices renew on their own. Then restart the
    \\                              bridge. Takes --dir and --store like --update
    \\
    \\  --limits        The identifier limits of this build, in bytes, as JSON on stdout: the
    \\                  longest tenant id and table name, and the subject buffer (CLAUDE.md,
    \\                  "Troubleshooting"). Reads nothing.
    \\
    \\  --init-sql      The init SQL for this database, on stdout (pipe it to psql). Reads
    \\                  DATABASE_READER_URL, DATABASE_WRITER_URL, BRIDGE_CDC_PUBLICATION
    \\
    \\  --mint-responder --name NAME [--tenant T]... [--store PATH] [--ttl-days D]
    \\                  Creds for a responder service, on stdout, signed from operator.store
    \\  --mint-archiver --name NAME [--tenant T] [--store PATH] [--ttl-days D]
    \\                  Creds for one tenant's archiver: reads its readings, writes its manifests
    \\  --mint-sensor --name NAME [--tenant T] [--store PATH] [--ttl-days D]
    \\                  Creds for a sensor: publishes sensors.<T>.<NAME>.> only; its JWT is a
    \\                  bearer token (over MQTT, the password). No --tenant: _default
    \\  --mint-leaf --name NAME --tenant T [--tenant T]... [--mirror | --keeper] [--store PATH] [--ttl-days D]
    \\                  Creds for a leaf node's remote, on stdout: what its clients may carry;
    \\                  NAME is the leaf id: it starts with lf- (grammar.json leaf_prefix), no other principal may
    \\                  --mirror: also keeps mirrors of the hub's snapshots in its own JetStream
    \\                  --keeper: separate loopback-only credentials for local mirror administration
    \\                  --ttl-days: both default to 3650 (ten years): replaced with a redeploy
    \\                  --store - reads the store from standard input (a password manager's pipe):
    \\                  the seeds never touch this host's disk
    \\  --mutation-ingress
    \\                  Hub-side admission service (NATS only). Preserves client PubAcks;
    \\                  stores all of a principal's writes on one private subject
    \\                  --check: verify/prepare bounded queue, then exit
    \\                  --print-config: print desired private queue configuration, no connection
    \\                  --prepare-projections: prepare ZB_LEAF_TENANTS manifest sources, then exit
    \\  --invite --principal NAME --tenant T [--expires '1 hour']
    \\                  An enrollment invite; the code alone on stdout. Needs
    \\                  INVITER_DATABASE_URL for the invocation: a login granted
    \\                  zebridge_inviter (an app's backend), or the admin. --expires: a
    \\                  PostgreSQL interval up to 30 days, default '1 day'
    \\  --demo-invites --redirect URL [--tenant demo] [--expires '1 hour'] [--listen 127.0.0.1:27435]
    \\                  A public demo's front door, its own process: GET /demo creates an
    \\                  invite for a new principal (demo-<random>) and redirects to
    \\                  URL?invite=<code>. INVITER_DATABASE_URL, a login granted zebridge_inviter
    \\  --revoke <principal>  Revoke: mapping + unused invites, three-clock narration.
    \\                  Needs ADMIN_DATABASE_URL for the invocation (never stored in env)
    \\      [--conf PATH]           …and close the token now: with OPERATOR_SEED and
    \\                              ZB_ACCOUNT_PUB, re-sign the account's revocations
    \\                              into this nats-server.conf (then reload the server)
    \\      [--purge]               …and ask its devices to delete their local replica
    \\                              and identity: at once if connected, when they renew
    \\                              otherwise. Best-effort: offline for good keeps its data
    \\
    \\  --revoke --key U… --conf PATH  Revoke one user key: a minted identity (the `user key`
    \\                  a mint printed) or leaked creds. OPERATOR_SEED and ZB_ACCOUNT_PUB; the
    \\                  account's revocations only grow. With ADMIN_DATABASE_URL, an enrolled
    \\                  device's key is also marked in PostgreSQL, so /renew refuses it. With
    \\                  SYS_SEED and NATS_URL (every member), sent to every server of a cluster
    \\  --view-slots    Every replication slot on the server: active, pid, LSNs, retained WAL
    \\  --view-slot <slot>  The same for one slot
    \\  --drop-slot <slot>  Drop an INACTIVE slot (frees its retained WAL). Needs
    \\                  ADMIN_DATABASE_URL for the invocation, never stored in env
    \\
    \\Environment:
    \\  DATABASE_READER_URL   REQUIRED. Read path, credentials included:
    \\                        postgres://<role>:<pass>@<host>:<port>/<db>[?sslmode=…]
    \\                        May be a hot standby (PG ≥ 16): detected at boot; the CDC
    \\                        slot and every read stay there, and DATABASE_WRITER_URL
    \\                        becomes REQUIRED (the bridge's bookkeeping goes over it).
    \\  BRIDGE_CDC_PUBLICATION  REQUIRED unless --pub is given (which overrides it).
    \\  BRIDGE_CDC_SLOT       REQUIRED unless --slot is given (which overrides it).
    \\  DATABASE_WRITER_URL   Ingress path, same form. Unset disables the mutation
    \\                        listener entirely — it never falls back to the read role.
    \\  BRIDGE_PORT           HTTP telemetry port when --port is absent
    \\  BRIDGE_BIND           telemetry bind address (default 127.0.0.1). Every
    \\                        endpoint is unauthenticated, so 0.0.0.0 exposes table
    \\                        names, lag and throughput to anything that can reach it.
    \\  NATS_URL              nats://[user:pass@]host[:port] or tls://… (default: localhost);
    \\                        a cluster: a comma-separated list, the local member first
    \\  NATS_BRIDGE_NKEY_SEED        NATS nkey seed
    \\  NATS_CREDS            path to a .creds file (operator/JWT mode; wins over the seed)
    \\  NATS_TLS_CA           with tls://: a PEM CA bundle (default: the system trust store)
    \\  NATS_TLS_CERT, NATS_TLS_KEY  with tls://: a client certificate, both or neither (mTLS)
    \\  NATS_TLS_SERVER_NAME  with tls://: the name the server certificate must carry, when
    \\                        it differs from the dialed host (a public name, dialed on 127.0.0.1)
    \\  NATS_JS_DOMAIN        the JetStream domain to address, when JetStream is reached across
    \\                        a leaf link (API subjects, grants and /enroll all carry it)
    \\  NATS_ACCOUNT_CONF     current hub NATS config for the public /nats-account JWT feed
    \\  ZB_LEAF_NAMES         admission's registered leaf namespaces, space-separated
    \\  ZB_LEAF_TENANTS       explicit tenant list for --prepare-projections
    \\  ZB_FEED_RESTART       1: this new slot replaces a lost one — restart the feed
    \\                        once, so clients re-seed instead of resuming past the hole
    \\  ZB_INGRESS_LANES      parallel mutation listeners, each with its own PG writer and
    \\                        NATS connection (default and max: 8)
    \\  NATS_REPLICAS         copies JetStream keeps of every stream, bucket and object store
    \\                        (default: 1; 3 in a three-member cluster). Streams that exist are
    \\                        changed at boot; set it on admission too
    \\
    \\  Enrollment (GET /enroll, GET /renew) — on only when these two and DATABASE_WRITER_URL
    \\                        are set; `--init-nats operator` writes them:
    \\  ZB_SIGNING_SEED       the account's scoped CLIENT signing seed: mints client users only
    \\  ZB_ACCOUNT_PUB        the account's public key, named in every JWT minted
    \\  ENROLL_JWT_TTL_SECONDS  life of a minted JWT (default: 86400). Clients renew by
    \\                        themselves with a quarter of it left
    \\  ENROLL_NATS_URL       the NATS URL handed to clients over TCP (native, Node)
    \\                        (e.g. tls://nats.example.com:4222)
    \\  ENROLL_NATS_WS_URL    the same for browsers (e.g. wss://nats.example.com)
    \\
    \\  BASE_BUF              log2 of per-event data buffer (10-20 by default)
    \\  BASE_BUF_MAX          Raise BASE_BUF's ceiling past 20 (to at most 24), for a
    \\                        deployment that has also raised NATS's own max_payload.
    \\                        Per instance, like BASE_BUF itself — no rebuild needed.
    \\  RING_BUFFER_COUNT     Ring buffer slots (1024-1048576)
    \\  CONFIRM_HOLD_MS       Confirm a position to PostgreSQL once NATS acknowledged it this long ago (default 15000; well above nats-server's sync_interval)
    \\  MAX_COLUMNS           Columns one CDC event can carry (8-1600). Unset (default):
    \\                        auto-detected at boot from the widest monitored table,
    \\                        rounded up for migration headroom. Set only to override.
    \\
    \\  PUBLISH_MAX_RETRIES   Publish retries before fatal (default: 5)
    \\  PUBLISH_BACKOFF_MS    First publish backoff (default: 100)
    \\  PUBLISH_MAX_BACKOFF_MS  Publish backoff ceiling (default: 5000)
    \\  TRANSITION_RULES      e.g. users:status,kyc_level;orders:state
    \\  GENERATIONS_ENABLED   1/true: the generation producer derives its table set
    \\                        from the publication (minus internals, no-PK,
    \\                        non-routable, opted-out via zebridge_enable) and its
    \\                        tenants from the data (NOTES.md §1.13)
    \\  GENERATION_RULES      a RESTRICTION intersected with the derived set —
    \\                        probes/dev only; also enables the producer by itself:
    \\                        users:_default;test_types:acme,globex
    \\  FLEET_POLL_SECONDS    how often the clients' heartbeats ($KV.live) are read
    \\                        for /metrics (default: 60)
    \\  FLEET_TTL_SECONDS     the live bucket's TTL: a client silent this long drops
    \\                        off the fleet metrics (default: 90)
    \\  SLOT_INVENTORY_SECONDS  how often EVERY replication slot on the server is
    \\                        read for /metrics, not only ours (default: 30)
    \\  GENERATION_CADENCE_SECONDS  tick interval (default: 600). A CORRECTNESS
    \\                        parameter: depth × cadence must stay under the
    \\                        sweeper's tombstone retention.
    \\  GENERATION_CHAIN_DEPTH  generations kept per pair (default: 6)
    \\  GENERATION_ASYNC_FULLS  build the depth rotation's full in the background while deltas 
    \\                        keep cutting (default: true)
    \\  GENERATION_BASE_REBUILD_PERCENT  rebuild the base once the checkpoints above it
    \\                        weigh this percentage of it (default: 100)
    \\  GENERATION_RETIRE_WINDOWS  retirements the grace may hold at once (default: 4)
    \\  GENERATION_RETIRE_GRACE_SECONDS  how long a retired generation's objects stay readable
    \\                        for a client mid-seed (default: 600)
    \\  GENERATION_CHECKPOINT_SECONDS  how often the background lane cuts a checkpoint — rows moved
    \\                        since the last one, tombstones included (default: 1800; 0 = off)
    \\  GENERATION_DEFER_FULLS  wait with the depth rotation's full while the stream is short 
    \\                        of time (default: true)
    \\  GENERATION_WORKERS    builders for the early cuts of bursting streams
    \\                        (default: 1). More re-cut those pairs in parallel,
    \\                        each on its own connections; the cadence tick builds
    \\                        in turn. Memory: workers × the biggest full's bytes.
    \\  MUTATION_RATE_PER_PRINCIPAL  writes per second one principal (and one
    \\                        tenant) may send; the rest are redelivered by
    \\                        JetStream when their turn comes (default: 0 = off)
    \\  MUTATION_RATE_BURST   how many writes a quiet client may send at once
    \\                        (default: one second's worth)
    \\  MUTATION_ADMISSION  1: consume the private admission queue (production); 0:
    \\                        legacy direct queue, with per-route limits only (default)
    \\  MUTATION_BACKLOG_PER_PRINCIPAL  queued writes per principal under admission
    \\                        (default: 5000, also capped by the byte budget)
    \\  MUTATION_BACKLOG_BYTES_PER_PRINCIPAL  admission payload budget (default: 64 MiB)
    \\  MUTATION_MAX_MESSAGE_BYTES  admission message size, headers included (default: 64 KiB)
    \\  MUTATION_STREAM_MAX_BYTES  shared admission stream ceiling (default: 1 GiB)
    \\  CDC_MAX_AGE_SECONDS   how long a CDC stream keeps an event (default:
    \\                        3 × cadence). The contract with the chain: a
    \\                        client further behind re-seeds and resumes at
    \\                        the newest cutoff, so this must exceed 2 × cadence.
    \\                        Applied to streams that already exist, too.
    \\  CDC_MAX_BYTES         a CDC stream's size cap (default: 128 MiB) — a disk
    \\                        valve; when it ends the window before the age
    \\                        does, bridge_cdc_window_short says so
    \\  CDC_MAX_MSGS          a CDC stream's message cap (default: 10000000)
    \\  LOG_LEVEL             debug|info|warn|err (default: info).
    \\                        Log lines print "warning"/"error"; both
    \\                        spellings are accepted here.
    \\
    \\Admin credentials (PG_HOST/PG_USER/PG_PASSWORD, POSTGRES_READER_*, POSTGRES_WRITER_*) 
    \\are NOT read by the bridge — they belong to init.sql and the bridge-init container.
    \\Keep them in .env.admin. Defaults live in src/config.zig.
    \\
;

/// The one spelling of each early flag, so the scan below and any future parse cannot
/// drift apart.
pub const help_flags = [_][]const u8{ "--help", "-h" };
pub const gen_nkey_flag = "--gen-nkey";

/// Flags that REPLACE the program instead of configuring it: they read no environment,
/// open nothing, and their whole output IS the answer.
pub const EarlyExit = enum { help, version, limits, gen_nkey, init_nats, init_sql, mint_responder, mint_archiver, mint_sensor, mint_leaf, mutation_ingress, invite, demo_invites, revoke, view_slots, view_slot, drop_slot };

/// Answered from argv by `main` BEFORE the log level is resolved and before anything
/// else prints — boot noise on stderr is noise in a command meant to be piped
/// (`bridge --gen-nkey >> .env.bridge`, `bridge --help | less`). Reads argv, nothing else.
///
/// ⚠️ A flat scan, so `bridge --slot --help` answers help rather than "--slot requires a
/// value". Every CLI that honours `--help` anywhere on the line has that edge; the
/// alternative is resolving configuration first, which is exactly what this avoids.
pub fn earlyExit(init: *const std.process.Init) ?EarlyExit {
    var it = init.minimal.args.iterate();
    _ = it.next(); // argv[0]
    while (it.next()) |arg| {
        for (help_flags) |flag| {
            if (std.mem.eql(u8, arg, flag)) return .help;
        }
        if (std.mem.eql(u8, arg, "--version")) return .version;
        if (std.mem.eql(u8, arg, "--limits")) return .limits;
        if (std.mem.eql(u8, arg, gen_nkey_flag)) return .gen_nkey;
        if (std.mem.eql(u8, arg, "--init-nats")) return .init_nats;
        if (std.mem.eql(u8, arg, "--mint-responder")) return .mint_responder;
        if (std.mem.eql(u8, arg, "--mint-archiver")) return .mint_archiver;
        if (std.mem.eql(u8, arg, "--mint-sensor")) return .mint_sensor;
        if (std.mem.eql(u8, arg, "--mint-leaf")) return .mint_leaf;
        if (std.mem.eql(u8, arg, "--mutation-ingress")) return .mutation_ingress;
        if (std.mem.eql(u8, arg, "--init-sql")) return .init_sql;
        if (std.mem.eql(u8, arg, "--invite")) return .invite;
        if (std.mem.eql(u8, arg, "--demo-invites")) return .demo_invites;
        if (std.mem.eql(u8, arg, "--revoke")) return .revoke;
        if (std.mem.eql(u8, arg, "--view-slots")) return .view_slots;
        if (std.mem.eql(u8, arg, "--view-slot")) return .view_slot;
        if (std.mem.eql(u8, arg, "--drop-slot")) return .drop_slot;
    }
    return null;
}

/// The usage text on STDOUT: help that was ASKED FOR is output, and output belongs in
/// the pipe (`bridge --help | less`, `bridge --help > usage.txt`). A usage printed
/// because an argument was WRONG stays on stderr below, where a diagnostic belongs —
/// that difference is the whole reason these are two call sites and not one.
pub fn printUsage(io: std.Io) !void {
    try std.Io.File.stdout().writeStreamingAll(io, usage);
}

/// Read an unsigned integer from the environment. Never fails: a bad tunable should warn
/// and carry on, not stop the bridge from starting.
///
/// ⚠️ **Unset or unparseable falls back to the default; out-of-range CLAMPS.** They are
/// different signals and used to be treated alike. `banana` carries no intent, so the
/// default is the only sensible answer — but `RING_BUFFER_COUNT=64` carries a *direction*:
/// "less memory". Substituting the default gave 32768, a thousand times **more** than was
/// asked for, which at BASE_BUF=19 is a 32 GB ring that the sizing check then refuses
/// outright. The leniency produced both a fatal error and an unrecognisable one — the
/// operator sees a number they never typed.
///
/// Clamping keeps the never-fail property and moves toward the intent instead of away
/// from it.
fn envUint(
    comptime T: type,
    init: *const std.process.Init,
    comptime name: []const u8,
    default: T,
    min: T,
    max: T,
) T {
    const raw = init.minimal.environ.getPosix(name) orelse {
        log.info(name ++ " not set, using default: {d}", .{default});
        return default;
    };
    const parsed = std.fmt.parseInt(T, raw, 10) catch |err| {
        log.warn("Invalid " ++ name ++ " value '{s}' ({any}), using default: {d}", .{ raw, err, default });
        return default;
    };
    if (parsed < min or parsed > max) {
        const clamped = @min(@max(parsed, min), max);
        log.warn(name ++ "={d} out of range ({d}-{d}), clamped to {d}", .{ parsed, min, max, clamped });
        return clamped;
    }
    log.info(name ++ "={d}", .{parsed});
    return parsed;
}

/// Command-line arguments structure
pub const Args = struct {
    /// `--diagnose` / `--run-diagnose`: the pre-run doctor. Everything the boot would
    /// DECIDE, said before anything is DONE — no slot, no budget registration, no guard
    /// re-bake, no NATS connection, no stream creation. For the operator standing in
    /// front of a database that has never run the bridge: is init applied, is the
    /// publication whole, which tables would be refused and why, does the stored data
    /// fit this BASE_BUF, and what is the smallest BASE_BUF that would fit it.
    diagnose: bool = false,
    /// Where grammar.json is. See `--top`.
    http_port: u16,
    http_bind: []const u8,
    slot_name: []const u8,
    publication_name: []const u8,

    /// Parse command-line arguments and create RuntimeConfig.
    ///
    /// Zig 0.16 "Juicy Main": args and environ are received via std.process.Init
    /// passed from main(). init.args.iterate() replaces the removed argsWithAllocator/argsAlloc.
    /// init.minimal.environ.getPosix() replaces the removed std.process.getEnvVarOwned().
    /// Allocates nothing: every string in the returned config is either a compile-time
    /// default or a slice borrowed from argv/environ, both of which outlive the process.
    /// The value that must follow a flag, or a refusal naming the flag.
    fn requireValue(it: anytype, flag: []const u8) ![]const u8 {
        return it.next() orelse {
            log.err("🔴 {s} requires a value (it was given as the last argument, with nothing after it)", .{flag});
            return error.InvalidArguments;
        };
    }

    pub fn parseArgs(init: *const std.process.Init) !struct { args: Args, runtime_config: config.RuntimeConfig } {
        var args_iter = init.minimal.args.iterate();
        _ = args_iter.next(); // skip argv[0] (program name)

        // Sentinel, not a value: the env fallback must only apply when --port was
        // absent, and 0 is not a usable port so it cannot be confused with one. The
        // literal default used to be 6543 here while Config.Http.default_port said
        // 27434 — two answers, and the one that won was the one nobody had written down.
        var http_port: ?u16 = null;
        // Precedence: CLI flag > env > NOTHING. There is no compiled default for
        // either name, and adding one back would be a mistake:
        //
        // These two names decide WHICH ROWS this bridge replicates and WHERE its
        // WAL position is kept. A default cannot be right — it can only be a name
        // that happens to exist somewhere. `cdc_pub` and `cdc_slot` were those
        // names, and they turned every way of forgetting to say which publication
        // you meant into a bridge that started, logged nothing unusual, and
        // replicated a different table set. Two tenants on one cluster share the
        // default; the second bridge to boot then fights the first for its slot.
        //
        // Unset is not ambiguous, so it is not guessed at: the bridge stops and
        // says which of the two channels to use. Both channels are real — the env
        // var is what lets the bridge boot with no flags at all from .env.bridge
        // (systemd EnvironmentFile, compose env_file), and the flag overrides it
        // for a one-off run against another publication on the same host.
        var slot_name: ?[]const u8 = init.minimal.environ.getPosix("BRIDGE_CDC_SLOT");
        var publication_name: ?[]const u8 = init.minimal.environ.getPosix("BRIDGE_CDC_PUBLICATION");
        // Off by default: one keyless table should not stop every other table from
        // replicating. See preflight.zig for the full argument.
        var strict_tables: bool = false;
        var diagnose = false;

        // ⚠️ A flag whose value is MISSING must fail, not fall back.
        // `--pub` at the end of the command line used to leave the compiled
        // default in place — measured: `bridge --slot my_slot --pub` started on
        // `cdc_pub`. It happened to die here because that publication does not
        // exist; on a deployment where it does, the bridge would have replicated
        // the WRONG table set, quietly. `--pub ""` was always caught (the
        // existence check refuses ''), which is exactly what made the missing
        // value the dangerous one: it looks like a typo and behaves like a
        // default.

        while (args_iter.next()) |arg| {
            if (std.mem.eql(u8, arg, "--port")) {
                if (args_iter.next()) |value| {
                    http_port = std.fmt.parseInt(u16, value, 10) catch {
                        log.err("--port requires a valid port number (1-65535)", .{});
                        return error.InvalidArguments;
                    };
                }
            } else if (std.mem.eql(u8, arg, "--slot")) {
                slot_name = try requireValue(&args_iter, "--slot");
            } else if (std.mem.eql(u8, arg, "--pub")) {
                publication_name = try requireValue(&args_iter, "--pub");
            } else if (std.mem.eql(u8, arg, "--strict-tables")) {
                strict_tables = true;
            } else if (std.mem.eql(u8, arg, "--diagnose") or std.mem.eql(u8, arg, "--run-diagnose")) {
                diagnose = true;
            } else {
                // `--help`/`-h` and `--gen-nkey` never reach here: `earlyExit` answered
                // them from argv before main resolved anything (see above). They are
                // absent from this loop deliberately — one place decides, not two.
                //
                // Reject rather than ignore: silently skipping unknown flags is how a
                // stale --zstd survived in deployment configs after the flag was removed.
                log.err("unknown argument: {s}", .{arg});
                std.debug.print("{s}", .{usage});
                return error.InvalidArguments;
            }
        }

        // ⚠️ No default, so an unset name stops the boot here rather than
        // silently choosing one. Reported together: a fresh deployment is
        // usually missing both, and one error per run is one edit per run.
        const resolved_slot = slot_name orelse {
            log.err("🔴 no replication slot named: pass --slot <name>, or set BRIDGE_CDC_SLOT (there is no default — the slot holds this bridge's WAL position)", .{});
            return error.InvalidArguments;
        };
        const resolved_publication = publication_name orelse {
            log.err("🔴 no publication named: pass --pub <name>, or set BRIDGE_CDC_PUBLICATION (there is no default — the publication decides which tables this bridge replicates)", .{});
            return error.InvalidArguments;
        };

        // `--port` beats `BRIDGE_PORT` beats the compiled default. BRIDGE_PORT was
        // declared in .env.bridge and read by nobody: setting it and omitting --port
        // left telemetry on a port no curl was pointed at, with nothing in the log to
        // say so — hence the resolved value and its source are printed below.
        const resolved_port: u16 = http_port orelse envUint(
            u16,
            init,
            "BRIDGE_PORT",
            config.Http.default_port,
            1,
            65_535,
        );

        // Borrowed from the environment block, which outlives the process.
        const resolved_bind: []const u8 = init.minimal.environ.getPosix("BRIDGE_BIND") orelse
            config.Http.default_bind;

        log.info("HTTP telemetry bind {s} (from {s})", .{
            resolved_bind,
            if (init.minimal.environ.getPosix("BRIDGE_BIND") != null) "BRIDGE_BIND" else "default",
        });

        log.info("HTTP telemetry port {d} (from {s})", .{
            resolved_port,
            if (http_port != null)
                "--port"
            else if (init.minimal.environ.getPosix("BRIDGE_PORT") != null)
                "BRIDGE_PORT"
            else
                "default",
        });

        const cli_args = Args{
            .http_port = resolved_port,
            .http_bind = resolved_bind,
            .slot_name = resolved_slot,
            .publication_name = resolved_publication,
            .diagnose = diagnose,
        };

        // Build runtime configuration by merging CLI args with compile-time defaults
        var runtime_config = config.RuntimeConfig.defaults();
        runtime_config.http_port = resolved_port;
        runtime_config.slot_name = resolved_slot;
        runtime_config.publication_name = resolved_publication;
        runtime_config.strict_tables = strict_tables;

        // Read PostgreSQL configuration from environment variables via Juicy Main environ.
        // getPosix() borrows from the environ block, which lives as long as the process,
        // so these are assigned directly — no dupe, nothing to free. (0.15's
        // getEnvVarOwned returned owned memory; 0.16 changed that.) Valid because
        // nothing here calls setenv/putenv, which could reallocate the block.
        // The bridge connects with URLs and nothing else.
        //
        // PG_HOST/PG_PORT/PG_USER/PG_PASSWORD/PG_DB used to be a fallback here. They are
        // the **superuser** credentials `bridge-init` interpolates into init.sql to
        // create the bridge's roles, and they sit in the same environment — so a missing
        // or misspelled DATABASE_READER_URL silently connected as `postgres` instead of the
        // read role, and the log looked fine. Convenient, and precisely the wrong thing
        // to be convenient about: the read role is deliberately unable to write, and
        // that guarantee is worth nothing if the process can connect as someone else.
        //
        // Failing here rather than defaulting is the whole point. `sslmode` goes in the
        // URL's query string.
        // ⚠️ Named DATABASE_URL until 2026-08-28, and renamed for the same reason the
        // PG_* fallback was deleted: DATABASE_URL is the Heroku-style "my application's
        // database", so it invites exactly the value that must never be pasted here — a
        // full-privilege URL works and silently dissolves the reader/writer split. No
        // compatibility path: an env still carrying the old name fails HERE, by name.
        runtime_config.db_url = init.minimal.environ.getPosix("DATABASE_READER_URL") orelse {
            log.err(
                "🔴 DATABASE_READER_URL is required: postgres://<role>:<password>@<host>:<port>/<db>. " ++
                    "(It was called DATABASE_URL before 2026-08-28 — rename it.) " ++
                    "There is no PG_HOST/PG_USER fallback — those are the admin credentials init.sql " ++
                    "runs under, and the bridge must not be able to connect with them.",
                .{},
            );
            return error.MissingDatabaseUrl;
        };
        // `debug`, not `warn`: on a correctly split environment these variables are simply
        // absent, so warning would cry wolf at every start. It stays in the code — and
        // matchable — because when someone *does* hit the old layout, this line is the
        // difference between "why is it connecting as postgres" and a two-second answer.
        if (init.minimal.environ.getPosix("PG_HOST") != null or
            init.minimal.environ.getPosix("PG_USER") != null)
        {
            log.debug(
                "PG_HOST/PG_USER/PG_PASSWORD/PG_DB are set but ignored — the bridge uses DATABASE_READER_URL. " ++
                    "Those belong in .env.admin, which only compose and bridge-init read.",
                .{},
            );
        }

        // Ingress. Same rule, and no fallback to the read URL: it carries REPLICATION.
        runtime_config.pg_writer_url = init.minimal.environ.getPosix("DATABASE_WRITER_URL");
        if (runtime_config.pg_writer_url == null) {
            log.info("No DATABASE_WRITER_URL — ingress (mutation) path disabled", .{});
            if (init.minimal.environ.getPosix("POSTGRES_WRITER_USER") != null) {
                log.warn("POSTGRES_WRITER_USER is set but ignored — set DATABASE_WRITER_URL to enable ingress", .{});
            }
        }

        // `BASE_BUF_MAX` first: it sets the ceiling `BASE_BUF` itself is about to be
        // clamped against, so it has to be resolved before BASE_BUF is parsed. Unset
        // means "the compiled-in default", which is NATS's own out-of-the-box
        // max_payload (1 MiB) — see Buffers.default_max_event_data_buffer_log2 for why.
        // Raising it is for a deployment that has *also* raised its NATS server's
        // max_payload and wants BASE_BUF allowed to follow — per instance, without a
        // rebuild, the same reason BASE_BUF itself is an env var rather than a compile
        // constant: one host can run several bridges against tables of very different
        // shapes on the same WAL.
        runtime_config.event_data_buffer_max_log2 = envUint(
            u6,
            init,
            "BASE_BUF_MAX",
            config.Buffers.default_max_event_data_buffer_log2,
            config.Buffers.min_event_data_buffer_log2,
            config.Buffers.absolute_max_event_data_buffer_log2,
        );

        // BASE_BUF: log2 of the per-event data buffer, clamped to
        // [min_event_data_buffer_log2, event_data_buffer_max_log2] — the second bound is
        // the value just resolved above, not a second, independently-hardcoded ceiling.
        runtime_config.event_data_buffer_log2 = envUint(
            u6,
            init,
            "BASE_BUF",
            config.Buffers.default_event_data_buffer_log2,
            config.Buffers.min_event_data_buffer_log2,
            runtime_config.event_data_buffer_max_log2,
        );
        {
            const buf_size = @as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2);
            log.info("Event buffer: {d} bytes ({d}KB) — BASE_BUF={d}, ceiling BASE_BUF_MAX={d}", .{
                buf_size,
                buf_size / 1024,
                runtime_config.event_data_buffer_log2,
                runtime_config.event_data_buffer_max_log2,
            });
        }

        // RING_BUFFER_COUNT: same clamp-not-default policy as BASE_BUF (see `envUint`'s
        // doc comment — this is the setting that motivated it, now actually wired to it
        // instead of restating the same bounds and the same clamp-vs-default logic by hand).
        runtime_config.batch_ring_buffer_size = envUint(
            usize,
            init,
            "RING_BUFFER_COUNT",
            config.Buffers.default_ring_buffer_count,
            config.Buffers.min_ring_buffer_count,
            config.Buffers.max_ring_buffer_count,
        );

        runtime_config.confirm_hold_ms = envUint(
            u64,
            init,
            "CONFIRM_HOLD_MS",
            config.Nats.default_confirm_hold_ms,
            0,
            config.Nats.max_confirm_hold_ms,
        );

        // MAX_COLUMNS: explicit override for the per-instance column-descriptor slab
        // width. Deliberately NOT `envUint` — that helper's "unset → default" policy is
        // wrong here, because unset means "auto-detect at boot from the publication's
        // actual tables" (bridge.zig's `resolveMaxColumns`, which needs a PG connection
        // this function doesn't have), not "fall back to Batch.default_max_columns".
        // Substituting the default here would silently skip auto-detection for every
        // deployment that never touched this variable, which is the common case.
        runtime_config.max_columns_override = if (init.minimal.environ.getPosix("MAX_COLUMNS")) |raw| blk: {
            const parsed = std.fmt.parseInt(u16, raw, 10) catch |err| {
                log.warn("Invalid MAX_COLUMNS value '{s}' ({any}), ignoring — will auto-detect at boot", .{ raw, err });
                break :blk null;
            };
            const clamped = std.math.clamp(parsed, config.Batch.min_columns, config.Batch.absolute_max_columns);
            if (clamped != parsed) {
                log.warn("MAX_COLUMNS={d} out of range ({d}-{d}), clamped to {d}", .{
                    parsed,
                    config.Batch.min_columns,
                    config.Batch.absolute_max_columns,
                    clamped,
                });
            } else {
                log.info("MAX_COLUMNS={d} (explicit override — auto-detection skipped)", .{clamped});
            }
            break :blk clamped;
        } else null;

        // Publish retry budget. Defaults live in config.zig (Config.Retry); these
        // env vars exist so the budget can be tuned per deployment without a rebuild.
        // Exhausting the budget is fatal by design, so raising it trades faster
        // failure detection for more tolerance of a flaky NATS link.
        runtime_config.publish_max_retries = envUint(
            u32,
            init,
            "PUBLISH_MAX_RETRIES",
            runtime_config.publish_max_retries,
            0,
            100,
        );
        runtime_config.publish_backoff_ms = envUint(
            u64,
            init,
            "PUBLISH_BACKOFF_MS",
            runtime_config.publish_backoff_ms,
            1,
            60_000,
        );
        runtime_config.publish_max_backoff_ms = envUint(
            u64,
            init,
            "PUBLISH_MAX_BACKOFF_MS",
            runtime_config.publish_max_backoff_ms,
            runtime_config.publish_backoff_ms,
            300_000,
        );

        // NATS connection — slices into environ block, no allocation needed.
        //
        // `NATS_URL` is the only address input. `NATS_HOST` used to be a second one, and
        // a second one is worse than none: it was read by the mutation listener alone,
        // which then dialled `NATS_HOST:4222` while everything else went where the URL
        // said. Warned rather than silently ignored, because a variable that is set,
        // wrong, and inert is the hardest kind to debug.
        runtime_config.nats_url = init.minimal.environ.getPosix("NATS_URL") orelse blk: {
            log.info("NATS_URL not set, using default: {s}", .{config.Nats.default_url});
            break :blk config.Nats.default_url;
        };
        // Same reasoning as the PG_* line above: debug, not warn.
        if (init.minimal.environ.getPosix("NATS_HOST")) |host| {
            log.debug("NATS_HOST='{s}' is ignored — set NATS_URL (currently {s})", .{ host, runtime_config.nats_url.? });
        }
        runtime_config.nats_seed = init.minimal.environ.getPosix("NATS_BRIDGE_NKEY_SEED");
        runtime_config.nats_creds = init.minimal.environ.getPosix("NATS_CREDS");
        runtime_config.nats_tls_ca = init.minimal.environ.getPosix("NATS_TLS_CA");
        runtime_config.nats_tls_cert = init.minimal.environ.getPosix("NATS_TLS_CERT");
        runtime_config.nats_tls_key = init.minimal.environ.getPosix("NATS_TLS_KEY");
        runtime_config.nats_tls_server_name = init.minimal.environ.getPosix("NATS_TLS_SERVER_NAME");
        runtime_config.nats_js_domain = blk: {
            const v = init.minimal.environ.getPosix("NATS_JS_DOMAIN") orelse break :blk null;
            // A subject token: no dots, no spaces, no wildcards. Anything else renders
            // grants and API subjects nobody can match.
            for (v) |ch| if (ch == '.' or ch == ' ' or ch == '*' or ch == '>') {
                log.err("NATS_JS_DOMAIN='{s}' is not a subject token (no '.', ' ', '*', '>')", .{v});
                return error.InvalidConfig;
            };
            break :blk if (v.len == 0) null else v;
        };
        if ((runtime_config.nats_tls_cert == null) != (runtime_config.nats_tls_key == null)) {
            log.err("NATS_TLS_CERT and NATS_TLS_KEY go together: set both or neither", .{});
            return error.InvalidConfig;
        }
        const tls_url = std.mem.startsWith(u8, runtime_config.nats_url.?, "tls://");
        if (!tls_url and (runtime_config.nats_tls_ca != null or runtime_config.nats_tls_cert != null or runtime_config.nats_tls_server_name != null)) {
            log.warn("NATS_TLS_* is set but NATS_URL is not tls:// — the connection stays plain; use tls:// to encrypt it", .{});
        }

        // Generation producer pacing. ⚠️ The cadence is a CORRECTNESS parameter, not a
        // freshness knob: chain depth × cadence must stay under the sweeper's tombstone
        // retention or deltas silently lose deletions (NOTES.md §1.13).
        runtime_config.generations_enabled = if (init.minimal.environ.getPosix("GENERATIONS_ENABLED")) |v|
            (std.mem.eql(u8, v, "1") or std.ascii.eqlIgnoreCase(v, "true"))
        else
            false;
        if (init.minimal.environ.getPosix("GENERATION_ASYNC_FULLS")) |v| {
            runtime_config.generation_async_fulls = !(std.mem.eql(u8, v, "0") or std.ascii.eqlIgnoreCase(v, "false"));
        }
        if (init.minimal.environ.getPosix("GENERATION_DEFER_FULLS")) |v| {
            runtime_config.generation_defer_fulls = !(std.mem.eql(u8, v, "0") or std.ascii.eqlIgnoreCase(v, "false"));
        }
        // §10gq: a retired generation's objects outlive the manifest by this much, so a
        // client reading one is not cut off mid-seed. Must exceed the slowest client's
        // seed of a full; 0 restores the old behaviour (delete with the manifest swap).
        runtime_config.generation_retire_grace_seconds = envUint(u64, init, "GENERATION_RETIRE_GRACE_SECONDS", config.Generations.default_retire_grace_seconds, 0, 86_400);
        runtime_config.generation_retire_windows = envUint(u32, init, "GENERATION_RETIRE_WINDOWS", config.Generations.default_retire_windows, 1, 64);
        // §10gt: 0 turns checkpoints off (the chain is then a full and its deltas, as before).
        runtime_config.generation_checkpoint_seconds = envUint(u64, init, "GENERATION_CHECKPOINT_SECONDS", config.Generations.default_checkpoint_seconds, 0, 86_400);
        runtime_config.generation_base_rebuild_percent = envUint(u32, init, "GENERATION_BASE_REBUILD_PERCENT", config.Generations.default_base_rebuild_percent, 1, 10_000);
        runtime_config.fleet_poll_seconds = envUint(u64, init, "FLEET_POLL_SECONDS", config.Fleet.default_poll_seconds, config.Fleet.min_poll_seconds, config.Fleet.max_poll_seconds);
        runtime_config.fleet_ttl_seconds = envUint(u64, init, "FLEET_TTL_SECONDS", config.Fleet.default_ttl_seconds, config.Fleet.min_ttl_seconds, config.Fleet.max_ttl_seconds);
        runtime_config.slot_inventory_seconds = envUint(u64, init, "SLOT_INVENTORY_SECONDS", config.WalMonitor.default_slot_inventory_seconds, config.WalMonitor.min_slot_inventory_seconds, config.WalMonitor.max_slot_inventory_seconds);
        runtime_config.generation_cadence_seconds = envUint(
            u64,
            init,
            "GENERATION_CADENCE_SECONDS",
            config.Generations.default_cadence_seconds,
            config.Generations.min_cadence_seconds,
            config.Generations.max_cadence_seconds,
        );
        runtime_config.generation_chain_depth = envUint(
            u32,
            init,
            "GENERATION_CHAIN_DEPTH",
            config.Generations.default_chain_depth,
            1,
            64,
        );
        runtime_config.generation_workers = envUint(
            u32,
            init,
            "GENERATION_WORKERS",
            config.Generations.default_workers,
            1,
            config.Generations.max_workers,
        );
        // §10fk: the ingress rate limit. Off (0) unless set — an existing deployment
        // sees no change, and the burst scenarios publish above any sane limit.
        runtime_config.mutation_rate_per_principal = envUint(u32, init, "MUTATION_RATE_PER_PRINCIPAL", 0, 0, 1_000_000);
        runtime_config.mutation_rate_burst = envUint(u32, init, "MUTATION_RATE_BURST", 0, 0, 1_000_000);
        // §10cs: parallel ingress lanes; 1 is the single listener, byte-identical to before.
        runtime_config.ingress_lanes = envUint(u32, init, "ZB_INGRESS_LANES", config.Nats.max_ingress_lanes, 1, config.Nats.max_ingress_lanes);
        // The CDC streams' retention (config.Nats.default_cdc_*, §10eg). The age is
        // the contract with the chain and defaults to three cadences — AFTER the
        // cadence is known; bytes and messages are disk valves.
        runtime_config.cdc_max_age_seconds = envUint(
            u64,
            init,
            "CDC_MAX_AGE_SECONDS",
            runtime_config.generation_cadence_seconds * config.Nats.default_cdc_max_age_cadences,
            config.Nats.min_cdc_max_age_seconds,
            config.Nats.max_cdc_max_age_seconds,
        );
        runtime_config.cdc_max_bytes = @intCast(envUint(u64, init, "CDC_MAX_BYTES", config.Nats.default_cdc_max_bytes, config.Nats.min_cdc_max_bytes, config.Nats.max_cdc_max_bytes));
        runtime_config.readings_max_age_seconds = envUint(u64, init, "READINGS_MAX_AGE_SECONDS", config.Nats.default_readings_max_age_seconds, config.Nats.min_readings_max_age_seconds, config.Nats.max_cdc_max_age_seconds);
        runtime_config.readings_max_bytes = @intCast(envUint(u64, init, "READINGS_MAX_BYTES", config.Nats.default_readings_max_bytes, config.Nats.min_readings_max_bytes, config.Nats.max_cdc_max_bytes));
        runtime_config.cdc_max_msgs = @intCast(envUint(u64, init, "CDC_MAX_MSGS", config.Nats.default_cdc_max_msgs, config.Nats.min_cdc_max_msgs, config.Nats.max_cdc_max_msgs));

        return .{
            .args = cli_args,
            .runtime_config = runtime_config,
        };
    }

    /// Parse TRANSITION_RULES environment variable into a HashMap
    ///
    /// Format: "table1:col1,col2;table2:col3,col4"
    /// Example: "users:status,kyc_level;orders:state,payment_status"
    pub fn parseTransitionRules(allocator: std.mem.Allocator, init: *const std.process.Init) !config.EventClassification.TransitionRules {
        return parseTableRules(allocator, init, "TRANSITION_RULES");
    }

    /// `GENERATION_RULES=users:_default;test_types:acme,globex`
    ///
    /// A RESTRICTION, not a source (NOTES.md §1.13). The producer derives its
    /// membership from the publication (minus internals, no-PK, non-routable,
    /// opted-out) and its tenants from the data via `zebridge_tenants_of` — this
    /// variable, when set, only intersects that derived set: probes and dev runs
    /// scope themselves to one pair without a second list existing to disagree.
    /// Setting it also enables the producer on its own (implied intent);
    /// production uses `GENERATIONS_ENABLED=1` with this unset.
    pub fn parseGenerationRules(allocator: std.mem.Allocator, init: *const std.process.Init) !config.EventClassification.TransitionRules {
        return parseTableRules(allocator, init, "GENERATION_RULES");
    }

    fn parseTableRules(
        allocator: std.mem.Allocator,
        init: *const std.process.Init,
        comptime env_name: []const u8,
    ) !config.EventClassification.TransitionRules {
        var rules = config.EventClassification.TransitionRules.init(allocator);
        errdefer rules.deinit();

        const rules_str = init.minimal.environ.getPosix(env_name) orelse return rules;

        if (rules_str.len == 0) {
            log.info(env_name ++ " is empty", .{});
            return rules;
        }

        log.info("Parsing " ++ env_name ++ ": {s}", .{rules_str});

        // Split by semicolon to get table rules: "users:status,kyc_level;orders:state"
        var table_iter = std.mem.splitScalar(u8, rules_str, ';');
        while (table_iter.next()) |table_rule| {
            const trimmed = std.mem.trim(u8, table_rule, " \t\n\r");
            if (trimmed.len == 0) continue;

            var colon_iter = std.mem.splitScalar(u8, trimmed, ':');
            const table_name = colon_iter.next() orelse {
                log.warn("Invalid " ++ env_name ++ " entry (missing ':'): {s}", .{trimmed});
                continue;
            };
            const columns_str = colon_iter.next() orelse {
                log.warn("Invalid " ++ env_name ++ " entry (no columns after ':'): {s}", .{trimmed});
                continue;
            };

            var col_list: std.ArrayList([]const u8) = .empty;
            errdefer col_list.deinit(allocator);

            // ⚠️ Empty fields are KEPT as empty strings: the grammar is positional
            // (`version[,tombstone[,tiebreak]]`), so `updated_at,,last_writer` means
            // "no tombstone, tiebreak last_writer". Skipping empties silently slid the
            // tiebreak into the tombstone slot — found live: counter_public treated
            // `last_writer` as its tombstone and never stamped a tiebreak. Every
            // consumer treats an empty entry as "not configured".
            var col_iter = std.mem.splitScalar(u8, columns_str, ',');
            var any_nonempty = false;
            while (col_iter.next()) |col| {
                const col_trimmed = std.mem.trim(u8, col, " \t\n\r");
                if (col_trimmed.len > 0) any_nonempty = true;
                const col_owned = try allocator.dupe(u8, col_trimmed);
                try col_list.append(allocator, col_owned);
            }

            if (!any_nonempty) {
                for (col_list.items) |c| allocator.free(c);
                col_list.deinit(allocator);
                log.warn("No valid columns for table '{s}', skipping", .{table_name});
                continue;
            }

            const table_name_owned = try allocator.dupe(u8, std.mem.trim(u8, table_name, " \t\n\r"));
            const columns_slice = try col_list.toOwnedSlice(allocator);

            try rules.put(table_name_owned, columns_slice);
            log.info("  → Table '{s}': watching {d} columns: {s}", .{
                table_name_owned,
                columns_slice.len,
                columns_str,
            });
        }

        if (rules.count() == 0) {
            log.info("No valid " ++ env_name ++ " parsed", .{});
        } else {
            log.info(env_name ++ ": {d} table(s) configured", .{rules.count()});
        }

        return rules;
    }

    /// Free all memory allocated for transition rules HashMap
    pub fn deinitTransitionRules(rules: *config.EventClassification.TransitionRules, allocator: std.mem.Allocator) void {
        var iter = rules.iterator();
        while (iter.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            for (entry.value_ptr.*) |col_name| {
                allocator.free(col_name);
            }
            allocator.free(entry.value_ptr.*);
        }
        rules.deinit();
    }
};
