//! Centralized configuration for CDC Bridge
//!
//! This module consolidates all configuration constants used throughout the application.
//! Instead of hardcoded values scattered across files, all tunables are defined here.

const std = @import("std");
const Topo = @import("topology.zig");

pub const log = std.log.scoped(.config);

/// PostgreSQL connection and replication configuration
pub const Postgres = struct {
    // No default_slot_name / default_publication_name on purpose: a default here
    // is a guess about which tables to replicate and whose WAL position to keep.
    // `parseArgs` requires --slot/--pub or their env vars and refuses without them.

    /// TCP keepalives on every libpq connection.
    ///
    /// PostgreSQL's `tcp_keepalives_*` default to 0, meaning "use the OS default" —
    /// ~2 hours idle on Linux. That is fine for the replication connection, which has
    /// its own application-level heartbeat, but the **snapshot and mutation connections
    /// sit idle for long stretches**: if a NAT or a paused VM silently forgets the flow,
    /// the next query *hangs* for hours instead of failing. libpq accepts these in the
    /// conninfo, so a dead peer is detected in ~60s (30 + 3×10) rather than ~2h. The init SQL sets
    /// the same on the two roles, for PostgreSQL's side of a bridge machine that died.
    pub const tcp_keepalives_idle_s = 30;
    pub const tcp_keepalives_interval_s = 10;
    pub const tcp_keepalives_count = 3;
};

/// NATS JetStream configuration
pub const Nats = struct {
    /// §10cs: the most mutation listener lanes ZB_INGRESS_LANES may ask for. The init
    /// template's writer CONNECTION LIMIT (45) is sized for this many, plus the sweeper,
    /// the enrollment permits and a margin.
    pub const max_ingress_lanes: u32 = 8;
    pub const default_host = "127.0.0.1";
    pub const default_port = 4222;

    /// Every connection of the bridge and of admission. A machine that vanishes closes nothing, and only an unanswered
    /// ping tells: the third one ends the connection, and the next address of NATS_URL is tried. nats.zig's default is
    /// two minutes, about six before it moved. Not shorter: a PONG may wait behind a full batch on a busy link.
    pub const ping_interval: std.Io.Duration = .fromSeconds(5);

    /// Idle pause of the mutation pull loop when a fetch returns no messages.
    /// Applies ONLY to the empty case — under backlog the loop must drain at
    /// fetch speed (the sleep once ran unconditionally and capped ingress at
    /// ~10 msg/s; see mutation_listener.zig).
    pub const mutation_pull_idle_ms = 100;
    /// How many mutations one JetStream pull may return. Depth ≥ 2 engages the
    /// batched apply (one explicit transaction, ONE WAL flush for the lot —
    /// §10cr measured the per-mutation ceiling at ~50/s); depth 1 takes the
    /// per-message path unchanged, so light load keeps today's exact semantics.
    /// 256, not 64: when the database is a round trip away (17 ms to Supabase from the hub),
    /// a batch costs its round trips whatever its size, so the cap is the writes moved per
    /// round trip. A fetch still returns what is there, so light traffic is not held back.
    pub const mutation_pull_batch = 256;

    /// Derived, never written out again. Nothing in the live path builds a URL any more
    /// — `Endpoint` below is the address, and a URL is only ever an *input* — but the
    /// literal used to be spelled here, again in `nats_publisher.PublisherConfig`, and a
    /// third time in `bridge.zig`, so changing the port here moved none of them.
    /// (`nats_publisher.old.zig` is the last reader.)
    pub const default_url = "nats://" ++ default_host ++ ":" ++ std.fmt.comptimePrint("{d}", .{default_port});

    /// Where NATS is, resolved **once** for the whole process.
    ///
    /// This exists because three components used to answer that question differently:
    /// the publisher parsed `NATS_URL`; the snapshot listener borrowed the publisher's
    /// parsed result; and the mutation listener read `NATS_HOST` raw and passed **no
    /// port at all**, so it silently used 4222 whatever `NATS_URL` said. Setting
    /// `NATS_HOST=nats-server` (a name that resolves only inside compose) alongside a
    /// working `NATS_URL` therefore produced a bridge where CDC and snapshots ran fine
    /// and ingress alone failed with `HostResolutionFailed` — one process, two
    /// destinations, and nothing in the logs saying so.
    ///
    /// Every field borrows from the URL string or the environment block, both of which
    /// outlive the process (see `parseArgs`), so there is nothing to free.
    pub const Endpoint = struct {
        host: []const u8 = default_host,
        port: u16 = default_port,
        /// Parsed out of `nats://user:pass@host:port`. Dropping these leaves the client
        /// waiting forever against a server that requires authorization.
        user: ?[]const u8 = null,
        pass: ?[]const u8 = null,
        seed: ?[]const u8 = null,
        /// Path to a .creds file (operator/JWT mode). Takes precedence in the
        /// client over the bare seed; the file is re-read on every reconnect,
        /// so rotation needs no restart.
        creds: ?[]const u8 = null,
        /// `tls://` (§10fz): the connection is TLS, verified against `tls_ca` or, when
        /// null, the system trust store. The bridge's own hop to a colocated broker
        /// costs 4 % at event size over TLS (measured, `tls_cost.py`), so a broker whose
        /// client port is TLS-only — the one that also serves phones — is reachable.
        tls: bool = false,
        /// NATS_TLS_CA: a PEM CA bundle; null = the system trust store.
        tls_ca: ?[]const u8 = null,
        /// NATS_TLS_CERT / NATS_TLS_KEY: a client certificate, for a server that
        /// verifies clients (mTLS). Both or neither.
        tls_cert: ?[]const u8 = null,
        tls_key: ?[]const u8 = null,
        /// NATS_TLS_SERVER_NAME: the name to verify the server certificate against when
        /// the dialed host differs (a certificate for nats.my-domain.com, dialed on
        /// 127.0.0.1).
        tls_server_name: ?[]const u8 = null,
        /// NATS_JS_DOMAIN: the JetStream domain to address, null = the server's own
        /// (`$JS.API.`). Set when the bridge or its clients reach JetStream across a
        /// leaf link: every API subject becomes `$JS.<domain>.API.`, the grants
        /// `--init-nats` mints say the same, and /enroll hands the name to clients.
        js_domain: ?[]const u8 = null,
        /// The other servers of a cluster, as NATS_URL listed them after the first
        /// (`nats://a:4222,nats://b:4222,…`): handed to the library as they are, so every
        /// connection can fail over. `host`/`port` stay the first, for logs.
        others: []const u8 = "",

        pub const ParseError = error{ MissingScheme, BadPort };

        /// Parse `nats://[user:pass@]host[:port]` or `tls://[user:pass@]host[:port]`, or a
        /// comma-separated list of them (a cluster): the first is the address, each other
        /// one is checked the same way.
        pub fn parseUrl(list: []const u8) ParseError!Endpoint {
            const comma = std.mem.findScalar(u8, list, ',') orelse list.len;
            const url = std.mem.trim(u8, list[0..comma], " \t");
            const others = if (comma < list.len) std.mem.trim(u8, list[comma + 1 ..], " \t,") else "";
            var it = std.mem.splitScalar(u8, others, ',');
            while (it.next()) |other| if (others.len > 0) {
                _ = try parseOne(std.mem.trim(u8, other, " \t"));
            };
            var out = try parseOne(url);
            out.others = others;
            return out;
        }

        fn parseOne(url: []const u8) ParseError!Endpoint {
            const plain = "nats://";
            const secure = "tls://";
            const is_tls = std.mem.startsWith(u8, url, secure);
            if (!is_tls and !std.mem.startsWith(u8, url, plain)) return error.MissingScheme;
            var rest = url[(if (is_tls) secure.len else plain.len)..];

            // A trailing path is not part of the address. `nats://host:4222/` is a URL a
            // person will reasonably type, and parsing "4222/" as a port fails.
            if (std.mem.findScalar(u8, rest, '/')) |slash| rest = rest[0..slash];

            var out = Endpoint{ .tls = is_tls };

            // Rightmost '@': a password may legally contain one.
            if (std.mem.findScalarLast(u8, rest, '@')) |at| {
                const creds = rest[0..at];
                rest = rest[at + 1 ..];
                if (std.mem.findScalar(u8, creds, ':')) |colon| {
                    out.user = creds[0..colon];
                    out.pass = creds[colon + 1 ..];
                } else if (creds.len > 0) {
                    out.user = creds;
                }
            }

            if (std.mem.findScalarLast(u8, rest, ':')) |colon| {
                out.host = rest[0..colon];
                out.port = std.fmt.parseInt(u16, rest[colon + 1 ..], 10) catch return error.BadPort;
            } else {
                out.host = rest;
            }

            if (out.host.len == 0) out.host = default_host;
            return out;
        }

        /// One address input, one rule. `NATS_HOST` was the second input and is gone:
        /// see `args.zig`, which now warns when it is set.
        pub fn resolve(rc: *const RuntimeConfig) ParseError!Endpoint {
            var out = if (rc.nats_url) |url| try parseUrl(url) else Endpoint{};

            // Kept out of the URL deliberately: a seed is a private key and belongs in
            // its own variable, not in a string that gets logged by accident.
            out.seed = rc.nats_seed;
            out.creds = rc.nats_creds;
            out.tls_ca = rc.nats_tls_ca;
            out.tls_cert = rc.nats_tls_cert;
            out.tls_key = rc.nats_tls_key;
            out.tls_server_name = rc.nats_tls_server_name;
            out.js_domain = rc.nats_js_domain;
            return out;
        }

        /// The URL nats.zig dials: the scheme carries the TLS decision, the userinfo
        /// stays out (credentials go through the options, never a string that gets logged).
        pub fn dialUrl(self: Endpoint, a: std.mem.Allocator) std.mem.Allocator.Error![]u8 {
            return std.fmt.allocPrint(a, "{s}://{s}:{d}{s}{s}", .{ if (self.tls) "tls" else "nats", self.host, self.port, if (self.others.len > 0) "," else "", self.others });
        }
    };

    /// Maximum reconnection attempts (-1 = infinite)
    pub const max_reconnect_attempts = -1;

    /// `CONFIRM_HOLD_MS`: how old a NATS-acknowledged position must be before the bridge confirms it to
    /// PostgreSQL (confirm_gate.zig). Above the nats-server's `sync_interval` (5 s in the generated conf),
    /// so a confirmed position is on NATS's disk and a power loss there is replayed from the slot.
    pub const default_confirm_hold_ms: u64 = 15_000;
    pub const max_confirm_hold_ms: u64 = 600_000;

    /// Wait time between reconnection attempts (milliseconds).
    /// Was 1000 here while nats_publisher used a hardcoded 2000; 2000 is the value
    /// that was actually in effect and the one the README documents, so that wins.
    pub const reconnect_wait_ms = 2000;

    /// ── boot stream reconciliation (bridge.zig reconcileCdcStreams) ─────────
    /// Parameters for the CDC/INIT streams the bridge creates itself. max_bytes
    /// is deliberately modest: JetStream treats it as a RESERVATION against the
    /// server's storage budget (the INIT_TANGO lesson — a 10G-per-tenant boot
    /// refuses to create anything on a small server).
    ///
    /// Three env vars (CDC_MAX_AGE_SECONDS, CDC_MAX_BYTES, CDC_MAX_MSGS) with these
    /// defaults and bounds (§10eg). The AGE is the contract with the chain: a client
    /// that fell off a stream re-seeds from the chain and resumes at the newest
    /// manifest's cutoff sequence, so the stream must still hold it — the newest
    /// cutoff is at most one cadence old, two cadences is the floor, three the
    /// default. Bytes and messages are DISK VALVES, not retention: when one of them
    /// ends the window before the age does, the fleet monitor's window metric says
    /// so. They were 8 days / 1 GiB / 10 M as constants: 8 days of events is the
    /// expensive way to do what the chain does for free, and the byte cap ended the
    /// window in under an hour at 400 writes a second without a word.
    pub const default_cdc_max_age_cadences: u64 = 3;
    pub const min_cdc_max_age_seconds: u64 = 30;
    pub const max_cdc_max_age_seconds: u64 = 30 * 24 * 60 * 60;
    /// 128 MiB, not 1 GiB: every tenant's stream RESERVES its cap on JetStream's storage
    /// up front, so the cap times the tenants is what a hub must hold, whatever the data
    /// (1 GiB each allowed ~50 tenants on a 72 GB store holding 10 MB). Sized on the rule
    /// "ten seconds or more of the worst burst": the firehose of SPEED_TEST.md (~9 MB/s)
    /// ran clean at 64 MiB and holed only at 32, and 128 MiB holds 30 min (the default
    /// window at a 600 s cadence) of a tenant writing ~300 changes a second.
    pub const default_cdc_max_bytes: u64 = 128 << 20;
    pub const min_cdc_max_bytes: u64 = 1 << 20;
    pub const max_cdc_max_bytes: u64 = 1 << 40;
    pub const default_cdc_max_msgs: u64 = 10_000_000;
    /// Readings (READINGS_<tenant>, examples/16-archive): per tenant, discard old. The
    /// age must outlast the archiver's two flushes plus the S3 outage it should survive
    /// (it checks at start); the bytes are a disk valve, so one flooding sensor drops
    /// its own tenant's oldest readings and nothing else.
    pub const default_readings_max_age_seconds: u64 = 24 * 60 * 60;
    pub const min_readings_max_age_seconds: u64 = 60;
    /// Reserved per tenant like the CDC cap, hence modest; a deployment whose sensors
    /// write more raises READINGS_MAX_BYTES.
    pub const default_readings_max_bytes: u64 = 64 << 20;
    pub const min_readings_max_bytes: u64 = 1 << 20;
    pub const min_cdc_max_msgs: u64 = 1_000;
    pub const max_cdc_max_msgs: u64 = 1_000_000_000;

    /// Ceiling for the publisher's exponential reconnect backoff (milliseconds)
    pub const max_backoff_ms = 30_000;
    pub const storage_type = .file;

    /// Async publish flush timeout (milliseconds)
    /// Must be >= reconnect_wait_ms * max attempts
    pub const flush_timeout_ms = 10_000; // 10 seconds
    pub const nats_flush_interval_seconds = 5; // 5 seconds
    pub const status_update_interval_ms = 100; // 100 milliseconds
    pub const status_update_byte_threshold: u64 = 1024 * 1024; // 1MB

    /// JetStream's own mapping of a KV bucket into the subject space: `$KV.<bucket>.<key>`.
    /// Not in grammar.json, and not a name anyone is free to choose — it is the server's.
    pub const kv_subject_prefix = "$KV.";

    /// How long the async publish window waits for the last outstanding PubAck before
    /// failing the whole flush into the retry path (NOTES.md §1.13). Matches the
    /// JetStream client's own request-timeout order of magnitude; a healthy colocated
    /// ack is ~1–2 ms, so hitting this means the server is gone, not slow.
    pub const publish_ack_timeout_ms: i64 = 10_000;

    // Stream names, subject prefixes, subject patterns and KV bucket names all used to
    // live here as `pub const`s fed by build.zig's @embedFile of grammar.json. They are
    // now fields on `RuntimeConfig.topology`, read from that file at startup — see
    // src/topology.zig for why the compile-time version had to go.
    //
    // What stays here is what grammar.json does not describe: retry budgets, token
    // positions, and the redelivery limits below.

    /// Redelivery budget for a mutation. Bounded so that a message the bridge
    /// misclassifies as retryable still stops eventually, instead of pinning the worker
    /// at one attempt per second for the life of the process (observed: 24 redeliveries
    /// in 15 s before this existed).
    ///
    /// Raised from 5 once `sqlstateIsPermanent` began ending the hopeless cases early.
    /// At 5 the budget was wrong in both directions at once: a privilege error burned all
    /// five attempts before the client heard anything, while five attempts a second apart
    /// could not outlast a single `Retry.pg_reconnect_delay_seconds` (5 s), so a genuine
    /// Postgres restart dead-lettered writes that would have succeeded.
    ///
    /// Now the budget is spent only on failures that might actually recover, so it can
    /// cover a few reconnects. ⚠️ The cost is paid by *unrecognised* permanent errors —
    /// they now take ~15 s to be reported rather than ~4 s. That is the right trade only
    /// while the classifier stays conservative: widen `sqlstateIsPermanent` before
    /// raising this further.
    pub const mutation_max_deliver: i32 = 15;

    /// Unacknowledged mutations the durable may hold at once, set explicitly: the server default
    /// (1,000) capped ingress below the lanes' queues, and 2,048 is the value the dispatcher and the
    /// receipt gates were validated at. Not a claim that it is optimal everywhere. It bounds
    /// everything delivered and unacked (pending in the dispatcher, queued, executing); the
    /// dispatcher's own budget only bounds its pending buffer. A durable still at the old default
    /// is raised in place at boot (`ack_limit.zig`).
    pub const mutation_max_ack_pending: i64 = 2048;
    pub const mutation_max_ack_pending_old_default: i64 = 1000;

    /// How long JetStream waits for an ack before it redelivers a mutation. 10 s, not
    /// the library's 30 s default: the listener applies a message in milliseconds and
    /// naks what it cannot, so a longer wait only lengthens the window after a crash
    /// in which a write left in flight by the previous instance is redelivered AFTER
    /// newer writes on the same row (§10eb). A redelivered write that already landed
    /// is accepted again (§10dy), so a shorter wait costs nothing on a slow day.
    pub const mutation_ack_wait_ns: u64 = 10 * std.time.ns_per_s;

    /// Token positions in the mutation subject, after splitting on '.'. The *shape* of
    /// `mutation.<principal>.<table>.<operation>` is fixed here while the prefix itself
    /// comes from grammar.json: a deployment may rename the prefix, but moving the
    /// principal to another position would change what the broker's authorization
    /// wildcard covers, which is a protocol change and not a configuration one.
    pub const mutation_token_principal = 1;
    pub const mutation_token_table = 2;
    pub const mutation_token_operation = 3;
    pub const mutation_token_count = 4;

    /// Room a published message needs beyond the row's own bytes: the subject, the
    /// `Nats-Msg-Id` and content headers, one MessagePack map key per column, and the
    /// batch array framing when several events travel together. An event buffer sized
    /// right up to `max_payload` therefore still produces messages the server rejects,
    /// which is why the startup check leaves this much clearance.
    pub const payload_envelope_margin_bytes: u64 = 16 * 1024;

    pub const publisher_max_wait = 10_000; // 10 seconds

    /// JetStream stream default configuration
    pub const stream_max_msgs = 1_000_000; // Maximum messages per stream
    pub const stream_max_bytes = 1024 * 1024 * 1024; // 1GB maximum stream size
    pub const stream_max_age_ns = 60 * 1_000_000_000; // 1 minute retention in nanoseconds
};

/// HTTP metrics server configuration
pub const Http = struct {
    /// Default HTTP port (metrics, status, /enroll, /renew). Not 9090: that is
    /// Prometheus's own default, and Prometheus runs beside the bridge on the VPS.
    /// 27434 is what every deployment config (HAProxy, Prometheus scrape) names.
    pub const default_port = 27434;

    /// How long a connection may take to send its request line and headers.
    ///
    /// Sized for the expected traffic and nothing more: a Prometheus scrape every ~10s
    /// and the occasional `curl /status`. Both send a complete request immediately, so
    /// three seconds is already generous — this is a deadline for *silence*, not for a
    /// slow client.
    ///
    /// ⚠️ Without it a client that connects and never sends parks a task forever. That is
    /// no longer an outage (each connection runs on its own thread), but it is still an
    /// unbounded leak, and it is free to open sockets.
    pub const receive_timeout_ns: u64 = 3 * std.time.ns_per_s;

    /// Maximum connections being served at once.
    ///
    /// Every enrollment permit twice, plus sixteen. Twice, because a connection whose answer is
    /// sent still counts while it winds down, and a proxy with a queue opens the next one at
    /// once: with only sixteen spare, 3 of 1000 queued renewals were closed here (measured).
    /// Sixteen for a scraper or two, a dashboard and the proxy's health check. Past this,
    /// connections are accepted and closed immediately rather than queued: the queue is the
    /// proxy's (`maxconn` in the HAProxy configurations, whose servers add up to less than this).
    pub const max_connections: u32 = 2 * max_concurrent_enrolls + 16;

    /// Concurrent /enroll and /renew requests, each on one writer connection of the pool
    /// (writer_pool.zig). Must FIT the writer role's CONNECTION LIMIT alongside the mutation
    /// listener and the sweeper: preflight reads the live limit, and the bridge serves
    /// fewer at once (`writer_pool.permitsFor`) when it does not.
    pub const max_concurrent_enrolls: u32 = 32;

    /// The writer role's CONNECTION LIMIT in init.write.template.sql: the most lanes (8), the
    /// sweeper, the enrollment permits, and a margin.
    pub const pg_writer_connection_limit: u32 = 45;

    /// The writer role's slots that are neither enrollment's nor the ingress lanes' to
    /// spend: the sweeper's reserved one (an external cron job — transient, but its slot
    /// must exist when it fires). Each mutation listener lane holds one more, counted
    /// from ZB_INGRESS_LANES by preflight's budget check.
    pub const pg_writer_reserved_connections: u32 = 1;

    /// Invite-code length bounds accepted by /enroll. Codes are operator-minted
    /// hex (32 chars today); the range refuses garbage before any PG work.
    pub const enroll_code_min_len: usize = 16;
    pub const enroll_code_max_len: usize = 128;

    /// Lifetime of a minted user JWT. Expiry IS the revocation story: a deleted
    /// mapping stops mattering at most this long after the deletion.
    pub const enroll_jwt_ttl_seconds: i64 = 60 * 60 * 24;
    /// §10jt: how far a /renew request's signed timestamp may be from the bridge's
    /// clock. The signature proves the key; the window keeps a captured request from
    /// being replayed later (a replay only re-mints a JWT the replayer cannot use
    /// without the seed — the window bounds even that).
    pub const renew_clock_skew_seconds: i64 = 60;

    /// connect_timeout for the enroll handler's PG dial: a hung Postgres must
    /// cost an enroll permit for seconds, not forever — the permits are the
    /// flood bound, so nothing may park in one.
    pub const enroll_pg_connect_timeout_seconds: u32 = 3;
    /// The same bound for what follows the dial. The server ends a statement that runs (or
    /// waits on a lock) longer; `tcp_user_timeout` ends a connection whose peer vanished
    /// (Linux: libpq ignores it elsewhere, and the keepalives remain).
    pub const enroll_pg_statement_timeout_ms: u32 = 5000;
    pub const enroll_pg_tcp_user_timeout_ms: u32 = 5000;
    /// A pooled connection unused this long is closed. Shorter than the idle timeouts of the
    /// NATs and load balancers on the way to a managed PostgreSQL (minutes).
    pub const enroll_pg_idle_seconds: i64 = 60;

    /// Pause after an `accept` that failed: descriptors run out for longer than one
    /// iteration, and the pending connection makes the next `accept` fail at once.
    pub const accept_retry_ms: i64 = 100;

    /// HTTP server bind address, overridable with `BRIDGE_BIND`.
    ///
    /// ⚠️ Loopback by default. Every endpoint is unauthenticated and they disclose table
    /// names, replication lag and throughput — so reaching them should require being on
    /// the host, or going through a reverse proxy an operator put there on purpose.
    /// This constant said "0.0.0.0" and was read by nobody: the server hardcoded
    /// INADDR_ANY, so the declared default and the actual bind disagreed silently.
    pub const default_bind = "127.0.0.1";
};

/// Batch publishing configuration
pub const Batch = struct {
    /// Maximum number of events to batch before flushing
    pub const max_events = 5000;

    /// Maximum time to wait before flushing an incomplete batch
    pub const max_age_ms = 500;

    pub const max_payload_bytes = 256 * 1024; // 256KB

    /// Columns one CDC event can carry — now a **per-instance runtime value**, not a
    /// compile constant. `CDCEvent.columns` is a slice into a separately-allocated
    /// "columns slab" (mirroring `data_buffer`/`data_slab`), sized once at boot for
    /// `RuntimeConfig.max_columns`, so the cost is `RING_BUFFER_COUNT × max_columns ×
    /// 8 bytes` — paid for what the actual monitored tables need, not a fixed guess.
    ///
    /// `max_columns` itself is resolved at boot (see `bridge.zig`'s `resolveMaxColumns`):
    /// `MAX_COLUMNS` if set, otherwise auto-detected as the widest monitored table's
    /// live column count, rounded up by `column_headroom_rounding` for migration
    /// headroom. It is a **budget, not a format limit** — PostgreSQL allows 1600
    /// columns; a table past this one is refused with `TooManyColumns` — loudly, with
    /// its events dropped and its clients told a reason — rather than truncated.
    ///
    /// These four constants only bound that resolution:
    /// `MAX_COLUMNS`'s floor. A table narrower than this is implausible enough that
    /// going lower is almost certainly a units mistake, not a real deployment —
    /// mirrors `Buffers.min_event_data_buffer_log2`'s reasoning.
    pub const min_columns: u16 = 8;

    /// The fallback when auto-detection cannot run (no PG connection at resolution
    /// time) and `MAX_COLUMNS` is unset. 128 because a table that wide is already
    /// unusual, and the widest table in this repo's own fixtures is 14.
    pub const default_max_columns: u16 = 128;

    /// Hard outer bound — PostgreSQL's own column ceiling (`MaxHeapAttributeNumber`).
    /// Nothing, auto-detected or `MAX_COLUMNS`-overridden, can ask for more than this;
    /// a typo (`MAX_COLUMNS=99999`) clamps here rather than sizing a slab for it.
    pub const absolute_max_columns: u16 = 1600;

    /// Auto-detection rounds the widest monitored table's column count UP to the next
    /// multiple of this, so a routine `ALTER TABLE ADD COLUMN` has headroom to land
    /// without immediately hitting `TooManyColumns` and forcing a bridge reboot to
    /// re-detect. Reasonable slack without meaningfully inflating the slab.
    pub const column_headroom_rounding: u16 = 8;
    /// §10df: the widest table is DOUBLED before rounding. A migration that adds a few
    /// columns must not exceed a capacity sized to the table as it was at boot — that
    /// exit was measured (17 columns against a limit of 16, an ADD COLUMN ×3).
    pub const column_headroom_factor: u32 = 2;
    // NOTE: the ring buffer size lives in Buffers.default_ring_buffer_count, which is
    // what RuntimeConfig actually reads. A `Batch.ring_buffer_size` used to be
    // declared here with the sizing rationale attached, but nothing referenced it —
    // the reasoning has moved next to the live constant.
};

/// WAL monitoring configuration
pub const WalMonitor = struct {
    /// Default check interval (seconds)
    pub const default_check_interval_seconds = 30;
    /// The slot INVENTORY (§10db): every replication slot on the server, not just ours,
    /// with its retained WAL — an operator signal on a slow cadence, never the hot loop.
    pub const default_slot_inventory_seconds: u64 = 30; // a busy hub can use up max_slot_wal_keep_size in two minutes
    pub const min_slot_inventory_seconds: u64 = 5;
    pub const max_slot_inventory_seconds: u64 = 86_400;
};

/// Fleet observability (§10dc): clients heartbeat into a TTL'd KV bucket, the bridge
/// reads it on its own cadence and renders per-client lag for /metrics.
pub const Fleet = struct {
    pub const default_poll_seconds: u64 = 60;
    pub const min_poll_seconds: u64 = 2;
    pub const max_poll_seconds: u64 = 3600;
    /// The bucket's TTL: a client silent this long drops off the fleet metrics. Three
    /// beats of libzb's default 30 s heartbeat.
    pub const default_ttl_seconds: u64 = 90;
    pub const min_ttl_seconds: u64 = 3;
    pub const max_ttl_seconds: u64 = 86_400;
};

pub const Bridge = struct {
    pub const keepalive_interval_seconds = 30;
};

/// Edge-write (ingress) configuration.
pub const Sync = struct {
    /// The column compared for last-write-wins, when a table does not name its own in
    /// its catalogue row. `updated_at` because that is what Ecto's `timestamps()` and Rails'
    /// `t.timestamps` produce; Django and TypeORM differ, which is exactly why it is a
    /// default rather than a rule.
    pub const default_version_column = "updated_at";

    /// The session setting the bridge stamps with the authenticated principal before every
    /// mutation, and that row-level policies read back.
    ///
    /// ⚠️ **This name exists in two places and they must match**: here, and in the policies
    /// `zebridge_scope_publication_to_one_tenant()` creates in `init.{core,write}.template.sql`. A mismatch is
    /// silent in the worst way — `current_setting(..., true)` returns NULL for an unknown
    /// setting, every policy predicate evaluates to NULL, and **every write is refused**
    /// with `new row violates row-level security policy`. Nothing names the real cause.
    pub const principal_setting = "zb.principal";

    /// The session setting the generation producer stamps with the tenant before
    /// every content query, and that `zebridge_scope_reads_by_tenant()`'s
    /// `zb_reader_all` policy reads back — PROTOCOL.md "The Connection Flow" Step 0,
    /// NOTES.md §1.13.
    ///
    /// ⚠️ Same failure shape as `principal_setting` above if this drifts from the name
    /// `zebridge_scope_reads_by_tenant()` uses in `init.core.template.sql`: a mismatch
    /// is silent, `current_setting(..., true)` reads as empty either way (not NULL —
    /// see that function's own comment on the `coalesce(..., '') = ''` trap), and the
    /// policy falls through to its wholesale branch instead of filtering — a chain
    /// build that silently carries every tenant's rows instead of refusing outright.
    pub const tenant_setting = "zb.tenant";

    /// Column-name prefixes that can never be a version column, whatever the operator
    /// configures. Both are set once at insert and never touched again, so as a version
    /// they either reject every update (`stored < incoming` is false forever) or, if the
    /// bridge wrote to them, destroy the column's meaning for the application.
    pub const creation_column_prefixes = [_][]const u8{ "created", "inserted" };

    /// `atttypmod` for a timestamp is its fractional-second precision; -1 means the
    /// default, which is 6. Below this, ties are common — and a tie is *rejected* by
    /// `<`, so a legitimate edit is dropped in silence.
    pub const min_timestamp_precision = 6;

    /// How far ahead of the database's clock a client's version may be before the bridge
    /// caps it — PROTOCOL.md §7.2.
    ///
    /// A timestamp version from a skewed client is not merely wrong, it is **sticky**:
    /// stored a year ahead, the row rejects every subsequent write (`stored < incoming`
    /// stays false) until wall-clock time catches up, and nothing reports it. Clamping
    /// keeps the write — the client's data is not the problem, its clock is — while
    /// bounding how long the row can be frozen to this window.
    ///
    /// ⚠️ Not zero. Benign skew of a few seconds is normal between a browser and a
    /// server, and clamping every write to `now()` would quietly relabel writes that
    /// arrived in a legitimate order, turning a clock question into an ordering one.
    ///
    /// ⚠️ Compared against the **database's** `now()`, never the bridge's clock: it is
    /// the same clock every other writer's `updated_at` comes from, and it costs nothing
    /// because the comparison happens inside the statement.
    ///
    /// Applies only to timestamp version columns. An integer version has no future.
    pub const version_future_tolerance = "5 seconds";
};

/// Logging and metrics configuration
pub const Metrics = struct {
    pub const metric_log_interval_seconds = 15;
};

/// Event classification and semantic routing configuration
/// Enables intelligent routing of CDC events based on business logic state transitions
///
/// Instead of hardcoded column names, transition rules are configured per-table at runtime.
/// The bridge doesn't make assumptions about which columns are semantically important -
/// that's domain knowledge that belongs in the application configuration.
///
/// Example configuration via environment variable:
///   TRANSITION_RULES=users:status,kyc_level;orders:state,payment_status
///
/// This creates table-specific rules:
///   - "users" table watches: status, kyc_level
///   - "orders" table watches: state, payment_status
///   - Other tables: no transition detection (zero overhead)
pub const EventClassification = struct {
    /// Per-table transition column rules
    /// Key: table name (e.g., "users", "orders")
    /// Value: list of column names to watch for transitions
    pub const TransitionRules = std.StringHashMap([]const []const u8);
};

/// Reconnection and retry configuration
/// Retry and backoff defaults.
///
/// These are the compile-time defaults; the operationally interesting ones are
/// overridable at runtime via RuntimeConfig (see args.zig for the env names).
/// Values here were previously duplicated as literals across batch_publisher
/// and event_processor — identical by intention but free to
/// drift, which is exactly the failure this section exists to prevent.
pub const Retry = struct {
    /// PostgreSQL reconnection delay (seconds)
    pub const pg_reconnect_delay_seconds = 5;

    /// Publish retry budget for the CDC batch publisher. Exhausting it is fatal: the bridge stops rather than ACK an LSN
    /// whose data never reached NATS.
    pub const publish_max_retries = 5;

    /// First backoff after a failed publish; doubles each attempt up to the cap.
    pub const publish_backoff_ms = 100;
    pub const publish_max_backoff_ms = 5_000;

    /// While backing off, wake this often to notice a shutdown request rather than
    /// sleeping through the whole interval.
    pub const shutdown_poll_ms = 50;

    /// Delay between NATS reconnection attempts in the listener threads.
    pub const nats_reconnect_delay_ms = 2_000;

    /// How many times a listener thread may fail to establish its **first** NATS
    /// connection before the bridge gives up and stops.
    ///
    /// Only the first one is bounded. A drop after the listener has worked once is a
    /// real outage and must be retried forever — that is what the outer loop is for.
    /// But a listener that has *never* connected is describing a configuration fault,
    /// not an outage: the wrong host, a rejected nkey, or a stream that was never
    /// created. Left unbounded, the bridge logged one line every 2s and otherwise
    /// looked healthy — `/health` green, CDC flowing — while the listener thread was
    /// spinning on a connection it would never get.
    ///
    /// 5 × `nats_reconnect_delay_ms` ≈ 10s, enough to ride out a NATS container still
    /// coming up beside the bridge, short enough to be an obvious startup failure.
    pub const listener_boot_connect_attempts: u32 = 5;

    /// How many spins on a full ring buffer before checking whether the flush
    /// thread has died. Internal tuning, not worth exposing.
    pub const spins_before_fatal_check = 1_000;
};

/// Buffer sizes
pub const Buffers = struct {
    /// Message ID buffer size
    pub const msg_id_buffer_size = 128;

    /// Event data buffer size (per-event packed column storage), as log2 bytes.
    /// Configurable via BASE_BUF: BASE_BUF=16 → 64KB, 14 → 16KB.
    ///
    /// A row larger than this **suspends its table** (`reason: "row_too_large"`) and the
    /// bridge keeps running — it used to `@panic`, which crash-looped under a supervisor
    /// because the offending row precedes any later ACK and is re-read on restart.
    /// See README "Sizing BASE_BUF and RING_BUFFER_COUNT" for the memory formula.
    pub const default_event_data_buffer_log2: u6 = 12; // 2^12 = 4KB

    /// `BASE_BUF`'s floor. Nothing structural sits at 2^10 — it is just small enough
    /// that going lower is almost certainly a units mistake, not a deployment that
    /// genuinely wants a 512-byte event buffer.
    pub const min_event_data_buffer_log2: u6 = 10; // 2^10 = 1KB

    /// `BASE_BUF`'s **default** ceiling — the value every one of the three places that
    /// used to restate "1 MiB" independently (a bare `20` in args.zig's clamp, a bare
    /// `1024*1024` in batch_publisher.zig's startup validation, and prose in a doc
    /// comment nothing actually referenced) now reads instead. Raising the ceiling used
    /// to mean remembering all three; forgetting one left two different ceilings
    /// silently enforced against the same setting.
    ///
    /// 1 MiB is not structural — `CDCEvent.ColumnView`'s offsets are `u32`, room for far
    /// more — it is NATS's own out-of-the-box `max_payload`. A deployment that has
    /// raised its server's `max_payload` can raise this too, **per instance**, via
    /// `BASE_BUF_MAX` (see args.zig) — without a rebuild, the same way `BASE_BUF` itself
    /// is already tuned per instance, because one host can run several bridges against
    /// tables of very different shapes on the same WAL (see `RuntimeConfig
    /// .event_buffer_ceiling_log2`, the resolved per-instance value; this constant is
    /// only the compiled-in default when `BASE_BUF_MAX` is unset).
    ///
    /// ⚠️ This ceiling does not, by itself, prove a row can be published — a buffer
    /// sized right up to it can still exceed what *this* server actually advertises.
    /// That is checked separately, at connect time, against the live value
    /// (`nats_publisher.serverMaxPayload`, enforced in bridge.zig as
    /// `EventBufferExceedsMaxPayload`). This constant only bounds how far
    /// `BASE_BUF`/`BASE_BUF_MAX` can be pushed before that live check gets to run —
    /// think of it as "the largest value worth trying," not "the largest value that
    /// will work."
    pub const default_max_event_data_buffer_log2: u6 = 20; // 2^20 = 1MiB

    /// Hard outer bound on `BASE_BUF_MAX` itself, so a typo (`BASE_BUF_MAX=200`) cannot
    /// ask for a multi-exabyte per-slot buffer, silently multiplied by RING_BUFFER_COUNT
    /// on top. 24 = 16 MiB is already far past any NATS max_payload this project has
    /// been run against.
    pub const absolute_max_event_data_buffer_log2: u6 = 24;

    /// Ring buffer event count (number of pre-allocated event slots)
    /// Default: 32768 events
    /// Configurable via environment variable RING_BUFFER_COUNT
    /// Total memory = event_count × event_buffer_size
    /// Example: 65536 slots × 16KB (BASE_BUF=14) = 1GB slab
    ///
    /// Sizing rationale — the buffer is what absorbs a NATS outage before the
    /// producer has to backpressure and let WAL accumulate:
    ///   65536 slots ≈ 1092ms of headroom at 60K events/s
    ///
    /// That headroom used to exceed one NATS reconnect interval (then 1000ms).
    /// Nats.reconnect_wait_ms is now 2000ms — the value that was actually in
    /// effect and that the README documents — so the buffer covers roughly half
    /// a reconnect interval, not a whole one.
    ///
    /// This is safe, not broken: a full ring makes acquireAndFillSlot backpressure
    /// the WAL reader, so events are delayed, never dropped. But the old "one
    /// reconnect fits entirely in RAM" property is gone. To restore it, raise
    /// RING_BUFFER_COUNT to 131072 (≈2184ms, ~4MB slab) rather than shortening
    /// the reconnect wait.
    pub const default_ring_buffer_count: usize = 32768;

    /// `RING_BUFFER_COUNT`'s clamp range. Named here rather than left as bare literals
    /// in args.zig so the `--help` usage string can be generated from the same numbers
    /// it describes, instead of restating them as prose that can drift.
    pub const min_ring_buffer_count: usize = 1024;
    pub const max_ring_buffer_count: usize = 1024 * 1024;
};

/// Memory-layout bounds used for compile-time pipeline safety checks.
///
/// The core invariant: ring_buffer_capacity > max_rows_per_transaction.
/// If a single transaction could claim every ring buffer slot before its
/// .commit arrives, acquireAndFillSlot would spin forever because the
/// background flush thread cannot reclaim from an empty pending_events queue.
/// A strict gap ensures at least one slot always remains free for the
/// background thread, breaking any potential deadlock.
///
/// These are the DEFAULT values. RING_BUFFER_COUNT env-var overrides the
/// runtime ring buffer; the bridge derives max_tx_rows = runtime_size - 1
/// to maintain the invariant regardless of env-var value.
pub const MemoryBounds = struct {
    pub const ring_buffer_capacity: usize = Buffers.default_ring_buffer_count;
    pub const max_rows_per_transaction: usize = ring_buffer_capacity - 1;
};

/// Runtime configuration combining compile-time defaults with CLI arguments and environment variables
/// This struct should be passed to modules instead of having them import config.zig directly
/// Delta-generation producer (NOTES.md §1.13). Enabled by GENERATION_RULES.
pub const Generations = struct {
    pub const default_cadence_seconds: u64 = 600;
    pub const min_cadence_seconds: u64 = 5;
    pub const max_cadence_seconds: u64 = 86_400;
    /// Generations kept per (tenant, table) — the delta chain depth k. Coupled to the
    /// sweeper by the correctness inequality: sweeper retention ≥ k × cadence.
    pub const default_chain_depth: u32 = 6;
    /// §10gq: a generation the chain no longer names keeps its OBJECTS this long, because
    /// a client may be reading them — a 17M-row seed runs about 190 s while, under a
    /// firehose, a background full replaced the last one every ~45 s. One retired window
    /// per pair is kept, so the cost is one full and its deltas.
    pub const default_retire_grace_seconds: u64 = 600;
    /// §10gq: the storage bound on the above, counted in retirements (so, in fulls). Four
    /// covers a seed several times over at a sane cadence; under a firehose that replaces
    /// its full every few seconds, this is what binds, and that is deliberate — the disk
    /// filled when only the grace did.
    pub const default_retire_windows: u32 = 4;
    /// §10gt: how often a checkpoint is cut — the incremental chain's middle level, built
    /// in the background like a full. It must stay well inside the sweeper's tombstone
    /// retention: a checkpoint is complete only while no tombstone inside its window can
    /// have been reaped (the producer refuses one whose window reaches past it).
    pub const default_checkpoint_seconds: u64 = 1800;
    /// §10gu: below this many rows a table is not checkpointed at all. A checkpoint exists
    /// to spare a returning client the BASE; when the base itself is small the client
    /// applies it in a moment, and the checkpoint costs an object, a manifest entry and a
    /// lane slot for nothing. Measured: the single-row `zebridge_gc_watermark` was getting
    /// a 153-byte checkpoint every cadence.
    ///
    /// ⚠️ On a guarded table the row count is the collector's ESTIMATE (§10gl skips the
    /// exact count there), and that estimate is zero until the table has been analysed —
    /// so a freshly loaded table cuts no checkpoint for its first minutes. Harmless (a
    /// young table's full is cheap, which is this rule's whole premise) but surprising:
    /// `incremental.py` waited three minutes for a checkpoint that was never coming.
    pub const min_checkpoint_rows: i64 = 100_000;
    /// §10gw: rebuild the base when the checkpoints since it weigh more than this percent
    /// of it. Past that a returning client would apply more bytes walking the chain than
    /// reloading the table, which is the only reason a base is ever rebuilt once the
    /// generation count stops deciding.
    pub const default_base_rebuild_percent: u32 = 100;
    /// §10ge: a full owed only to the depth rotation waits while its pair's stream is
    /// short of time, but no longer than `depth × full_defer_factor` generations after
    /// the last full: the chain a returning client applies stays bounded.
    pub const full_defer_factor: u32 = 4;
    /// §10ev: builders per tick. One is the sequential producer; more build pairs in
    /// parallel, each on its own connections — a tick then lasts as long as its
    /// longest build. Memory follows: every builder holds one build's rows.
    pub const default_workers: u32 = 1;
    pub const max_workers: u32 = 32;
    // The KV bucket and per-tenant object-bucket prefix live in grammar.json
    // (`"generations": {kv, bucket_prefix}`) — one file, three readers, same as every
    // other wire name. Only pacing stays here.
};

/// What the bridge asks JetStream to keep on every CDC stream (Nats.default_cdc_*),
/// applied at creation AND reconciled onto streams that already exist.
pub const StreamLimits = struct {
    max_age_seconds: u64,
    max_bytes: i64,
    max_msgs: i64,
};

pub const RuntimeConfig = struct {
    // HTTP
    http_port: u16,

    /// `DATABASE_READER_URL` — the read/replication connection, credentials and all.
    ///
    /// Required, with **no fallback to PG_HOST/PG_USER/PG_PASSWORD**. Those name the
    /// superuser `bridge-init` uses to create roles; they live in the same environment,
    /// and while the bridge accepted them a missing or misspelled DATABASE_READER_URL meant
    /// connecting as `postgres` and looking perfectly healthy. `sslmode` belongs in the
    /// URL's query string, where it stays a stated decision rather than whatever libpq's
    /// `prefer` happens to negotiate.
    db_url: []const u8,
    /// `DATABASE_WRITER_URL` — the ingress connection, under its own role.
    ///
    /// Null means "no writer configured": the mutation listener does not start, rather
    /// than quietly falling back to the read role. Falling back would mean the ingress
    /// path silently runs with replication rights — the exact privilege the split
    /// exists to avoid. That role also has no table privileges until a DBA opens one
    /// (`zebridge_grant_edge_writes`).
    pg_writer_url: ?[]const u8,

    // PostgreSQL replication
    slot_name: []const u8,
    publication_name: []const u8,
    generation_cadence_seconds: u64 = Generations.default_cadence_seconds,
    confirm_hold_ms: u64 = Nats.default_confirm_hold_ms,
    generation_chain_depth: u32 = Generations.default_chain_depth,
    generation_workers: u32 = Generations.default_workers,
    /// §10ge: GENERATION_DEFER_FULLS (default on) — defer the depth rotation's full
    /// while the stream's time margin is under three of that pair's full builds.
    generation_defer_fulls: bool = true,
    /// §10gf: GENERATION_ASYNC_FULLS (default on) — build the depth rotation's full in
    /// a background lane while deltas keep cutting, and attach it behind them.
    generation_async_fulls: bool = true,
    /// §10gq: seconds a retired generation's objects stay in the store (GENERATION_RETIRE_GRACE_SECONDS).
    generation_retire_grace_seconds: u64 = Generations.default_retire_grace_seconds,
    /// §10gq: retirements kept at most (GENERATION_RETIRE_WINDOWS).
    generation_retire_windows: u32 = Generations.default_retire_windows,
    /// §10gt: seconds between checkpoints (GENERATION_CHECKPOINT_SECONDS); 0 disables them.
    generation_checkpoint_seconds: u64 = Generations.default_checkpoint_seconds,
    /// §10gw: GENERATION_BASE_REBUILD_PERCENT.
    generation_base_rebuild_percent: u32 = Generations.default_base_rebuild_percent,
    /// §10fk: the mutation ingress rate limit, writes per second per principal (and
    /// per tenant); 0 is off. `mutation_rate_burst` is the bucket's size — what a
    /// client may send at once after a quiet spell; 0 means one second's worth.
    mutation_rate_per_principal: u32 = 0,
    mutation_rate_burst: u32 = 0,
    /// §10cs: ZB_INGRESS_LANES, parallel mutation listeners on the one durable (1 to
    /// Nats.max_ingress_lanes). Each holds one PostgreSQL writer connection and one NATS
    /// connection; the writer role's CONNECTION LIMIT must fit them (preflight warns).
    ingress_lanes: u32 = Nats.max_ingress_lanes,
    /// CDC stream retention (StreamLimits, §10eg); the age defaults to three cadences.
    cdc_max_age_seconds: u64 = Nats.default_cdc_max_age_cadences * Generations.default_cadence_seconds,
    cdc_max_bytes: i64 = @intCast(Nats.default_cdc_max_bytes),
    /// READINGS_MAX_AGE_SECONDS / READINGS_MAX_BYTES: each tenant's readings stream.
    readings_max_age_seconds: u64 = Nats.default_readings_max_age_seconds,
    readings_max_bytes: i64 = @intCast(Nats.default_readings_max_bytes),
    cdc_max_msgs: i64 = @intCast(Nats.default_cdc_max_msgs),
    fleet_poll_seconds: u64 = Fleet.default_poll_seconds,
    fleet_ttl_seconds: u64 = Fleet.default_ttl_seconds,
    slot_inventory_seconds: u64 = WalMonitor.default_slot_inventory_seconds,
    /// Master switch: derive-and-produce for every published table. GENERATION_RULES
    /// alone also enables the producer, as a RESTRICTION (probes, dev subsets).
    generations_enabled: bool = false,

    /// Every wire name, read from grammar.json at startup. Carried on RuntimeConfig
    /// because that is already threaded to each component that publishes or subscribes,
    /// which is what keeps one file the single source for the bridge, `nats-init` and
    /// the clients alike.
    topology: Topo.Topology,

    // NATS
    /// `nats://[user:pass@]host[:port]` — the only address input. Optional here only
    /// because `defaults()` predates parsing; `args.zig` always fills it in.
    nats_url: ?[]const u8,
    nats_seed: ?[]const u8, // Optional NKey Seed
    nats_creds: ?[]const u8, // Optional .creds path (operator/JWT mode; wins over the seed)
    nats_tls_ca: ?[]const u8 = null, // NATS_TLS_CA, for a tls:// URL (null = system trust store)
    nats_tls_cert: ?[]const u8 = null, // NATS_TLS_CERT, client certificate (mTLS)
    nats_tls_key: ?[]const u8 = null, // NATS_TLS_KEY
    nats_tls_server_name: ?[]const u8 = null, // NATS_TLS_SERVER_NAME, when the dialed host differs
    nats_js_domain: ?[]const u8 = null, // NATS_JS_DOMAIN, a JetStream domain reached across a leaf link

    // Batch settings
    batch_max_events: usize,
    batch_max_wait_ms: i64,
    batch_max_payload_bytes: usize,
    batch_ring_buffer_size: usize,

    /// Refuse to start when any published table has no primary key (STRICT_TABLES).
    strict_tables: bool,

    // Publish retry budget (see Retry section for the rationale)
    publish_max_retries: u32,
    publish_backoff_ms: u64,
    publish_max_backoff_ms: u64,

    // Buffer settings
    event_data_buffer_log2: u6,
    /// The ceiling `event_data_buffer_log2` (`BASE_BUF`) may not exceed for *this*
    /// instance — `Buffers.default_max_event_data_buffer_log2` unless `BASE_BUF_MAX`
    /// raised it. Threaded through so batch_publisher.zig's startup validation checks
    /// against the same number args.zig's clamp already enforced, rather than a second,
    /// independently-hardcoded ceiling that could disagree with it.
    event_data_buffer_max_log2: u6,

    /// `MAX_COLUMNS`, as parsed by args.zig — `null` means "not set, auto-detect at
    /// boot from the publication's actual tables" (see `bridge.zig`'s
    /// `resolveMaxColumns`, which needs a PG connection args.zig doesn't have).
    /// Non-null is an explicit operator override, already clamped to
    /// `[Batch.min_columns, Batch.absolute_max_columns]`.
    ///
    /// This field is never mutated after `parseArgs` — the value `BatchPublisher.init`
    /// actually allocates for is `main`'s locally-resolved `resolved_max_columns`,
    /// threaded through as its own parameter rather than written back here, so a
    /// reader never has to wonder whether this field means "what was configured" or
    /// "what got decided."
    max_columns_override: ?u16,

    /// Create default runtime configuration from compile-time constants
    /// Note: PostgreSQL connection fields are set to defaults that should be overridden from environment
    pub fn defaults() RuntimeConfig {
        return .{
            .http_port = Http.default_port,
            // Not a usable connection on purpose: `parseArgs` requires DATABASE_READER_URL and
            // fails without it, so nothing should ever reach a default here.
            .db_url = "",
            .pg_writer_url = null,
            // Unusable on purpose, like `db_url` above: `parseArgs` overwrites both
            // and refuses to return when either name is unset, so nothing reaches these.
            .slot_name = "",
            .publication_name = "",
            // Always replaced in `main` immediately after parseArgs. Safe as a default
            // only because a test asserts `for_tests` equals the repository's own
            // grammar.json, so the two cannot drift.
            .topology = Topo.Topology.for_tests,
            .nats_url = Nats.default_url,
            .nats_seed = null,
            .nats_creds = null,
            .batch_max_events = Batch.max_events,
            .batch_max_wait_ms = Batch.max_age_ms,
            .batch_max_payload_bytes = Batch.max_payload_bytes,
            .batch_ring_buffer_size = Buffers.default_ring_buffer_count,
            .strict_tables = false,
            .publish_max_retries = Retry.publish_max_retries,
            .publish_backoff_ms = Retry.publish_backoff_ms,
            .publish_max_backoff_ms = Retry.publish_max_backoff_ms,
            .event_data_buffer_log2 = Buffers.default_event_data_buffer_log2,
            .event_data_buffer_max_log2 = Buffers.default_max_event_data_buffer_log2,
            .max_columns_override = null,
        };
    }

    // No deinit: every string here is either a compile-time default or a slice
    // borrowed from argv/environ, all of which outlive the process. See parseArgs.
};

/// Resolve the runtime log level from `LOG_LEVEL`.
///
/// Takes the environ from `std.process.Init` rather than calling `std.c.getenv`, so it
/// reads the same block as every other setting (see args.zig) instead of a second,
/// libc-dependent path.
///
/// Deliberately silent: this runs *before* the caller has assigned the level it
/// returns, so anything it logged at debug would be filtered by the level still in
/// effect — which is exactly why the old "Level---------->" line never appeared. The
/// caller logs the outcome after applying it. An unrecognised value is worth a warning
/// though: `warn` passes the default filter, and silently running at info when you
/// asked for debug is the confusing case.
pub fn getDefaultLogLevel(init: *const std.process.Init) std.log.Level {
    const raw = init.minimal.environ.getPosix("LOG_LEVEL") orelse return .info;

    // Both spellings of the two ambiguous levels are accepted on purpose. Zig names the
    // enum tags `.warn` and `.err`, but `std.log` *prints* "warning" and "error" — so
    // the obvious thing to type is whatever you last saw in the log, and being strict
    // here would reject it. This is the one place the two vocabularies meet.
    if (std.mem.eql(u8, raw, "debug")) return .debug;
    if (std.mem.eql(u8, raw, "info")) return .info;
    if (std.mem.eql(u8, raw, "warn") or std.mem.eql(u8, raw, "warning")) return .warn;
    if (std.mem.eql(u8, raw, "err") or std.mem.eql(u8, raw, "error")) return .err;

    log.warn("LOG_LEVEL='{s}' is not one of debug|info|warn(ing)|err(or) — using info", .{raw});
    return .info;
}

// ─── Nats.Endpoint ──────────────────────────────────────────────────────────────
//
// One resolution rule for the whole process. These are regression tests for a real
// split-brain: NATS_HOST=nats-server beside a working NATS_URL made ingress dial a
// name that resolves only inside compose while CDC and snapshots ran fine.

test "Endpoint.parseUrl: host and port" {
    const ep = try Nats.Endpoint.parseUrl("nats://10.0.0.4:5222");
    try std.testing.expectEqualStrings("10.0.0.4", ep.host);
    try std.testing.expectEqual(@as(u16, 5222), ep.port);
    try std.testing.expect(ep.user == null);
}

test "Endpoint.parseUrl: no port falls back to the default" {
    const ep = try Nats.Endpoint.parseUrl("nats://nats-server");
    try std.testing.expectEqualStrings("nats-server", ep.host);
    try std.testing.expectEqual(@as(u16, Nats.default_port), ep.port);
}

test "Endpoint.parseUrl: credentials are kept" {
    // Dropping these leaves the client waiting forever against a server that requires
    // authorization, with no error surfaced anywhere.
    const ep = try Nats.Endpoint.parseUrl("nats://alice:s3cret@host:4222");
    try std.testing.expectEqualStrings("alice", ep.user.?);
    try std.testing.expectEqualStrings("s3cret", ep.pass.?);
    try std.testing.expectEqualStrings("host", ep.host);
    try std.testing.expectEqual(@as(u16, 4222), ep.port);
}

test "Endpoint.parseUrl: a password may contain '@'" {
    // Split on the rightmost '@', or the host becomes a fragment of the password.
    const ep = try Nats.Endpoint.parseUrl("nats://bob:p@ss@10.1.2.3:4222");
    try std.testing.expectEqualStrings("bob", ep.user.?);
    try std.testing.expectEqualStrings("p@ss", ep.pass.?);
    try std.testing.expectEqualStrings("10.1.2.3", ep.host);
}

test "Endpoint.parseUrl: a trailing path is not part of the address" {
    const ep = try Nats.Endpoint.parseUrl("nats://host:4222/");
    try std.testing.expectEqualStrings("host", ep.host);
    try std.testing.expectEqual(@as(u16, 4222), ep.port);
}

test "Endpoint.parseUrl: rejects what it cannot resolve" {
    try std.testing.expectError(error.MissingScheme, Nats.Endpoint.parseUrl("127.0.0.1:4222"));
    try std.testing.expectError(error.MissingScheme, Nats.Endpoint.parseUrl("https://host:4222"));
    try std.testing.expectError(error.BadPort, Nats.Endpoint.parseUrl("nats://host:not-a-port"));
    // a cluster: the first server is the address, the others are dialed too, each checked
    const many = try Nats.Endpoint.parseUrl("nats://127.0.0.1:4222, nats://b.example:4222,nats://c.example:4223");
    try std.testing.expectEqualStrings("127.0.0.1", many.host);
    const dial = try many.dialUrl(std.testing.allocator);
    defer std.testing.allocator.free(dial);
    try std.testing.expectEqualStrings("nats://127.0.0.1:4222,nats://b.example:4222,nats://c.example:4223", dial);
    try std.testing.expectError(error.BadPort, Nats.Endpoint.parseUrl("nats://a:4222,nats://b:port"));
    try std.testing.expectError(error.MissingScheme, Nats.Endpoint.parseUrl("nats://a:4222,b:4222"));
}

test "Endpoint.parseUrl: tls:// is TLS, nats:// is not, and the dial URL keeps the scheme (§10fz)" {
    const secure = try Nats.Endpoint.parseUrl("tls://bob:pw@nats.example.com:4222");
    try std.testing.expect(secure.tls);
    try std.testing.expectEqualStrings("nats.example.com", secure.host);
    try std.testing.expectEqualStrings("bob", secure.user.?);
    const plain = try Nats.Endpoint.parseUrl("nats://127.0.0.1:4222");
    try std.testing.expect(!plain.tls);
    const a = std.testing.allocator;
    const url_tls = try secure.dialUrl(a);
    defer a.free(url_tls);
    try std.testing.expectEqualStrings("tls://nats.example.com:4222", url_tls);
    const url_plain = try plain.dialUrl(a);
    defer a.free(url_plain);
    try std.testing.expectEqualStrings("nats://127.0.0.1:4222", url_plain);
}

test "Endpoint.resolve: the URL is the address" {
    var rc = RuntimeConfig.defaults();
    rc.nats_url = "nats://10.9.8.7:5222";

    const ep = try Nats.Endpoint.resolve(&rc);
    try std.testing.expectEqualStrings("10.9.8.7", ep.host);
    try std.testing.expectEqual(@as(u16, 5222), ep.port);
}

test "Endpoint.resolve: no URL falls back to the compiled default, not to a second variable" {
    var rc = RuntimeConfig.defaults();
    rc.nats_url = null;

    const ep = try Nats.Endpoint.resolve(&rc);
    try std.testing.expectEqualStrings(Nats.default_host, ep.host);
    try std.testing.expectEqual(@as(u16, Nats.default_port), ep.port);
}

test "Endpoint.resolve: the seed rides along, never through the URL" {
    var rc = RuntimeConfig.defaults();
    rc.nats_seed = "SUAxxxx";
    const ep = try Nats.Endpoint.resolve(&rc);
    try std.testing.expectEqualStrings("SUAxxxx", ep.seed.?);
}
