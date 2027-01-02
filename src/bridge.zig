//! Bridge application that streams PostgreSQL CDC events to NATS JetStream using pgoutput format
const std = @import("std");
const replicas = @import("replicas.zig");
const builtin = @import("builtin");
const posix = std.posix;
const Config = @import("config.zig");
const wal_stream = @import("wal_stream.zig");
const pgoutput = @import("pgoutput.zig");
const nats_publisher = @import("nats_publisher.zig");
const batch_publisher = @import("batch_publisher.zig");
const ConfirmGate = @import("confirm_gate.zig").ConfirmGate;
const event_processor = @import("event_processor.zig");
const replication_setup = @import("replication_setup.zig");
const msgpack = @import("msgpack");
const http_server = @import("http_server.zig");
const metrics_mod = @import("metrics.zig");
const pg_health = @import("pg_health.zig");
const wal_monitor = @import("wal_monitor.zig");
const fleet_monitor = @import("fleet_monitor.zig");
const pg_conn = @import("pg_conn.zig");
const args = @import("args.zig");
const nkey_gen = @import("nkey_gen.zig");
const nats_init = @import("nats_init.zig");
const init_sql = @import("init_sql.zig");
const admin_invite = @import("admin_invite.zig");
const demo_invites = @import("demo_invites.zig");
const admin_revoke = @import("admin_revoke.zig");
const admin_slots = @import("admin_slots.zig");
const hot_streams = @import("hot_streams.zig");
const publication_mod = @import("publication.zig");
const catalogue = @import("catalogue.zig");
const generation_producer = @import("generation_producer.zig");
const mutation_listener = @import("mutation_listener.zig");
const mutation_admission = @import("mutation_admission.zig");
const receipts = @import("receipts.zig");

const rate_limit = @import("rate_limit.zig");
const catalog_epoch_mod = @import("catalog_epoch.zig");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;
const utils = @import("utils.zig");
const preflight = @import("preflight.zig");
const refused_tables = @import("refused_tables.zig");
const drops_mod = @import("drops.zig");
const ident_limits = @import("limits.zig");
const rls_guard = @import("rls_guard.zig");
const writer_rls = @import("writer_rls.zig");
const writable_tables = @import("writable_tables.zig");
const type_registry = @import("type_registry.zig");
const topology_mod = @import("topology.zig");
const diagnose_live = @import("diagnose_live.zig");

// Force test discovery for imported modules.
// Zig only collects tests from files the root actually references, so every module
// carrying `test` blocks must be listed here or its tests silently never run.
comptime {
    _ = @import("ack_limit.zig");
    _ = @import("confirm_gate.zig");
    _ = @import("admin_invite.zig");
    _ = @import("demo_invites.zig");
    _ = @import("http_respond.zig");
    _ = @import("jwt_mint.zig");
    _ = @import("admin_revoke.zig");
    _ = @import("array.zig");
    _ = @import("batch_publisher.zig");
    _ = @import("config.zig");
    _ = @import("encoder.zig");
    _ = @import("event_processor.zig");
    _ = @import("numeric.zig");
    _ = @import("mutation_listener.zig");
    _ = @import("mutation_admission.zig");
    _ = @import("nats_init.zig");
    _ = @import("rate_limit.zig");
    _ = @import("pg_conn.zig");
    _ = @import("pgoutput.zig");
    _ = @import("publication.zig");
    _ = @import("preflight.zig");
    _ = @import("refused_tables.zig");
    _ = @import("catalog_epoch.zig");
    _ = @import("type_registry.zig");
    _ = @import("schema_mapper.zig");
    _ = @import("spsc_queue.zig");
    _ = @import("topology.zig");
}

pub const log = std.log.scoped(.bridge);

var runtime_log_level: std.log.Level = .info;

pub const std_options = std.Options{
    .log_level = .debug, // Compile all logs, filter at runtime
    .logFn = customLogFn,
};

pub fn customLogFn(
    comptime message_level: std.log.Level,
    comptime scope: @TypeOf(.EnumLiteral),
    comptime format: []const u8,
    fmt_args: anytype,
) void {
    if (@intFromEnum(message_level) > @intFromEnum(runtime_log_level)) return;
    std.log.defaultLog(message_level, scope, format, fmt_args);
}

// Double-check the pipeline invariant before spinning up threads.
// ring_buffer_capacity > max_rows_per_transaction must hold; if it doesn't,
// a single large transaction can exhaust every free slot before .commit lands,
// causing acquireAndFillSlot to spin forever (background thread starved).
comptime {
    if (Config.MemoryBounds.ring_buffer_capacity <= Config.MemoryBounds.max_rows_per_transaction) {
        @compileError("Deadlock risk: ring_buffer_capacity must be strictly greater than max_rows_per_transaction.");
    }
}

// Global flag for graceful shutdown (shared with HTTP server)
var should_stop = std.atomic.Value(bool).init(false);

/// Raised when a worker thread stops the bridge because of a configuration fault, as
/// opposed to Ctrl+C. Only the exit code distinguishes the two for whatever
/// supervises this process, and "misconfigured" must not look like "finished".
var boot_fatal = std.atomic.Value(bool).init(false);
/// Raised by the WAL monitor when PostgreSQL refuses a connection with "the database
/// system is shutting down"; consumed by the replication loop's step-aside (§10cd).
var pg_shutting_down = std.atomic.Value(bool).init(false);

// Derive signal handler parameter type from posix.Sigaction.
// On macOS Zig 0.16 the handler takes an anonymous enum(u32), not c_int.
const sig_num_t = blk: {
    const opt_ptr = @typeInfo(@FieldType(@FieldType(posix.Sigaction, "handler"), "handler")).optional.child;
    break :blk @typeInfo(@typeInfo(opt_ptr).pointer.child).@"fn".param_types[0].?;
};

fn handleShutdown(_: sig_num_t) callconv(.c) void {
    should_stop.store(true, .seq_cst);
}

/// Initialize and verify PostgreSQL replication setup
/// Returns the monitored tables from the publication
fn initReplication(
    allocator: std.mem.Allocator,
    pg_config: *pg_conn.PgConf,
    slot_name: [:0]const u8,
    pub_name: [:0]const u8,
) !replication_setup.ReplicationContext {
    log.info("Initializing PostgreSQL replication...", .{});
    return try replication_setup.init(
        allocator,
        pg_config,
        slot_name,
        pub_name,
    );
}

/// Resolve this instance's per-event column-descriptor ceiling.
///
/// `MAX_COLUMNS` (already clamped by args.zig) wins outright — set it and
/// auto-detection never runs. Otherwise: one catalog query finds the widest table
/// actually in the publication, and the result is rounded up by
/// `Config.Batch.column_headroom_rounding` so a routine `ALTER TABLE ADD COLUMN`
/// doesn't immediately need a reboot to avoid `TooManyColumns`. Anything past
/// `Config.Batch.absolute_max_columns` (PostgreSQL's own ceiling) is refused by the
/// query's own JOINs long before it could matter.
///
/// Must run after the publication exists (this queries it directly, not
/// `monitored_tables`, so it needs no "schema.table" string parsing) and before
/// `initBatchPublisher`, which allocates the columns slab this value sizes.
fn resolveMaxColumns(
    allocator: std.mem.Allocator,
    pg_config: *const pg_conn.PgConf,
    publication_name: []const u8,
    override: ?u16,
) u16 {
    if (override) |v| {
        log.info("MAX_COLUMNS={d} (explicit override)", .{v});
        return v;
    }

    var standard_config = pg_config.*;
    standard_config.replication = false;

    const conn = pg_conn.connect(allocator, standard_config) catch |err| {
        log.warn("⚠️  MAX_COLUMNS auto-detection skipped: could not connect to PostgreSQL ({any}); falling back to {d}", .{
            err,
            Config.Batch.default_max_columns,
        });
        return Config.Batch.default_max_columns;
    };
    defer c.PQfinish(conn);

    // One query, not one per table: join the publication's tables straight through
    // to pg_attribute and group by relation, so the widest table's live column count
    // comes back as a single row regardless of how many tables are published.
    const query = utils.allocPrintZ(
        allocator,
        \\SELECT COALESCE(MAX(col_count), 0) FROM (
        \\  SELECT count(*) AS col_count
        \\  FROM pg_publication_tables pt
        \\  JOIN pg_namespace ns ON ns.nspname = pt.schemaname
        \\  JOIN pg_class cl ON cl.relname = pt.tablename AND cl.relnamespace = ns.oid
        \\  JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum > 0 AND NOT a.attisdropped
        \\  WHERE pt.pubname = '{s}'
        \\  GROUP BY pt.tablename
        \\) widest;
    ,
        .{publication_name},
    ) catch {
        log.warn("⚠️  MAX_COLUMNS auto-detection skipped: out of memory building the query; falling back to {d}", .{Config.Batch.default_max_columns});
        return Config.Batch.default_max_columns;
    };
    defer allocator.free(query);

    const res = c.PQexec(conn, query.ptr);
    defer c.PQclear(res);

    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) == 0) {
        log.warn("⚠️  MAX_COLUMNS auto-detection skipped: catalog query failed ({s}); falling back to {d}", .{
            c.PQerrorMessage(conn),
            Config.Batch.default_max_columns,
        });
        return Config.Batch.default_max_columns;
    }

    const raw = std.mem.span(c.PQgetvalue(res, 0, 0));
    const widest = std.fmt.parseInt(u32, raw, 10) catch 0;

    if (widest == 0) {
        log.warn("⚠️  MAX_COLUMNS auto-detection found no published tables; falling back to {d}", .{Config.Batch.default_max_columns});
        return Config.Batch.default_max_columns;
    }

    const chunks = std.math.divCeil(u32, widest * Config.Batch.column_headroom_factor, Config.Batch.column_headroom_rounding) catch widest;
    const headroomed: u32 = chunks * Config.Batch.column_headroom_rounding;
    const clamped: u16 = @intCast(std.math.clamp(
        headroomed,
        @as(u32, Config.Batch.min_columns),
        @as(u32, Config.Batch.absolute_max_columns),
    ));

    log.info("MAX_COLUMNS={d} (auto-detected: widest monitored table has {d} columns, doubled for migration headroom, rounded up to a multiple of {d})", .{
        clamped,
        widest,
        Config.Batch.column_headroom_rounding,
    });
    return clamped;
}

/// Initialize and connect NATS publisher with metrics tracking
fn initNatsPublisher(
    allocator: std.mem.Allocator,
    metrics: *metrics_mod.Metrics,
    endpoint: Config.Nats.Endpoint,
    io: std.Io,
) !nats_publisher.Publisher {
    log.debug("Connecting to NATS JetStream...", .{});
    var publisher = try nats_publisher.Publisher.init(
        allocator,
        .{ .endpoint = endpoint },
        io,
    );
    publisher.metrics = metrics;
    publisher.stop = &should_stop;
    errdefer publisher.deinit();

    publisher.metrics = metrics;
    // NATS not up yet (a reboot, a restart under its supervisor): wait for it, with the
    // publisher's backoff, rather than exit. An exit here under systemd's default start limit
    // (5 in 10 s) left the unit failed for good once NATS was back. A wrong URL or identity
    // still ends the bridge at once.
    var wait_ms: u64 = Config.Retry.publish_backoff_ms;
    while (true) {
        publisher.connect() catch |err| {
            if (natsAwayAtBoot(err)) {
                log.warn("⏳ NATS unavailable at {s}:{d} ({s}) — waiting {d} ms before trying again", .{ endpoint.host, endpoint.port, @errorName(err), wait_ms });
                utils.sleep(wait_ms * std.time.ns_per_ms);
                wait_ms = @min(wait_ms * 2, Config.Retry.publish_max_backoff_ms);
                continue;
            }
            log.err(
                "🔴 Cannot reach NATS at {s}:{d} ({s}) — check NATS_URL. The bridge needs NATS at startup; it does not run degraded.",
                .{ endpoint.host, endpoint.port, @errorName(err) },
            );
            return err;
        };
        return publisher;
    }
}

/// A failure that passes once NATS is up (libzb `Transport.transientConnectError`).
fn natsAwayAtBoot(err: anyerror) bool {
    const transient = [_][]const u8{
        "ConnectionFailed",      "ConnectionRefused",  "ConnectionTimedOut", "Timeout",
        "NoServerAvailable",     "NetworkUnreachable", "HostUnreachable",    "NameServerFailure",
        "ConnectionResetByPeer", "BrokenPipe",
    };
    for (transient) |name| if (std.mem.eql(u8, @errorName(err), name)) return true;
    return false;
}

/// Initialize async batch publisher (does NOT start the thread - caller must call start())
/// Returns heap-allocated BatchPublisher to ensure stable memory address for flush thread
fn initBatchPublisher(
    allocator: std.mem.Allocator,
    publisher: *nats_publisher.Publisher,
    metrics: *metrics_mod.Metrics,
    runtime_config: *const Config.RuntimeConfig,
    max_columns: u16,
    hot: *hot_streams.HotStreams,
) !*batch_publisher.BatchPublisher {
    const batch_config = batch_publisher.BatchConfig{
        .max_events = runtime_config.batch_max_events,
        .max_wait_ms = runtime_config.batch_max_wait_ms,
        .max_payload_bytes = runtime_config.batch_max_payload_bytes,
        .max_retries = runtime_config.publish_max_retries,
        .backoff_ms = runtime_config.publish_backoff_ms,
        .max_backoff_ms = runtime_config.publish_max_backoff_ms,
    };

    return try batch_publisher.BatchPublisher.init(
        allocator,
        publisher,
        batch_config,
        metrics,
        runtime_config,
        max_columns,
        hot,
    );
}

/// Initialize HTTP server for health checks and metrics (does NOT start the thread)
/// The thread MUST be started after the server is at its final memory location
fn initHttpServer(
    allocator: std.mem.Allocator,
    io: std.Io,
    bind: []const u8,
    port: u16,
    should_stop_flag: *std.atomic.Value(bool),
    metrics: *metrics_mod.Metrics,
    publisher: ?*nats_publisher.Publisher,
) !http_server.Server {
    return try http_server.Server.init(
        allocator,
        io,
        bind,
        port,
        should_stop_flag,
        metrics,
        publisher,
    );
}

/// Fault build: a WAL message whose payload holds the bytes of `ZB_TEST_DECODE_FAIL` fails to
/// decode, as a parser defect would (scripts/scenarios/decode_fatal.py).
fn decodeFailInjected(payload: []const u8) bool {
    if (comptime !@import("build_options").test_faults) return false;
    const marker = std.mem.span(std.c.getenv("ZB_TEST_DECODE_FAIL") orelse return false);
    if (marker.len == 0 or std.mem.indexOf(u8, payload, marker) == null) return false;
    log.warn("ZB_TEST_DECODE_FAIL fired", .{});
    return true;
}

/// Hand a transaction's buffered slots to the background publisher.
///
/// Called at `.commit` for the whole transaction, and mid-transaction whenever the
/// scratchpad fills (NOTES.md finding 5) — which is what lets a transaction of any
/// size stream through at ring-buffer pace instead of killing the process.
fn releaseTxSlots(
    event_proc: anytype,
    tx_slots_buf: []u32,
    tx_slots_count: *usize,
) !void {
    var released: usize = 0;
    while (released < tx_slots_count.*) : (released += 1) {
        event_proc.releaseSlotToQueue(tx_slots_buf[released]) catch |err| {
            log.err("Failed to release slot to publisher: {} — discarding {d} remaining slots", .{ err, tx_slots_count.* - released });
            for (tx_slots_buf[released..tx_slots_count.*]) |s| event_proc.discardSlot(s);
            tx_slots_count.* = 0;
            return err;
        };
    }
    tx_slots_count.* = 0;
}

/// Register THIS instance's row-width budget in `zebridge_limits`.
///
/// The PostgreSQL-side width guard refuses rows the change feed could not carry.
/// Its budget used to be a single global row a human had to keep in step with
/// `BASE_BUF` — SECURITY.md called it "the one coupling to maintain by hand", and
/// it was duly forgotten the first time BASE_BUF changed: buffer 4 KB, table still
/// 16384, so Postgres would accept rows that suspend the table on the first CDC
/// touch. The budget is per INSTANCE (BASE_BUF is a per-process setting), so the
/// instance is what should write it, every boot, from the value it actually uses.
///
/// Runs over the READER connection through a SECURITY DEFINER function, which is
/// what lets a read-only deployment do this at all: the reader keeps SELECT +
/// REPLICATION and gains no write privilege on any table — only EXECUTE on one
/// function that writes rows describing this bridge.
///
/// Not fatal. A bridge that cannot register still replicates correctly; what it
/// loses is the guard's accuracy, so this warns loudly rather than refusing to boot.
/// `--diagnose`: the pre-run doctor. Returns the process exit code — 0 when a bridge
/// started right now would carry every published table, 1 when something needs fixing
/// first. Read-only by construction: it is called before the slot, the budget row, the
/// guard re-bake, and any NATS dial.
fn runDiagnose(
    allocator: std.mem.Allocator,
    pg_config: *const pg_conn.PgConf,
    pub_name: []const u8,
    slot_name: []const u8,
    event_buf: usize,
    transition_rules: *const Config.EventClassification.TransitionRules,
    sync_rules: *const Config.EventClassification.TransitionRules,
    refused: *refused_tables.Registry,
    writer_role: ?[]const u8,
    ingress_lanes: u32,
    tenant_rules: *const Config.EventClassification.TransitionRules,
    writable: *writable_tables.Registry,
    topo: *const topology_mod.Topology,
    cadence_seconds: u64,
    cdc_max_age_seconds: u64,
    chain_depth: u32,
    gc_threshold_ms: ?u64,
    checkpoint_seconds: u64,
    async_fulls: bool,
    io: std.Io,
    bridge_port: u16,
    nats_endpoint: ?Config.Nats.Endpoint,
    enrollment: ?http_server.Server.EnrollCtx,
    account_conf: ?[]const u8,
) u8 {
    var findings: usize = 0;
    log.info("🩺 DIAGNOSE: BASE_BUF gives a {d}-byte event buffer; slot '{s}', publication '{s}'. Read-only: PostgreSQL, NATS and the bridge's port are read; nothing is created or changed.", .{ event_buf, slot_name, pub_name });

    var cfg = pg_config.*;
    cfg.replication = false;
    const conn = pg_conn.connect(allocator, cfg) catch |err| {
        log.err("🔴 PostgreSQL is not reachable ({}): nothing else can be checked. Verify DATABASE_READER_URL / the POSTGRES_* variables.", .{err});
        return 1;
    };
    defer c.PQfinish(conn);

    // ── 0. is init.*.sql applied at all? ────────────────────────────────────────
    // The first-time user WITHOUT init installed is this mode's main audience, so the
    // missing template must be the headline — one finding with the exact fix — not a
    // cascade of "function does not exist" from every later probe.
    const init_q = "SELECT to_regclass('public.zebridge_catalogue') IS NOT NULL " ++
        "AND EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'zebridge_widest_row'), " ++
        "to_regclass('public.zebridge_user_tenants') IS NOT NULL " ++
        "AND EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'zebridge_guard_tenant')";
    var core_ok = false;
    var write_ok = false;
    {
        const res = c.PQexec(conn, init_q);
        defer c.PQclear(res);
        if (c.PQresultStatus(res) == c.PGRES_TUPLES_OK and c.PQntuples(res) == 1) {
            core_ok = c.PQgetvalue(res, 0, 0)[0] == 't';
            write_ok = c.PQgetvalue(res, 0, 1)[0] == 't';
        }
    }
    if (core_ok) {
        log.info("✅ init.core is applied (catalogue + width probes present)", .{});
    } else {
        findings += 1;
        log.err("🔴 init.core.sql is NOT applied: no zebridge_catalogue / width probes. Render and apply it first (scripts/render-init.sh or your migration pipeline) — every check below that depends on it is skipped, not failed.", .{});
    }
    if (write_ok) {
        log.info("✅ init.write is applied (tenant guard + user_tenants present)", .{});
    } else {
        findings += 1;
        log.err("🔴 init.write.sql is NOT applied: no write guards, no zebridge_user_tenants. Read-only replication would run, but no edge writes, no tenant mappings, no sweeper reach.", .{});
    }

    // ── 1. the publication ──────────────────────────────────────────────────────
    {
        var q_buf: [256]u8 = undefined;
        const q = std.fmt.bufPrintSentinel(&q_buf, "SELECT count(*) FROM pg_publication_tables WHERE pubname = '{s}'", .{pub_name}, 0) catch return 1;
        const res = c.PQexec(conn, q.ptr);
        defer c.PQclear(res);
        const n: usize = if (c.PQresultStatus(res) == c.PGRES_TUPLES_OK and c.PQntuples(res) == 1)
            std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(res, 0, 0)), 10) catch 0
        else
            0;
        if (n == 0) {
            findings += 1;
            log.err("🔴 publication '{s}' has no tables (or does not exist). Create it and enable tables: SELECT zebridge_enable('mytable', ...);", .{pub_name});
        } else {
            log.info("✅ publication '{s}': {d} table(s)", .{ pub_name, n });
        }
    }

    // ── 2. the boot's own per-table verdicts, verbatim ──────────────────────────
    // The same preflight the real boot runs — pk, writability trio, tenant scoping,
    // DDL pipeline — so the doctor can never drift from what the bridge will decide.
    _ = preflight.run(
        allocator,
        pg_config,
        pub_name,
        transition_rules,
        sync_rules,
        false, // never strict here: report everything, refuse nothing
        refused,
        writer_role,
        ingress_lanes,
        tenant_rules,
        event_buf,
        writable,
        topo,
    ) catch |err| {
        findings += 1;
        log.err("🔴 preflight could not run: {}", .{err});
    };
    findings += refused.count();

    // ── 2b. the writer role is bound by row-level security (writer_rls.zig) ─────
    // The boot refuses to start on any of these; here they are counted, from the
    // reader's connection, by the writer role's name.
    if (writer_role) |role| {
        if (core_ok) findings += writer_rls.check(conn, role) catch 1;
    } else log.info("ⓘ  no DATABASE_WRITER_URL: the writer role's row-level security is not checked", .{});

    // ── 3. does the stored data fit THIS buffer? ────────────────────────────────
    if (core_ok) {
        const fit = preflight.checkStoredRowsFit(allocator, conn, pub_name, event_buf);
        findings += fit.flagged;
        if (fit.widest > 0) {
            // The smallest BASE_BUF whose buffer holds the widest stored row with the
            // event envelope's overhead (measured ~78 bytes; 256 is the safe margin).
            var need: u6 = 10;
            while ((@as(usize, 1) << need) < fit.widest + 256 and need < 20) need += 1;
            log.info("📐 widest stored row across the publication: {d} bytes — minimum BASE_BUF for this data: {d} ({d}-byte buffer). Ceiling is 20 (1 MB, NATS max_payload).", .{ fit.widest, need, @as(usize, 1) << need });
        }
    } else {
        log.warn("⚠️  width scan skipped: it needs init.core's zebridge_widest_row", .{});
    }

    // ── 4. would this budget SHRINK what the slot ran with before? ──────────────
    {
        var q_buf: [256]u8 = undefined;
        const q = std.fmt.bufPrintSentinel(&q_buf, "SELECT max_row_bytes FROM public.zebridge_limits WHERE slot = '{s}'", .{slot_name}, 0) catch return 1;
        const res = c.PQexec(conn, q.ptr);
        defer c.PQclear(res);
        if (c.PQresultStatus(res) == c.PGRES_TUPLES_OK and c.PQntuples(res) == 1) {
            const prev = std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(res, 0, 0)), 10) catch 0;
            if (event_buf < prev) {
                findings += 1;
                log.err("🔴 this BASE_BUF SHRINKS the slot's budget: {d} → {d} bytes. Rows stored legally under the old budget may stop fitting (the width scan above is the authority). BASE_BUF is one-way over stored data.", .{ prev, event_buf });
            } else if (prev != 0) {
                log.info("✅ budget vs last boot: {d} → {d} bytes (no shrink)", .{ prev, event_buf });
            }
        }
    }

    // ── 5. a physical cascade into a table that keeps tombstones (§10dn) ────────
    // zebridge_enable and the DDL guard refuse this now; a database from before them
    // can still carry it, and the symptom is replicas keeping rows PostgreSQL deleted.
    if (core_ok) {
        const res = c.PQexec(conn, "SELECT cat.tbl, con.conname, con.confrelid::regclass::text FROM public.zebridge_catalogue cat " ++
            "JOIN pg_constraint con ON con.conrelid = to_regclass(format('%I.%I', 'public', cat.tbl)) " ++
            "WHERE cat.tombstone_col IS NOT NULL AND con.contype = 'f' AND con.confdeltype = 'c' ORDER BY 1, 2");
        defer c.PQclear(res);
        if (c.PQresultStatus(res) == c.PGRES_TUPLES_OK) {
            const n: usize = @intCast(c.PQntuples(res));
            for (0..n) |i| {
                findings += 1;
                log.err("🔴 '{s}' keeps tombstones, but foreign key '{s}' cascades physical deletes into it from '{s}': those deletes never reach a replica of a tombstone table. Declare it ON DELETE NO ACTION (delete children first), or enable the table without a tombstone.", .{
                    std.mem.span(c.PQgetvalue(res, @intCast(i), 0)), std.mem.span(c.PQgetvalue(res, @intCast(i), 1)), std.mem.span(c.PQgetvalue(res, @intCast(i), 2)),
                });
            }
            if (n == 0) log.info("✅ no physical cascade reaches a table that keeps tombstones", .{});
        }
    }

    // The CDC window against the chain (§10eg): a finding here, not only a warning at
    // boot — an operator who lowers the cadence or sets the age by hand should hear
    // it from the doctor, before the log line passes by under load.
    // The sweeper's inequality too (NOTES §1.13): the doctor can only check it when
    // GC_THRESHOLD_MS is in this environment, since the sweeper is a separate process.
    // §10gy: WHICH window a client's catch-up rests on, and therefore which one the
    // sweeper must outlive. With checkpoints the chain no longer promises `depth` cuts of
    // deltas: it promises a CHECKPOINT, and a checkpoint holds every delete of its window
    // only while no tombstone inside it can have been reaped. Twice the cadence, so the
    // build that follows a window still lands inside the threshold.
    const promise_s: u64 = if (checkpoint_seconds > 0) checkpoint_seconds * 2 else cadence_seconds * chain_depth;
    const promise_what: []const u8 = if (checkpoint_seconds > 0) "2 × GENERATION_CHECKPOINT_SECONDS" else "chain depth × cadence";
    if (gc_threshold_ms) |thr| {
        if (thr / 1000 < promise_s) {
            findings += 1;
            log.err("🔴 GC_THRESHOLD_MS ~{d}s is BELOW {s} = {d}s: a tombstone can be reaped inside the window the chain still ships, and a deleted row survives on every client that catches up through it. Raise the sweeper's threshold, or lower {s}.", .{ thr / 1000, promise_what, promise_s, if (checkpoint_seconds > 0) "the checkpoint cadence" else "depth × cadence" });
        } else {
            log.info("✅ sweeper window {d}s ≥ {s} {d}s", .{ thr / 1000, promise_what, promise_s });
        }
    } else {
        log.info("ℹ️ {s} = {d}s; the sweeper's GC_THRESHOLD_MS must stay above it (not in this environment — checked when it is)", .{ promise_what, promise_s });
    }

    // §10gy: the middle level only exists if the background lane can cut it. Asking for
    // checkpoints with the lane off is silent: no checkpoint is ever written, the chain
    // falls back to deltas only, and retention — which prunes by levels the moment
    // checkpoints are asked for — finds no checkpoint to prune against and keeps every
    // delta it has. A finding, not a warning: the store grows and nobody is told.
    if (checkpoint_seconds > 0 and !async_fulls) {
        findings += 1;
        log.err("🔴 GENERATION_CHECKPOINT_SECONDS is {d}s but GENERATION_ASYNC_FULLS is off: the background lane cuts checkpoints, so none is ever written, and retention keeps every delta waiting for one. Turn the lane on, or set GENERATION_CHECKPOINT_SECONDS=0.", .{checkpoint_seconds});
    }
    // A window shorter than a cut means a checkpoint is due at nearly every generation:
    // the middle level replaces the delta lane instead of standing behind it. Correct,
    // and a waste of the store.
    if (checkpoint_seconds > 0 and checkpoint_seconds < cadence_seconds * 2) {
        log.warn("⚠️ GENERATION_CHECKPOINT_SECONDS {d}s is under two cadences ({d}s): a checkpoint falls due at nearly every cut, so the deltas above it never accumulate and the middle level pays for what a delta already ships", .{ checkpoint_seconds, cadence_seconds * 2 });
    }
    if (cdc_max_age_seconds < cadence_seconds * 2) {
        findings += 1;
        log.err("🔴 CDC_MAX_AGE_SECONDS {d}s is BELOW 2 × GENERATION_CADENCE_SECONDS = {d}s: a client that falls off a stream can find a chain that predates it. Keep the age above two cadences (the default is three), or lower the cadence.", .{ cdc_max_age_seconds, cadence_seconds * 2 });
    } else {
        log.info("✅ CDC window: streams keep {d}s of events ≥ 2 × cadence {d}s", .{ cdc_max_age_seconds, cadence_seconds * 2 });
    }

    // ── 6–10. beyond this configuration: the catalogue against the tables, the slots,
    // the running bridge if any, NATS, and what a fresh client would find there.
    findings += diagnose_live.run(allocator, io, .{
        .conn = conn,
        .core_ok = core_ok,
        .write_ok = write_ok,
        .slot_name = slot_name,
        .bridge_port = bridge_port,
        .endpoint = nats_endpoint,
        .topo = topo,
        .enroll = enrollment,
        .account_conf = account_conf,
    });

    if (findings == 0) {
        log.info("🩺 DIAGNOSE: all clear. Nothing was changed.", .{});
        return 0;
    }
    log.err("🩺 DIAGNOSE: {d} finding(s) above. Nothing was changed — fix and re-run.", .{findings});
    return 1;
}

fn registerRowWidthBudget(
    allocator: std.mem.Allocator,
    pg_config: *const pg_conn.PgConf,
    slot_name: []const u8,
    pub_name: []const u8,
    max_row_bytes: usize,
    on_standby: bool,
) ?usize {
    const conninfo = pg_config.connInfo(allocator, false) catch |err| {
        log.warn("⚠️  row-width budget not registered (conninfo: {}) — the guard keeps its previous value", .{err});
        return null;
    };
    defer allocator.free(conninfo);

    const conn = c.PQconnectdb(conninfo.ptr);
    defer if (conn != null) c.PQfinish(conn);
    if (conn == null or c.PQstatus(conn) != c.CONNECTION_OK) {
        log.warn("⚠️  row-width budget not registered (no connection) — the guard keeps its previous value", .{});
        return null;
    }

    // Bound as parameters, never interpolated: a slot or publication name is
    // operator input, and this is the one place a bridge writes SQL of its own.
    var slot_buf: [256]u8 = undefined;
    var pub_buf: [256]u8 = undefined;
    var bytes_buf: [32]u8 = undefined;
    const slot_z = std.fmt.bufPrintSentinel(&slot_buf, "{s}", .{slot_name}, 0) catch return null;
    const pub_z = std.fmt.bufPrintSentinel(&pub_buf, "{s}", .{pub_name}, 0) catch return null;
    const bytes_z = std.fmt.bufPrintSentinel(&bytes_buf, "{d}", .{max_row_bytes}, 0) catch return null;
    // on_standby (§10cz): this slot lives where the primary cannot list it, so the
    // function's GC must never read its absence as "retired".
    const standby_z: [*:0]const u8 = if (on_standby) "t" else "f";
    const params = [_]?[*:0]const u8{ slot_z.ptr, pub_z.ptr, bytes_z.ptr, standby_z };

    // Second column: the EFFECTIVE budget — MIN over the instances carrying anything
    // in this publication. The ingress check below uses it so the bridge stops
    // accepting writes PostgreSQL will then refuse (measured: a 3352-byte edge write
    // passed a 4096 bridge and was rejected by a 2048 trigger — correct, but a wasted
    // round trip and a confusing log).
    // Third column: the budget THIS slot registered LAST boot, read in a CTE so it is
    // materialized BEFORE the upsert overwrites it (a bare subselect in the target list
    // has no ordering guarantee against the function call). It is the memory the
    // shrink check below compares against: BASE_BUF is one-way (§13 addendum), and the
    // stored-rows scan runs ONLY when this boot's budget is smaller than that.
    const res = c.PQexecParams(
        conn,
        "WITH prev AS (SELECT max_row_bytes FROM public.zebridge_limits WHERE slot = $1) " ++
            "SELECT public.zebridge_register_limits($1, $2::name, $3::integer, $4::boolean), " ++
            "COALESCE((SELECT MIN(max_row_bytes) FROM public.zebridge_limits), $3::integer), " ++
            "(SELECT max_row_bytes FROM prev)",
        4,
        null,
        &params[0],
        null,
        null,
        0,
    );
    defer if (res != null) c.PQclear(res);
    if (res == null or c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
        log.warn(
            "⚠️  row-width budget not registered: {s} — the guard keeps its previous value, so PostgreSQL may accept rows this bridge cannot carry",
            .{c.PQerrorMessage(conn)},
        );
        return null;
    }

    const n = std.mem.span(c.PQgetvalue(res, 0, 0));
    const effective = std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(res, 0, 1)), 10) catch max_row_bytes;
    // ── The shrink check (§13 addendum) ─────────────────────────────────────────
    // A budget RAISED or unchanged proves nothing about stored data and costs nothing.
    // A budget LOWERED below what this slot ran with before is the one transition that
    // can strand rows: data written legally under the old budget may no longer fit the
    // event buffer, and with the per-boot scan gone (§13) nothing would say so until
    // the first touch suspends the table under load. So the scan is revived exactly
    // here — on the rare transition that justifies its cost — and stays "reported,
    // never refused": the rows already exist, and refusing to start would turn the
    // warning into the outage it is trying to prevent.
    if (c.PQgetisnull(res, 0, 2) == 0) {
        const prev = std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(res, 0, 2)), 10) catch max_row_bytes;
        if (max_row_bytes < prev) {
            log.warn(
                "📏 row-width budget SHRANK: {d} → {d} bytes (slot '{s}'). BASE_BUF is one-way over stored data — scanning published tables for rows the new buffer cannot carry…",
                .{ prev, max_row_bytes, slot_name },
            );
            _ = preflight.checkStoredRowsFit(allocator, conn, pub_name, max_row_bytes);
        }
    }
    if (effective < max_row_bytes) {
        log.info(
            "📏 row-width budget registered: {d} bytes (slot '{s}', publication '{s}'), {s} guard(s) re-baked — ingress capped at {d}, the NARROWEST instance carrying these tables",
            .{ max_row_bytes, slot_name, pub_name, n, effective },
        );
    } else {
        log.info(
            "📏 row-width budget registered: {d} bytes (slot '{s}', publication '{s}'), {s} guard(s) re-baked",
            .{ max_row_bytes, slot_name, pub_name, n },
        );
    }
    return effective;
}

/// Connect to PostgreSQL replication stream and resume from the SLOT's position.
///
/// ⚠️ It resumes from the slot's `confirmed_flush_lsn` — the last position this
/// bridge actually acked — because `startStreaming()` takes no position and cannot
/// be told otherwise. That is the entire purpose of a persistent replication slot,
/// and the only way a restart cannot lose data.
///
/// This used to pass `pg_current_wal_lsn()` — the CURRENT WAL head — which silently
/// skipped every change committed while the bridge was down. Measured: stop the
/// bridge, `DELETE FROM memo ...`, restart → the delete never reached CDC, so every
/// replica kept the row forever while Postgres no longer had it. Silent divergence,
/// no error anywhere. Resuming from the slot instead means a restart may REPUBLISH
/// events already published (at-least-once), which is safe because the replay is kept
/// whole and in order (`EventProcessor.newSession`) and the client's applier is
/// idempotent. Duplicates are recoverable; a missing delete is not.
fn initReplicationStream(
    allocator: std.mem.Allocator,
    pg_config: *pg_conn.PgConf,
    slot_name: [:0]const u8,
    pub_name: [:0]const u8,
) !wal_stream.ReplicationStream {
    log.debug("Connecting to WAL replication stream...", .{});

    // No LSN is read here on purpose. The WAL head is not this function's business,
    // and a `current_lsn` in scope next to the START_REPLICATION call is exactly how
    // it got passed as the start position for so long. Lag belongs to wal_monitor,
    // which reports it against the slot (`confirmed_flush_lsn`) — the number that
    // actually means something — every check interval.
    var pg_stream = wal_stream.ReplicationStream.init(
        allocator,
        .{
            .pg_config = pg_config,
            .slot_name = slot_name,
            .publication_name = pub_name,
        },
    );
    errdefer pg_stream.deinit();

    try pg_stream.connect();
    try pg_stream.startStreaming();

    log.info(
        "✅ WAL replication resumed from slot '{s}' — anything it still holds replays now\n",
        .{slot_name},
    );

    return pg_stream;
}

/// The position to confirm now. The sign of life is read before the losses: a connection that broke is counted
/// before the next one gives any, so what was acknowledged before the break is never released on it.
fn releasable(gate: *ConfirmGate, publisher: *nats_publisher.Publisher, losses_seen: u32) u64 {
    const alive = if (gate.hold_ms == 0) utils.getMilliTimestamp() else publisher.aliveMs();
    return if (nats_publisher.losses() == losses_seen) gate.release(alive) else 0;
}

pub fn main(init: std.process.Init) !void {
    // Flags that REPLACE the program are answered here, from argv, before the log level
    // is even resolved: their whole output is the answer, and a boot line on stderr is
    // noise in something meant to be piped. `--gen-nkey` reads no config at all — the
    // CPU warning below, on a host with LOG_LEVEL=debug, was pure noise in front of two
    // KEY=value lines.
    if (args.earlyExit(&init)) |what| switch (what) {
        .help => return args.printUsage(init.io),
        .version => return std.Io.File.stdout().writeStreamingAll(init.io, "bridge " ++ @import("build_options").version ++ "\n"),
        .limits => {
            var buf: [256]u8 = undefined;
            const text = std.fmt.bufPrint(&buf, "{{\"tenant_bytes\":{d},\"table_bytes\":{d},\"tenant_scoped_table_bytes\":{d},\"subject_buffer_bytes\":{d},\"max_prefix_bytes\":{d}}}\n", .{
                ident_limits.max_tenant_bytes, ident_limits.max_table_bytes, ident_limits.max_tenant_scoped_table_bytes, ident_limits.subject_buffer_bytes, ident_limits.max_prefix_bytes,
            }) catch return error.NoSpaceLeft;
            return std.Io.File.stdout().writeStreamingAll(init.io, text);
        },
        .gen_nkey => return nkey_gen.genNkey(init.io),
        .init_nats => return std.process.exit(nats_init.run(init.io, &init)),
        .mint_responder => return std.process.exit(nats_init.mintResponder(init.io, &init)),
        .mint_archiver => return std.process.exit(nats_init.mintArchiver(init.io, &init)),
        .mint_sensor => return std.process.exit(nats_init.mintSensor(init.io, &init)),
        .mint_leaf => return std.process.exit(nats_init.mintLeaf(init.io, &init)),
        .mutation_ingress => return std.process.exit(mutation_admission.run(&init)),
        .init_sql => return std.process.exit(init_sql.run(init.io, &init)),
        .invite => return std.process.exit(admin_invite.run(&init)),
        .demo_invites => return std.process.exit(demo_invites.run(&init)),
        .revoke => return std.process.exit(admin_revoke.run(&init)),
        .view_slots => return std.process.exit(admin_slots.run(&init, .view_all)),
        .view_slot => return std.process.exit(admin_slots.run(&init, .view_one)),
        .drop_slot => return std.process.exit(admin_slots.run(&init, .drop)),
    };

    // Assign first, then report: customLogFn filters against runtime_log_level, so a
    // line logged inside getDefaultLogLevel is judged by the level it is about to
    // replace and disappears at exactly the setting that asked to see it.
    runtime_log_level = Config.getDefaultLogLevel(&init);
    log.debug("LOG_LEVEL → runtime log level: {s}", .{@tagName(runtime_log_level)});
    replicas.load(&init) catch {
        log.err("🔴 NATS_REPLICAS must be a number from 1 to {d} (3 in a three-member cluster)", .{replicas.max});
        std.process.exit(2);
    };
    // Loud on purpose, and warn-level so it survives every filter: debug logs PER
    // EVENT from the hot path (a writev per line), measured at **4x CPU per event**
    // under burst (8.5s → 35s for 2M) — a benchmark run at debug measures the logger,
    // not the bridge. This has now been rediscovered twice via a LOG_LEVEL=debug
    // inherited from a dev shell (`.env.bridge` used to carry it); the third time
    // should cost one glance at the boot log. NOTES.md §1.13.
    if (runtime_log_level == .debug) {
        log.warn("⚠️  LOG_LEVEL=debug: per-event hot-path logging costs ~4x CPU under load — throughput numbers taken at this level are invalid", .{});
    }
    const io = init.io;
    const IS_DEBUG = builtin.mode == .debug;

    var gpa: std.heap.DebugAllocator(.{}) = .init;
    const allocator = if (IS_DEBUG) gpa.allocator() else std.heap.c_allocator;

    defer if (IS_DEBUG) {
        _ = gpa.detectLeaks();
    };

    // CDC event allocator
    // Debug: DebugAllocator is thread-safe internally in Zig 0.16
    // Release: Use c_allocator directly (arena without reset was growing infinitely)
    const event_alloc = if (IS_DEBUG)
        gpa.allocator()
    else
        std.heap.c_allocator;

    // Parse command-line arguments and build runtime config.
    // --help prints usage and exits 0; anything unparseable exits non-zero.
    // `--help` and `--gen-nkey` are already handled above, so anything unparseable here
    // is a real error: it exits non-zero, with usage on stderr.
    const parsed = try args.Args.parseArgs(&init);
    const parsed_args = parsed.args;
    var runtime_config = parsed.runtime_config;

    // Every wire name, read from disk before anything connects. A missing key stops the
    // bridge here, with the key named — the same guarantee the compile-time version gave,
    // moved to where an operator error belongs. TOPOLOGY_PATH overrides the location for
    // a deployment that does not run from the directory holding the file.
    var topology_owned = try topology_mod.loadEmbedded(allocator);
    defer topology_owned.deinit();
    runtime_config.topology = topology_owned.topology;
    const admission_filter: ?[]u8 = if (mutation_admission.enabled(&init))
        try std.fmt.allocPrint(allocator, "$ZB.{s}.>", .{runtime_config.topology.subject_mutations_prefix})
    else
        null;
    defer if (admission_filter) |filter| allocator.free(filter);
    if (admission_filter) |filter| runtime_config.topology.mutations_subject_wildcard = filter;
    log.info("Topology: built in (grammar.json embedded at compile time, §10ci)", .{});

    // Create null-terminated versions for C APIs (kept alive for entire program)
    const slot_name_z = try allocator.dupeSentinel(u8, parsed_args.slot_name, 0);
    defer allocator.free(slot_name_z);
    const pub_name_z = try allocator.dupeSentinel(u8, parsed_args.publication_name, 0);
    defer allocator.free(pub_name_z);

    log.info("▶️ Starting CDC Bridge with parameters:\n", .{});
    log.info("Publication name: \x1b[1m {s} \x1b[0m", .{parsed_args.publication_name});
    log.info("Slot name: \x1b[1m {s} \x1b[0m", .{parsed_args.slot_name});
    log.info("HTTP port: \x1b[1m {d} \x1b[0m", .{parsed_args.http_port});
    log.info("Wire format: \x1b[1m msgpack (CDC), JSON (schema) \x1b[0m — fixed, not configurable", .{});
    log.info("Streams: \x1b[1m {s}, {s} \x1b[0m (embedded grammar)", .{
        runtime_config.topology.stream_cdc,
        runtime_config.topology.stream_mutations,
    });

    // Register signal handlers for graceful shutdown
    const empty_mask = std.mem.zeroes(posix.sigset_t);
    const sigaction = posix.Sigaction{
        .handler = .{ .handler = handleShutdown },
        .mask = empty_mask,
        .flags = 0,
    };
    posix.sigaction(posix.SIG.INT, &sigaction, null); // Ctrl+C
    posix.sigaction(posix.SIG.TERM, &sigaction, null); // kill command
    log.info("👋 Press \x1b[1m Ctrl+C \x1b[0m to stop gracefully\n", .{});

    // === Initialize metrics
    var metrics = metrics_mod.Metrics.init();

    // === Start thread: HTTP server (at final memory location)
    var http_srv = try initHttpServer(
        allocator,
        io,
        parsed_args.http_bind,
        parsed_args.http_port,
        &should_stop,
        &metrics,
        null,
    );
    http_srv.account_jwt_path = init.minimal.environ.getPosix("NATS_ACCOUNT_CONF");
    // Enrollment/mint (NOTES: the JWT mint flow): armed only when the operator
    // handed over the scoped client signing seed — the bridge is a signer, not a
    // key store: no file I/O, the seed arrives like NATS_BRIDGE_NKEY_SEED always did.
    // Main-scope lifetime, main-scope release: this used to live forever, which the
    // allocator audit only reported on an early exit (the lost-slot FATAL, 2026-08-29).
    var enroll_conninfo: ?[:0]u8 = null;
    defer if (enroll_conninfo) |p| allocator.free(p);
    if (init.minimal.environ.getPosix("ZB_SIGNING_SEED")) |seed| {
        if (init.minimal.environ.getPosix("ZB_ACCOUNT_PUB")) |acct| {
            if (runtime_config.pg_writer_url) |wurl| {
                // connect_timeout, tcp_user_timeout: a hung PG must cost an enroll permit for
                // seconds, not forever — the permits are the flood bound. The keepalives
                // because these connections are kept open (writer_pool.zig).
                const base = try (pg_conn.PgConf{ .url = wurl }).connInfo(allocator, false);
                defer allocator.free(base);
                const sep: []const u8 = if (std.mem.findScalar(u8, base, '?') != null) "&" else "?";
                enroll_conninfo = try std.fmt.allocPrintSentinel(allocator, "{s}{s}connect_timeout={d}&tcp_user_timeout={d}", .{ base, sep, Config.Http.enroll_pg_connect_timeout_seconds, Config.Http.enroll_pg_tcp_user_timeout_ms }, 0);
                http_srv.enroll = .{
                    .writer_conninfo = enroll_conninfo.?,
                    .signing_seed = seed,
                    .account_pub = acct,
                    .ttl_seconds = if (init.minimal.environ.getPosix("ENROLL_JWT_TTL_SECONDS")) |v|
                        (std.fmt.parseInt(i64, v, 10) catch Config.Http.enroll_jwt_ttl_seconds)
                    else
                        Config.Http.enroll_jwt_ttl_seconds,
                    .js_domain = runtime_config.nats_js_domain,
                    .nats_url = init.minimal.environ.getPosix("ENROLL_NATS_URL"),
                    .nats_ws_url = init.minimal.environ.getPosix("ENROLL_NATS_WS_URL"),
                    .kv_tenants_subject_pattern = topology_owned.topology.kv_tenants_subject_pattern,
                };
                log.info("🎟️ enrollment endpoint armed: GET /enroll (signer: scoped client key)", .{});
            } else {
                log.warn("🎟️ ZB_SIGNING_SEED set but no DATABASE_WRITER_URL — enrollment needs the writer; endpoint stays off", .{});
            }
        }
    }

    // Start HTTP server thread AFTER http_srv is at its final memory location
    // (not under --diagnose: a dry run serves nothing and must leave no thread behind)
    if (!parsed_args.diagnose) try http_srv.start();
    defer http_srv.join();
    defer http_srv.deinit();

    // Registered *after* the joins above so it runs *before* them when a later `try`
    // fails: Zig unwinds defers in reverse registration order, and those threads only
    // leave their loops when should_stop is set. Without this, a startup failure — a
    // NATS_URL that does not resolve, say — exits into `join()` and hangs there until
    // someone presses Ctrl-C, which then prints the original error as if the user had
    // caused it. Idempotent, so one per started thread is fine.
    errdefer should_stop.store(true, .seq_cst);

    // PostgreSQL connection configuration from RuntimeConfig
    var pg_config = pg_conn.PgConf.from_runtime_config(&runtime_config);
    var writer_config = pg_conn.PgConf.writer_from_runtime_config(&runtime_config);

    // The reader may be a hot standby (§10cz): reads, preflight and the CDC slot all
    // stay there — that is the point, the decode work leaves the primary — but a
    // standby refuses every write, and the bridge records bookkeeping through the
    // reader BY DESIGN (its width budget, the refusal mirror, zebridge_generations;
    // the reader role holds EXECUTE on narrow SECURITY DEFINER setters so a read-only
    // deployment can record them). On a standby that bookkeeping goes over the
    // writer instead, which is the only way the bridge knows the primary.
    const reader_mode = pg_conn.probeReaderMode(allocator, pg_config);
    const book_config: *const pg_conn.PgConf = if (reader_mode.in_recovery) blk: {
        if (writer_config) |*wc| {
            log.info("🛰️  DATABASE_READER_URL is a STANDBY (pg_is_in_recovery): the CDC slot and every read stay on it; the width budget, refusal mirror and zebridge_generations go over DATABASE_WRITER_URL", .{});
            if (!reader_mode.hot_standby_feedback) {
                log.warn("⚠️  the standby has hot_standby_feedback=off: the primary may vacuum rows its logical slot still needs and INVALIDATE the slot — set hot_standby_feedback=on on the standby", .{});
            }
            break :blk wc;
        }
        log.err("🔴 DATABASE_READER_URL is a standby (pg_is_in_recovery) and no DATABASE_WRITER_URL is set: a standby refuses every write, so the bridge could record neither its width budget, nor refusals, nor generations. Point DATABASE_WRITER_URL at the primary.", .{});
        return error.StandbyReaderNeedsWriter;
    } else &pg_config;

    // Initialize replication: create slot + verify publication
    const own_event_buf = @as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2);

    // === Parse transition rules from environment variable
    // Format: "table1:col1,col2;table2:col3,col4"
    // Example: "users:status,kyc_level;orders:state,payment_status"
    var transition_rules = try args.Args.parseTransitionRules(allocator, &init);
    defer args.Args.deinitTransitionRules(&transition_rules, allocator);

    // THE CATALOGUE (NOTES.md, static-residue endgame; §10jz): `zebridge_catalogue` is
    // the one per-table rule source, written by zebridge_enable atomically with the
    // guards. These maps are its in-memory form: which column carries the version (and
    // tombstone, tiebreak), and which carries the tenant. No env override — the guards
    // in PostgreSQL are built from the same row, so the bridge can never disagree.
    var sync_rules: Config.EventClassification.TransitionRules = .init(allocator);
    defer args.Args.deinitTransitionRules(&sync_rules, allocator);
    var tenant_rules: Config.EventClassification.TransitionRules = .init(allocator);
    defer args.Args.deinitTransitionRules(&tenant_rules, allocator);
    var cat = catalogue.loadRules(allocator, &pg_config, &tenant_rules, &sync_rules);
    // Freed on the way out of main — topology.public_tables/tenants alias these
    // slices, and LIFO defers put this AFTER every thread join that reads them.
    defer cat.deinit(allocator);
    if (cat.available) {
        // The catalogue is authoritative for the public set, and the tenant list is
        // DATA (zebridge_user_tenants) — the grammar file no longer carries either
        // (both keys still parse, for a pre-catalogue database only).
        runtime_config.topology.public_tables = cat.publics;
        if (cat.tenants.len > 0) runtime_config.topology.tenants = cat.tenants;
    }

    // ── --diagnose: the pre-run doctor ──────────────────────────────────────────
    // Everything the boot would DECIDE, said before anything is DONE. By this point the
    // config, rules and catalogue are parsed (all reads), the budget was NOT registered
    // (guarded above), no slot exists, and NATS has not been dialled — so the exit below
    // leaves the system exactly as it was found. The checks run in the order a first
    // installation actually fails: init applied at all → publication whole → per-table
    // verdicts (the same preflight the boot runs) → does the stored data fit THIS
    // BASE_BUF, and what is the smallest one that would fit it → would this budget
    // SHRINK what the slot ran with before.
    if (parsed_args.diagnose) {
        // Local registries: the doctor forks BEFORE main's are declared, and borrowing
        // them would force this block below the HTTP server and the replication init —
        // the two boot steps a dry run exists to avoid (the first spawns a thread, the
        // second CREATES the slot when it is missing).
        var d_refused = refused_tables.Registry.init(allocator);
        defer d_refused.deinit();
        var d_writable = writable_tables.Registry.init(allocator);
        defer d_writable.deinit();
        const d_writer_role = if (runtime_config.pg_writer_url) |url| preflight.roleFromUrl(url) else null;
        const code = runDiagnose(
            allocator,
            &pg_config,
            parsed_args.publication_name,
            parsed_args.slot_name,
            own_event_buf,
            &transition_rules,
            &sync_rules,
            &d_refused,
            d_writer_role,
            runtime_config.ingress_lanes,
            &tenant_rules,
            &d_writable,
            &runtime_config.topology,
            runtime_config.generation_cadence_seconds,
            runtime_config.cdc_max_age_seconds,
            runtime_config.generation_chain_depth,
            if (init.minimal.environ.getPosix("GC_THRESHOLD_MS")) |t| (std.fmt.parseInt(u64, t, 10) catch null) else null,
            runtime_config.generation_checkpoint_seconds,
            runtime_config.generation_async_fulls,
            io,
            parsed_args.http_port,
            Config.Nats.Endpoint.resolve(&runtime_config) catch null,
            http_srv.enroll,
            init.minimal.environ.getPosix("NATS_ACCOUNT_CONF"),
        );
        std.process.exit(code);
    }

    var replication_ctx = try initReplication(
        allocator,
        &pg_config,
        slot_name_z,
        pub_name_z,
    );
    defer replication_ctx.deinit();

    // The slot exists and the publication is verified, so the registrar's GC step
    // cannot delete the rows it is about to write. Reader connection, SECURITY
    // DEFINER function — works in the read-only profile too. (The --diagnose fork
    // exits above, so a dry run never reaches this write.)
    const effective_row_budget = registerRowWidthBudget(
        allocator,
        book_config,
        slot_name_z,
        pub_name_z,
        own_event_buf,
        reader_mode.in_recovery,
    ) orelse own_event_buf;

    // Shared between preflight (boot) and the DDL path (runtime): both decide a table
    // has no primary key, and the mutation path must honour either verdict.
    var refused = refused_tables.Registry.init(allocator);
    defer refused.deinit();
    // Rows dropped before publication, by table and reason (drops.zig): /metrics, /status, /dropped.
    var drops_reg = drops_mod.Registry{};
    // The pairs the generation producer is not publishing because the reader's row-level
    // security may hide rows (rls_guard.zig); rendered on /metrics.
    var rls_blocked = rls_guard.Registry.init(allocator);
    defer rls_blocked.deinit();
    http_srv.rls = &rls_blocked;
    // The psql mirror (§10cf, its own table since §10cy): every refusal transition
    // is projected into zebridge_suspensions — set BEFORE preflight so boot
    // refusals are written too. And cleared wholesale first: the registry is memory,
    // a restart forgot everything, and a surviving `true` would lie the other way.
    refused.pg_config = book_config;
    {
        const conninfo = pg_config.connInfo(allocator, false) catch null;
        if (conninfo) |ci| {
            defer allocator.free(ci);
            const conn = c.PQconnectdb(ci.ptr);
            defer if (conn != null) c.PQfinish(conn);
            if (conn != null and c.PQstatus(conn) == c.CONNECTION_OK) {
                // §10dh, BEFORE the wipe: a table suspended for `too_many_columns` or
                // `row_too_large` was being followed, and every row written while it
                // was suspended was dropped. This boot may lift it (MAX_COLUMNS
                // re-detects, a BASE_BUF was raised) with no memory of the drops, so
                // the re-seed is asked for here, for those two reasons only — a table
                // refused for no key or no subject was never followed, and has
                // nothing to re-seed.
                const spanned = c.PQexec(conn, "SELECT tbl, reason FROM public.zebridge_suspensions WHERE reason IN ('too_many_columns', 'row_too_large') ORDER BY tbl");
                // Read BEFORE the wipe, act AFTER it: a refusal raised below writes its
                // own row, and the wipe must not take that row with the stale ones.
                {
                    const res = c.PQexec(conn, "SELECT public.zebridge_clear_suspensions()");
                    c.PQclear(res);
                }
                if (c.PQresultStatus(spanned) == c.PGRES_TUPLES_OK) {
                    const n: usize = @intCast(c.PQntuples(spanned));
                    for (0..n) |i| {
                        const tbl = std.mem.span(c.PQgetvalue(spanned, @intCast(i), 0));
                        const reason = std.mem.span(c.PQgetvalue(spanned, @intCast(i), 1));
                        // §10dk: a `row_too_large` inherited across a restart is MEASURED
                        // again before it is forgotten — the row is still there, and a
                        // registry that is memory would otherwise lift it in silence and
                        // suspend again at that row's next event.
                        if (std.mem.eql(u8, reason, "row_too_large")) {
                            const tbl_z = allocator.dupeSentinel(u8, tbl, 0) catch continue;
                            defer allocator.free(tbl_z);
                            const params = [_]?[*:0]const u8{tbl_z.ptr};
                            const wr = c.PQexecParams(conn, "SELECT COALESCE(public.zebridge_widest_row(to_regclass(format('%I.%I', 'public', $1::text))), 0)::text", 1, null, &params[0], null, null, 0);
                            defer c.PQclear(wr);
                            if (c.PQresultStatus(wr) != c.PGRES_TUPLES_OK) {
                                log.warn("⚠️  '{s}': could not measure its widest row ({s}) — treating the inherited suspension as lifted", .{ tbl, c.PQerrorMessage(conn) });
                            }
                            const widest: usize = if (c.PQresultStatus(wr) == c.PGRES_TUPLES_OK and c.PQntuples(wr) > 0)
                                std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(wr, 0, 0)), 10) catch 0
                            else
                                0;
                            log.info("📏 '{s}': widest row {d} bytes against an event buffer of {d}", .{ tbl, widest, own_event_buf });
                            if (widest > own_event_buf) {
                                log.warn("⚠️  '{s}' was suspended (row_too_large) when the last bridge stopped and its widest row ({d} bytes) still exceeds this event buffer ({d}) — suspended again, not lifted", .{ tbl, widest, own_event_buf });
                                refused.refuse(tbl, .row_too_large) catch {};
                                continue;
                            }
                        }
                        log.info("🧬 '{s}' was suspended ({s}) when the last bridge stopped (events dropped meanwhile) — asking for a re-seed before this boot lifts it", .{ tbl, reason });
                        refused.reseedAfterLift(tbl, null);
                    }
                }
                c.PQclear(spanned);
            }
        }
    }

    // Shared the same way, for the opposite fact: whether a table accepts edge writes
    // at all (NOTES.md §1.11). Preflight computes it; `EventProcessor.appendWriteContract`
    // reads it back when building each table's schema payload.
    var writable = writable_tables.Registry.init(allocator);
    defer writable.deinit();

    // The catalogue, live (§10bj): re-read on every `zebridge_catalogue` row the WAL
    // carries, from the replication loop — the only thread that reads the rule maps.
    var live_catalogue = LiveCatalogue{
        .allocator = allocator,
        .pg_config = &pg_config,
        .tenant_rules = &tenant_rules,
        .sync_rules = &sync_rules,
        .cat = &cat,
        .topo = &runtime_config.topology,
        .refused = &refused,
        .publication_name = parsed_args.publication_name,
        .stream_limits = cdcLimits(&runtime_config),
        .readings_limits = readingsLimits(&runtime_config),
    };

    // OID → typtype for types the CDC decoder's switch does not cover. Populated from
    // DDL events and from the boot schema pass, and never invalidated: an OID outlives
    // nothing, so a stale entry describes a type that can no longer reach the wire.
    var type_registry_inst = type_registry.Registry.init(allocator);
    defer type_registry_inst.deinit();

    // The writer's grants are the authoritative statement of which tables are meant to
    // accept edge writes. Null when ingress is unconfigured, which makes every grant
    // check a correct false. Shared with `EventProcessor` below, so a table that
    // appears after boot is checked against the same role preflight used.
    const writer_role = if (runtime_config.pg_writer_url) |url| preflight.roleFromUrl(url) else null;

    // Validate the publication before any thread exists. Preflight only needs Postgres,
    // and under STRICT_TABLES it returns an error — bailing out after the worker threads
    // start would unwind into `defer join()` on threads nobody signalled, hanging the
    // process instead of exiting it.
    const preflight_summary = preflight.run(
        allocator,
        &pg_config,
        parsed_args.publication_name,
        &transition_rules,
        &sync_rules,
        runtime_config.strict_tables,
        &refused,
        writer_role,
        runtime_config.ingress_lanes,
        &tenant_rules,
        @as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2),
        &writable,
        &runtime_config.topology,
    ) catch |err| switch (err) {
        // STRICT_TABLES asked us to stop; that verdict must reach main, not be
        // swallowed as "the check could not run". Signal first: unwinding runs
        // `defer http_srv.join()`, and that thread only leaves its accept loop when
        // should_stop is set — returning without it exits into a hang, not an exit.
        error.RefusedTables => {
            should_stop.store(true, .seq_cst);
            return err;
        },
        else => blk: {
            log.warn("⚠️  Preflight check failed to run: {}", .{err});
            break :blk preflight.Summary{};
        },
    };
    if (runtime_config.generations_enabled and generation_producer.initSqlMissing(allocator, &pg_config)) {
        log.err("🔴 FATAL: zebridge_generations has no snap_xmin: no snapshot could be built, and a new client would wait for one — apply the current `bridge --init-sql` to this database before starting this bridge", .{});
        should_stop.store(true, .seq_cst);
        return error.InitSqlOutdated;
    }
    if (preflight_summary.enroll_permits) |n| http_srv.enroll_permits.store(n, .monotonic);

    // === Start thread: WAL lag monitor
    const wal_monitor_config = wal_monitor.WalConfig{
        .pg_config = &pg_config,
        .slot_name = parsed_args.slot_name,
        .check_interval_seconds = 30,
    };
    var wal_mon = wal_monitor.WalMonitor.init(
        allocator,
        &metrics,
        wal_monitor_config,
        &should_stop,
    );
    // §10db: the slot inventory — every slot on the reader's server, for /metrics.
    var slot_registry = wal_monitor.SlotRegistry.init(allocator);
    defer slot_registry.deinit();
    wal_mon.config.slots = &slot_registry;
    wal_mon.config.slot_inventory_seconds = @intCast(runtime_config.slot_inventory_seconds);
    http_srv.slots = &slot_registry;
    // §10ji: PostgreSQL health and the data the bridge owns (chain, catalogue, tenants).
    var health_registry = pg_health.HealthRegistry.init(allocator);
    defer health_registry.deinit();
    wal_mon.config.health = &health_registry;
    wal_mon.config.writer_role = writer_role;
    wal_mon.config.publication = parsed_args.publication_name;
    http_srv.health = &health_registry;
    wal_mon.pg_shutting_down = &pg_shutting_down;
    try wal_mon.start();
    defer wal_mon.join();
    defer wal_mon.deinit();
    errdefer should_stop.store(true, .seq_cst);

    // === Connect to NATS JetStream
    //
    // Resolved once, here, and passed to the publisher and the
    // mutation listener alike. They used to derive it independently — see
    // `Config.Nats.Endpoint` for the split-brain that produced.
    const nats_endpoint = Config.Nats.Endpoint.resolve(&runtime_config) catch |err| {
        log.err("🔴 NATS_URL is not a usable address ({s}) — expected nats://[user:pass@]host[:port]", .{@errorName(err)});
        return err;
    };
    log.info("NATS endpoint: {s}:{d} (from {s})", .{
        nats_endpoint.host,
        nats_endpoint.port,
        if (runtime_config.nats_url != null) "NATS_URL" else "NATS_HOST",
    });

    var publisher = try initNatsPublisher(allocator, &metrics, nats_endpoint, io);
    defer publisher.deinit();

    // §10er: which streams are bursting — written by the batch publisher on every
    // publish, read by the producer's edge watch every second. Declared here because
    // the producer is built before the batch publisher.
    var hot = hot_streams.HotStreams.init(allocator, &runtime_config.topology, runtime_config.cdc_max_bytes, runtime_config.cdc_max_msgs);
    defer hot.deinit();

    // §10dc: fleet observability — the clients' heartbeats, read on their own cadence.
    var fleet_mon = fleet_monitor.FleetMonitor.init(
        allocator,
        io,
        nats_endpoint,
        &runtime_config.topology,
        &should_stop,
        runtime_config.fleet_poll_seconds,
        runtime_config.fleet_ttl_seconds,
        runtime_config.generation_cadence_seconds * 2,
    );
    defer fleet_mon.deinit();
    http_srv.fleet = &fleet_mon.registry;
    try fleet_mon.start();
    defer fleet_mon.join();

    // What the server will accept, logged once. The check that acts on it runs below,
    // just before the slab is allocated — this is the observation, that is the decision.
    //
    if (publisher.js) |*js| {
        if (nats_publisher.serverMaxPayload(js)) |max_payload| {
            log.info(
                "NATS max_payload: {d} KB (server-advertised) → CDC per-event buffer: {d} KB (BASE_BUF={d}, ceiling {d})",
                .{
                    max_payload / 1024,
                    (@as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2)) / 1024,
                    runtime_config.event_data_buffer_log2,
                    runtime_config.event_data_buffer_max_log2,
                },
            );
        } else {
            log.debug("NATS server did not advertise max_payload; cannot check it against BASE_BUF", .{});
        }
    }

    // === Boot reconciliation: the streams the catalogue implies must exist ===
    //
    // Tenants come from the DATA (zebridge_user_tenants) and the public set from the
    // catalogue, so the bridge no longer asks an init container to pre-build what it
    // can ensure itself: a missing CDC_<TENANT> stream is CREATED here
    // (modest 1G caps — JetStream reservations count against the server's storage
    // budget, the INIT_TANGO lesson; an operator can raise them), and CDC_PUBLIC's
    // subject filter is reconciled to exactly the catalogue's public tables plus the
    // open tenant. That closes the declared half of the routing hole at boot; a
    // tenant born AFTER boot keeps the dyntenant contract — whoever onboards it
    // provisions its streams before the first row.
    // A NEW slot is a NEW feed (NOTES §10bm). Before the streams are reconciled into
    // existence: the old ones are deleted, so their numbering restarts and every
    // client's stored position lands beyond last_seq — the gap rule's third shape.
    if (replication_ctx.slot_created) {
        // ⚠️ Opt-in. A new slot alone cannot tell "recovery from a lost slot" from "a
        // second bridge with its own slot on a live feed" — and the first probe bridge
        // to boot on a fresh slot wiped the shared streams under a client (measured
        // 2026-08-29). The lost-slot FATAL names the flag; without it a new slot boots
        // on the existing streams and says what that risks.
        if (init.minimal.environ.getPosix("ZB_FEED_RESTART")) |v| if (v.len > 0 and v[0] != '0') {
            restartFeed(allocator, &publisher, &runtime_config.topology, book_config);
        } else {
            log.warn("🔁 new replication slot '{s}' on existing streams (ZB_FEED_RESTART=0): if this slot REPLACES a lost one, every change since its loss is missing from the feed and clients resume past the hole — start once with ZB_FEED_RESTART=1 to restart the feed (NOTES §10bm)", .{parsed_args.slot_name});
        } else {
            log.warn("🔁 new replication slot '{s}' on existing streams: if this slot REPLACES a lost one, every change since its loss is missing from the feed and clients resume past the hole — start once with ZB_FEED_RESTART=1 to restart the feed (NOTES §10bm)", .{parsed_args.slot_name});
        }
    }
    const backlog_per_principal: i64 = if (init.minimal.environ.getPosix("MUTATION_BACKLOG_PER_PRINCIPAL")) |v|
        std.fmt.parseInt(i64, v, 10) catch 5000
    else
        5000;
    // The slot's subject buffer is sized for the longest supported tenant, table, operation and
    // suffix PLUS the grammar's subject prefix (limits.zig). A prefix beyond that would make
    // supported identifiers overflow it, so refuse to start rather than drop rows later.
    if (runtime_config.topology.subject_cdc_prefix.len > ident_limits.max_prefix_bytes) {
        log.err("🔴 the CDC subject prefix '{s}' is {d} bytes; the subject buffer holds supported identifiers only up to {d} bytes of prefix. Shorten subjects.cdc_prefix in grammar.json.", .{
            runtime_config.topology.subject_cdc_prefix, runtime_config.topology.subject_cdc_prefix.len, ident_limits.max_prefix_bytes,
        });
        return error.SubjectPrefixTooLong;
    }
    log.info("Identifier limits (bytes): tenant {d}, table {d}; CDC subject buffer {d} (the longest supported subject takes {d})", .{
        ident_limits.max_tenant_bytes, ident_limits.max_table_bytes, ident_limits.subject_buffer_bytes, ident_limits.longestCdcSubjectBytes(runtime_config.topology.subject_cdc_prefix.len),
    });

    ensureBaseTopology(allocator, &publisher, &runtime_config.topology, backlog_per_principal, if (admission_filter != null) try mutation_admission.Limits.fromEnv(&init) else null) catch |err| {
        log.err("🔴 FATAL: could not ensure the MUTATIONS / VERDICTS streams and the KV buckets ({s}) — refusing to start.", .{@errorName(err)});
        should_stop.store(true, .seq_cst);
        return err;
    };
    reconcileCdcStreams(allocator, &publisher, &runtime_config.topology, cdcLimits(&runtime_config)) catch |err| {
        log.err("🔴 FATAL: stream reconciliation failed ({s}) — refusing to start rather than FATAL under load.", .{@errorName(err)});
        should_stop.store(true, .seq_cst);
        return err;
    };
    // Not fatal: readings are beside the bridge's job, and a deployment without sensors
    // must not stop over them.
    var readings_made = true;
    reconcileReadingsStreams(allocator, &publisher, &runtime_config.topology, cat.readings, readingsLimits(&runtime_config)) catch |err| {
        readings_made = false;
        log.err("📟 the readings streams could not be reconciled ({s}) — sensors' readings are not stored until the next boot", .{@errorName(err)});
    };
    reconcileReplicas(allocator, &publisher) catch |err| {
        log.err("🔴 FATAL: streams could not be brought to NATS_REPLICAS={d} ({s}) — a lone nats-server holds one copy only; a cluster needs that many members up", .{ replicas.count, @errorName(err) });
        should_stop.store(true, .seq_cst);
        return err;
    };

    // Make publisher available to HTTP server for stream management
    http_srv.nats_publisher = &publisher;
    http_srv.refused = &refused;
    http_srv.drops = &drops_reg;

    // Initialize schema cache for tracking relation_id changes
    log.debug("Schema cache initialized\n", .{});

    // Monitored tables (boot schema publish + schema-change validation).
    const monitored_tables = replication_ctx.tables;

    // Resolve this instance's column-descriptor ceiling now — after the publication
    // exists (auto-detection queries it) and before the ring buffer's sizing check and
    // `initBatchPublisher`, both of which need the final number, not a compile-time
    // guess. See `resolveMaxColumns`'s doc comment for MAX_COLUMNS vs auto-detect.
    const resolved_max_columns = resolveMaxColumns(
        allocator,
        &pg_config,
        parsed_args.publication_name,
        runtime_config.max_columns_override,
    );

    // === Start thread: generation producer (only when GENERATION_RULES is set)
    var generation_rules = try args.Args.parseGenerationRules(allocator, &init);
    defer args.Args.deinitTransitionRules(&generation_rules, allocator);
    var gen_producer: ?*generation_producer.GenerationProducer = null;
    defer if (gen_producer) |gp| {
        gp.join();
        gp.deinit();
        allocator.destroy(gp);
    };
    if (runtime_config.generations_enabled or generation_rules.count() > 0) {
        // The correctness inequality (NOTES.md §1.13): a client up to `depth` gens
        // behind catches up on deltas, so tombstones must outlive depth × cadence or
        // a hard delete is reaped before the delta that would have shipped it — and
        // the row silently survives on that client. The sweeper is a separate
        // process; when its GC_THRESHOLD_MS is visible here, check it, otherwise
        // state the number the operator must hold it above.
        // §10gy: the same rule at boot — with checkpoints on, it is the checkpoint window
        // the sweeper must outlive, not depth cuts of deltas.
        const ckpt_s = runtime_config.generation_checkpoint_seconds;
        const promise_s: u64 = if (ckpt_s > 0) ckpt_s * 2 else runtime_config.generation_cadence_seconds * runtime_config.generation_chain_depth;
        const promise_what: []const u8 = if (ckpt_s > 0) "2 × GENERATION_CHECKPOINT_SECONDS" else "chain depth × cadence";
        if (init.minimal.environ.getPosix("GC_THRESHOLD_MS")) |thr_str| {
            const thr_ms = std.fmt.parseInt(u64, thr_str, 10) catch 0;
            if (thr_ms / 1000 < promise_s) {
                log.warn("⚠️ GC_THRESHOLD_MS ~{d}s is BELOW {s} = {d}s: a tombstone can be reaped inside the window the chain still ships, and a deleted row silently survives on a client that catches up through it. Raise the sweeper's threshold, or lower {s}.", .{ thr_ms / 1000, promise_what, promise_s, if (ckpt_s > 0) "GENERATION_CHECKPOINT_SECONDS" else "GENERATION_CADENCE_SECONDS / GENERATION_CHAIN_DEPTH" });
            } else {
                log.info("🧬 retention: sweeper window {d}s ≥ {s} {d}s ✓", .{ thr_ms / 1000, promise_what, promise_s });
            }
        } else {
            log.info("🧬 catch-up window: {s} = {d}s. The sweeper's GC_THRESHOLD_MS must stay above it (not visible in this env — checked when it is)", .{ promise_what, promise_s });
        }
        // §10gy: the same two couplings the doctor checks — a lane that cannot cut the
        // level that was asked for, and a window so short the level has nothing to stand
        // behind. Both are silent at run time.
        if (ckpt_s > 0 and !runtime_config.generation_async_fulls) {
            log.warn("⚠️ GENERATION_CHECKPOINT_SECONDS is {d}s but GENERATION_ASYNC_FULLS is off: the background lane cuts checkpoints, so none will be written, and retention keeps every delta waiting for one. Turn the lane on, or set GENERATION_CHECKPOINT_SECONDS=0.", .{ckpt_s});
        } else if (ckpt_s > 0 and ckpt_s < runtime_config.generation_cadence_seconds * 2) {
            log.warn("⚠️ GENERATION_CHECKPOINT_SECONDS {d}s is under two cadences ({d}s): a checkpoint falls due at nearly every cut, and the deltas above it never accumulate", .{ ckpt_s, runtime_config.generation_cadence_seconds * 2 });
        } else if (ckpt_s > 0) {
            log.info("🧬 chain: base + checkpoint every {d}s + deltas above it; retention prunes by level", .{ckpt_s});
        } else {
            log.info("🧬 chain: base + deltas, {d} cut(s) deep; retention prunes by generation count", .{runtime_config.generation_chain_depth});
        }
        // The CDC window (§10eg): a client further behind than a stream holds
        // re-seeds from the chain and resumes at the newest cutoff — at most one
        // cadence old — so the streams' age must exceed two cadences, or a returning
        // client finds a chain that predates the stream and waits for the next
        // generation. Bytes and messages are valves; the fleet monitor watches the
        // window each stream really holds.
        const floor_s: u64 = runtime_config.generation_cadence_seconds * 2;
        if (runtime_config.cdc_max_age_seconds < floor_s) {
            log.warn("⚠️ CDC_MAX_AGE_SECONDS {d}s is BELOW 2 × cadence = {d}s: a client that falls off a stream can find a chain that predates it, and waits up to one cadence for the next generation before it can re-seed", .{ runtime_config.cdc_max_age_seconds, floor_s });
        } else {
            log.info("🧬 CDC window: streams keep {d}s of events ≥ 2 × cadence {d}s ✓ — CDC_MAX_BYTES {d} and CDC_MAX_MSGS {d} are disk valves; bridge_cdc_window_short says when one of them ends the window first", .{ runtime_config.cdc_max_age_seconds, floor_s, runtime_config.cdc_max_bytes, runtime_config.cdc_max_msgs });
        }
        const gp = try allocator.create(generation_producer.GenerationProducer);
        gp.* = generation_producer.GenerationProducer.init(
            allocator,
            &pg_config,
            book_config,
            &should_stop,
            io,
            nats_endpoint,
            &generation_rules,
            &sync_rules,
            &tenant_rules,
            &runtime_config.topology,
            parsed_args.publication_name,
            runtime_config.generation_cadence_seconds,
            runtime_config.generation_chain_depth,
            @as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2),
            &hot,
            runtime_config.generation_workers,
        );
        gp.defer_fulls = runtime_config.generation_defer_fulls;
        gp.async_fulls = runtime_config.generation_async_fulls;
        gp.retire_grace_s = runtime_config.generation_retire_grace_seconds;
        gp.retire_windows = runtime_config.generation_retire_windows;
        gp.checkpoint_s = runtime_config.generation_checkpoint_seconds;
        gp.base_rebuild_percent = runtime_config.generation_base_rebuild_percent;
        gp.writable = &writable;
        gp.rls_ext = &rls_blocked;
        try gp.start();
        gen_producer = gp;
        log.info("🧬 Generation producer thread started", .{});
    } else {
        log.info("Generation producer disabled (set GENERATIONS_ENABLED=1 to derive from the publication, or GENERATION_RULES to restrict a probe)", .{});
    }

    // === Start thread: mutation listener (only if an ingress role is configured)
    //
    // The write path runs under its own role, so enabling it can never widen the read
    // path's privileges. No writer configured means no listener — not a fallback to
    // `bridge_reader`, which has REPLICATION and is exactly what must not be doing
    // client-driven writes.
    // Shared between the replication thread (which bumps it on DDL) and the write path
    // (which stamps its catalog cache with it). See catalog_epoch.zig for why the signal
    // comes from the WAL rather than from the schemas KV.
    var catalog_epoch: catalog_epoch_mod.CatalogEpoch = .{};

    errdefer should_stop.store(true, .seq_cst);

    // ─── two startup checks on the ring buffer, before a byte of it is allocated ─────
    //
    // Both exist because their failure modes are silent and late: an OOM kill under load,
    // and a row that packs successfully and is then refused by the server forever.
    {
        const event_buf_bytes = own_event_buf;
        const count = runtime_config.batch_ring_buffer_size;
        const data_bytes = event_buf_bytes * count;

        // ⚠️ The ring is **three** allocations, and this check used to count only one of
        // them. Each event also carries a fixed `CDCEvent` descriptor (small, now that
        // `columns` is a slice rather than an inline array) PLUS its own slice of a
        // separate columns slab (`resolved_max_columns × 8 bytes`) — and neither term
        // shrinks with BASE_BUF.
        //
        // So the smaller the event buffer, the more metadata+columns dominate, and the
        // further this check drifted from the truth in exactly the configuration that
        // makes sense for many small events. Measured (pre-slab, `[512]ColumnView`
        // inline): BASE_BUF=11 with RING_BUFFER_COUNT=262144 was 512 MiB of data and
        // 2.08 GiB of metadata — the old check saw the 512 MiB, waved it through against
        // a 4 GB machine, and the process then wanted 2.6 GB.
        const meta_bytes = @sizeOf(batch_publisher.CDCEvent) * count;
        const columns_bytes = @as(usize, resolved_max_columns) * @sizeOf(batch_publisher.CDCEvent.ColumnView) * count;
        const slab_bytes = data_bytes + meta_bytes + columns_bytes;

        // #1 — will the slab fit in the memory this process actually has?
        const limit = utils.memoryLimitBytes();
        if (limit == 0) {
            log.debug("Cannot determine the memory limit; skipping the slab sizing check", .{});
        } else if (slab_bytes * 2 > limit) {
            // Half the limit is the line: the slab is not the only thing resident — libpq
            // buffers, the NATS client and the arenas all sit
            // beside it — and a slab past half leaves no room for the work it exists to do.
            log.err(
                "🔴 The ring would be {d} MB — {d} MB of data (BASE_BUF={d} → {d} KB × RING_BUFFER_COUNT={d}) plus {d} MB of per-event metadata ({d} B each) plus {d} MB of column descriptors (MAX_COLUMNS={d} × {d} B × RING_BUFFER_COUNT) — against a {d} MB memory limit. It is pre-allocated at startup, so this is an OOM kill under load rather than a slow degradation. Halve RING_BUFFER_COUNT for each step you raise BASE_BUF; see README 'Sizing BASE_BUF and RING_BUFFER_COUNT'.",
                .{
                    slab_bytes / 1024 / 1024,
                    data_bytes / 1024 / 1024,
                    runtime_config.event_data_buffer_log2,
                    event_buf_bytes / 1024,
                    count,
                    meta_bytes / 1024 / 1024,
                    @sizeOf(batch_publisher.CDCEvent),
                    columns_bytes / 1024 / 1024,
                    resolved_max_columns,
                    @sizeOf(batch_publisher.CDCEvent.ColumnView),
                    limit / 1024 / 1024,
                },
            );
            return error.SlabExceedsMemory;
        } else {
            // All three terms, always: an operator reading "512 MB" while the process
            // takes 2.6 GB has no way to discover the difference short of watching it die.
            log.info("Event ring: {d} MB of a {d} MB limit ({d}%) — {d} MB data + {d} MB metadata + {d} MB columns", .{
                slab_bytes / 1024 / 1024,
                limit / 1024 / 1024,
                slab_bytes * 100 / limit,
                data_bytes / 1024 / 1024,
                meta_bytes / 1024 / 1024,
                columns_bytes / 1024 / 1024,
            });
        }

        // #2 — can a row that fills the buffer ever be published?
        //
        // Was a warning. It is an error now because the failure it describes is the same
        // shape as the two size-cap bugs found on 2026-08-16: the row packs, the publish is
        // refused, and nothing in the data path says why. A buffer larger than the server
        // will accept is not a tuning choice, it is a configuration that cannot work.
        if (publisher.borrow()) |borrowed| {
            defer borrowed.release();
            if (nats_publisher.serverMaxPayload(borrowed.js)) |max_payload| {
                if (event_buf_bytes + Config.Nats.payload_envelope_margin_bytes > max_payload) {
                    log.err(
                        "🔴 BASE_BUF={d} allows a {d} KB row, but this NATS server accepts at most {d} KB per message and the envelope (subject, headers, column keys, batch framing) needs roughly {d} KB more. A row in that range packs successfully and is then REJECTED at publish time. Lower BASE_BUF to {d} or raise max_payload in nats-server.conf.",
                        .{
                            runtime_config.event_data_buffer_log2,
                            event_buf_bytes / 1024,
                            max_payload / 1024,
                            Config.Nats.payload_envelope_margin_bytes / 1024,
                            std.math.log2_int(u64, max_payload - Config.Nats.payload_envelope_margin_bytes),
                        },
                    );
                    return error.EventBufferExceedsMaxPayload;
                }
            }
        }
    }

    // === Start thread: CDC async publisher (heap-allocated for stable address)
    // Use c_allocator (thread-safe) for cross-thread allocations:
    // Main thread allocates CDC event data, flush thread deallocates it
    // Returns *BatchPublisher to ensure memory stability for flush thread
    // Routing borrows this prefix until the publisher has stopped and been destroyed.
    const tenants_kv_prefix = try std.fmt.allocPrint(allocator, "$KV.{s}.", .{runtime_config.topology.kv_tenants});
    defer allocator.free(tenants_kv_prefix);
    const batch_pub = try initBatchPublisher(
        event_alloc,
        &publisher,
        &metrics,
        &runtime_config,
        resolved_max_columns,
        &hot,
    );
    defer batch_pub.deinit(); // Joins the flush thread and frees the publisher itself.
    // A row for a tenant nobody is mapped to yet has no stream: skipped, not fatal.
    batch_pub.tenant_routing = .{
        .cdc_prefix = runtime_config.topology.subject_cdc_prefix,
        .stream_prefix = runtime_config.topology.cdc_stream_prefix,
        .open_tenant = runtime_config.topology.open_tenant,
        // A missing stream of a tenant someone is mapped to is a fault (see `members`).
        .tenants_kv_prefix = tenants_kv_prefix,
        .notice_prefix = runtime_config.topology.mutation_ack_prefix,
    };
    // Start flush thread - batch_pub is now at stable heap address
    try batch_pub.start();
    errdefer should_stop.store(true, .seq_cst);

    // === Initialize EventProcessor (in this main thread, the CDC processing)
    // EventProcessor enqueues to the SPSC queue that BatchPublisher consumes
    var event_proc = event_processor.EventProcessor.init(
        event_alloc,
        batch_pub,
        &metrics,
        &transition_rules,
        &pg_config,
        &refused,
        &type_registry_inst,
        &runtime_config.topology,
        &sync_rules,
        &tenant_rules,
        @as(usize, 1) << @intCast(runtime_config.event_data_buffer_log2),
        &writable,
        writer_role,
        &drops_reg,
    );
    defer event_proc.deinit();
    if (readings_made) for (runtime_config.topology.tenants) |t| try event_proc.noteStreams(t);
    event_proc.newSession(init.io);
    event_proc.cat = &cat; // §10df: the descriptor carries each table's seed_epoch
    event_proc.publication = pub_name_z; // §10ff: column lists are this publication's

    // The DROP-prune needs the shared publisher's JetStream context (assigned
    // here, not in init, because the publisher is built earlier in boot but the
    // processor's ctor predates it in the file's dependency order).
    event_proc.publisher = &publisher;

    // Publish boot schemas to NATS KV for all monitored tables. A table whose shape could
    // not be read is not a reason to stop: the others are published, and the whole list
    // rides the catalogue's retry list to the next reload (`LiveCatalogue.unpublished`).
    event_proc.publishBootSchemas(allocator, monitored_tables) catch |err| switch (err) {
        error.SchemaUnread => for (monitored_tables) |t| {
            const copy = allocator.dupe(u8, t) catch continue;
            live_catalogue.unpublished.append(allocator, copy) catch allocator.free(copy);
        },
        else => return err,
    };

    // Backfill $KV.tenants.* from zebridge_user_tenants — replication only carries
    // changes from here on; this catches mappings that existed before this boot.
    try event_proc.publishBootTenants(allocator);

    // §10gz: and the same reconciliation for the schemas mirror — a table dropped
    // while no bridge was reading the WAL left a key nothing will ever tombstone.
    // Advisory: a failure here logs and boot goes on.
    event_proc.reconcileDroppedSchemas(allocator) catch |err|
        log.warn("🗑️ dropped-table reconciliation skipped ({s}) — a stale schema key would stand", .{@errorName(err)});

    const batch_config = batch_publisher.BatchConfig{
        .max_events = Config.Batch.max_events,
        .max_wait_ms = Config.Batch.max_age_ms,
        .max_payload_bytes = Config.Batch.max_payload_bytes,
    };
    log.info("✅ Async batch publishing enabled (max {d} events or {d}ms or {d}KB)\n", .{
        batch_config.max_events,
        batch_config.max_wait_ms,
        batch_config.max_payload_bytes / 1024,
    });

    // Connect to replication stream
    var pg_stream = try initReplicationStream(
        allocator,
        &pg_config,
        slot_name_z,
        pub_name_z,
    );
    defer pg_stream.deinit();

    // Mark as connected in metrics
    metrics.setConnected(true);

    // ── ingress, LAST (§10dz): only once the CDC side is up — batch publisher, event
    // processor, replication stream — does the bridge start judging writes. A write
    // applied before the slot exists (first boot, a slot lost) would commit without its
    // CDC echo ever being captured; applied before the publisher runs, its echo would
    // only be late. Every accepted write must be able to propagate back. On shutdown
    // the defers run in reverse: the lanes stop taking writes first, the stream drains.
    // ── Rung 4 (§10cs): parallel ingress lanes ──────────────────────────────
    // N independent listeners, each with its OWN PostgreSQL connection, NATS
    // connection, table-meta cache and verdict state. ONE puller (the Dispatcher)
    // pulls the durable and routes each fresh write to the lane of its (principal,
    // client), so a client's writes are applied in stream order by one session and an
    // ordered write finds its predecessor in its own batch or committed (lanes used to
    // pull the durable themselves, and the ordered envelope then parked nearly every
    // backlog write — see `Dispatcher`). LWW is the ordering license across clients:
    // two lanes applying the same row's writes out of order converge to the same
    // winner (the older version is refused, which is the fate it had anyway). Two
    // lanes' BATCHES can deadlock on crossed row locks — PostgreSQL kills one (40P01),
    // the batch rolls back whole and replays per-message, where single-row
    // transactions cannot deadlock. Self-healing, rare, and the price of the parallelism.
    //
    // Default 1: identical behavior to the single-listener bridge, and the
    // connection-budget arithmetic the scenarios pin stays untouched (the Dispatcher
    // holds a NATS connection, not a PostgreSQL one). Raise it only where ingress
    // throughput is the constraint (the serial lane measures ~4.6k mutations/s colocated).
    // §10fk: one token bucket table for every lane, so the limit is per principal
    // across the bridge, not per lane.
    var rate_limiter = rate_limit.Limiter.init(allocator, runtime_config.mutation_rate_per_principal, runtime_config.mutation_rate_burst);
    defer rate_limiter.deinit();
    if (rate_limiter.enabled()) log.info("🚦 ingress rate limit: {d} write(s)/s per principal and per tenant, burst {d}", .{ runtime_config.mutation_rate_per_principal, @as(u32, @intFromFloat(rate_limiter.burst)) });
    http_srv.limiter = &rate_limiter;
    const ingress_lanes: usize = runtime_config.ingress_lanes;
    var mut_listeners: std.ArrayList(*mutation_listener.MutationListener) = .empty;
    defer mut_listeners.deinit(allocator);
    if (writer_config) |*wc| {
        // Every write claims a receipt first: without the schema, or the writer's right to
        // use it, ingress could only wait and retry. Refuse to start instead, and say why.
        {
            const rconn = pg_conn.connect(allocator, wc.*) catch |err| {
                log.err("🔴 FATAL: could not connect as the writer to check the mutation receipts ({}) — refusing to start.", .{err});
                return err;
            };
            defer c.PQfinish(rconn);
            receipts.bootCheck(rconn) catch |err| return err;
            // The tenant policies are the only thing between one tenant's writes and
            // another's rows, and they bind this role only if it is not a superuser, has
            // no BYPASSRLS and owns no tenant-scoped table it writes (writer_rls.zig).
            writer_rls.bootCheck(rconn) catch |err| return err;
        }
        log.info("Starting {d} mutation listener lane(s) (role: {s})...", .{ ingress_lanes, wc.role });
        for (0..ingress_lanes) |lane_i| {
            _ = lane_i;
            const lane_ptr = try mutation_listener.MutationListener.init(
                allocator,
                wc,
                nats_endpoint,
                &runtime_config.topology,
                io,
                &should_stop,
                &catalog_epoch,
                // min(my buffer, the narrowest instance carrying these tables). The first
                // is physical — I cannot encode more than my own buffer. The second is the
                // system constraint PostgreSQL's width guard enforces anyway, so refusing
                // at ingress turns a wasted round trip (publish → apply → 23514 verdict)
                // into an immediate, cheaper rejection with the same outcome.
                @min(own_event_buf, effective_row_budget),
                &rate_limiter,
                parsed_args.publication_name,
            );
            lane_ptr.queue.index = mut_listeners.items.len;
            lane_ptr.lanes = ingress_lanes;
            try mut_listeners.append(allocator, lane_ptr);
            try lane_ptr.start();
        }
        log.info("✅ Mutation listener lane(s) started\n", .{});
    } else {
        log.info("ℹ️  Ingress disabled: no POSTGRES_WRITER_USER/_PASSWORD configured", .{});
    }
    defer for (mut_listeners.items) |m| m.deinit();
    defer for (mut_listeners.items) |m| m.join();
    // The puller, over the lanes just started. Its thread outlives the lanes (it waits
    // for them, so their acks have a connection), so it is joined before them here:
    // these defers run before the two above.
    var dispatcher: ?*mutation_listener.Dispatcher = null;
    if (mut_listeners.items.len > 0) {
        const d = try mutation_listener.Dispatcher.init(allocator, nats_endpoint, &runtime_config.topology, io, &should_stop, mut_listeners.items);
        errdefer d.deinit(); // start closes the lanes itself when its thread cannot be spawned
        d.boot_fatal = &boot_fatal;
        try d.start();
        dispatcher = d;
    }
    defer if (dispatcher) |d| d.deinit();
    defer if (dispatcher) |d| d.join();
    // ⚠️ Registered AFTER the joins above, so on an error it runs BEFORE them: errdefers and
    // defers unwind in reverse order. The `errdefer should_stop.store(true)` further up ran
    // after `m.join()` had begun, and a listener only leaves its loop when `should_stop` is
    // set — an error escaping the replication loop (a subject that does not fit, a failed
    // reload) hung `main` in the join, with no exit and no `error:` line. A bridge that is
    // up but dead is the worst failure for a supervisor: it never restarts it.
    errdefer should_stop.store(true, .seq_cst);

    log.info("ℹ️ CDC subject pattern: \x1b[1m {s}.<table>.<operation> \x1b[0m", .{runtime_config.topology.subject_cdc_prefix});

    // <--- Metrics setup
    const present = @as(i64, @intCast(c.time(null)));
    var msg_count: u32 = 0;
    var cdc_events: u32 = 0;
    var last_lsn: u64 = 0;
    var last_ack_lsn: u64 = 0; // Track last acknowledged LSN for keepalives
    // Every position confirmed to PostgreSQL passes this gate: confirmed only once NATS has had time
    // to fsync it (confirm_gate.zig; nats_power_loss.py).
    var gate = ConfirmGate.init(runtime_config.confirm_hold_ms);
    log.info("Confirming positions to PostgreSQL {d} ms after NATS acknowledges them (CONFIRM_HOLD_MS; nats-server sync_interval must be shorter)", .{runtime_config.confirm_hold_ms});
    var losses_seen = nats_publisher.losses();
    // Consecutive reconnect attempts that found the slot held by a peer (see below).
    var held_streak: usize = 0;
    // The newest `wal_end` any primary keepalive carried. When the pipeline is fully
    // drained this IS the position to confirm — see the keepalive fast-ack below.
    var latest_wal_end: u64 = 0;
    var last_keepalive_time = present; // Track last keepalive sent

    // Status update batching to reduce PostgreSQL round trips
    var bytes_since_ack: u64 = 0; // Track bytes processed since last ack
    // Read configuration values once
    const status_update_interval_ms: i64 = Config.Nats.status_update_interval_ms;
    const keepalive_interval_seconds: i64 = 10; // Send keepalives every 10s if idle
    // Upper bound on an idle wait; the poll returns early the moment WAL arrives.
    const idle_poll_timeout_ms: i32 = 100;
    var last_status_update_time = utils.getMilliTimestamp();
    const status_update_byte_threshold: u64 = Config.Nats.status_update_byte_threshold; // Or after 1MB of data (better than message count)

    // Periodic structured metric logging for Grafana Alloy/Loki
    var last_metric_log_time = present;
    const metric_log_interval_seconds: i64 = Config.Metrics.metric_log_interval_seconds; // Log metrics every 15 seconds

    // Main loop iteration counter for periodic background tasks (e.g. time-based ACKs)
    var loop_iterations: u32 = 0;

    // ---- WAL loop profile, reset every metrics interval -----------------------
    // The queue-usage gauge tells you whether the *flush* side is backed up; nothing
    // told you where the *reading* side spends its time. These four do, and they are
    // what separates "CPU-bound decoding" from "sleeping between messages".
    var prof_iters: u64 = 0; // outer loop iterations
    var prof_idle: u64 = 0; // iterations where PQgetCopyData had nothing
    var prof_recv_ns: u64 = 0; // time inside receiveMessage (libpq + parse)
    var prof_proc_ns: u64 = 0; // time turning a message into ring-buffer slots
    // Process CPU at the last report, so the log can print a percentage rather than a
    // total. Covers every thread, not just this loop — `cpu=250%` means 2.5 cores busy.
    var prof_cpu_ns: u64 = utils.cpuTimeNanos();
    var prof_wall_ms: i64 = utils.getMilliTimestamp();
    // --->

    // Per-transaction slot scratchpad: holds ring-buffer indices for the current
    // in-flight transaction, normally released to the publisher at .commit so a
    // consumer sees a whole transaction at once.
    //
    // ⚠️ When it FILLS, the batch is released early instead (`drainTxSlots` below).
    // It used to log, discard the transaction and `return error.TransactionOverflow`,
    // which killed the process — and since the transaction was still unacked in the
    // slot, every restart replayed it and died again. Measured 2026-08-26: a single
    // 2M-row transaction (an ordinary `DO` block, a bulk import, a `COPY`) made the
    // bridge PERMANENTLY unstartable, recoverable only by an operator running
    // pg_replication_slot_advance — which silently discards those changes and
    // diverges every replica. NOTES.md finding 5.
    //
    // Releasing early is safe because `proto_version '1'` does not stream: PostgreSQL
    // sends a transaction's changes only AFTER it commits, so everything here is
    // already committed and there is nothing to roll back. The LSN is still acked
    // only at .commit, so a crash mid-transaction replays the whole thing — and the
    // pipeline is idempotent by construction (LSN-derived msg ids → JetStream dedup,
    // LWW upsert + LSN gate in the applier). A duplicate is recoverable; a crash
    // loop is not.
    //
    // This also un-breaks the back-pressure that was always there:
    // `acquireAndFillSlot` blocks for a free slot with a watchdog, but during an
    // all-or-nothing hold the publisher's queue stayed EMPTY, so no slot could ever
    // come back and the wait would have been infinite. That starvation — created by
    // the hold itself — is what the old row cap existed to pre-empt. Handing the
    // publisher work removes the starvation, so the cap has nothing left to guard.
    //
    // Safety invariant: tx_slots_buf.len < ring_buffer_capacity.
    // If a single transaction claimed every ring buffer slot before .commit arrived,
    // acquireAndFillSlot would spin forever because the background thread cannot free
    // anything from an empty pending_events queue. By capping the tracker one below
    // the ring buffer size the overflow guard always fires with at least one slot
    // still free, keeping the background thread able to make progress.
    const ring_buffer_capacity = runtime_config.batch_ring_buffer_size;
    // Not a limit any more — the point at which a long transaction is handed to the
    // publisher in a batch. One below capacity so a release always happens while at
    // least one slot is still free.
    const tx_flush_quantum = ring_buffer_capacity - 1;
    const tx_slots_buf: []u32 = try allocator.alloc(u32, tx_flush_quantum);
    defer allocator.free(tx_slots_buf);
    var tx_slots_count: usize = 0;
    // A `zebridge_catalogue` row was seen in the transaction in flight: reload at its
    // COMMIT, after the transaction's slots are released — never mid-transaction.
    // zebridge_enable's own ALTER TABLE fires a DDL event that precedes the catalogue
    // row in the same transaction and is refused (the catalogue is not reloaded
    // yet); its suspension sits in `tx_slots_buf` until commit, and a schema
    // published from a mid-transaction reload jumped AHEAD of it in the publisher's
    // queue — measured: the good 1089-byte descriptor, then the 97-byte suspension
    // overwrote it (§10bj).
    var catalogue_moved = false;
    // Tables a TRUNCATE emptied, until PostgreSQL has taken their re-seed. No row event says
    // the rows went, so a replica would keep them: the seed epoch is what tells it. A bridge
    // that dies first gets the TRUNCATE again from the slot; twice only re-seeds twice.
    var truncated: std.ArrayList([]const u8) = .empty;
    defer {
        for (truncated.items) |t| allocator.free(t);
        truncated.deinit(allocator);
    }
    log.info("Ring buffer capacity: {d} slots, transaction flush quantum: {d} rows (no transaction size limit)", .{ ring_buffer_capacity, tx_flush_quantum });

    // Track relation metadata (table info)
    var relation_map = std.AutoHashMap(u32, pgoutput.RelationMessage).init(allocator);
    defer {
        var it = relation_map.valueIterator();
        while (it.next()) |rel| {
            var r = rel.*;
            r.deinit(allocator);
        }
        relation_map.deinit();
    }

    // Create arena allocator for messages parsing
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    // Run until graceful shutdown signal received
    while (!should_stop.load(.seq_cst)) {
        loop_iterations +%= 1;
        const now_s = @as(i64, @intCast(c.time(null)));
        const now_ms = utils.getMilliTimestamp();

        // Flush pending status updates if time threshold reached
        if (now_ms - last_status_update_time >= status_update_interval_ms) {
            gate.offer(batch_pub.getLastConfirmedLsn(event_proc.session), now_ms);
            const confirmed_lsn = releasable(&gate, &publisher, losses_seen);
            if (confirmed_lsn > last_ack_lsn) {
                // Soft during an outage: the periodic timer keeps firing while the stream is
                // down, and a `try` here killed the bridge mid-outage with error.NotConnected
                // (pg_restart.py, 2026-09-03) — the reconnect loop owns recovery, an unsent
                // status is just the next tick's job.
                pg_stream.sendStatusUpdate(confirmed_lsn) catch |e| switch (e) {
                    error.NotConnected => {},
                    else => return e,
                };
                log.debug("✓ ACKed to PostgreSQL: LSN {x} (time-based)", .{confirmed_lsn});
                last_ack_lsn = confirmed_lsn;
                bytes_since_ack = 0;
                last_keepalive_time = now_s;
            }
            last_status_update_time = now_ms;
        }

        // Unconditional heartbeat. PostgreSQL terminates a walsender that stays silent
        // for `wal_sender_timeout`, and it does NOT keep asking: during a burst it stops
        // sending keepalives of its own and streams xlogdata continuously, so a receiver
        // that only answers `reply_requested` can go quiet for minutes and be killed
        // mid-stream.
        //
        // Sent even when `last_ack_lsn` is still 0 — an LSN of 0 means "I have confirmed
        // nothing yet", which is true and harmless, and PostgreSQL prunes nothing on the
        // strength of it. The previous `if (last_ack_lsn > 0)` guard meant a bridge that
        // had not yet confirmed anything — NATS down at boot, or a long first
        // transaction — sent no heartbeat at all, which is exactly when it most needs to
        // say it is alive.
        if (now_s - last_keepalive_time >= keepalive_interval_seconds) {
            // ⚠️ Same drained fast-ack as the reply path — and it is THIS sender that
            // releases a shutting-down walsender, whose keepalives arrive with
            // reply_requested=false. Reporting a stale (or zero) flush position here
            // told PostgreSQL "I have confirmed nothing", and its fast shutdown waits
            // for the client to confirm the send position before the walsender may
            // exit: `pg_ctl stop` hung to wal_sender_timeout with the bridge attached
            // and completed the instant the bridge was killed (2026-09-03,
            // pg_restart.py). Drained + no open transaction makes the confirmation
            // safe: logical slots replay whole transactions by COMMIT position.
            if (tx_slots_count == 0 and batch_pub.isDrained()) gate.offer(latest_wal_end, now_ms);
            last_ack_lsn = @max(last_ack_lsn, releasable(&gate, &publisher, losses_seen));
            // Soft during an outage: the periodic timer keeps firing while the stream is
            // down, and a `try` here killed the bridge mid-outage with error.NotConnected
            // (pg_restart.py, 2026-09-03) — the reconnect loop owns recovery, an unsent
            // status is just the next tick's job.
            pg_stream.sendStatusUpdate(last_ack_lsn) catch |e| switch (e) {
                error.NotConnected => {},
                else => return e,
            };
            last_keepalive_time = now_s;
            log.debug("Sent keepalive (LSN: {x})", .{last_ack_lsn});
        }

        // Periodic structured metric logging for Alloy/Loki
        // The queue gauge's third writer, and the one that covers the common outage
        // shape: publisher parked on a dead broker, ring PARTIALLY full — the flush
        // thread (its post-flush writer) is parked and the producer (the halt-loop
        // writer) never blocks, so both stayed silent and /metrics froze at 0% while
        // hundreds of events queued (measured: cascade.py, 894 queued, gauge flat 0).
        // This tick runs whenever the main loop is alive, which is exactly the claim
        // the gauge should be making.
        metrics.updateQueueUsage(batch_pub.getQueueUsage());
        if (now_s - last_metric_log_time >= metric_log_interval_seconds) {
            event_proc.closeIdleLookup();
            const snap = try metrics.snapshot(allocator);
            defer allocator.free(snap.last_ack_lsn_str);

            // Structured log format parseable by Grafana Alloy
            // A refusal logged once at boot has scrolled away by the time anyone
            // wonders where the rows went. Repeat it with the running drop count.
            refused.logStatus();

            // Per-interval loop profile. `idle` counts iterations that found nothing and
            // therefore slept 1ms: if it dominates `iters`, the reader is waiting, not
            // working, and throughput is capped by the sleep rather than by decoding.
            const cpu_now = utils.cpuTimeNanos();
            const wall_now = utils.getMilliTimestamp();
            const wall_delta_ms: u64 = @intCast(@max(wall_now - prof_wall_ms, 1));
            const cpu_pct = (cpu_now -| prof_cpu_ns) / std.time.ns_per_ms * 100 / wall_delta_ms;

            log.info("LOOP iters={d} idle={d} recv_ms={d} proc_ms={d} cpu={d}%", .{
                prof_iters,
                prof_idle,
                prof_recv_ns / std.time.ns_per_ms,
                prof_proc_ns / std.time.ns_per_ms,
                cpu_pct,
            });
            prof_iters = 0;
            prof_idle = 0;
            prof_recv_ns = 0;
            prof_proc_ns = 0;
            prof_cpu_ns = cpu_now;
            prof_wall_ms = wall_now;

            log.info("METRICS uptime={d} wal_messages={d} cdc_events={d} lsn={s} connected={d} pg_reconnects={d} nats_reconnects={d} lag_bytes={d} slot_active={d}", .{
                snap.uptime_seconds,
                snap.wal_messages_received,
                snap.cdc_events_published,
                snap.last_ack_lsn_str,
                if (snap.is_connected) @as(u8, 1) else @as(u8, 0),
                snap.reconnect_count,
                snap.nats_reconnect_count,
                snap.wal_lag_bytes,
                if (snap.slot_active) @as(u8, 1) else @as(u8, 0),
            });

            last_metric_log_time = now_s;
        }

        // ── Step aside on a PostgreSQL shutdown (§10cd) ─────────────────────
        // The monitor learned PostgreSQL is shutting down. A fast shutdown's walsender
        // waits for this client to confirm its send position — which the bridge, with
        // an UNDRAINED publisher (NATS down, events queued), honestly cannot do. Two
        // correct guards would deadlock the stop until something is killed. So: drop
        // the COPY connection — the walsender exits the instant its client is gone —
        // and let the reconnect loop wait out the restart. Nothing is lost: the LSN
        // was never acked past the undelivered events, so the slot replays them.
        // When the publisher IS drained the flag is consumed and ignored — the normal
        // CopyDone handshake (§10cb) already ends a drained stream cleanly.
        if (pg_shutting_down.swap(false, .seq_cst)) {
            if (!batch_pub.isDrained() or tx_slots_count > 0) {
                log.warn("🪧 PostgreSQL is shutting down and the publisher is not drained — stepping aside: closing the replication stream so the walsender can exit; the slot replays everything undelivered on reconnect", .{});
                pg_stream.disconnect();
            }
        }

        // A batch failed every retry (NATS unreachable, a missing stream, a full one).
        if (batch_pub.hasFatalError()) {
            log.err("🔴 FATAL ERROR: a batch failed to publish after every retry (the error is above) - shutting down; the replication slot replays it at the next start", .{});
            // ⚠️ The global flag, not just the break. The break only leaves THIS loop;
            // wal_monitor and the HTTP server loop on `should_stop`, and the deferred
            // `wal_mon.join()` waits on it — without the store the process hung forever
            // as a zombie: replication dead, /health answering 200, the wal_monitor
            // logging "slot INACTIVE" every pass (found by stream_full.py: a stream at
            // max_bytes with discard:new burned the retry budget, the publisher stopped
            // cleanly, and the bridge never exited).
            should_stop.store(true, .seq_cst);
            break;
        }

        // NATS was away, or a stream lost its end: a power loss there takes back what it acknowledged since its
        // last fsync. PostgreSQL sends nothing twice on an open connection, so the connection is closed and the
        // reconnection below resumes from the slot, which holds everything since. Once NATS is back: before,
        // the replay would only fill the ring.
        const losses = nats_publisher.losses();
        if (losses != losses_seen and publisher.transportUp()) {
            losses_seen = losses;
            gate.reset();
            last_ack_lsn = 0;
            log.warn("🔁 NATS was away or lost messages — reopening replication: the slot sends again everything not confirmed yet", .{});
            pg_stream.disconnect();
            // A CDC stream lost there refuses its next publish, and the restart that follows checks everything.
            // Nobody would notice a readings stream: the sensors publish to it, not the bridge.
            event_proc.forgetStreams();
            reconcileReadingsStreams(allocator, &publisher, &runtime_config.topology, cat.readings, readingsLimits(&runtime_config)) catch |err|
                log.err("📟 the readings streams could not be checked after NATS came back ({s}) — one it lost stores nothing until the next mapping or restart", .{@errorName(err)});
        }

        // Zero-allocation ring buffer: no need to reclaim events!
        // Slots are automatically returned to free_slots queue by flush thread

        prof_iters += 1;
        const t_recv0 = utils.nanoTimestamp();
        if (pg_stream.receiveMessage()) |maybe_msg| {
            prof_recv_ns += utils.nanoTimestamp() - t_recv0;
            if (maybe_msg) |wal_msg_val| {
                const t_proc0 = utils.nanoTimestamp();
                defer prof_proc_ns += utils.nanoTimestamp() - t_proc0;

                var wal_msg = wal_msg_val;
                defer wal_msg.deinit(allocator);

                msg_count += 1;
                metrics.incrementWalMessages();

                // Handle keepalive messages - reply immediately if requested
                if (wal_msg.type == .keepalive) {
                    if (wal_msg.wal_end > latest_wal_end) latest_wal_end = wal_msg.wal_end;
                    // Confirm an advancing position IMMEDIATELY when drained, not on the
                    // 30 s periodic timer: a fast shutdown's walsender sends keepalives
                    // (reply_requested=false) and waits for the client's confirmation to
                    // reach its send position before it may exit — every second we sit
                    // on it is a second of `pg_ctl stop` hanging.
                    const ka_ms = utils.getMilliTimestamp();
                    if (tx_slots_count == 0 and batch_pub.isDrained()) gate.offer(latest_wal_end, ka_ms);
                    const drained_lsn = releasable(&gate, &publisher, losses_seen);
                    if (drained_lsn > last_ack_lsn) {
                        last_ack_lsn = drained_lsn;
                        // Soft during an outage: the periodic timer keeps firing while the stream is
                        // down, and a `try` here killed the bridge mid-outage with error.NotConnected
                        // (pg_restart.py, 2026-09-03) — the reconnect loop owns recovery, an unsent
                        // status is just the next tick's job.
                        pg_stream.sendStatusUpdate(last_ack_lsn) catch |e| switch (e) {
                            error.NotConnected => {},
                            else => return e,
                        };
                        last_keepalive_time = @as(i64, @intCast(c.time(null)));
                        log.debug("Confirmed drained position on keepalive (LSN: {x})", .{last_ack_lsn});
                    }
                    if (wal_msg.reply_requested) {
                        // ⚠️ When the pipeline is DRAINED, confirm the walsender's own
                        // position (wal_end), not just our last published commit. The
                        // conservative reply held PostgreSQL's fast shutdown hostage:
                        // the walsender waits for the client to confirm its send
                        // position before it will exit, bookkeeping WAL keeps wal_end
                        // ahead of the last CDC commit forever, so `pg_ctl stop` sat
                        // until wal_sender_timeout (300 s) and reported "server does
                        // not shut down" — killing the bridge released it instantly
                        // (measured 2026-09-03, found by pg_restart.py).
                        //
                        // Safe by the slot's own semantics: logical decoding replays
                        // whole TRANSACTIONS whose commit is past confirmed_flush.
                        // With nothing queued, nothing in flight and no transaction
                        // open (tx_slots_count == 0), everything between our last
                        // commit and wal_end is WAL we would never publish.
                        //
                        // Through the gate like every confirmation: drained, wal_end is offered and
                        // confirmed once held; a fast shutdown waits that long. Nothing confirmed yet
                        // replies 0 ("nothing"), never wal_end.
                        if (tx_slots_count == 0 and batch_pub.isDrained()) gate.offer(wal_msg.wal_end, ka_ms);
                        last_ack_lsn = @max(last_ack_lsn, releasable(&gate, &publisher, losses_seen));
                        const reply_lsn = last_ack_lsn;
                        // Soft during an outage: the periodic timer keeps firing while the stream is
                        // down, and a `try` here killed the bridge mid-outage with error.NotConnected
                        // (pg_restart.py, 2026-09-03) — the reconnect loop owns recovery, an unsent
                        // status is just the next tick's job.
                        pg_stream.sendStatusUpdate(reply_lsn) catch |e| switch (e) {
                            error.NotConnected => {},
                            else => return e,
                        };
                        last_keepalive_time = @as(i64, @intCast(c.time(null)));
                        log.debug("Replied to keepalive request (LSN: {x})", .{reply_lsn});
                    }
                    continue; // Don't process keepalives further
                }

                // Parse and publish pgoutput messages
                if (wal_msg.type == .xlogdata) {
                    // Reset arena for this message (retains capacity for efficiency)
                    // reset allocations from previous message while keeping the memory buffer
                    _ = arena.reset(.retain_capacity);
                    const arena_allocator = arena.allocator();

                    // Parse messages with arena allocator
                    // Relations use main allocator since they persist in the map
                    // In the fault build, preserve the tag but truncate its body so the real decoder fails.
                    const payload = if (decodeFailInjected(wal_msg.payload)) wal_msg.payload[0..1] else wal_msg.payload;
                    var parser = pgoutput.Parser.init(arena_allocator, payload);
                    if (parser.parse()) |pg_msg| {
                        // arena.deinit() handles everything

                        switch (pg_msg) {
                            .relation => |rel| {
                                // "what the columns are"
                                // Relations persist in the map, so clone with main allocator
                                // (arena will be destroyed at end of scope)
                                const cloned_rel_ptr = try rel.clone(allocator);
                                // NOTE: Don't defer destroy - relation is stored in map and freed on:
                                // 1. Replacement by new relation (old_rel.deinit below)
                                // 2. Program exit (relation_map cleanup at line 385-391)

                                // ⚠️ Nothing is compared here, deliberately. A `SchemaCache`
                                // used to sit at this point, keyed on `relation_id` — which
                                // is the table's OID and does NOT change on ALTER TABLE, so
                                // it could only ever fire on a drop-and-recreate, never on
                                // the migration people actually run. It published nothing,
                                // and it was a standing invitation to put "republish the
                                // schema" inside a branch that never runs. Removed.
                                //
                                // Schema changes reach clients through DDL events captured
                                // by the event trigger, which travel this same WAL stream as
                                // ordinary rows and keep their order relative to the data.
                                // This RELATION message has one job: describe the tuples
                                // that follow, which are decoded positionally against it.

                                // Update the current relation map HashMap
                                const result = try relation_map.fetchPut(
                                    cloned_rel_ptr.relation_id,
                                    cloned_rel_ptr.*,
                                );
                                // If relation already exists, free the old one
                                if (result) |old_entry| {
                                    var old_rel = old_entry.value;
                                    old_rel.deinit(allocator);
                                }
                                // Free ONLY the pointer wrapper, NOT the nested data
                                // The map now owns the nested data (namespace, name, columns)
                                allocator.destroy(cloned_rel_ptr);

                                log.debug("RELATION: {s}.{s} (id={d}, {d} columns)", .{ rel.namespace, rel.name, rel.relation_id, rel.columns.len });
                            },
                            .begin => |b| {
                                // Defensive: discard any stale slots from a broken prior tx.
                                for (tx_slots_buf[0..tx_slots_count]) |s| event_proc.discardSlot(s);
                                tx_slots_count = 0;
                                log.debug("BEGIN: xid={d} lsn={x}", .{ b.xid, b.final_lsn });
                            },
                            .insert => |ins| {
                                if (relation_map.get(ins.relation_id)) |rel| {
                                    // Test-only fault (compiled in only with `-Dtest-faults=true`): an error
                                    // escaping the replication loop, the shape that used to leave a live bridge
                                    // that had stopped (scripts/scenarios/walls.py). ZB_TEST_LOOP_ERROR names
                                    // the table whose next INSERT raises it; the line below is asserted.
                                    if (comptime @import("build_options").test_faults) {
                                        if (std.c.getenv("ZB_TEST_LOOP_ERROR")) |want| {
                                            if (std.mem.eql(u8, rel.name, std.mem.span(want))) {
                                                log.warn("ZB_TEST_LOOP_ERROR fired on '{s}'", .{rel.name});
                                                return error.TestLoopError;
                                            }
                                        }
                                    }
                                    if (tx_slots_count >= tx_slots_buf.len) {
                                        // Long transaction: hand this batch over so the publisher can drain
                                        // and slots return to the pool. The LSN is still acked at .commit.
                                        try releaseTxSlots(&event_proc, tx_slots_buf, &tx_slots_count);
                                    }
                                    if (std.mem.eql(u8, rel.name, "zebridge_ddl_events")) {
                                        // Before packing, and unconditionally: the write
                                        // path's catalog cache is stale whether or not
                                        // this row produces something to publish. A
                                        // de-duplicated schema and a refused table both
                                        // still mean the catalogue moved.
                                        catalog_epoch.bump();
                                        if (try event_proc.packDdlToSlot(arena_allocator, rel, ins.tuple_data, wal_msg.wal_end)) |slot_idx| {
                                            tx_slots_buf[tx_slots_count] = slot_idx;
                                            tx_slots_count += 1;
                                            cdc_events += 1;
                                        }
                                    } else if (std.mem.eql(u8, rel.name, "zebridge_catalogue")) {
                                        // zebridge_enable's row, arriving through the WAL like
                                        // DDL (§10bj): the catalogue moved, so the write path's
                                        // cache is stale AND the routing map is — reload both.
                                        // Never published as CDC.
                                        catalog_epoch.bump();
                                        catalogue_moved = true;
                                    } else if (std.mem.eql(u8, rel.name, "zebridge_user_tenants")) {
                                        // Never a cdc.zebridge_user_tenants.* event — see
                                        // the matching exemption in
                                        // zebridge_publication_guard() and NOTES.md §1.12
                                        // part 3. Diverted into $KV.tenants.<principal>
                                        // only, same shape as the DDL branch above.
                                        if (try event_proc.packTenantToKvSlot(arena_allocator, rel, ins.tuple_data, wal_msg.wal_end)) |slot_idx| {
                                            tx_slots_buf[tx_slots_count] = slot_idx;
                                            tx_slots_count += 1;
                                            cdc_events += 1;
                                        }
                                        // §10js: a tenant born with this row — its stream is
                                        // reconciled by the reload at commit, as for a new table.
                                        if (event_proc.takeNewTenant()) catalogue_moved = true;
                                    } else if (event_proc.refused.verdictFor(rel.name) != .drop) {
                                        // Refused structurally: no schema was published for this
                                        // table, so a client receiving the row would have nowhere
                                        // to put it. A `row_too_large` suspension is PROBED
                                        // instead (§10bp) — the pack decides, and lifts it if the
                                        // row fits; `EventDropped` is that probe failing again.
                                        const slot_idx = event_proc.packMutationToSlot(
                                            arena_allocator,
                                            rel,
                                            ins.tuple_data,
                                            null,
                                            "INSERT",
                                            wal_msg.wal_end,
                                        ) catch |err| switch (err) {
                                            error.EventDropped => continue,
                                            else => return err,
                                        };
                                        tx_slots_buf[tx_slots_count] = slot_idx;
                                        tx_slots_count += 1;
                                        cdc_events += 1;
                                    }
                                }
                            },
                            .update => |upd| blk_upd: {
                                if (relation_map.get(upd.relation_id)) |rel| {
                                    // Housekeeping on the DDL tracker is not client data: only its
                                    // INSERTs carry schema events (handled in the .insert prong).
                                    // Pruning old rows produces DELETEs that must never surface as
                                    // cdc.zebridge_ddl_events.* to consumers.
                                    if (std.mem.eql(u8, rel.name, "zebridge_ddl_events")) break :blk_upd;
                                    if (std.mem.eql(u8, rel.name, "zebridge_catalogue")) {
                                        // A re-run of zebridge_enable (ON CONFLICT DO UPDATE):
                                        // a changed rule, live — §11's "restart" row retired.
                                        catalog_epoch.bump();
                                        catalogue_moved = true;
                                        break :blk_upd;
                                    }
                                    if (std.mem.eql(u8, rel.name, "zebridge_user_tenants")) {
                                        // A reassignment (`UPDATE ... SET tenant_id = ...`)
                                        // arrives here, not as .insert — the NEW row is
                                        // what the KV bucket should hold, same helper as
                                        // the insert branch above.
                                        if (tx_slots_count >= tx_slots_buf.len) {
                                            // Long transaction: hand this batch over so the publisher can drain
                                            // and slots return to the pool. The LSN is still acked at .commit.
                                            try releaseTxSlots(&event_proc, tx_slots_buf, &tx_slots_count);
                                        }
                                        // §10fn: a key change carries the OLD row too — that
                                        // membership leaves the set before the new one joins.
                                        if (upd.old_tuple) |old_t| {
                                            _ = try event_proc.packTenantRemoval(arena_allocator, rel, old_t, wal_msg.wal_end, false);
                                        }
                                        if (try event_proc.packTenantToKvSlot(arena_allocator, rel, upd.new_tuple, wal_msg.wal_end)) |slot_idx| {
                                            tx_slots_buf[tx_slots_count] = slot_idx;
                                            tx_slots_count += 1;
                                            cdc_events += 1;
                                        }
                                        if (event_proc.takeNewTenant()) catalogue_moved = true;
                                        break :blk_upd;
                                    }
                                    if (event_proc.refused.verdictFor(rel.name) == .drop) break :blk_upd;
                                    if (tx_slots_count >= tx_slots_buf.len) {
                                        // Long transaction: hand this batch over so the publisher can drain
                                        // and slots return to the pool. The LSN is still acked at .commit.
                                        try releaseTxSlots(&event_proc, tx_slots_buf, &tx_slots_count);
                                    }
                                    const slot_idx = event_proc.packMutationToSlot(
                                        arena_allocator,
                                        rel,
                                        upd.new_tuple,
                                        upd.old_tuple,
                                        "UPDATE",
                                        wal_msg.wal_end,
                                    ) catch |err| switch (err) {
                                        error.EventDropped => break :blk_upd,
                                        else => return err,
                                    };
                                    tx_slots_buf[tx_slots_count] = slot_idx;
                                    tx_slots_count += 1;
                                    cdc_events += 1;
                                }
                            },
                            .delete => |del| blk_del: {
                                if (relation_map.get(del.relation_id)) |rel| {
                                    // Housekeeping on the DDL tracker is not client data: only its
                                    // INSERTs carry schema events (handled in the .insert prong).
                                    // Pruning old rows produces DELETEs that must never surface as
                                    // cdc.zebridge_ddl_events.* to consumers.
                                    if (std.mem.eql(u8, rel.name, "zebridge_ddl_events")) break :blk_del;
                                    if (std.mem.eql(u8, rel.name, "zebridge_catalogue")) {
                                        // A table taken out of the catalogue: its rules go, and
                                        // CDC_PUBLIC's filter shrinks with them.
                                        catalog_epoch.bump();
                                        catalogue_moved = true;
                                        break :blk_del;
                                    }
                                    // §10fn: one roster row gone. A principal with other
                                    // memberships left gets its smaller set republished (a
                                    // leave); the LAST membership gone is the revocation this
                                    // branch always meant — the key is purged and the ban
                                    // published, so the next resolve reads "no mapping" → the
                                    // open tenant. Never a cdc.zebridge_user_tenants.* event.
                                    // The DELETE carries the key columns (REPLICA IDENTITY
                                    // DEFAULT, PK = (principal, tenant_id)) — enough to name both.
                                    if (std.mem.eql(u8, rel.name, "zebridge_user_tenants")) {
                                        if (tx_slots_count >= tx_slots_buf.len) {
                                            try releaseTxSlots(&event_proc, tx_slots_buf, &tx_slots_count);
                                        }
                                        if (event_proc.packTenantRemoval(arena_allocator, rel, del.old_tuple, wal_msg.wal_end, true)) |maybe| {
                                            if (maybe) |slot_idx| {
                                                tx_slots_buf[tx_slots_count] = slot_idx;
                                                tx_slots_count += 1;
                                                cdc_events += 1;
                                            }
                                        } else |err| log.warn("tenant mapping removed: could not decode the key: {s}", .{@errorName(err)});
                                        break :blk_del;
                                    }
                                    if (event_proc.refused.verdictFor(rel.name) == .drop) break :blk_del;

                                    // ── The sweeper's reaps are not client data ──────────
                                    //
                                    // A table with a tombstone column never deletes from the
                                    // edge: `applyDelete` turns a client's delete into an
                                    // UPDATE that sets the tombstone, and clients act on that.
                                    // The only DELETEs such a table ever produces are the
                                    // sweeper reaping rows whose tombstones have aged out —
                                    // rows every client already removed when the soft delete
                                    // arrived.
                                    //
                                    // Forwarding them costs a message per reaped row per
                                    // client, for a row they know is gone, and a sweep of a
                                    // million tombstones is a million such messages.
                                    //
                                    // ⚠️ Suppressed **here**, not in PostgreSQL, because
                                    // PostgreSQL cannot express it. Measured: `publish` is a
                                    // publication-level option, so it cannot be set per table;
                                    // publications *union*, so a second one with
                                    // `publish='insert,update'` still emits the delete when
                                    // both are named on the slot; and a row filter
                                    // (`WHERE deleted_at IS NULL`) makes the table unwritable,
                                    // because the filter column is not in the replica identity.
                                    //
                                    // ⚠️ Only for tables that HAVE a tombstone. A table
                                    // without one deletes physically, those deletes are the
                                    // real thing, and dropping them would leave the row in
                                    // every replica forever with no later event to remove it.
                                    if (event_proc.hasTombstone(rel.name)) {
                                        log.debug("🧹 suppressed reap DELETE on '{s}': soft-deleted rows already reached clients as an update", .{rel.name});
                                        break :blk_del;
                                    }
                                    if (tx_slots_count >= tx_slots_buf.len) {
                                        // Long transaction: hand this batch over so the publisher can drain
                                        // and slots return to the pool. The LSN is still acked at .commit.
                                        try releaseTxSlots(&event_proc, tx_slots_buf, &tx_slots_count);
                                    }
                                    // A DELETE carries only the replica identity, so it is
                                    // the SMALLEST event a table produces — and therefore
                                    // the one most likely to lift a `row_too_large`
                                    // suspension whose cause is the row being deleted.
                                    const slot_idx = event_proc.packMutationToSlot(
                                        arena_allocator,
                                        rel,
                                        del.old_tuple,
                                        null,
                                        "DELETE",
                                        wal_msg.wal_end,
                                    ) catch |err| switch (err) {
                                        error.EventDropped => break :blk_del,
                                        else => return err,
                                    };
                                    tx_slots_buf[tx_slots_count] = slot_idx;
                                    tx_slots_count += 1;
                                    cdc_events += 1;
                                }
                            },
                            .truncate => |tr| for (tr.relation_ids) |id| {
                                const rel = relation_map.get(id) orelse continue;
                                for (truncated.items) |t| {
                                    if (std.mem.eql(u8, t, rel.name)) break;
                                } else {
                                    const name = try allocator.dupe(u8, rel.name);
                                    errdefer allocator.free(name);
                                    try truncated.append(allocator, name);
                                }
                            },
                            .commit => |commit| {
                                // Transaction confirmed — release all buffered slots to the publisher.
                                // On error, recycle remaining unreleased slots rather than leaking them.
                                var released: usize = 0;
                                while (released < tx_slots_count) : (released += 1) {
                                    event_proc.releaseSlotToQueue(tx_slots_buf[released]) catch |err| {
                                        log.err("Failed to release slot to publisher: {} — discarding {d} remaining slots", .{ err, tx_slots_count - released });
                                        for (tx_slots_buf[released..tx_slots_count]) |s| event_proc.discardSlot(s);
                                        break;
                                    };
                                }

                                const events_released_in_tx = tx_slots_count;
                                tx_slots_count = 0;

                                // After the release loop: what this reload publishes queues
                                // BEHIND everything the transaction itself produced.
                                if (catalogue_moved) {
                                    catalogue_moved = false;
                                    live_catalogue.reload(&publisher, &event_proc);
                                }
                                // Refused or no connection: asked again at the next commit.
                                if (truncated.items.len > 0 and refused.reseed(truncated.items, "TRUNCATE")) {
                                    for (truncated.items) |t| allocator.free(t);
                                    truncated.clearRetainingCapacity();
                                }

                                if (commit.commit_lsn != last_lsn) {
                                    // ⚠️ SIGNED. After PostgreSQL severs the stream and the bridge
                                    // reconnects, replication resumes from the slot's confirmed LSN
                                    // and replays commits the loop had already seen — commit_lsn
                                    // BELOW last_lsn. As an unsigned subtraction this was an
                                    // integer-overflow panic that took the bridge down on every
                                    // backend kill (found by scripts/scenarios/chaos.py, 2026-08-29).
                                    const lsn_diff: i128 = @as(i128, commit.commit_lsn) - @as(i128, last_lsn);
                                    log.debug("COMMIT: lsn={x} (delta: {d}, {d} events released)", .{ commit.commit_lsn, lsn_diff, events_released_in_tx });
                                    last_lsn = commit.commit_lsn;
                                } else {
                                    log.debug("COMMIT: lsn={x}", .{commit.commit_lsn});
                                }

                                // Tell publisher to flush immediately rather than waiting for max_age_ms
                                batch_pub.forceFlush();
                            },
                            else => {},
                        }
                    } else |err| {
                        // Fatal, whatever the message: a skipped row is confirmed past by the next
                        // commit or a drained keepalive, a skipped RELATION leaves later rows read
                        // with stale columns, a skipped BEGIN/COMMIT blurs the transaction. Stopped
                        // here, the slot keeps it and a fixed bridge replays it. No row content logged.
                        const tag: u8 = if (wal_msg.payload.len > 0) wal_msg.payload[0] else '?';
                        log.err("🔴 pgoutput decode failed ({s}) on a '{c}' message of {d} bytes at WAL {X}/{X}; slot '{s}', last acknowledged LSN {X}/{X} — stopping without confirming it: the slot keeps the change, and a start that fails here again needs a fixed bridge", .{
                            @errorName(err),         tag,                            wal_msg.payload.len,
                            wal_msg.wal_start >> 32, wal_msg.wal_start & 0xffffffff, parsed_args.slot_name,
                            last_ack_lsn >> 32,      last_ack_lsn & 0xffffffff,
                        });
                        return error.PgoutputDecodeFailed;
                    }
                }

                // Track the latest WAL position we've received and update metrics
                if (wal_msg.wal_end > 0) {
                    bytes_since_ack += wal_msg.payload.len;
                    metrics.updateLsn(wal_msg.wal_end);
                }

                // Send buffered status update if we hit byte threshold
                if (bytes_since_ack >= status_update_byte_threshold) {
                    // Only read atomic LSN when we're about to ACK
                    // The time now: this message may have waited 30 s for a slot of the ring.
                    gate.offer(batch_pub.getLastConfirmedLsn(event_proc.session), utils.getMilliTimestamp());
                    const confirmed_lsn = releasable(&gate, &publisher, losses_seen);
                    if (confirmed_lsn > last_ack_lsn) {
                        // Soft during an outage: the periodic timer keeps firing while the stream is
                        // down, and a `try` here killed the bridge mid-outage with error.NotConnected
                        // (pg_restart.py, 2026-09-03) — the reconnect loop owns recovery, an unsent
                        // status is just the next tick's job.
                        pg_stream.sendStatusUpdate(confirmed_lsn) catch |e| switch (e) {
                            error.NotConnected => {},
                            else => return e,
                        };
                        log.debug("✓ ACKed to PostgreSQL: LSN {x} (NATS confirmed, {d} bytes)", .{ confirmed_lsn, bytes_since_ack });
                        last_ack_lsn = confirmed_lsn;
                        bytes_since_ack = 0;
                        last_status_update_time = now_ms;
                        last_keepalive_time = now_s; // Reset keepalive timer
                    }
                }
            } else {
                // No message available - idle path.
                //
                // ⚠️ Block on the socket, do not sleep on a timer. `PQgetCopyData` returns
                // 0 as soon as libpq's buffer is drained, so a 1 ms sleep here woke this
                // loop ~1000×/s to find nothing: measured `iters=11617 idle=11616` per 15 s
                // window and ~4% CPU on a completely idle database.
                //
                // `poll()` wakes the instant PostgreSQL writes, so latency is unchanged or
                // better; the timeout only bounds how long we wait before re-checking the
                // keepalive and status-update deadlines below.
                prof_idle += 1;
                const wal_fd = pg_stream.socketFd();
                if (wal_fd >= 0) {
                    var pfd = [_]std.posix.pollfd{.{
                        .fd = wal_fd,
                        .events = std.posix.POLL.IN,
                        .revents = 0,
                    }};
                    _ = std.posix.poll(&pfd, idle_poll_timeout_ms) catch {
                        utils.sleep(1 * std.time.ns_per_ms);
                    };
                } else {
                    utils.sleep(1 * std.time.ns_per_ms);
                }
            }
        } else |err| {
            // A stream end is only GRACEFUL if we requested the shutdown. Otherwise
            // the server severed it — a killed walsender, a dropped link libpq read
            // as a clean COPY end — and a bridge that BREAKS here keeps running with
            // CDC silently dead (found by chaos.py's pg_terminate_backend phase:
            // the process stayed green, the mutation listener reconnected, and
            // replication was gone with pg_reconnects still 0). A severed stream is
            // reconnectable exactly like any other connection loss.
            if (err == error.StreamEnded and should_stop.load(.seq_cst)) {
                log.info("Stream ended (shutdown requested)", .{});
                break;
            }

            // Handle connection errors by reconnecting.
            if (err == error.StreamEnded) {
                log.warn("⚠️ Replication stream ended unexpectedly (server severed it) — reconnecting", .{});
            } else {
                log.warn("Connection lost: {}", .{err});
            }
            metrics.setConnected(false);

            // Discard any slots buffered for the in-flight transaction.
            // The stream broke before .commit arrived — those rows must not reach NATS.
            if (tx_slots_count > 0) {
                log.warn("Discarding {d} unpublished slots from incomplete transaction", .{tx_slots_count});
                for (tx_slots_buf[0..tx_slots_count]) |s| event_proc.discardSlot(s);
                tx_slots_count = 0;
            }

            log.info("Attempting to reconnect in 2 seconds...", .{});

            // Zero-allocation ring buffer: no reclaim needed

            utils.sleep(2000 * std.time.ns_per_ms); // 2 seconds

            // Get latest LSN and reconnect

            // Clean up old connection before reconnecting
            pg_stream.deinit();

            // Reconnect to replication stream
            pg_stream.connect() catch |conn_err| {
                log.err("Failed to reconnect: {}", .{conn_err});
                utils.sleep(Config.Retry.pg_reconnect_delay_seconds * std.time.ns_per_s);
                continue;
            };

            // Resumes from the slot, like the boot path — a reconnect happens
            // exactly when the walsender was severed (Finding 1's territory), the
            // moment changes are most likely to be in flight.
            pg_stream.startStreaming() catch |stream_err| {
                // A HELD slot, or database, is not a transient. A few retries cover PostgreSQL
                // reaping our own severed walsender; past that, another live bridge
                // owns the identity and this one is superseded — exit (with the
                // global flag, §10bu's lesson) rather than fight at reconnect
                // cadence forever. Everything else stays a retry.
                if (stream_err == error.SlotHeldByAnother or stream_err == error.DatabaseHeldByAnother) {
                    held_streak += 1;
                    if (held_streak >= 6) {
                        log.err("🔴 FATAL: the slot or the database is still held by another bridge after {d} reconnect attempts — superseded, shutting down.", .{held_streak});
                        should_stop.store(true, .seq_cst);
                        break;
                    }
                } else held_streak = 0;
                log.err("Failed to restart streaming: {}", .{stream_err});
                utils.sleep(Config.Retry.pg_reconnect_delay_seconds * std.time.ns_per_s);
                continue;
            };
            held_streak = 0;
            event_proc.newSession(init.io);
            // Positions of the connection before: PostgreSQL may have moved to a standby that is behind them,
            // and confirming them there would skip what it writes next.
            gate.reset();
            last_ack_lsn = 0;
            latest_wal_end = 0;

            log.info("✓ Reconnected to WAL stream, resumed from the slot's confirmed position", .{});
            metrics.recordReconnect();
            metrics.setConnected(true);
        }
    }

    // Graceful shutdown: signal flush thread to stop and wait for completion
    log.info("🛑 Shutdown initiated - signaling flush thread to stop...", .{});

    // CRITICAL: Signal should_stop BEFORE waiting for completion
    batch_pub.should_stop.store(true, .seq_cst);

    const initial_queue_len = batch_pub.pending_events.len();
    if (initial_queue_len > 0) {
        log.info("📤 Queue has {d} events waiting to be published...", .{initial_queue_len});
    }

    const shutdown_timeout_seconds = 30;
    const start_time = @as(i64, @intCast(c.time(null)));
    var last_log_time: i64 = 0;

    // Wait for flush thread to complete (both queue empty AND final flush done)
    while (!batch_pub.isFlushComplete()) {
        const elapsed = @as(i64, @intCast(c.time(null))) - start_time;
        if (elapsed > shutdown_timeout_seconds) {
            const remaining = batch_pub.pending_events.len();
            log.warn("⚠️ Shutdown timeout reached - {d} events may not have been published", .{remaining});
            break;
        }

        // Log progress every second
        if (elapsed - last_log_time >= 1) {
            const remaining = batch_pub.pending_events.len();
            if (remaining > 0 or !batch_pub.isFlushComplete()) {
                log.info("📊 Draining: {d} events in queue, flush thread working...", .{remaining});
            }
            last_log_time = elapsed;
        }

        utils.sleep(100 * std.time.ns_per_ms); // 100ms
    }

    // Send final ACK to PostgreSQL with last confirmed LSN
    // Only what the gate releases: a position NATS acknowledged moments ago may not be on its disk yet,
    // and the slot replays it at the next start (JetStream's dedup absorbs it).
    gate.offer(batch_pub.getLastConfirmedLsn(event_proc.session), utils.getMilliTimestamp());
    const final_lsn = releasable(&gate, &publisher, losses_seen);
    if (final_lsn > last_ack_lsn) {
        pg_stream.sendStatusUpdate(final_lsn) catch |err| {
            log.warn("Failed to send final ACK: {}", .{err});
        };
        log.info("📨 Final ACK sent to PostgreSQL: LSN {x}", .{final_lsn});
    }

    log.info("\n=== Bridge Session Summary ------------------------------", .{});
    log.info("Total WAL messages received: {d}", .{msg_count});
    log.info("CDC events published to NATS: {d}", .{cdc_events});
    if (boot_fatal.load(.acquire)) {
        // Not "gracefully": a listener gave up on its first NATS connection. The FATAL
        // line above says which and why; this is what makes the shell and the
        // supervisor agree with it.
        log.err("🔴 Bridge stopped because of a startup fault — see the FATAL line above", .{});
        return error.StartupFault;
    }

    log.info("Bridge stopped gracefully\n", .{});
}

/// Are two subject filters the same set? Order-insensitive, exact strings.
fn streamSubjectsEqual(have: []const []const u8, wanted: []const []const u8) bool {
    if (have.len != wanted.len) return false;
    outer: for (wanted) |w| {
        for (have) |h| if (std.mem.eql(u8, h, w)) continue :outer;
        return false;
    }
    return true;
}

/// Boot-time stream reconciliation (see the call site above). Creation parameters
/// mirror what nats-init used to apply — file storage, limits retention, s2, 8d CDC /
/// 7d INIT — except max_bytes, deliberately 1G: JetStream treats every stream's
/// max_bytes as a reservation against the server's storage budget, and a boot that
/// reserves 10G per tenant refuses to create anything on a small server.
/// The catalogue as a LIVE input (§10bj). Until this existed the rule maps,
/// `topology.public_tables` and CDC_PUBLIC's subject filter were read once at boot, so
/// a table enabled while the bridge ran hit `isCdcRoutable == false` and was refused
/// with "restart the bridge". Now `zebridge_catalogue` rides the publication and each
/// of its rows, arriving through the WAL (PROTOCOL §0: the signal is never read back
/// from NATS), triggers this: re-read the rules (env entries still win; the catalogue
/// adds, replaces and removes the rest), re-point the public set, reconcile the
/// streams, lift `no_cdc_subject` refusals, and publish the schema of every table that
/// became routable — the DDL event that would have carried it was refused at the time.
///
/// Runs on the replication thread. The snapshot producer and the fleet monitor read what it
/// rewrites from their own threads, so both sides hold `Topology.reload_lock`; the mutation
/// listener holds the env-only copy and reads the catalogue itself.
/// Never fails the loop: a reload that cannot complete logs and leaves the previous
/// state in place, which is exactly what a restart-only bridge had.
const LiveCatalogue = struct {
    allocator: std.mem.Allocator,
    pg_config: *const pg_conn.PgConf,
    tenant_rules: *Config.EventClassification.TransitionRules,
    sync_rules: *Config.EventClassification.TransitionRules,
    cat: *catalogue.Load,
    topo: *topology_mod.Topology,
    refused: *refused_tables.Registry,
    publication_name: []const u8,
    stream_limits: Config.StreamLimits,
    readings_limits: Config.StreamLimits,
    /// Tables whose descriptors a reload decided to publish and could not (owned names).
    /// The swap to the fresh catalogue happens before the publication, so after a failure
    /// the in-memory adverts already agree and the next reload would see nothing to do:
    /// these ride every reload until one publishes them.
    unpublished: std.ArrayList([]u8) = .empty,

    fn reload(self: *LiveCatalogue, publisher: anytype, event_proc: anytype) void {
        var fresh = catalogue.loadRules(self.allocator, self.pg_config, self.tenant_rules, self.sync_rules);
        if (!fresh.available) {
            log.warn("🗂️ catalogue moved but could not be re-read — routing unchanged until the next row", .{});
            fresh.deinit(self.allocator);
            return;
        }
        // Swap the scope lists under the topology, then free the old ones. When the
        // tenant list came back empty the old one stays (boot kept the grammar's, and
        // an empty read is a degraded read, not a revocation).
        var old = self.cat.*;
        // §10df: a table whose seed_epoch moved gets its descriptor republished below —
        // that is how a running client learns to forget its watermark. Keys point
        // into `fresh`, which becomes `self.cat` a few lines down.
        var epoch_moved: std.ArrayList([]const u8) = .empty;
        defer epoch_moved.deinit(self.allocator);
        {
            var it = fresh.epochs.iterator();
            while (it.next()) |e| {
                const was = old.epochs.get(e.key_ptr.*) orelse 0;
                if (was != e.value_ptr.*) epoch_moved.append(self.allocator, e.key_ptr.*) catch {};
            }
        }
        // What each descriptor advertises about incarnations, before and after: the switch
        // and the identities are read on every reload, and a table whose advert changed must
        // be republished even if nothing else about it did — a stored descriptor that still
        // omits `incarnation` invites unstamped writes the gate cannot judge.
        var advert_moved: std.ArrayList([]const u8) = .empty;
        defer advert_moved.deinit(self.allocator);
        {
            var it = fresh.epochs.keyIterator();
            while (it.next()) |k| {
                if (!std.meta.eql(old.advert(k.*), fresh.advert(k.*))) advert_moved.append(self.allocator, k.*) catch {};
            }
        }
        if (fresh.tenants.len == 0) {
            fresh.tenants = old.tenants;
            old.tenants = &.{};
            std.mem.swap([]const []const u8, &fresh.readings, &old.readings); // borrows the names just kept
        }
        self.topo.replaceLists(fresh.publics, if (fresh.tenants.len > 0) fresh.tenants else self.topo.tenants);
        self.cat.* = fresh;
        old.deinit(self.allocator);

        // Only the tenants not known to have their streams: this runs between two transactions, and asking NATS
        // about 1,000 tenants held every tenant's changes for half a second at each new one.
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        var scope = self.topo.*;
        scope.tenants = event_proc.tenantsWithoutStreams(arena.allocator()) catch self.topo.tenants;
        var made = true;
        reconcileCdcStreams(self.allocator, publisher, &scope, self.stream_limits) catch |err| {
            made = false;
            log.err("🗂️ catalogue reloaded but the streams could not be reconciled ({s}) — a new public table stays unrouted until the next row", .{@errorName(err)});
        };
        const sensed = among(arena.allocator(), self.cat.readings, scope.tenants) catch self.cat.readings;
        reconcileReadingsStreams(self.allocator, publisher, &scope, sensed, self.readings_limits) catch |err| {
            made = false;
            log.err("📟 a new tenant's readings stream could not be made ({s}) — its sensors' readings are not stored until the next reload", .{@errorName(err)});
        };
        // Not noted: asked about again at the next mapping.
        if (made) for (scope.tenants) |t| event_proc.noteStreams(t) catch {};

        // Symmetric, per table the read changed: routable now → lift a standing
        // `no_cdc_subject` refusal and publish the schema its refused DDL event never
        // did; unrouted now (taken out of the catalogue) → refuse it here and now,
        // because its next row would otherwise block the publisher on a subject no
        // stream matches — the outage that refusal exists to prevent.
        // `publishBootSchemas` then does the right thing for each: a descriptor for a
        // routable table, a suspension for a refused one.
        var republish: std.ArrayList([]const u8) = .empty;
        defer republish.deinit(self.allocator);
        // §10du: the clients are now empty and waiting for a full under the new epoch;
        // the producer cuts it on its cadence (minutes) unless asked — so ask.
        // …and when a table is newly declared: a fresh `zebridge_enable` has epoch 0, which
        // "moves" nothing, and its first chain then waited for the cadence — up to
        // GENERATION_CADENCE_SECONDS with no manifest for a table clients are already
        // told about (collist.py measured it: the replica said "no chain yet" for the
        // whole 120 s wait, the producer cut it at the 300 s tick). Ask now.
        if (epoch_moved.items.len > 0 or self.cat.changed.len > 0) generation_producer.GenerationProducer.kick();
        for (epoch_moved.items) |tbl| {
            log.info("🗂️ '{s}': seed epoch moved to {d} — descriptor republished, clients re-seed", .{ tbl, self.cat.epochs.get(tbl) orelse 0 });
            republish.append(self.allocator, tbl) catch {};
        }
        for (advert_moved.items) |tbl| {
            for (republish.items) |r| {
                if (std.mem.eql(u8, r, tbl)) break;
            } else {
                log.info("🗂️ '{s}': its incarnation advert is now {s} — descriptor republished", .{ tbl, @tagName(self.cat.advert(tbl)) });
                republish.append(self.allocator, tbl) catch {};
            }
        }
        for (self.cat.changed) |tbl| {
            if (self.topo.isCdcRoutable(tbl, self.tenant_rules.contains(tbl))) {
                if (self.refused.reasonFor(tbl) == .no_cdc_subject) {
                    self.refused.clear(tbl);
                    log.info("🗂️ '{s}' is routable now — refusal lifted", .{tbl});
                }
            } else if (self.refused.reasonFor(tbl) == null) {
                self.refused.refuse(tbl, .no_cdc_subject) catch |err| {
                    log.err("🗂️ '{s}' left the catalogue but could not be refused ({s}) — its rows would block the publisher", .{ tbl, @errorName(err) });
                };
                log.warn("🗂️ '{s}' left the catalogue — refused (no CDC subject) until it is declared again", .{tbl});
            }
            republish.append(self.allocator, tbl) catch {};
        }
        // §10dk: a changed catalogue row can fix — or break — a table's tenant column
        // (`no_tenant_column`, `tenant_not_in_replica_identity` were boot-only checks):
        // re-run preflight's tenant checks for the changed tables, lifting first so a
        // fix lifts and a break refuses, live.
        {
            var subset = Config.EventClassification.TransitionRules.init(self.allocator);
            defer subset.deinit();
            for (self.cat.changed) |tbl| {
                const r = self.refused.reasonFor(tbl);
                if (r == .no_tenant_column or r == .tenant_not_in_replica_identity) self.refused.clear(tbl);
                if (self.tenant_rules.get(tbl)) |cols| subset.put(tbl, cols) catch {};
            }
            if (subset.count() > 0) {
                var std_cfg = self.pg_config.*;
                std_cfg.replication = false;
                if (pg_conn.connect(self.allocator, std_cfg)) |conn| {
                    defer c.PQfinish(conn);
                    preflight.reportTenantColumns(self.allocator, conn, self.publication_name, &subset, self.refused) catch |err| {
                        log.warn("🗂️ tenant re-check after the reload failed ({s}) — the boot check stands", .{@errorName(err)});
                    };
                } else |err| {
                    log.warn("🗂️ tenant re-check after the reload skipped (no connection: {s})", .{@errorName(err)});
                }
            }
        }
        // And any table the catalogue routes that a DDL event refused BEFORE this
        // read (a CREATE TABLE ahead of its zebridge_enable, in another transaction).
        var it = self.tenant_rules.keyIterator();
        while (it.next()) |k| self.liftIfUnrouted(k.*, &republish);
        for (self.topo.public_tables) |t| self.liftIfUnrouted(t, &republish);
        for (self.unpublished.items) |tbl| {
            for (republish.items) |r| {
                if (std.mem.eql(u8, r, tbl)) break;
            } else republish.append(self.allocator, tbl) catch {};
        }
        // A catalogued table whose descriptor says it cannot be written may hold a verdict
        // taken before its grant: a re-created table's CREATE event and its epoch move both
        // publish before `zebridge_enable` grants the writer, and the enable then rewrites the
        // catalogue row unchanged, so nothing above lists it. Clients refuse new edits on
        // `writable: false`, so it is asked again here (only the tables not reported
        // writable, one query each) and republished when the answer changed.
        {
            var it_w = self.cat.epochs.keyIterator();
            while (it_w.next()) |k| {
                const was = event_proc.writable.get(k.*);
                if (was == true) continue;
                event_proc.reportEdgeWritability(k.*);
                if (event_proc.writable.get(k.*) == was) continue;
                for (republish.items) |r| {
                    if (std.mem.eql(u8, r, k.*)) break;
                } else {
                    log.info("🗂️ '{s}': its writability is now known ({?}) — descriptor republished", .{ k.*, event_proc.writable.get(k.*) });
                    republish.append(self.allocator, k.*) catch {};
                }
            }
        }
        if (republish.items.len > 0) {
            // The writability verdict was computed at each table's DDL event — for a
            // pre-existing table, BEFORE zebridge_enable granted the writer role — so
            // the descriptor would carry `writable: false`. Re-run the report against
            // the grants as they are now, then publish.
            for (republish.items) |tbl| event_proc.reportEdgeWritability(tbl);
            const published = if (publishFailInjected())
                error.TestFault
            else
                event_proc.publishBootSchemas(self.allocator, republish.items);
            if (published) |_| {
                for (self.unpublished.items) |t| self.allocator.free(t);
                self.unpublished.clearRetainingCapacity();
            } else |err| {
                log.err("🗂️ catalogue reloaded but {d} schema(s) could not be published ({s}) — retried with the next reload", .{ republish.items.len, @errorName(err) });
                // Owned copies first: `republish` may point into `unpublished` itself.
                var keep: std.ArrayList([]u8) = .empty;
                for (republish.items) |t| {
                    const copy = self.allocator.dupe(u8, t) catch continue;
                    keep.append(self.allocator, copy) catch self.allocator.free(copy);
                }
                for (self.unpublished.items) |t| self.allocator.free(t);
                self.unpublished.deinit(self.allocator);
                self.unpublished = keep;
            }
        }
        log.info("🗂️ catalogue reloaded live: {d} public, {d} tenant-scoped rule(s), {d} table(s) changed, {d} schema(s) published", .{
            self.topo.public_tables.len, self.tenant_rules.count(), self.cat.changed.len, republish.items.len,
        });
    }

    /// Fault build: a reload's publication fails while the file `ZB_TEST_PUBLISH_FAIL_FILE` exists.
    fn publishFailInjected() bool {
        if (comptime !@import("build_options").test_faults) return false;
        const path = std.c.getenv("ZB_TEST_PUBLISH_FAIL_FILE") orelse return false;
        if (std.c.access(path, 0) != 0) return false;
        log.warn("ZB_TEST_PUBLISH_FAIL_FILE fired: the reload's publication fails", .{});
        return true;
    }

    fn liftIfUnrouted(self: *LiveCatalogue, table: []const u8, republish: *std.ArrayList([]const u8)) void {
        if (self.refused.reasonFor(table) != .no_cdc_subject) return;
        self.refused.clear(table);
        for (republish.items) |r| if (std.mem.eql(u8, r, table)) return;
        republish.append(self.allocator, table) catch {};
        log.info("🗂️ '{s}' is routable now — refusal lifted", .{table});
    }
};

/// The feed restarts with the slot. When this boot CREATED the replication slot,
/// nothing between the previous slot's last confirmed LSN and now was ever published
/// (a lost slot, or an operator's drop), and the CDC streams' numbering would show no
/// hole for it — a client resuming by position would silently miss every change in
/// that window. So the streams are deleted (reconcileCdcStreams recreates them, seq 1),
/// the chain bookkeeping is cleared (the producer's next tick builds a FULL for every
/// table, with cutoff_seq on the new feed), and the stale manifests are purged so no
/// client seeds against the old feed's cutoffs in the meantime. Every client then sees
/// its stored position beyond last_seq, takes the gap, and re-seeds from a fresh full.
/// Loud, never fatal: a step that fails leaves the previous state, and says so.
fn restartFeed(
    allocator: std.mem.Allocator,
    publisher: anytype,
    topo: *const topology_mod.Topology,
    pg_config: *const pg_conn.PgConf,
) void {
    const js = if (publisher.js) |*j| j else {
        log.err("🔁 new replication slot → new feed, but JetStream is unreachable: streams NOT restarted — clients may resume past a hole", .{});
        return;
    };
    var deleted: usize = 0;
    for (topo.tenants) |tenant| {
        var name_buf: [256]u8 = undefined;
        const prefix = topo.cdc_stream_prefix;
        @memcpy(name_buf[0..prefix.len], prefix);
        @memcpy(name_buf[prefix.len..][0..tenant.len], tenant);
        const stream_name = name_buf[0 .. prefix.len + tenant.len];
        if (publisher.streamExists(stream_name)) {
            js.deleteStream(stream_name) catch |err| {
                log.err("🔁 new feed: could not delete {s} ({s}) — its numbering continues, clients on it may miss the hole", .{ stream_name, @errorName(err) });
                continue;
            };
            deleted += 1;
        }
    }
    if (publisher.streamExists(topo.cdc_stream_public)) {
        js.deleteStream(topo.cdc_stream_public) catch |err| {
            log.err("🔁 new feed: could not delete {s} ({s})", .{ topo.cdc_stream_public, @errorName(err) });
        };
        deleted += 1;
    }
    // The producer's memory: no rows → its next tick is a FULL for every table.
    var rows_cleared = false;
    if (pg_config.connInfo(allocator, false)) |conninfo| {
        defer allocator.free(conninfo);
        if (c.PQconnectdb(conninfo.ptr)) |conn| {
            defer c.PQfinish(conn);
            if (c.PQstatus(conn) == c.CONNECTION_OK) {
                const res = c.PQexec(conn, "DELETE FROM public.zebridge_generations");
                defer c.PQclear(res);
                rows_cleared = c.PQresultStatus(res) == c.PGRES_COMMAND_OK;
                if (!rows_cleared) log.err("🔁 new feed: could not clear zebridge_generations ({s}) — the next chain is a delta against the old feed's cutoff", .{c.PQerrorMessage(conn)});
            }
        }
    } else |_| {}
    // The stale manifests: gone until the producer republishes on the new feed.
    var manifests_cleared = false;
    if (js.kvManager().deleteBucket(topo.kv_generations)) |_| {
        manifests_cleared = true;
    } else |err| log.warn("🔁 new feed: could not drop the {s} bucket ({s}) — clients may read a manifest whose cutoff_seq belongs to the old feed until the next tick", .{ topo.kv_generations, @errorName(err) });
    log.warn("🔁 new replication slot → new feed: {d} CDC stream(s) deleted and recreated below, chain rows {s}, manifests {s} — every client re-seeds from a fresh full (NOTES §10bm)", .{
        deleted, if (rows_cleared) "cleared" else "KEPT", if (manifests_cleared) "purged" else "KEPT",
    });
}

fn readingsLimits(rc: anytype) Config.StreamLimits {
    return .{ .max_age_seconds = rc.readings_max_age_seconds, .max_bytes = rc.readings_max_bytes, .max_msgs = -1 };
}

/// Those of `names` that are in `set`, in order.
fn among(a: std.mem.Allocator, names: []const []const u8, set: []const []const u8) ![]const []const u8 {
    var list: std.ArrayList([]const u8) = .empty;
    for (names) |n| for (set) |s| {
        if (std.mem.eql(u8, n, s)) break try list.append(a, n);
    };
    return list.toOwnedSlice(a);
}

/// The tenants that get a readings stream: those declared to have sensors, and the open one
/// exactly once (sensors minted without a tenant publish there). Unlike CDC there is no PUBLIC
/// stream to fold it into: `READINGS_<open>` is a stream like the others.
fn readingsTenants(a: std.mem.Allocator, open_tenant: []const u8, declared: []const []const u8) ![]const []const u8 {
    var list: std.ArrayList([]const u8) = .empty;
    try list.append(a, open_tenant);
    for (declared) |t| {
        if (std.mem.eql(u8, t, open_tenant)) continue;
        try list.append(a, t);
    }
    return list.toOwnedSlice(a);
}

test "readings: one stream per declared tenant, the open tenant once" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const got = try readingsTenants(a, "_default", &.{ "acme", "_default", "beta" });
    try std.testing.expectEqual(@as(usize, 3), got.len);
    try std.testing.expectEqualStrings("_default", got[0]);
    try std.testing.expectEqualStrings("acme", got[1]);
    try std.testing.expectEqualStrings("beta", got[2]);
    try std.testing.expectEqual(@as(usize, 1), (try readingsTenants(a, "_default", &.{})).len);
    const new = try among(a, &.{ "acme", "beta" }, &.{ "aardvark", "beta" });
    try std.testing.expectEqual(@as(usize, 1), new.len);
    try std.testing.expectEqualStrings("beta", new[0]);
}

/// Readings (examples/16-archive): `READINGS_<tenant>` on `sensors.<tenant>.>`, made
/// for the tenants declared to have sensors: an empty stream still costs memory, a raft group
/// in a cluster, and its whole byte cap of reserved disk. A stream that exists is never
/// deleted, declared or not. Bounded by age and bytes, discard old.
/// One stream per tenant, never a shared one: the stream name is what a grant can see.
fn reconcileReadingsStreams(
    allocator: std.mem.Allocator,
    publisher: anytype,
    topo: *const topology_mod.Topology,
    declared: []const []const u8,
    limits: Config.StreamLimits,
) !void {
    // Also called by a catalogue reload, while other threads publish (Publisher.borrow).
    const borrowed = publisher.borrow() orelse return error.NotConnected;
    defer borrowed.release();
    const js = borrowed.js;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var made: usize = 0;
    for (try readingsTenants(a, topo.open_tenant, declared)) |tenant| {
        const name = try std.fmt.allocPrint(a, "{s}{s}", .{ topo.readings_stream_prefix, tenant });
        if (js.getStreamInfo(name)) |info_const| {
            var info = info_const;
            defer info.deinit();
            _ = try reconcileLimits(js, &info.value, limits, null, false);
        } else |_| {
            const subj = try std.fmt.allocPrint(a, "{s}.{s}.>", .{ topo.subject_readings_prefix, tenant });
            var res = try js.addStream(.{
                .num_replicas = replicas.count,
                .name = name,
                .subjects = &.{subj},
                .max_age = limits.max_age_seconds * std.time.ns_per_s,
                .max_bytes = limits.max_bytes,
                .discard = .old,
                .duplicate_window = dupWindowFor(limits.max_age_seconds * std.time.ns_per_s, 0),
                .compression = .s2,
            });
            res.deinit();
            made += 1;
        }
    }
    if (made > 0) log.info("📟 created {d} readings stream(s) ({s}<tenant> on {s}.<tenant>.>, {d}s, {d} bytes each)", .{ made, topo.readings_stream_prefix, topo.subject_readings_prefix, limits.max_age_seconds, limits.max_bytes });
}

fn cdcLimits(rc: anytype) Config.StreamLimits {
    return .{ .max_age_seconds = rc.cdc_max_age_seconds, .max_bytes = rc.cdc_max_bytes, .max_msgs = rc.cdc_max_msgs };
}

/// The stored config back WHOLE, with only what moved replaced — `updateStream`
/// serializes everything, so a partial config would silently reset the rest to
/// defaults. Limits are compared one by one and each move is said: a changed
/// CDC_MAX_AGE_SECONDS used to be inert on a deployment whose streams already
/// existed, visible in the env file and absent from the server (§10eg). Returns
/// whether an update was sent.
/// `direct`: a CDC stream, which clients read one message of by direct get (the message at their
/// position, checked at each reconnect: a stream NATS rewrote after a power loss).
fn reconcileLimits(js: anytype, info: anytype, limits: Config.StreamLimits, subjects: ?[]const []const u8, direct: bool) !bool {
    var cfg = info.config;
    const want_age: u64 = limits.max_age_seconds * std.time.ns_per_s;
    const age_moved = cfg.max_age != want_age;
    const bytes_moved = cfg.max_bytes != limits.max_bytes;
    const msgs_moved = cfg.max_msgs != limits.max_msgs;
    const direct_moved = direct and !(cfg.allow_direct orelse false);
    if (subjects == null and !age_moved and !bytes_moved and !msgs_moved and !direct_moved) return false;
    if (direct_moved) log.info("🛠️ {s} allow_direct on (clients check the message at their position)", .{cfg.name});
    if (direct) cfg.allow_direct = true;
    if (subjects) |s| cfg.subjects = s;
    if (age_moved) log.info("🛠️ {s} max_age {d}s → {d}s", .{ cfg.name, cfg.max_age / std.time.ns_per_s, limits.max_age_seconds });
    if (bytes_moved) log.info("🛠️ {s} max_bytes {d} → {d}", .{ cfg.name, cfg.max_bytes, limits.max_bytes });
    if (msgs_moved) log.info("🛠️ {s} max_msgs {d} → {d}", .{ cfg.name, cfg.max_msgs, limits.max_msgs });
    cfg.max_age = want_age;
    cfg.max_bytes = limits.max_bytes;
    cfg.max_msgs = limits.max_msgs;
    cfg.duplicate_window = dupWindowFor(want_age, cfg.duplicate_window);
    var res = try js.updateStream(cfg);
    res.deinit();
    return true;
}

/// JetStream refuses a stream whose max_age is shorter than its duplicate-tracking
/// window (StreamInvalidConfig), and that window defaults to two minutes — so an age
/// under 120 s could neither be set nor reconciled (measured: the wall's phase 2,
/// `CDC_MAX_AGE_SECONDS=30`, boot refused). The window follows the age down; it never
/// needs to be longer than the messages live. `stored` 0 means the server default.
fn dupWindowFor(max_age_ns: u64, stored: u64) u64 {
    const default_ns: u64 = 2 * 60 * std.time.ns_per_s;
    const current = if (stored == 0) default_ns else stored;
    return if (max_age_ns > 0 and current > max_age_ns) max_age_ns else current;
}

/// §10kk: the streams and buckets the CDC reconciliation does not cover — MUTATIONS,
/// VERDICTS and the schemas / tenants / generations KV buckets — created when missing,
/// so a production host needs no provisioning step (only the dev scripts had one). An
/// existing one is left exactly as it is: its limits are the deployment's policy. The
/// `live` bucket stays with the fleet monitor, which also reconciles its TTL.
fn ensureBaseTopology(
    allocator: std.mem.Allocator,
    publisher: anytype,
    topo: *const topology_mod.Topology,
    backlog_per_principal: i64,
    admission_limits: ?mutation_admission.Limits,
) !void {
    const js = if (publisher.js) |*j| j else return error.NotConnected;
    const two_hours: u64 = 2 * 3600 * std.time.ns_per_s;
    const one_gib: i64 = 1 << 30;

    if (admission_limits) |limits| {
        try mutation_admission.ensureStream(js.*, allocator, topo, limits);
    } else if (js.getStreamInfo(topo.stream_mutations)) |info_const| {
        var info = info_const;
        info.deinit();
    } else |_| {
        const writes = try std.fmt.allocPrint(allocator, "{s}.>", .{topo.subject_mutations_prefix});
        defer allocator.free(writes);
        const dead = try std.fmt.allocPrint(allocator, "{s}.>", .{topo.mutation_error_prefix});
        defer allocator.free(dead);
        // Compatibility mode: this is a full-subject cap, hence per table/operation,
        // not an aggregate principal quota. Production uses admission_limits above.
        var res = try js.addStream(.{
            .num_replicas = replicas.count,
            .name = topo.stream_mutations,
            .subjects = &.{ writes, dead },
            .retention = .workqueue,
            .max_age = two_hours,
            .max_bytes = one_gib,
            .discard = .new,
            .max_msgs_per_subject = backlog_per_principal,
            .discard_new_per_subject = true,
        });
        res.deinit();
        log.info("🆕 created legacy stream {s} ({s}, {s}; {d} queued writes per route; enable MUTATION_ADMISSION for aggregate quotas)", .{ topo.stream_mutations, writes, dead, backlog_per_principal });
    }

    if (js.getStreamInfo(topo.stream_verdicts)) |info_const| {
        var info = info_const;
        info.deinit();
    } else |_| {
        const acks = try std.fmt.allocPrint(allocator, "{s}.>", .{topo.mutation_ack_prefix});
        defer allocator.free(acks);
        // One verdict per msg_id, and a new ban replaces the old one; `discard old`: a
        // verdict pushed out early costs an offline client one idempotent replay (§10jj).
        var res = try js.addStream(.{
            .num_replicas = replicas.count,
            .name = topo.stream_verdicts,
            .subjects = &.{acks},
            .max_age = two_hours,
            .max_bytes = one_gib,
            .discard = .old,
            .max_msgs_per_subject = 1,
            .allow_direct = true,
        });
        res.deinit();
        log.info("🆕 created stream {s} ({s})", .{ topo.stream_verdicts, acks });
    }

    const km = js.kvManager();
    const buckets = [_]struct { name: []const u8, history: u8 }{
        .{ .name = topo.kv_schemas, .history = 10 },
        .{ .name = topo.kv_tenants, .history = 1 },
        .{ .name = topo.kv_generations, .history = 1 },
        // Readings: each tenant's archive manifest, written by its archiver (§16-archive).
        .{ .name = topo.kv_manifests, .history = 10 },
    };
    for (buckets) |b| {
        // Open first: creating over an existing bucket is refused (10058) and logged at
        // error level by the library (§10dr).
        if (km.openBucket(b.name)) |kv_const| {
            var kv = kv_const;
            kv.deinit();
        } else |err| switch (err) {
            error.BucketNotFound, error.StreamNotFound => {
                var kv = try km.createBucket(.{ .bucket = b.name, .history = b.history, .replicas = replicas.count });
                kv.deinit();
                log.info("🆕 created bucket {s} (history {d})", .{ b.name, b.history });
            },
            else => return err,
        }
    }
}

/// NATS_REPLICAS on the streams that already exist (replicas.zig): every stream of the
/// account — KV buckets' and object stores' included — is brought to the wanted count, so a
/// hub that grows from one nats-server to a three-member cluster gets its copies at the next
/// boot. Raw JSON, not the library's types: a leaf projection has `sources` and no `subjects`
/// (its typed info does not parse), and a config sent back must keep every field, also those
/// the library does not model. Names are read page by page: JetStream answers at most 1,024
/// a page, and the library's listStreamNames asserts that the first page holds them all.
fn reconcileReplicas(allocator: std.mem.Allocator, publisher: anytype) !void {
    const conn = publisher.conn orelse return error.NotConnected;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const api = if (publisher.config.endpoint.js_domain) |d| try std.fmt.allocPrint(a, "$JS.{s}.API", .{d}) else "$JS.API";
    const timeout: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } };
    const Page = struct { total: usize = 0, streams: ?[]const []const u8 = null, @"error": ?std.json.Value = null };
    var names: std.ArrayList([]const u8) = .empty;
    while (true) {
        const body = try std.fmt.allocPrint(a, "{{\"offset\":{d}}}", .{names.items.len});
        const msg = try conn.request(try std.fmt.allocPrint(a, "{s}.STREAM.NAMES", .{api}), body, timeout);
        defer msg.deinit();
        const page = try std.json.parseFromSliceLeaky(Page, a, msg.data, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (page.@"error" != null) return error.StreamNamesRefused;
        const got = page.streams orelse &.{};
        try names.appendSlice(a, got);
        if (got.len == 0 or names.items.len >= page.total) break;
    }
    var moved: usize = 0;
    for (names.items) |name| {
        const info = try conn.request(try std.fmt.allocPrint(a, "{s}.STREAM.INFO.{s}", .{ api, name }), "{}", timeout);
        defer info.deinit();
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, info.data, .{ .allocate = .alloc_always });
        if (parsed != .object) return error.StreamInfoRefused;
        const cfg_value = parsed.object.get("config") orelse return error.StreamInfoRefused;
        if (cfg_value != .object) return error.StreamInfoRefused;
        var cfg = cfg_value.object;
        const have: i64 = if (cfg.get("num_replicas")) |v| (if (v == .integer) v.integer else 1) else 1;
        if (have == replicas.count) continue;
        log.info("🛠️ {s} replicas {d} → {d}", .{ name, have, replicas.count });
        try cfg.put(a, "num_replicas", .{ .integer = replicas.count });
        var out: std.Io.Writer.Allocating = .init(a);
        try std.json.Stringify.value(std.json.Value{ .object = cfg }, .{}, &out.writer);
        const res = try conn.request(try std.fmt.allocPrint(a, "{s}.STREAM.UPDATE.{s}", .{ api, name }), out.written(), timeout);
        defer res.deinit();
        const answer = try std.json.parseFromSliceLeaky(struct { @"error": ?struct { description: []const u8 = "" } = null }, a, res.data, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        if (answer.@"error") |e| {
            log.err("🔴 {s}: JetStream refused {d} replicas: {s}", .{ name, replicas.count, e.description });
            return error.ReplicasRefused;
        }
        moved += 1;
    }
    log.info("🧬 {d} stream(s), {d} copies each{s}", .{ names.items.len, replicas.count, if (moved > 0) " (some were just changed)" else "" });
}

fn reconcileCdcStreams(
    allocator: std.mem.Allocator,
    publisher: anytype,
    topo: *const topology_mod.Topology,
    limits: Config.StreamLimits,
) !void {
    // Also called by a catalogue reload, while other threads publish (Publisher.borrow).
    const borrowed = publisher.borrow() orelse return error.NotConnected;
    defer borrowed.release();
    const js = borrowed.js;

    // Restricted leaves consume filtered manifest projections, never the shared KV.
    if (publisher.config.endpoint.js_domain) |domain|
        try @import("leaf_scope.zig").ensureProjections(allocator, borrowed.conn, topo, domain);

    // ── per-tenant streams: ensure, create when missing ─────────────────────────
    for (topo.tenants) |tenant| {
        // ⚠️ The OPEN tenant's rows ride CDC_PUBLIC — `cdc.<open>.>` is already in its
        // subject filter. A `_default` row in `zebridge_user_tenants` (a DBA enrolling
        // someone into the open tenant, or any tool copying mappings) used to reach this
        // loop and try to create CDC__default, whose subject overlaps CDC_PUBLIC —
        // StreamSubjectOverlap, and the boot refusal below took the bridge down
        // (measured 2026-09-03: one such mapping made every boot fail).
        if (std.mem.eql(u8, tenant, topo.open_tenant)) {
            log.info("↩️  tenant list contains the open tenant '{s}' — its stream is CDC_PUBLIC, skipping", .{tenant});
            continue;
        }
        var name_buf: [256]u8 = undefined;
        const prefix = topo.cdc_stream_prefix;
        // CDC_<tenant> — the tenant AS-IS, never upper-cased:
        // the JWT signing key's role template renders CDC_{{tag(tenant)}}
        // literally and nsc lowercases tags, so the stream name must match
        // the tag byte-for-byte.
        @memcpy(name_buf[0..prefix.len], prefix);
        @memcpy(name_buf[prefix.len..][0..tenant.len], tenant);
        const stream_name = name_buf[0 .. prefix.len + tenant.len];
        if (js.getStreamInfo(stream_name)) |info_const| {
            var info = info_const;
            defer info.deinit();
            if (!try reconcileLimits(js, &info.value, limits, null, true)) {
                log.info("✅ tenant '{s}' → stream {s}", .{ tenant, stream_name });
            }
        } else |_| {
            const subj = try std.fmt.allocPrint(allocator, "{s}.{s}.>", .{ topo.subject_cdc_prefix, tenant });
            defer allocator.free(subj);
            var res = try js.addStream(.{
                .num_replicas = replicas.count,
                .name = stream_name,
                .subjects = &.{subj},
                .max_age = limits.max_age_seconds * std.time.ns_per_s,
                .max_msgs = limits.max_msgs,
                .max_bytes = limits.max_bytes,
                .duplicate_window = dupWindowFor(limits.max_age_seconds * std.time.ns_per_s, 0),
                .compression = .s2,
                .allow_direct = true,
            });
            res.deinit();
            log.info("🆕 tenant '{s}' → created stream {s} ({s})", .{ tenant, stream_name, subj });
            // Rows written before the tenant existed are on no stream: its first device
            // gets them only from its first chain. Cut it now, not at the next tick (up to
            // a cadence of an empty app). A no-op flag when generations are off.
            generation_producer.GenerationProducer.kick();
        }
    }

    // ── CDC_PUBLIC: subjects ARE the catalogue's public set + the open tenant ───
    var wanted: std.ArrayList([]const u8) = .empty;
    defer {
        for (wanted.items) |w| allocator.free(w);
        wanted.deinit(allocator);
    }
    for (topo.public_tables) |tbl|
        try wanted.append(allocator, try std.fmt.allocPrint(allocator, "{s}.{s}.>", .{ topo.subject_cdc_prefix, tbl }));
    try wanted.append(allocator, try std.fmt.allocPrint(allocator, "{s}.{s}.>", .{ topo.subject_cdc_prefix, topo.open_tenant }));

    if (js.getStreamInfo(topo.cdc_stream_public)) |info_const| {
        var info = info_const;
        defer info.deinit();
        const subjects_moved = !streamSubjectsEqual(info.value.config.subjects, wanted.items);
        const moved = try reconcileLimits(js, &info.value, limits, if (subjects_moved) wanted.items else null, true);
        if (subjects_moved) {
            log.info("🛠️ {s} subjects reconciled to the catalogue ({d} subject(s))", .{ topo.cdc_stream_public, wanted.items.len });
        } else if (!moved) {
            log.info("✅ {s} subjects already match the catalogue ({d} subject(s))", .{ topo.cdc_stream_public, wanted.items.len });
        }
    } else |_| {
        var res = try js.addStream(.{
            .num_replicas = replicas.count,
            .name = topo.cdc_stream_public,
            .subjects = wanted.items,
            .max_age = limits.max_age_seconds * std.time.ns_per_s,
            .max_msgs = limits.max_msgs,
            .max_bytes = limits.max_bytes,
            .duplicate_window = dupWindowFor(limits.max_age_seconds * std.time.ns_per_s, 0),
            .compression = .s2,
            .allow_direct = true,
        });
        res.deinit();
        log.info("🆕 created stream {s} with {d} subject(s)", .{ topo.cdc_stream_public, wanted.items.len });
    }
}

// The producer's own tests (§10ge): a test block must reference a file for `zig build test`
// to collect its tests. Without it, generation_producer.zig's never ran (§10ge); every
// file with tests is listed so none is left out again.
test {
    _ = @import("account_trust.zig");
    _ = @import("account_push.zig");
    _ = @import("atomic_file.zig");
    _ = @import("admin_revoke.zig");
    _ = @import("array.zig");
    _ = @import("batch_publisher.zig");
    _ = @import("bridge_readings_fetch.zig");
    _ = @import("readings_decode.zig");
    _ = @import("catalog_epoch.zig");
    _ = @import("config.zig");
    _ = @import("diagnose_live.zig");
    _ = @import("drops.zig");
    _ = @import("limits.zig");
    _ = @import("encoder.zig");
    _ = @import("event_processor.zig");
    _ = @import("fleet_monitor.zig");
    _ = @import("generation_producer.zig");
    _ = @import("init_sql.zig");
    _ = @import("http_server.zig");
    _ = @import("leaf_scope.zig");
    _ = @import("replicas.zig");
    _ = @import("mutation_admission.zig");
    _ = @import("receipts.zig");
    _ = @import("ordered_ingress.zig");
    _ = @import("ingress_stats.zig");
    _ = @import("mutation_listener.zig");
    _ = @import("nats_init.zig");
    _ = @import("numeric.zig");
    _ = @import("pg_conn.zig");
    _ = @import("pgoutput.zig");
    _ = @import("preflight.zig");
    _ = @import("publication.zig");
    _ = @import("rate_limit.zig");
    _ = @import("refused_tables.zig");
    _ = @import("rls_guard.zig");
    _ = @import("writer_rls.zig");
    _ = @import("schema_mapper.zig");
    _ = @import("spsc_queue.zig");
    _ = @import("topology.zig");
    _ = @import("type_registry.zig");
    _ = @import("utils.zig");
    _ = @import("writable_tables.zig");
    _ = @import("writer_pool.zig");
}
