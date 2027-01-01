//! WAL monitoring background thread functionality.
//!
//! It monitoring WAL lag using `pg_wal_lsn_diff(public.zebridge_wal_head(), restart_lsn)`and includes getting current WAL LSN
const std = @import("std");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;
const utils = @import("utils.zig");
const pg_conn = @import("pg_conn.zig");
const metrics_mod = @import("metrics.zig");
const Conf = @import("config.zig");
const pg_health = @import("pg_health.zig");

pub const log = std.log.scoped(.wal_monitor);

/// Configuration for WAL monitoring
pub const WalConfig = struct {
    pg_config: *const pg_conn.PgConf,
    slot_name: []const u8, // via CLI arg
    check_interval_seconds: u32 = Conf.WalMonitor.default_check_interval_seconds, // 30s
    /// §10db: the slot INVENTORY cadence — every slot on the server, with its retained
    /// WAL, on a cadence of minutes. `slots` null = the inventory is off.
    slot_inventory_seconds: u32 = @intCast(Conf.WalMonitor.default_slot_inventory_seconds),
    slots: ?*SlotRegistry = null,
    /// §10ji: PostgreSQL as the bridge sees it (its chain, catalogue, tenants, invites; the
    /// server's connections, oldest transaction, published tables), every `health_seconds`.
    health: ?*pg_health.HealthRegistry = null,
    health_seconds: u32 = 60,
    writer_role: ?[]const u8 = null,
    publication: []const u8 = "",
};

/// Every replication slot the reader's server holds, as of the last inventory (§10db).
/// The per-slot lag metric above watches OUR slot; this is the view the operator lacked:
/// a sibling instance's abandoned slot, a standby's physical slot, a hand-made one —
/// `active=false` with `retained_wal_bytes` climbing is §10da's leak, on a graph.
/// Snapshot-swapped under a mutex: the monitor thread builds a fresh arena and swaps
/// it in; the HTTP thread renders whatever snapshot is current.
pub const SlotRegistry = struct {
    pub const Slot = struct {
        name: []const u8,
        kind: []const u8,
        active: bool,
        retained_wal_bytes: i64,
        room_bytes: ?i64, // safe_wal_size; null when max_slot_wal_keep_size is -1, or the slot is lost already
        is_self: bool,
    };

    allocator: std.mem.Allocator,
    mutex: utils.SpinLock = .{},
    arena: ?*std.heap.ArenaAllocator = null,
    slots: []const Slot = &.{},
    polled_at_unix: i64 = 0,

    pub fn init(allocator: std.mem.Allocator) SlotRegistry {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *SlotRegistry) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.arena) |ar| {
            ar.deinit();
            self.allocator.destroy(ar);
            self.arena = null;
            self.slots = &.{};
        }
    }

    fn swap(self: *SlotRegistry, arena: *std.heap.ArenaAllocator, slots: []const Slot, now_unix: i64) void {
        self.mutex.lock();
        const old = self.arena;
        self.arena = arena;
        self.slots = slots;
        self.polled_at_unix = now_unix;
        self.mutex.unlock();
        if (old) |o| {
            o.deinit();
            self.allocator.destroy(o);
        }
    }

    pub fn writePrometheus(self: *SlotRegistry, w: *std.Io.Writer) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try w.print("# HELP bridge_replication_slots Replication slots on the reader's PostgreSQL server (every slot, not only this bridge's), as of the last inventory\n", .{});
        try w.print("# TYPE bridge_replication_slots gauge\n", .{});
        try w.print("bridge_replication_slots {d}\n", .{self.slots.len});
        try w.print("# HELP bridge_replication_slot_inventory_timestamp_seconds Unix time of the last slot inventory (0 = none yet)\n", .{});
        try w.print("# TYPE bridge_replication_slot_inventory_timestamp_seconds gauge\n", .{});
        try w.print("bridge_replication_slot_inventory_timestamp_seconds {d}\n", .{self.polled_at_unix});
        if (self.slots.len == 0) return;
        try w.print("# HELP bridge_replication_slot_active Per-slot active flag (1 a reader is connected, 0 nobody is reading it — with retained WAL climbing, an abandoned slot)\n", .{});
        try w.print("# TYPE bridge_replication_slot_active gauge\n", .{});
        for (self.slots) |s| {
            try w.print("bridge_replication_slot_active{{slot=\"{s}\",type=\"{s}\",self=\"{s}\"}} {d}\n", .{ s.name, s.kind, if (s.is_self) "true" else "false", @as(u8, if (s.active) 1 else 0) });
        }
        try w.print("# HELP bridge_replication_slot_retained_wal_bytes WAL PostgreSQL retains for the slot, from its restart_lsn to the WAL head\n", .{});
        try w.print("# TYPE bridge_replication_slot_retained_wal_bytes gauge\n", .{});
        for (self.slots) |s| {
            try w.print("bridge_replication_slot_retained_wal_bytes{{slot=\"{s}\",type=\"{s}\",self=\"{s}\"}} {d}\n", .{ s.name, s.kind, if (s.is_self) "true" else "false", s.retained_wal_bytes });
        }
        try w.print("# HELP bridge_replication_slot_room_bytes WAL that can still be written before PostgreSQL may invalidate the slot (max_slot_wal_keep_size); absent when nothing bounds it\n", .{});
        try w.print("# TYPE bridge_replication_slot_room_bytes gauge\n", .{});
        for (self.slots) |s| if (s.room_bytes) |room| {
            try w.print("bridge_replication_slot_room_bytes{{slot=\"{s}\",type=\"{s}\",self=\"{s}\"}} {d}\n", .{ s.name, s.kind, if (s.is_self) "true" else "false", room });
        };
    }
};

/// WAL monitor with thread management
pub const WalMonitor = struct {
    metrics: *metrics_mod.Metrics,
    config: WalConfig,
    should_stop: *std.atomic.Value(bool),
    /// Raised when a monitor connection is refused with "the database system is
    /// shutting down". The replication loop consumes it and STEPS ASIDE — closes the
    /// COPY connection so the walsender (which waits for flush confirmation the bridge
    /// cannot honestly give while its publisher is parked) may exit and PostgreSQL's
    /// fast shutdown completes. Nullable so tests and old call sites need no flag.
    pg_shutting_down: ?*std.atomic.Value(bool) = null,
    allocator: std.mem.Allocator,
    thread: ?std.Thread = null,

    /// Initialize WAL monitor (does not start the thread)
    pub fn init(
        allocator: std.mem.Allocator,
        metrics: *metrics_mod.Metrics,
        config: WalConfig,
        should_stop: *std.atomic.Value(bool),
    ) WalMonitor {
        return .{
            .metrics = metrics,
            .config = config,
            .should_stop = should_stop,
            .allocator = allocator,
            .thread = null,
        };
    }

    /// Start the WAL monitoring loop thread that queries WAL lag periodically.
    pub fn start(self: *WalMonitor) !void {
        if (self.thread != null) {
            return error.AlreadyStarted;
        }
        self.thread = try std.Thread.spawn(.{}, monitorLoop, .{self});
    }

    /// Join the WAL monitoring thread (waits for completion)
    pub fn join(self: *WalMonitor) void {
        if (self.thread) |thread| {
            thread.join();
            self.thread = null;
        }
    }

    /// Deinit - cleanup resources (call after join)
    pub fn deinit(self: *WalMonitor) void {
        // No resources to clean up currently
        _ = self;
    }

    /// checkWALLag monitoring loop (internal)
    fn monitorLoop(self: *WalMonitor) !void {
        log.info(
            "ℹ️ WAL lag monitor started (checking every {d}s)\n",
            .{self.config.check_interval_seconds},
        );

        // The inventory keeps its OWN clock, counted in the one-second sleep below: it
        // must not ride the 30 s lag tick, and its first pass waits one full interval —
        // this loop starts before the WAL stream has attached, and an inventory taken
        // then would show our own slot inactive for a whole interval.
        var since_inventory: u32 = 0;
        // §10ji: the health pass on its own clock too; its first one after a minute.
        var since_health: u32 = 0;
        while (!self.should_stop.load(.seq_cst)) {
            // Check WAL lag
            checkWalLag(
                self.metrics,
                self.config,
                self.allocator,
                self.pg_shutting_down,
            ) catch |err| {
                log.warn(
                    "⚠️ Failed to check WAL lag: {}",
                    .{err},
                );
            };
            // Sleep for check interval, running the inventory on its own cadence meanwhile
            var remaining_seconds = self.config.check_interval_seconds;
            while (remaining_seconds > 0 and !self.should_stop.load(.seq_cst)) {
                utils.sleep(1 * std.time.ns_per_s);
                remaining_seconds -= 1;
                since_inventory += 1;
                since_health += 1;
                if (self.config.health) |h| if (since_health >= self.config.health_seconds) {
                    since_health = 0;
                    pg_health.poll(h, self.config.pg_config, self.allocator, self.config.writer_role, self.config.publication) catch |err| {
                        log.warn("⚠️ PostgreSQL health pass failed: {} — the previous snapshot stands", .{err});
                    };
                };
                if (self.config.slots != null and since_inventory >= self.config.slot_inventory_seconds) {
                    since_inventory = 0;
                    checkSlotInventory(self.config, self.allocator) catch |err| {
                        log.warn("⚠️ slot inventory failed: {} — the previous snapshot stands", .{err});
                    };
                }
            }
        }

        log.info("🥁 WAL lag monitor stopped\n", .{});
    }
};

/// §10db: every slot on the reader's server, with what it retains. One catalog query on
/// a slow cadence; a fresh arena per pass, swapped into the registry whole.
fn checkSlotInventory(config: WalConfig, allocator: std.mem.Allocator) !void {
    const registry = config.slots orelse return;
    const conninfo = try config.pg_config.connInfo(allocator, false);
    defer allocator.free(conninfo);
    const conn = c.PQconnectdb(conninfo.ptr) orelse return error.ConnectionFailed;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) return error.ConnectionFailed;

    const res = c.PQexec(conn,
        "SELECT slot_name, slot_type, active::text, " ++
            "COALESCE(pg_wal_lsn_diff(public.zebridge_wal_head(), restart_lsn), 0)::bigint::text, safe_wal_size::text " ++
            "FROM pg_replication_slots ORDER BY slot_name");
    defer c.PQclear(res);
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
        log.warn("⚠️ slot inventory query failed: {s}", .{c.PQerrorMessage(conn)});
        return error.QueryFailed;
    }

    const arena = try allocator.create(std.heap.ArenaAllocator);
    arena.* = std.heap.ArenaAllocator.init(allocator);
    errdefer {
        arena.deinit();
        allocator.destroy(arena);
    }
    const a = arena.allocator();
    const n: usize = @intCast(c.PQntuples(res));
    const slots = try a.alloc(SlotRegistry.Slot, n);
    for (0..n) |i| {
        const name = try a.dupe(u8, std.mem.span(c.PQgetvalue(res, @intCast(i), 0)));
        const kind = try a.dupe(u8, std.mem.span(c.PQgetvalue(res, @intCast(i), 1)));
        const active = c.PQgetvalue(res, @intCast(i), 2)[0] == 't';
        const retained = std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, @intCast(i), 3)), 10) catch 0;
        slots[i] = .{
            .name = name,
            .kind = kind,
            .active = active,
            .retained_wal_bytes = retained,
            .room_bytes = if (c.PQgetisnull(res, @intCast(i), 4) != 0) null else std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, @intCast(i), 4)), 10) catch null,
            .is_self = std.mem.eql(u8, name, config.slot_name),
        };
    }
    registry.swap(arena, slots, @divFloor(utils.unixMillis(), 1000));
    log.debug("slot inventory: {d} slot(s)", .{n});
}

/// Get current WAL LSN position with the query `SELECT public.zebridge_wal_head()::text`
///
/// Caller is responsible for freeing the returned LSN string
pub fn getCurrentLSN(allocator: std.mem.Allocator, pg_conf: *const pg_conn.PgConf) ![]const u8 {
    const conninfo = try pg_conf.connInfo(allocator, false);
    defer allocator.free(conninfo);

    const conn = c.PQconnectdb(conninfo.ptr) orelse {
        log.err("🔴 Connection failed: PQconnectdb returned null", .{});
        return error.ConnectionFailed;
    };

    if (c.PQstatus(conn) != c.CONNECTION_OK) {
        const err_msg = c.PQerrorMessage(conn);
        log.err("🔴 Connection failed: {s}", .{err_msg});
        c.PQfinish(conn);
        return error.ConnectionFailed;
    }

    defer c.PQfinish(conn);

    const query = "SELECT public.zebridge_wal_head()::text";

    const result = c.PQexec(conn, query.ptr) orelse {
        log.err("🔴 Query execution failed: PQexec returned null", .{});
        return error.QueryFailed;
    };

    if (c.PQresultStatus(result) != c.PGRES_TUPLES_OK and c.PQresultStatus(result) != c.PGRES_COMMAND_OK) {
        const err_msg = c.PQerrorMessage(conn);
        log.err("🔴 Query failed: {s}", .{err_msg});
        c.PQclear(result);
        return error.QueryFailed;
    }
    defer c.PQclear(result);

    if (c.PQntuples(result) == 0) {
        return error.NoLSNReturned;
    }

    const lsn_cstr = c.PQgetvalue(result, 0, 0);
    // potential error if lsn_cstr is null, but PQgetvalue should not return null if there is at least one tuple, the check above
    const lsn = std.mem.span(lsn_cstr);
    return try allocator.dupe(u8, lsn);
}

/// Check WAL lag for the given replication slot and update metrics. Runs the query `pg_wal_lsn_diff(public.zebridge_wal_head(), restart_lsn)`.
fn checkWalLag(
    metrics: *metrics_mod.Metrics,
    config: WalConfig,
    allocator: std.mem.Allocator,
    shutting_down: ?*std.atomic.Value(bool),
) !void {
    // Build connection string
    const conninfo = try config.pg_config.connInfo(allocator, false);
    defer allocator.free(conninfo);

    const conn = c.PQconnectdb(conninfo.ptr);

    defer c.PQfinish(conn);

    if (c.PQstatus(conn) != c.CONNECTION_OK) {
        const emsg = std.mem.span(c.PQerrorMessage(conn));
        // The one refusal that is a SIGNAL, not an outage: PostgreSQL announcing its
        // own shutdown. The replication loop cannot see it (its connection is parked
        // in COPY), so this side channel is how the bridge learns to step aside.
        if (shutting_down) |flag| {
            if (std.mem.find(u8, emsg, "shutting down") != null) flag.store(true, .release);
        }
        log.warn("⚠️ WAL monitor connection failed: {s}", .{emsg});
        return error.ConnectionFailed;
    }

    // Query replication slot status
    const query_str = try std.fmt.allocPrint(
        allocator,
        \\SELECT
        \\  active,
        \\  -- WAL PostgreSQL must retain for this slot. Moves only at checkpoints, so it
        \\  -- plateaus and is NOT a measure of how far behind the bridge is.
        \\  COALESCE(pg_wal_lsn_diff(public.zebridge_wal_head(), restart_lsn), 0) as lag_bytes,
        \\  -- What the bridge has actually confirmed. This is the backlog: if it grows,
        \\  -- the bridge is not keeping up or has stopped ACKing.
        \\  COALESCE(pg_wal_lsn_diff(public.zebridge_wal_head(), confirmed_flush_lsn), 0) as confirmed_lag_bytes
        \\FROM pg_replication_slots
        \\WHERE slot_name = '{s}'
    ,
        .{config.slot_name},
    );
    defer allocator.free(query_str);
    const query = try allocator.dupeSentinel(u8, query_str, 0);
    defer allocator.free(query);

    const result = c.PQexec(conn, query.ptr);
    defer c.PQclear(result);

    if (c.PQresultStatus(result) != c.PGRES_TUPLES_OK) {
        log.warn("🔴 WAL lag query failed: {s}", .{c.PQerrorMessage(conn)});
        return error.QueryFailed;
    }

    const nrows = c.PQntuples(result);
    if (nrows == 0) {
        log.warn(
            "🔴 Replication slot '{s}' not found",
            .{config.slot_name},
        );
        metrics.updateWalLag(false, 0, 0);
        return;
    }

    // Parse result
    const active_str = c.PQgetvalue(result, 0, 0);
    const lag_bytes_str = c.PQgetvalue(result, 0, 1);
    const confirmed_lag_str = c.PQgetvalue(result, 0, 2);

    const slot_active = std.mem.eql(
        u8,
        std.mem.span(active_str),
        "t",
    );
    const lag_bytes = try std.fmt.parseInt(
        u64,
        std.mem.span(lag_bytes_str),
        10,
    );
    // Negative is possible in principle (confirmed ahead of the read position); clamp
    // rather than fail the whole check on a transient.
    const confirmed_lag_bytes = std.fmt.parseInt(u64, std.mem.span(confirmed_lag_str), 10) catch 0;

    // Update metrics
    metrics.updateWalLag(
        slot_active,
        lag_bytes,
        confirmed_lag_bytes,
    );

    // Log warnings for concerning states
    const one_gb: u64 = 1024 * 1024 * 1024;
    if (!slot_active) {
        log.warn("⚠️  Replication slot '{s}' is INACTIVE (lag: {d} MB)", .{
            config.slot_name,
            lag_bytes / (1024 * 1024),
        });
    } else if (lag_bytes > one_gb) {
        log.warn("🔴 CRITICAL: WAL lag exceeds 1GB! ({d} MB) - disk may fill up!", .{
            lag_bytes / (1024 * 1024),
        });
    } else if (lag_bytes > (512 * 1024 * 1024)) { // 512MB warning threshold
        log.warn("⚠️  WAL lag exceeds 512MB ({d} MB)", .{
            lag_bytes / (1024 * 1024),
        });
    } else {
        log.debug("ℹ️ WAL lag: {d} MB (slot active: {s})", .{
            lag_bytes / (1024 * 1024),
            if (slot_active) "yes" else "no",
        });
    }
}
