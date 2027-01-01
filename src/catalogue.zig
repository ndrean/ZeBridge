//! The catalogue loader — `zebridge_catalogue` into the rule maps at boot.
//!
//! One row per replicated table, written by `zebridge_enable` atomically with the
//! guards (the static-residue endgame): `tenant_col NULL` = public, NOT NULL =
//! tenant-scoped; version/tombstone/tiebreak are the LWW columns. It is the ONLY
//! source of per-table rules (§10jz): the env overrides SYNC_RULES / TENANT_RULES are
//! gone, because PostgreSQL's guards are built from this row and an override could
//! only make the bridge disagree with them.
//!
//! Beyond the rule maps, the same read yields the two boot-scope lists the grammar
//! file used to carry:
//!   publics  — every catalogue row with `tenant_col IS NULL`: the set of tables
//!              `CDC_PUBLIC`'s subject filter must cover (the bridge reconciles the
//!              stream itself at boot; nats-init no longer builds this list).
//!   tenants  — `SELECT DISTINCT tenant_id FROM zebridge_user_tenants`: the tenants
//!              whose `CDC_<T>`/`INIT_<T>` streams the boot ensures exist. Tenants
//!              are DATA; a tenant born after boot gets its streams from the backend
//!              that onboards it (dyntenant contract) — this list only covers what is
//!              already known when the bridge starts.

const std = @import("std");
const config = @import("config.zig");
const pg_conn = @import("pg_conn.zig");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;
const topology_mod = @import("topology.zig");

const log = std.log.scoped(.catalogue);

const KeySet = std.StringHashMap(void);

/// What one read of the catalogue produced. The slices are allocated from the
/// caller's allocator; the caller owns them until the next read replaces them (the
/// bridge re-reads on every `zebridge_catalogue` row the WAL carries — §10bj) and frees
/// them via `deinit` — an early exit (a refused NATS auth, say) must leave a clean
/// allocator audit, not a "lives forever" euphemism. Entries merged into the rule
/// MAPS are owned by the maps and freed by their own deinits, not here.
pub const Load = struct {
    /// Whether the catalogue was reachable at all. False = pre-catalogue database or
    /// connect failure; the rule maps stay as they were (empty at boot).
    available: bool = false,
    /// Rows in the catalogue.
    rows: usize = 0,
    /// Tables that gained or changed rules here.
    merged: usize = 0,
    /// Tables with `tenant_col IS NULL` — what CDC_PUBLIC must route.
    publics: []const []const u8 = &.{},
    /// DISTINCT tenants from `zebridge_user_tenants` — whose streams boot ensures.
    tenants: []const []const u8 = &.{},
    /// Those of `tenants` declared to have sensors (a `sensors_principal` row): the only ones given a readings
    /// stream besides the open tenant. Borrows the names of `tenants`.
    readings: []const []const u8 = &.{},
    /// Tables whose rules were added, replaced or removed by THIS read — what a live
    /// reload must (re)publish a schema for or lift a refusal on. Empty at boot.
    changed: []const []const u8 = &.{},
    /// tbl → seed_epoch (§10df): a bump republishes the table's descriptor and tells
    /// clients to forget their watermark.
    epochs: std.StringHashMapUnmanaged(i64) = .empty,
    /// tbl → its current incarnation (`zebridge_incarnations`), only when one is recorded
    /// (≥ 1). A table absent here has an identity the bridge cannot state.
    incarnations: std.StringHashMapUnmanaged(i64) = .empty,
    /// `zebridge_incarnation_stamps()`: whether descriptors advertise `incarnation`, so that
    /// clients stamp their writes. `unknown`: the policy could not be read, which is not
    /// the same as off — a descriptor then withholds writes rather than invite unstamped ones.
    /// The default: a load that never reached the policy (the catalogue itself unreadable)
    /// must not read as off. Only a successful read of `false` is `.off`.
    incarnation_stamps: Stamps = .unknown,

    pub const Stamps = enum { off, on, unknown };

    /// What a table's descriptor advertises about incarnations: nothing (the switch off:
    /// clients send unstamped writes), the incarnation to stamp, or writes withheld (the
    /// switch on or unreadable, with no identity to state). One rule for the descriptor
    /// builder and for the reload, which republishes every table whose advert changed.
    pub const Advert = union(enum) { none, withheld, stamp: i64 };

    pub fn advert(self: *const Load, table: []const u8) Advert {
        return switch (self.incarnation_stamps) {
            .off => .none,
            .unknown => .withheld,
            .on => if (self.incarnations.get(table)) |n| .{ .stamp = n } else .withheld,
        };
    }

    pub fn deinit(self: *Load, allocator: std.mem.Allocator) void {
        var it = self.epochs.keyIterator();
        while (it.next()) |k| allocator.free(k.*);
        self.epochs.deinit(allocator);
        var inc = self.incarnations.keyIterator();
        while (inc.next()) |k| allocator.free(k.*);
        self.incarnations.deinit(allocator);
        for (self.publics) |name| allocator.free(name);
        if (self.publics.len > 0) allocator.free(self.publics);
        for (self.tenants) |name| allocator.free(name);
        if (self.tenants.len > 0) allocator.free(self.tenants);
        if (self.readings.len > 0) allocator.free(self.readings);
        for (self.changed) |name| allocator.free(name);
        if (self.changed.len > 0) allocator.free(self.changed);
        self.* = .{};
    }
};

/// A tenant with a row for this principal has sensors, and gets a readings stream. Like the sweeper's, the name is
/// no NATS client: no tenant list is published for it and it is no member of the tenant.
pub const sensors_principal = "zb_sensors";

fn freeCols(allocator: std.mem.Allocator, cols: []const []const u8) void {
    for (cols) |col| allocator.free(col);
    allocator.free(cols);
}

/// Put `cols` under `tbl`. Returns true when the map
/// changed (added, or replaced with a different value). A replaced value is freed
/// here; the key is the map's and stays.
fn upsertRule(
    allocator: std.mem.Allocator,
    map: *config.EventClassification.TransitionRules,
    tbl: []const u8,
    cols: []const []const u8,
) bool {
    if (map.getPtr(tbl)) |vp| {
        var same = vp.*.len == cols.len;
        if (same) for (vp.*, cols) |x, y| {
            if (!std.mem.eql(u8, x, y)) same = false;
        };
        if (same) {
            freeCols(allocator, cols);
            return false;
        }
        freeCols(allocator, vp.*);
        vp.* = cols;
        return true;
    }
    const key = allocator.dupe(u8, tbl) catch {
        freeCols(allocator, cols);
        return false;
    };
    map.put(key, cols) catch {
        allocator.free(key);
        freeCols(allocator, cols);
        return false;
    };
    return true;
}

/// Drop every entry whose table the catalogue no longer lists.
fn pruneRules(
    allocator: std.mem.Allocator,
    map: *config.EventClassification.TransitionRules,
    seen: *const KeySet,
    changed: *std.ArrayList([]const u8),
) void {
    var gone: std.ArrayList([]const u8) = .empty;
    defer gone.deinit(allocator);
    var it = map.iterator();
    while (it.next()) |e| {
        if (seen.contains(e.key_ptr.*)) continue;
        gone.append(allocator, e.key_ptr.*) catch continue;
    }
    for (gone.items) |k| {
        const kv = map.fetchRemove(k) orelse continue;
        // Once per table, not once per map it was pruned from: a removed table
        // appeared twice here (tenant + sync) and had its suspension published twice.
        var listed = false;
        for (changed.items) |cname| {
            if (std.mem.eql(u8, cname, kv.key)) listed = true;
        }
        if (!listed) {
            changed.append(allocator, allocator.dupe(u8, kv.key) catch {
                allocator.free(kv.key);
                freeCols(allocator, kv.value);
                continue;
            }) catch {};
        }
        allocator.free(kv.key);
        freeCols(allocator, kv.value);
    }
}

/// Read the catalogue into the rule maps (it ADDS, REPLACES and REMOVES entries) and
/// collect the scope lists. Never fails:
/// every degraded shape logs and returns what it could get. Called at boot and again
/// on every `zebridge_catalogue` row the WAL delivers (§10bj), from the same thread
/// that reads the maps for CDC. The snapshot producer reads them under `Topology.reload_lock`;
/// the mutation listener never does (it reads the catalogue itself).
pub fn loadRules(
    allocator: std.mem.Allocator,
    pg_config: *const pg_conn.PgConf,
    tenant_rules: *config.EventClassification.TransitionRules,
    sync_rules: *config.EventClassification.TransitionRules,
) Load {
    var out: Load = .{};
    var changed: std.ArrayList([]const u8) = .empty;
    var seen: KeySet = .init(allocator);
    defer seen.deinit();

    const conninfo = pg_config.connInfo(allocator, false) catch return out;
    defer allocator.free(conninfo);
    const conn = c.PQconnectdb(conninfo.ptr) orelse return out;
    defer c.PQfinish(conn);
    if (c.PQstatus(conn) != c.CONNECTION_OK) {
        log.warn("🗂️ catalogue: PG connect failed at boot ({s}) — no table rules until the next reload", .{c.PQerrorMessage(conn)});
        return out;
    }

    const res = c.PQexec(conn,
        "SELECT c.tbl, COALESCE(c.tenant_col::text, ''), c.version_col::text, " ++
            "COALESCE(c.tombstone_col::text, ''), COALESCE(c.tiebreak_col::text, ''), c.seed_epoch, " ++
            "(SELECT i.incarnation FROM public.zebridge_incarnations i WHERE i.tbl = c.tbl) " ++
            "FROM public.zebridge_catalogue c ORDER BY c.tbl");
    defer c.PQclear(res);
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
        // Missing table = init.core.template.sql was never applied. Preflight then
        // refuses every table, with the reason; say it once here too.
        log.warn("🗂️ no zebridge_catalogue — apply init.core.template.sql; every table stays refused", .{});
        return out;
    }
    out.available = true;
    // The switch, apart, so it cannot fail the catalogue: read on or off, or `unknown`
    // when the call fails (the descriptors then withhold writes; see `appendWriteContract`).
    {
        const sw = c.PQexec(conn, "SELECT public.zebridge_incarnation_stamps()");
        defer c.PQclear(sw);
        out.incarnation_stamps = if (c.PQresultStatus(sw) != c.PGRES_TUPLES_OK or c.PQntuples(sw) != 1 or c.PQgetisnull(sw, 0, 0) == 1)
            .unknown
        else if (c.PQgetvalue(sw, 0, 0)[0] == 't') .on else .off;
        if (out.incarnation_stamps == .unknown) log.warn("🗂️ the incarnation policy could not be read ({s}) — writable tables are published with writes withheld until it can", .{c.PQerrorMessage(conn)});
    }

    var publics: std.ArrayList([]const u8) = .empty;

    const n: usize = @intCast(c.PQntuples(res));
    out.rows = n;
    // The snapshot producer reads both maps on its own thread, and values replaced here are freed.
    // Memory only under this lock: every query of this part has been answered.
    topology_mod.Topology.reload_lock.lock();
    for (0..n) |i| {
        const tbl = std.mem.span(c.PQgetvalue(res, @intCast(i), 0));
        const tenant_col = std.mem.span(c.PQgetvalue(res, @intCast(i), 1));
        const version_col = std.mem.span(c.PQgetvalue(res, @intCast(i), 2));
        const tombstone_col = std.mem.span(c.PQgetvalue(res, @intCast(i), 3));
        const tiebreak_col = std.mem.span(c.PQgetvalue(res, @intCast(i), 4));
        const epoch = std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, @intCast(i), 5)), 10) catch 0;
        if (allocator.dupe(u8, tbl)) |k| {
            out.epochs.put(allocator, k, epoch) catch allocator.free(k);
        } else |_| {}
        const incarnation: i64 = if (c.PQgetisnull(res, @intCast(i), 6) == 1) 0 else std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, @intCast(i), 6)), 10) catch 0;
        if (incarnation >= 1) if (allocator.dupe(u8, tbl)) |k| {
            out.incarnations.put(allocator, k, incarnation) catch allocator.free(k);
        } else |_| {};
        var grew = false;

        if (tenant_col.len == 0) {
            // Public: what CDC_PUBLIC's subject filter must cover. A stale row (its
            // table since dropped) costs one dead subject in the filter — harmless.
            const name = allocator.dupe(u8, tbl) catch continue;
            publics.append(allocator, name) catch continue;
        }

        seen.put(tbl, {}) catch {};
        if (tenant_col.len > 0) {
            var cols = allocator.alloc([]const u8, 1) catch continue;
            cols[0] = allocator.dupe(u8, tenant_col) catch {
                allocator.free(cols);
                continue;
            };
            if (upsertRule(allocator, tenant_rules, tbl, cols)) grew = true;
        } else {
            // Public now: a tenant rule the catalogue used to carry goes.
            if (tenant_rules.fetchRemove(tbl)) |kv| {
                allocator.free(kv.key);
                freeCols(allocator, kv.value);
                grew = true;
            }
        }
        {
            // POSITIONAL: version, tombstone,
            // tiebreak — and position IS the meaning, so a tiebreak with no tombstone
            // keeps an empty placeholder in slot 1. Sliding it forward made the
            // tiebreak the tombstone (found live on counter_public: last_writer as
            // tombstone, ties never stamped). Consumers treat "" as "not configured".
            var list: std.ArrayList([]const u8) = .empty;
            list.append(allocator, allocator.dupe(u8, version_col) catch continue) catch continue;
            if (tombstone_col.len > 0 or tiebreak_col.len > 0)
                list.append(allocator, allocator.dupe(u8, tombstone_col) catch continue) catch continue;
            if (tiebreak_col.len > 0)
                list.append(allocator, allocator.dupe(u8, tiebreak_col) catch continue) catch continue;
            const cols = list.toOwnedSlice(allocator) catch continue;
            if (upsertRule(allocator, sync_rules, tbl, cols)) grew = true;
        }
        if (grew) {
            out.merged += 1;
            changed.append(allocator, allocator.dupe(u8, tbl) catch continue) catch {};
        }
    }
    out.publics = publics.toOwnedSlice(allocator) catch &.{};
    // Tables gone from the catalogue: their rules go with them.
    pruneRules(allocator, tenant_rules, &seen, &changed);
    pruneRules(allocator, sync_rules, &seen, &changed);
    topology_mod.Topology.reload_lock.unlock();
    out.changed = changed.toOwnedSlice(allocator) catch &.{};

    // Tenants are data, not config: whoever is mapped today is whose streams boot
    // must ensure. RLS does not hide this from the bridge role (the boot KV backfill
    // reads the same table on the same kind of connection).
    var tenants: std.ArrayList([]const u8) = .empty;
    var readings: std.ArrayList([]const u8) = .empty;
    const tres = c.PQexec(conn, "SELECT tenant_id::text, bool_or(principal = '" ++ sensors_principal ++
        "') FROM public.zebridge_user_tenants GROUP BY 1 ORDER BY 1");
    defer c.PQclear(tres);
    if (c.PQresultStatus(tres) == c.PGRES_TUPLES_OK) {
        const tn: usize = @intCast(c.PQntuples(tres));
        for (0..tn) |i| {
            const t = std.mem.span(c.PQgetvalue(tres, @intCast(i), 0));
            if (t.len == 0) continue;
            const name = allocator.dupe(u8, t) catch continue;
            tenants.append(allocator, name) catch continue;
            if (c.PQgetvalue(tres, @intCast(i), 1)[0] == 't') readings.append(allocator, name) catch continue;
        }
    } else {
        log.warn("🗂️ catalogue: could not read zebridge_user_tenants for the tenant list ({s})", .{c.PQerrorMessage(conn)});
    }
    out.tenants = tenants.toOwnedSlice(allocator) catch &.{};
    out.readings = readings.toOwnedSlice(allocator) catch &.{};

    log.info("🗂️ catalogue: {d} row(s), {d} table(s) gained or changed rules, {d} public, {d} tenant(s), {d} changed", .{
        out.rows, out.merged, out.publics.len, out.tenants.len, out.changed.len,
    });
    return out;
}

test "advert: unknown by default, none only when read off, withheld without an identity" {
    const a = std.testing.allocator;
    var load: Load = .{};
    defer load.deinit(a);
    // A load that never read the policy (the catalogue unreadable at boot) withholds.
    try std.testing.expect(load.advert("t") == .withheld);
    load.incarnation_stamps = .off;
    try std.testing.expect(load.advert("t") == .none);
    load.incarnation_stamps = .on;
    try std.testing.expect(load.advert("t") == .withheld);
    try load.incarnations.put(a, try a.dupe(u8, "t"), 4);
    try std.testing.expectEqual(Load.Advert{ .stamp = 4 }, load.advert("t"));
    try std.testing.expect(load.advert("other") == .withheld);
}
