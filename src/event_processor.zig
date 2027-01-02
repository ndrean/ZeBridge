//! CDC Event Processor
//!
//! Processes CDC events from PostgreSQL pgoutput format and enqueues them
//! for publishing to NATS. Runs in the main thread.

const std = @import("std");
const pgoutput = @import("pgoutput.zig");
const SPSCQueue = @import("spsc_queue.zig").SPSCQueue;
const msgpack = @import("msgpack");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;
const pg_conn = @import("pg_conn.zig");
const utils = @import("utils.zig");
const limits = @import("limits.zig");
const Drops = @import("drops.zig");
const Config = @import("config.zig");
const RefusedTables = @import("refused_tables.zig");
const WritableTables = @import("writable_tables.zig");
const TypeRegistry = @import("type_registry.zig");
const Topology = @import("topology.zig");
const catalogue = @import("catalogue.zig");
const Preflight = @import("preflight.zig");
const Metrics = @import("metrics.zig").Metrics;
const batch_publisher = @import("batch_publisher.zig");
const nats_publisher = @import("nats_publisher.zig");
const schema_mapper = @import("schema_mapper.zig");

fn nanoNow() u64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s +
        @as(u64, @intCast(ts.nsec));
}

pub const log = std.log.scoped(.event_processor);

/// Tables whose schema is infrastructure, not client data.
///
/// Mirrors zebridge_is_internal_table() in init.{core,write}.template.sql. The DDL triggers already
/// skip these, but the boot pass iterates the publication's table list — which contains
/// zebridge_ddl_events, since its INSERTs are how schema events travel. Without this the
/// two paths disagree and clients build a local replica of our own bookkeeping.
/// JSON-escape a column default literal into the descriptor (quotes, backslashes,
/// control bytes). Column names and types never needed this; a default can carry
/// anything a DBA typed.
fn appendJsonEscaped(arena: std.mem.Allocator, out: *std.ArrayList(u8), s: []const u8) !void {
    for (s) |ch| switch (ch) {
        '"' => try out.appendSlice(arena, "\\\""),
        '\\' => try out.appendSlice(arena, "\\\\"),
        '\n' => try out.appendSlice(arena, "\\n"),
        '\r' => try out.appendSlice(arena, "\\r"),
        '\t' => try out.appendSlice(arena, "\\t"),
        else => if (ch < 0x20) {
            try out.appendSlice(arena, try std.fmt.allocPrint(arena, "\\u{x:0>4}", .{ch}));
        } else try out.append(arena, ch),
    };
}

/// The trigger's `default` (a DDL-ready constant literal, §10df) forwarded verbatim.
fn appendDefaultField(arena: std.mem.Allocator, out: *std.ArrayList(u8), col_val: std.json.Value) !void {
    if (col_val != .object) return;
    const d = col_val.object.get("default") orelse return;
    if (d != .string) return;
    try out.appendSlice(arena, ",\"default\":\"");
    try appendJsonEscaped(arena, out, d.string);
    try out.append(arena, '"');
}



/// Parse a PostgreSQL LSN in its text form ("1A/2B3C4D5E") into a u64, matching the
/// integer LSN the WAL path reports. Returns 0 when unparseable — 0 reads as "valid
/// from the beginning of the stream", which is the permissive choice: a client will
/// apply CDC rather than stall waiting for a schema it will never get.
fn parsePgLsnText(text: []const u8) u64 {
    const slash = std.mem.findScalar(u8, text, '/') orelse return 0;
    const hi = std.fmt.parseInt(u64, text[0..slash], 16) catch return 0;
    const lo = std.fmt.parseInt(u64, text[slash + 1 ..], 16) catch return 0;
    return (hi << 32) | lo;
}

/// Format a DecodedValue for human-readable logging
/// Returns a string representation allocated in the provided arena
fn formatValueForLog(arena: std.mem.Allocator, value: pgoutput.DecodedValue) ![]const u8 {
    return switch (value) {
        .null => "NULL",
        .unchanged => "<unchanged TOAST>",
        .boolean => |v| if (v) "true" else "false",
        .int32 => |v| try std.fmt.allocPrint(arena, "{d}", .{v}),
        .int64 => |v| try std.fmt.allocPrint(arena, "{d}", .{v}),
        .float64 => |v| try std.fmt.allocPrint(arena, "{d}", .{v}),
        .text => |v| if (v.len > 50)
            try std.fmt.allocPrint(arena, "\"{s}...\" ({d} chars)", .{ v[0..47], v.len })
        else
            try std.fmt.allocPrint(arena, "\"{s}\"", .{v}),
        .numeric => |v| v,
        .jsonb => |v| if (v.len > 50)
            try std.fmt.allocPrint(arena, "{s}... ({d} chars)", .{ v[0..47], v.len })
        else
            v,
        .array => |v| if (v.len > 50)
            try std.fmt.allocPrint(arena, "{s}... ({d} chars)", .{ v[0..47], v.len })
        else
            v,
        .bytea => |v| try std.fmt.allocPrint(arena, "<bytea {d} bytes>", .{v.len}),
    };
}

/// Compare two DecodedValue instances for equality
/// Used for transition detection to determine if a column's value changed
fn valuesEqual(a: pgoutput.DecodedValue, b: pgoutput.DecodedValue) bool {
    // First check if types match
    if (@as(std.meta.Tag(pgoutput.DecodedValue), a) != @as(std.meta.Tag(pgoutput.DecodedValue), b)) {
        return false;
    }

    // Compare based on type
    return switch (a) {
        .null => true, // Both are null
        // Both sides unchanged means this UPDATE did not touch the column — which is
        // precisely "equal" for transition detection.
        .unchanged => true,
        .boolean => |av| av == b.boolean,
        .int32 => |av| av == b.int32,
        .int64 => |av| av == b.int64,
        .float64 => |av| av == b.float64,
        .text => |av| std.mem.eql(u8, av, b.text),
        .numeric => |av| std.mem.eql(u8, av, b.numeric),
        .jsonb => |av| std.mem.eql(u8, av, b.jsonb),
        .array => |av| std.mem.eql(u8, av, b.array),
        .bytea => |av| std.mem.eql(u8, av, b.bytea),
    };
}

/// Event processor that runs in the main thread
/// Decodes pgoutput tuples, creates CDC events, and enqueues them to the SPSC queue
pub const EventProcessor = struct {
    allocator: std.mem.Allocator,
    /// §10fn: the roster, principal → tenants, as the WAL keeps it. `$KV.tenants.<p>`
    /// holds the WHOLE set (a JSON array), so one roster row's change needs the rest
    /// of the set: filled at boot from the table, then kept by every INSERT/UPDATE/
    /// DELETE the slot sees. Strings live for the process (the roster is small).
    roster: std.StringHashMapUnmanaged(std.ArrayList([]const u8)) = .empty,
    /// §10js: set when a mapping names a tenant the topology does not list; read and
    /// cleared by the replication loop (`takeNewTenant`), which reloads the catalogue.
    new_tenant_seen: bool = false,
    /// The tenants whose streams were found or made in NATS: what a new mapping need not ask NATS about.
    /// Filled at boot, then one tenant at a time; emptied when NATS was away. Replication thread only.
    streams_ready: std.StringHashMapUnmanaged(void) = .empty,
    /// The WAL position each table's definition was last read from the catalogue at. After a restart the slot replays
    /// older migrations: published over it, they took columns away from every client. Replication thread only.
    defined_at: std.StringHashMapUnmanaged(u64) = .empty,
    /// The first of those positions, in the message ids of what the slot says: a replay inside the duplicate window
    /// would lose the steps already sent by the previous run, and end on an older one.
    run: u64 = 0,
    batch_publisher: *batch_publisher.BatchPublisher,
    /// The shared NATS publisher, for the DROP-prune below. Optional and assigned
    /// after construction (bridge.zig), because the publisher outlives this struct
    /// but is built later in boot. Cross-thread JS requests on it are the same
    /// pattern the HTTP server's stream endpoints already use.
    publisher: ?*nats_publisher.Publisher = null,
    metrics: ?*Metrics,
    /// Part of every row change's message id, new each time the slot starts streaming (`newSession`).
    session: u32 = 0,
    transition_rules: *const Config.EventClassification.TransitionRules,
    pg_config: *const pg_conn.PgConf,
    refused: *RefusedTables.Registry,
    /// OID → typtype, populated from DDL events and at boot. The CDC decoder consults
    /// it for any type its switch does not cover; see type_registry.zig.
    types: *TypeRegistry.Registry,
    /// The live catalogue (§10df): `epochs` feeds `seed_epoch` into every descriptor.
    /// Set after construction, like the publisher; null only in tests.
    cat: ?*const catalogue.Load = null,
    /// Wire names, read from grammar.json at startup. See src/topology.zig.
    topology: *const Topology.Topology,
    /// The publication this bridge follows (`--pub`). The two column-list filters
    /// below key on it: a table's columns are what THIS publication carries, not the
    /// intersection over every publication that happens to name the table — a stray
    /// second publication with a narrower list (another bridge's, or a leftover)
    /// must not shrink this bridge's descriptor. Set after construction, like `cat`.
    publication: []const u8 = "",
    /// Per-table version-column overrides and the global default, for the edge-writability
    /// report a table gets when it appears after boot. Same two values preflight uses.
    sync_rules: *const Config.EventClassification.TransitionRules,
    /// The catalogue's `tenant_col`, per table. Empty means reads are
    /// unscoped — every subscriber of `cdc.>` receives every row, which is the default and
    /// is reported as such at boot.
    tenant_rules: *const Config.EventClassification.TransitionRules,
    /// `2^BASE_BUF` — the widest row CDC can carry, and therefore the widest a client may
    /// write. Published in the write contract because it is a **deployment** setting, not
    /// a protocol constant: a client that hardcoded it would be wrong the moment an
    /// operator raised it.
    event_buf_bytes: usize,
    /// Per-table edge-writability (NOTES.md §1.11), computed by preflight at boot and
    /// kept current here by `reportEdgeWritability` on a `CREATE TABLE` DDL event.
    /// `appendWriteContract` publishes it; nothing else reads it.
    writable: *WritableTables.Registry,
    /// Same role `writable`'s verdicts were checked against, so a table appearing after
    /// boot is graded by the same grant `preflight.run` used.
    writer_role: ?[]const u8,
    /// Rows dropped before publication, by table and reason (`/metrics`, `/status`, `--diagnose`).
    drops: *Drops.Registry,
    /// The connection `askAbout` asks on, kept from one mapping change to the next and
    /// closed once unused (`closeIdleLookup`). The replication loop's alone.
    lookup_conn: ?*c.PGconn = null,
    lookup_used_s: i64 = 0,

    pub fn init(
        allocator: std.mem.Allocator,
        batch_pub: *batch_publisher.BatchPublisher,
        metrics: ?*Metrics,
        transition_rules: *const Config.EventClassification.TransitionRules,
        pg_config: *const pg_conn.PgConf,
        refused: *RefusedTables.Registry,
        types: *TypeRegistry.Registry,
        topology: *const Topology.Topology,
        sync_rules: *const Config.EventClassification.TransitionRules,
        tenant_rules: *const Config.EventClassification.TransitionRules,
        /// `2^BASE_BUF`. Published so a client can size a write before sending it.
        event_buf_bytes: usize,
        writable: *WritableTables.Registry,
        writer_role: ?[]const u8,
        drops: *Drops.Registry,
    ) EventProcessor {
        return .{
            .allocator = allocator,
            .batch_publisher = batch_pub,
            .metrics = metrics,
            .transition_rules = transition_rules,
            .pg_config = pg_config,
            .refused = refused,
            .types = types,
            .topology = topology,
            .sync_rules = sync_rules,
            .tenant_rules = tenant_rules,
            .event_buf_bytes = event_buf_bytes,
            .writable = writable,
            .writer_role = writer_role,
            .drops = drops,
        };
    }

    /// The roster's strings; everything else the processor points at is owned by `main`.
    pub fn deinit(self: *EventProcessor) void {
        self.closeLookup();
        var it = self.roster.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.items) |t| self.allocator.free(t);
            e.value_ptr.deinit(self.allocator);
            self.allocator.free(e.key_ptr.*);
        }
        self.roster.deinit(self.allocator);
        self.forgetStreams();
        self.streams_ready.deinit(self.allocator);
        var defined = self.defined_at.keyIterator();
        while (defined.next()) |k| self.allocator.free(k.*);
        self.defined_at.deinit(self.allocator);
    }

    /// The sweeper's principal, mapped to EVERY tenant by a trigger (`zebridge_sweeper_autogrant`). It works in
    /// PostgreSQL and is no NATS client: nothing reads its tenant set, and that set, one event long, outgrew the
    /// event buffer at a few hundred tenants, which stopped the bridge at every start. It is no member either: a
    /// tenant with nobody else has nobody to read it.
    pub const sweeper_principal = "zb_sweeper";

    pub fn noteStreams(self: *EventProcessor, tenant: []const u8) !void {
        const gop = try self.streams_ready.getOrPut(self.allocator, tenant);
        if (gop.found_existing) return;
        gop.key_ptr.* = self.allocator.dupe(u8, tenant) catch |err| {
            self.streams_ready.removeByPtr(gop.key_ptr);
            return err;
        };
    }

    fn forgetStream(self: *EventProcessor, tenant: []const u8) void {
        if (self.streams_ready.fetchRemove(tenant)) |kv| self.allocator.free(kv.key);
    }

    /// NATS was away and may have lost streams: every tenant is asked about again at the next new mapping.
    pub fn forgetStreams(self: *EventProcessor) void {
        var it = self.streams_ready.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.streams_ready.clearRetainingCapacity();
    }

    /// The topology's tenants not known to have their streams.
    pub fn tenantsWithoutStreams(self: *EventProcessor, arena: std.mem.Allocator) ![]const []const u8 {
        var list: std.ArrayList([]const u8) = .empty;
        for (self.topology.tenants) |t| if (!self.streams_ready.contains(t)) try list.append(arena, t);
        return list.toOwnedSlice(arena);
    }

    /// Run preflight's version-column report for one table, on its own connection.
    ///
    /// Short-lived by design: this fires on `CREATE TABLE`, which is rare, and holding an
    /// idle connection for it would be a worse trade than opening one. Every failure is
    /// swallowed with a line — the report is advice, and advice must not break CDC.
    pub fn reportEdgeWritability(self: *EventProcessor, table: []const u8) void {
        const conninfo = self.pg_config.connInfo(self.allocator, false) catch return;
        defer self.allocator.free(conninfo);

        const conn = c.PQconnectdb(conninfo.ptr);
        defer c.PQfinish(conn);
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            log.debug("edge-writability report for '{s}' skipped: no connection", .{table});
            return;
        }

        Preflight.reportTable(
            self.allocator,
            conn.?,
            table,
            self.sync_rules,
            self.writer_role,
            self.writable,
        ) catch |err| {
            log.debug("edge-writability report for '{s}' skipped: {}", .{ table, err });
        };
    }

    /// Record one `schema_def` column's `oid`/`typtype` in the type registry.
    ///
    /// Silently ignores a column that carries neither — a database initialised before
    /// these fields existed simply leaves the registry empty for its types, and the
    /// decoder then refuses anything exotic rather than guessing. Failing to record is
    /// never fatal: the registry only ever widens what can be decoded.
    /// §10ff: `cols` without the columns this bridge's publication leaves out of the
    /// table's column list. On any failure to ask, all of them — a descriptor that
    /// says too much is what the bridge said before column lists existed.
    fn publishedColumns(self: *EventProcessor, arena: std.mem.Allocator, table: []const u8, cols: []std.json.Value) []std.json.Value {
        var standard_pg_config = self.pg_config.*;
        standard_pg_config.replication = false;
        const conn = pg_conn.connect(arena, standard_pg_config) catch return cols;
        defer c.PQfinish(conn);
        const table_z = arena.dupeSentinel(u8, table, 0) catch return cols;
        const pub_z = arena.dupeSentinel(u8, self.publication, 0) catch return cols;
        const params = [_]?[*:0]const u8{ table_z.ptr, pub_z.ptr };
        const res = c.PQexecParams(conn, "SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = to_regclass(format('%I.%I', 'public', $1::text)) " ++
            "AND a.attnum > 0 AND NOT a.attisdropped " ++
            "AND NOT COALESCE((SELECT pt.attnames IS NULL OR a.attname = ANY(pt.attnames) FROM pg_publication_tables pt WHERE pt.pubname = $2::text AND pt.schemaname = 'public' AND pt.tablename = $1::text), true)", 2, null, &params[0], null, null, 0);
        defer c.PQclear(res);
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) return cols;
        const n_out: usize = @intCast(c.PQntuples(res));
        if (n_out == 0) return cols;
        var kept = std.ArrayList(std.json.Value).empty;
        for (cols) |col_val| {
            const name = if (col_val == .object) col_val.object.get("name") else null;
            if (name != null and name.? == .string) {
                var out = false;
                for (0..n_out) |i| if (std.mem.eql(u8, std.mem.span(c.PQgetvalue(res, @intCast(i), 0)), name.?.string)) {
                    out = true;
                };
                if (out) continue;
            }
            kept.append(arena, col_val) catch return cols;
        }
        log.info("🗂️ '{s}': {d} column(s) outside the publication's column list left out of the descriptor", .{ table, n_out });
        return kept.items;
    }

    fn recordColumnType(self: *EventProcessor, col_val: std.json.Value) void {
        if (col_val != .object) return;
        const oid_v = col_val.object.get("oid") orelse return;
        const typtype_v = col_val.object.get("typtype") orelse return;
        if (oid_v != .integer or typtype_v != .string or typtype_v.string.len == 0) return;
        if (oid_v.integer <= 0) return;

        self.types.record(@intCast(oid_v.integer), typtype_v.string[0]) catch |err| {
            log.warn("could not record type OID {d}: {}", .{ oid_v.integer, err });
        };
    }

    /// A column arrived whose type the decoder cannot handle: suspend the table.
    ///
    /// The alternative was letting `error.TupleDecodeFailed` propagate out of main,
    /// which stops replication for *every* table over one exotic column — the blast
    /// radius `refused_tables` exists to avoid. This publishes the suspension in place
    /// of the mutation, so it keeps the stream's ordering and the client learns at the
    /// exact LSN where its data stops being complete.
    ///
    /// Only the first such event pays this cost: afterwards `refused.shouldDrop` filters
    /// the table before it ever reaches the decoder.
    fn suspendForUnsupportedType(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        wal_end: u64,
    ) !u32 {
        log.err(
            "🔴 SUSPENDING '{s}': it has a column whose type the CDC decoder cannot handle (see the preceding line for which). Its events are dropped and its schema withheld until the column is changed to a supported type. The generation producer skips it for the same reason.",
            .{rel.name},
        );

        self.refused.refuse(rel.name, .unsupported_column_type) catch |err| {
            log.err("🔴 Could not record refusal for '{s}': {}", .{ rel.name, err });
        };

        const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-type-{s}-{d}-r{d}", .{ rel.name, wal_end, self.run });
        return self.publishSuspension(
            arena,
            rel.name,
            RefusedTables.Reason.unsupported_column_type.wireName(),
            msg_id,
            rel.relation_id,
            wal_end,
        );
    }

    /// A row did not fit in the pre-allocated event buffer: suspend the table.
    ///
    /// Sized by `BASE_BUF` (log2 bytes per event), so this is a configuration verdict,
    /// not a schema one — but it is data-dependent and therefore not knowable when the
    /// bridge is deployed. The row that overflows may arrive years later, when someone
    /// pastes a large JSON document into a text column.
    ///
    /// The log is deliberately loud and arithmetic: the operator needs the value to set,
    /// not an adjective. It is also the line to alert on in Loki/Prometheus —
    /// `bridge_refused_tables` rises at the same moment.
    /// §10df: the table grew past MAX_COLUMNS (a migration, after a boot that sized the
    /// capacity from the widest table then). One table suspended, not the bridge
    /// exited — that exit was measured. Lifts on restart (re-detected) or on a DDL
    /// event whose column count fits.
    fn suspendForTooManyColumns(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        wal_end: u64,
    ) !u32 {
        if (self.refused.reasonFor(rel.name)) |r| {
            if (r == .too_many_columns) {
                self.refused.countDrop(rel.name);
                return error.EventDropped;
            }
        }
        const capacity = self.batch_publisher.events[0].columns.len;
        log.err(
            "🔴 SUSPENDING '{s}': {d} columns, more than the {d} one CDC event can carry (MAX_COLUMNS, sized at boot from the widest table). A migration grew it. This table's live CDC pauses; every other table keeps flowing; clients are told to hold and re-seed from the chain. Restart the bridge (MAX_COLUMNS re-detects, doubled for headroom) or set MAX_COLUMNS.",
            .{ rel.name, rel.columns.len, capacity },
        );
        self.refused.refuse(rel.name, .too_many_columns) catch |err| {
            log.err("🔴 Could not record refusal for '{s}': {}", .{ rel.name, err });
        };
        const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-cols-{s}-{d}-r{d}", .{ rel.name, wal_end, self.run });
        return self.publishSuspension(
            arena,
            rel.name,
            RefusedTables.Reason.too_many_columns.wireName(),
            msg_id,
            rel.relation_id,
            wal_end,
        );
    }

    fn suspendForRowTooLarge(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        wal_end: u64,
    ) !u32 {
        // ⚠️ Already suspended for exactly this: the table is being PROBED (every event
        // is retried so the refusal can lift by itself — Reason.probesEveryEvent), and
        // this one still does not fit. Count it and say nothing: re-publishing a
        // suspension per oversized row would put one KV write and four log lines on the
        // wire for every event, and the client already holds the suspension that matters.
        if (self.refused.reasonFor(rel.name)) |r| {
            if (r == .row_too_large) {
                self.refused.countDrop(rel.name);
                return error.EventDropped;
            }
        }

        const buffer_bytes = self.batch_publisher.events[0].data_buffer.len;

        log.err(
            "🔴 SUSPENDING '{s}': a row does not fit in the {d} KB per-event buffer (BASE_BUF={d}).",
            .{ rel.name, buffer_bytes / 1024, std.math.log2_int(usize, buffer_bytes) },
        );
        // The block answers, in order, the questions an operator actually has: did I do
        // something wrong (usually not — and a guarded write CANNOT have caused this, so
        // the causes are enumerable), what does it cost, how does it end, what can I do.
        // The old block led with "restart with a larger BASE_BUF", which predates §10bp:
        // the suspension lifts itself now, and a restart is the one remedy nobody needs.
        log.err(
            "    You likely did nothing wrong: a normal write this size is REFUSED by the width guard before it is stored, so this row got in one of three ways — it predates zebridge_enable (adoption), it was loaded with triggers off (pg_restore --disable-triggers, session_replication_role=replica), or BASE_BUF was lowered after it was stored (the boot would have logged \"row-width budget SHRANK\").",
            .{},
        );
        log.err(
            "    Cost: THIS table's live CDC pauses; every other table keeps flowing. No data is lost — clients are told to hold, and re-seed from the generation chain, which has no per-event limit and carries this row fine.",
            .{},
        );
        log.err(
            "    It ends by itself: the first write that fits (after a 30 s anti-flap cooldown) lifts the suspension and clients resume — no restart. Narrowing or soft-deleting the oversized row IS such a write.",
            .{},
        );
        log.err(
            "    To see the row: SELECT public.zebridge_widest_row('{s}');  To keep rows this size instead: restart with a larger BASE_BUF (each +1 doubles the buffer, max 20 = 1 MB — NATS's payload ceiling; above that, store a reference, not the blob).",
            .{rel.name},
        );

        self.refused.refuse(rel.name, .row_too_large) catch |err| {
            log.err("🔴 Could not record refusal for '{s}': {}", .{ rel.name, err });
        };

        const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-size-{s}-{d}-r{d}", .{ rel.name, wal_end, self.run });
        return self.publishSuspension(
            arena,
            rel.name,
            RefusedTables.Reason.row_too_large.wireName(),
            msg_id,
            rel.relation_id,
            wal_end,
        );
    }

    /// Decode a WAL mutation, pack it into a ring-buffer slot, and return the slot index.
    /// The slot is NOT yet visible to the background publisher — call releaseSlotToQueue
    /// on .commit, or discardSlot on rollback / connection loss.
    ///
    /// arena_allocator: Temporary arena used only during tuple decoding.
    ///                  Safe to reset after this call returns.
    pub fn packMutationToSlot(
        self: *EventProcessor,
        arena_allocator: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        tuple_data: pgoutput.TupleData,
        old_tuple_data: ?pgoutput.TupleData,
        operation: []const u8,
        wal_end: u64,
    ) !u32 {
        // We will collect ALL columns (Old + New) in this list
        var all_columns: std.ArrayList(pgoutput.Column) = .empty;
        // No defer deinit needed because we use the arena_allocator which is reset per message

        // Track transition detection results
        var is_transition = false;
        var transition_column_name: ?[]const u8 = null;
        var old_value_str: ?[]const u8 = null;
        var new_value_str: ?[]const u8 = null;

        // 1. Handle "Old" Tuple (REPLICA IDENTITY FULL Updates) + Transition Detection
        if (old_tuple_data) |old_data| {
            // Decode the raw WAL bytes for the old tuple
            const old_decoded = pgoutput.decodeTuple(arena_allocator, old_data, rel.columns, self.types) catch |err| {
                if (err == error.UnsupportedColumnType) return self.suspendForUnsupportedType(arena_allocator, rel, wal_end);
                log.warn("⚠️ Failed to decode old tuple: {}", .{err});
                return error.TupleDecodeFailed;
            };

            // 2. Decode "Main" Tuple (The standard New values)
            const main_decoded = pgoutput.decodeTuple(arena_allocator, tuple_data, rel.columns, self.types) catch |err| {
                if (err == error.UnsupportedColumnType) return self.suspendForUnsupportedType(arena_allocator, rel, wal_end);
                log.warn("⚠️ Failed to decode tuple: {}", .{err});
                return error.TupleDecodeFailed;
            };

            // Check if this table has transition rules configured
            // If not, cols_to_watch will be null and we skip transition detection entirely (zero overhead)
            const cols_to_watch = self.transition_rules.get(rel.name);

            // Single pass: Add old.* columns AND detect transitions (if table has rules)
            for (old_decoded.items, 0..) |col, i| {
                // A. Always add old.* column to output
                const prefixed_name = try std.fmt.allocPrint(arena_allocator, "old.{s}", .{col.name});
                try all_columns.append(arena_allocator, .{
                    .name = prefixed_name,
                    .value = col.value,
                });

                // B. Transition detection (ONLY if table has rules AND this is an UPDATE)
                if (cols_to_watch) |watch_list| {
                    if (operation[0] == 'U' and !is_transition and i < main_decoded.items.len) {
                        // Check if THIS column is in the watch list for THIS table
                        const is_monitored = for (watch_list) |w_col| {
                            if (std.mem.eql(u8, col.name, w_col)) break true;
                        } else false;

                        if (is_monitored) {
                            const new_val = main_decoded.items[i].value;
                            if (!valuesEqual(col.value, new_val)) {
                                is_transition = true;
                                transition_column_name = col.name;

                                // Format old and new values for logging
                                old_value_str = try formatValueForLog(arena_allocator, col.value);
                                new_value_str = try formatValueForLog(arena_allocator, new_val);

                                log.debug("🔄 Transition detected: {s}.{s} changed from {s} to {s}", .{
                                    rel.name,
                                    col.name,
                                    old_value_str.?,
                                    new_value_str.?,
                                });
                            }
                        }
                    }
                }
            }

            // Add all new columns to output
            try all_columns.appendSlice(arena_allocator, main_decoded.items);
        } else {
            // No old tuple data - just process new/main tuple (INSERT or DELETE)
            const main_decoded = pgoutput.decodeTuple(arena_allocator, tuple_data, rel.columns, self.types) catch |err| {
                if (err == error.UnsupportedColumnType) return self.suspendForUnsupportedType(arena_allocator, rel, wal_end);
                log.warn("⚠️ Failed to decode tuple: {}", .{err});
                return error.TupleDecodeFailed;
            };
            try all_columns.appendSlice(arena_allocator, main_decoded.items);
        }

        // Intercept GC telemetry from the sweeper
        if (operation[0] == 'U' and std.mem.eql(u8, rel.name, "zebridge_gc_watermark")) {
            var reaped_val: u64 = 0;
            for (all_columns.items) |col| {
                if (std.mem.eql(u8, col.name, "reaped")) {
                    if (col.value == .int64 and col.value.int64 > 0) {
                        reaped_val = @as(u64, @intCast(col.value.int64));
                    }
                    break;
                }
            }
            if (reaped_val > 0) {
                if (self.metrics) |m| m.updateGcStats(reaped_val);
            }
        }

        // Extract ID value for logging (scan for "id" column in the combined list)
        var id_buf: [64]u8 = undefined;
        var tenant_buf: [64]u8 = undefined;
        const id_str = blk: {
            for (all_columns.items) |column| {
                // Quick rejection: check length first (avoid memcmp for wrong-length names)
                if (column.name.len == 2 and column.name[0] == 'i' and column.name[1] == 'd') {
                    break :blk switch (column.value) {
                        .int32 => |v| std.fmt.bufPrint(&id_buf, "{d}", .{v}) catch "?",
                        .int64 => |v| std.fmt.bufPrint(&id_buf, "{d}", .{v}) catch "?",
                        .text => |v| if (v.len <= id_buf.len) v else "?",
                        else => "?",
                    };
                }
            }
            break :blk null;
        };

        // Convert operation to lowercase for NATS subject
        const operation_lower = switch (operation[0]) {
            'I' => "insert", // INSERT
            'U' => "update", // UPDATE
            'D' => "delete", // DELETE
            else => unreachable, // Only these 3 operations exist in CDC
        };

        // Determine subject suffix based on transition detection
        // Only applies to UPDATE operations on tables with configured transition rules:
        //   - If transition detected: .transition
        //   - Otherwise: .data
        // Other operations, and tables without rules: no suffix
        const has_rules = self.transition_rules.contains(rel.name);
        const suffix = if (has_rules and operation[0] == 'U')
            if (is_transition) "transition" else "data"
        else
            null;

        // ── Tenant token ────────────────────────────────────────────────────────────
        //
        // Appended last so a subscriber can be granted `cdc.*.*.<tenant>` and receive
        // exactly its own rows — the same subject-authorization mechanism that already
        // scopes writes (§7.1), applied to reads.
        //
        // The value comes from **the row itself**, never from configuration: config says
        // *which column*, the row says *which tenant*. That is what makes a mis-routing
        // bug require misreading a value that is right there in the decoded tuple, rather
        // than a mismatched file.
        //
        // ⚠️ A tenant-scoped table whose tenant value is missing here is dropped,
        // not published unscoped. Preflight already refuses tables whose tenant is outside
        // the replica identity — the case that would make DELETEs arrive bare — so
        // reaching this branch means something changed underneath a running bridge. The
        // safe failure is silence: publishing to `cdc.<table>.<op>` with no tenant token
        // would deliver the row to a subject no tenant grant covers, but an operator
        // subscribed to `cdc.>` would receive it.
        var unusable_tenant_len: ?usize = null;
        const tenant: ?[]const u8 = blk: {
            const rule = self.tenant_rules.get(rel.name) orelse break :blk null;
            if (rule.len == 0) break :blk null;
            for (all_columns.items) |column| {
                if (!std.mem.eql(u8, column.name, rule[0])) continue;
                const raw: ?[]const u8 = switch (column.value) {
                    .text => |v| v,
                    .int32 => |v| std.fmt.bufPrint(&tenant_buf, "{d}", .{v}) catch null,
                    .int64 => |v| std.fmt.bufPrint(&tenant_buf, "{d}", .{v}) catch null,
                    else => null,
                };
                // ⚠️ The tenant is **row data**, so it can contain anything the schema
                // allows. A dot would split it into two tokens and the row would vanish
                // from its own tenant's feed (measured: `cdc.t.insert.evil.acme` is not
                // received by `cdc.*.*.acme`) while still existing in PostgreSQL — a
                // divergence with no event able to correct it. A `*` or `>` publishes as a
                // literal and matches broadly on the subscribe side.
                //
                // Quarantined rather than sanitised: rewriting the value would route the
                // row to a tenant that does not exist, which is worse than not routing it.
                if (raw) |v| {
                    if (utils.isSubjectToken(v, limits.max_tenant_bytes)) break :blk v;
                    unusable_tenant_len = v.len;
                }
                break :blk null;
            }
            break :blk null;
        };

        // A configured table whose event carries no tenant value is **quarantined, not
        // dropped and not published bare**.
        //
        // Preflight refuses tables whose tenant sits outside the replica identity — the
        // case that makes DELETEs arrive without it — so reaching here means something
        // changed under a running bridge. Dropping would lose data silently; publishing to
        // `cdc.<table>.<op>` would put it on a three-token subject that no tenant grant
        // covers but a wildcard operator subscription does.
        //
        // `unrouted` keeps the four-token shape, so `cdc.*.*.<tenant>` cannot match it and
        // no tenant-scoped client receives it, while an operator can subscribe to
        // `cdc.*.*.unrouted` on purpose and see exactly what failed to route.
        const routed: ?[]const u8 = if (tenant) |t| t else if (self.tenant_rules.contains(rel.name)) {
            const named: []const u8 = if (self.tenant_rules.get(rel.name)) |r|
                (if (r.len > 0) r[0] else "?")
            else
                "?";
            if (unusable_tenant_len) |n| {
                // The value is there; it cannot be a subject token. Say so, instead of sending
                // the operator to the replica identity (measured 2026-10-26: that text for a
                // 93-byte tenant).
                const count = self.drops.record(rel.name, .tenant_unusable, utils.nowUnix());
                if (Drops.Registry.shouldLog(count)) log.err(
                    "🔴 Dropping {s} on '{s}' (#{d} since boot): its tenant value ({d} bytes, column '{s}') cannot be a subject token — it is empty, contains '.', '*', '>', whitespace or a control character, or is longer than {d} bytes. The row is not published and is missing from every replica until: {s}.",
                    .{ operation_lower, rel.name, count, n, named, limits.max_tenant_bytes, Drops.Reason.tenant_unusable.fixHint() },
                );
            } else {
                const count = self.drops.record(rel.name, .tenant_missing, utils.nowUnix());
                if (Drops.Registry.shouldLog(count)) log.err(
                    "🔴 Quarantining {s} on '{s}' to '.unrouted' (#{d} since boot): the catalogue names tenant column '{s}' but this event carries no value for it. Check that the replica identity still covers it.",
                    .{ operation_lower, rel.name, count, named },
                );
            }
            // ⚠️ Not published, even quarantined: no stream binds an `unrouted` subject, so
            // a JetStream publish to it gets no response, the publisher reads that as a
            // lost connection, and the batch publisher stops the bridge — every table's
            // replication, for one row that could not be routed. The loud line above is
            // the audit trail, one per row. (Binding the quarantine to CDC_PUBLIC would
            // hand tenant rows to the public stream, which is worse.)
            return error.EventDropped;
        } else null;

        // ── Unroutable → refuse and drop, never publish ──────────────────────────
        // A row whose table is neither tenant-scoped nor public in the catalogue AS IT IS
        // NOW renders the bare `cdc.<table>.<op>` — a subject no stream binds. The DDL
        // path refuses that table when its CREATE arrives; this path did not, and a row
        // reaching it was published anyway: the publisher got no stream response, read
        // it as a lost connection, retried, and the batch publisher stopped the bridge.
        // Reached in practice by WAL REPLAY: a table dropped — and its catalogue row
        // deleted — while the bridge was down leaves its rows in the slot's backlog with
        // no rule to route them (measured 2026-09-17: `cdc.mig_w.insert`, every probe
        // bridge dead within a minute). Refuse it with the reason that exists for this,
        // drop the row the way every caller already expects (`EventDropped`), and let
        // the catalogue reload lift it if a row ever declares the table again. No
        // suspension is published from here: for a dropped table that would resurrect
        // the very key its tombstone just closed (§10dj).
        if (!self.topology.isCdcRoutable(rel.name, self.tenant_rules.contains(rel.name))) {
            if (self.refused.reasonFor(rel.name) == null) {
                self.refused.refuse(rel.name, .no_cdc_subject) catch |err| {
                    log.err("🔴 '{s}': a row with no CDC subject could not be refused ({s}) — dropping it anyway", .{ rel.name, @errorName(err) });
                };
                log.warn("🔴 REFUSING '{s}' on a row: not tenant-scoped and no catalogue row marks it public — its CDC subject matches no stream, so its rows are dropped, not published. A table dropped while the bridge was down looks like this while its backlog replays; declare it (zebridge_enable) if it is meant to live.", .{rel.name});
            }
            _ = self.refused.shouldDrop(rel.name); // counts it — the caller's gate does not
            return error.EventDropped;
        }

        // Create NATS subject
        var subject_buf: [limits.subject_buffer_bytes]u8 = undefined;
        // The buffer is sized for the longest SUPPORTED tenant, table, operation and suffix
        // (limits.zig), and the prefix is checked at boot, so this cannot fire for them. It is the
        // backstop: `NoSpaceLeft` from the formatting below used to leave `main` through
        // `else => return err`, and the bridge died without a word (2026-10-26).
        if (!limits.fits(
            self.topology.subject_cdc_prefix.len,
            if (routed) |t| t.len else null,
            rel.name.len,
            operation_lower.len,
            if (suffix) |s| s.len else null,
        )) {
            const count = self.drops.record(rel.name, .subject_too_long, utils.nowUnix());
            if (Drops.Registry.shouldLog(count)) log.err(
                "🔴 Dropping {s} on '{s}' (#{d} since boot): its subject (tenant {d} bytes, table {d} bytes, prefix {d} bytes) does not fit the {d}-byte subject buffer. The row is not published and is missing from every replica until: {s}.",
                .{ operation_lower, rel.name, count, if (routed) |t| t.len else 0, rel.name.len, self.topology.subject_cdc_prefix.len, subject_buf.len, Drops.Reason.subject_too_long.fixHint() },
            );
            return error.EventDropped;
        }
        // ⚠️ The tenant goes **immediately after the prefix**, not at the end:
        //
        //     cdc.<tenant>.<table>.<operation>[.<suffix>]
        //
        // so one grant — `cdc.acme.>` — covers every table, every operation, and every
        // suffix this subject may ever grow. With the tenant last it did not: batches
        // publish to `<subject>.batch` (batch_publisher.zig), so a single event landed on
        // `cdc.orders.insert.acme` (four tokens, matched by `cdc.*.*.acme`) while a
        // batched one landed on `cdc.orders.insert.acme.batch` (five, matched by nothing
        // the tenant holds). A tenant's rows would arrive under light load and silently
        // stop under heavy load — the worst possible shape for a bug, because the trigger
        // is *volume*.
        //
        // This is the same reason `mutation.<principal>.<table>.<operation>` puts the
        // principal first (§7.1): an identity token is only a useful grant if everything
        // that can vary sits after it.
        const subject = if (routed) |t| (if (suffix) |s|
            try std.fmt.bufPrintSentinel(
                &subject_buf,
                "{s}.{s}.{s}.{s}.{s}",
                .{ self.topology.subject_cdc_prefix, t, rel.name, operation_lower, s },
                0,
            )
        else
            try std.fmt.bufPrintSentinel(
                &subject_buf,
                "{s}.{s}.{s}.{s}",
                .{ self.topology.subject_cdc_prefix, t, rel.name, operation_lower },
                0,
            )) else if (suffix) |s|
            try std.fmt.bufPrintSentinel(
                &subject_buf,
                "{s}.{s}.{s}.{s}",
                .{ self.topology.subject_cdc_prefix, rel.name, operation_lower, s },
                0,
            )
        else
            try std.fmt.bufPrintSentinel(
                &subject_buf,
                "{s}.{s}.{s}",
                .{ self.topology.subject_cdc_prefix, rel.name, operation_lower },
                0,
            );

        // The WAL position makes a publish that is retried idempotent; the session keeps a REPLAY whole (newSession)
        var msg_id_buf: [Config.Buffers.msg_id_buffer_size]u8 = undefined;
        const msg_id = try std.fmt.bufPrint(
            &msg_id_buf,
            "{x}-{s}-{s}-{x}",
            .{ wal_end, rel.name, operation_lower, self.session },
        );

        // Pack decoded columns into the ring-buffer slab (zero heap allocation).
        // Data is deep-copied from the transient arena into the long-lived slot.
        const slot_idx = self.acquireAndFillSlot(
            subject,
            rel.name,
            operation,
            msg_id,
            rel.relation_id,
            all_columns,
            wal_end,
        ) catch |err| {
            // The suspension takes this event's place in the stream, so ordering holds
            // and the client learns at the exact LSN where its copy stops being current.
            if (err == error.RowTooLarge) return self.suspendForRowTooLarge(arena_allocator, rel, wal_end);
            if (err == error.TooManyColumns) return self.suspendForTooManyColumns(arena_allocator, rel, wal_end);
            return err;
        };

        // NOT counted here any more: this point is "packed into a ring-buffer slot",
        // which is a different event from "NATS accepted it". The counter moved to the
        // batch publisher's post-ack path — see the note there.

        // The row FIT. If this table was suspended for `row_too_large`, the row that
        // suspended it is gone or has narrowed, and the suspension has outlived its
        // cause — lift it here rather than at the next boot, and republish the
        // descriptor, because every client is holding a suspension and will not resume
        // on CDC alone. One atomic load per event when nothing is refused.
        if (self.refused.liftIfProbing(rel.name)) {
            log.info("✅ '{s}': a row fits again — suspension lifted live, republishing its schema", .{rel.name});
            self.publishBootSchemas(self.allocator, &.{rel.name}) catch |err| {
                log.err("🔴 '{s}': lifted, but its schema could not be republished ({s}) — clients stay suspended until the next DDL event or restart", .{ rel.name, @errorName(err) });
            };
        }

        if (is_transition and transition_column_name != null) {
            if (id_str) |id| {
                log.debug("{s} {s}.{s} id={s} [{s}: {s} → {s}] → {s}", .{
                    operation,
                    rel.namespace,
                    rel.name,
                    id,
                    transition_column_name.?,
                    old_value_str.?,
                    new_value_str.?,
                    subject,
                });
            } else {
                log.debug("{s} {s}.{s} [{s}: {s} → {s}] → {s}", .{
                    operation,
                    rel.namespace,
                    rel.name,
                    transition_column_name.?,
                    old_value_str.?,
                    new_value_str.?,
                    subject,
                });
            }
        } else {
            if (id_str) |id| {
                log.debug("{s} {s}.{s} id={s} → {s} [slot={d}]", .{ operation, rel.namespace, rel.name, id, subject, slot_idx });
            } else {
                log.debug("{s} {s}.{s} → {s} [slot={d}]", .{ operation, rel.namespace, rel.name, subject, slot_idx });
            }
        }

        return slot_idx;
    }

    /// Push a packed slot onto the pending_events queue, making it visible to the
    /// background publisher. Call this only after the matching .commit is confirmed.
    pub fn releaseSlotToQueue(self: *EventProcessor, slot_idx: u32) !void {
        var retry_count: usize = 0;
        const max_retries_before_fatal_check = Config.Retry.spins_before_fatal_check;
        const timer_start: u64 = nanoNow();
        const watchdog_timeout_ns = std.time.ns_per_s * 30;

        // ⚠️ Checked BEFORE the push, not after every push — signalling on every single
        // event turned the flush thread's idle wait from a latency problem into a
        // throughput one. It went from ~2-3k wake calls for a 2M-event burst to ~15.5k,
        // because it woke on nearly every individual push, drained whatever few events
        // had landed by then, and went straight back to waiting — thrashing instead of
        // letting the natural accumulation a busy producer provides do its job. Only the
        // transition from empty to non-empty needs to interrupt a genuinely idle flush
        // thread; once it's awake, its own inner drain loop picks up everything a fast
        // producer piles on without needing to be told again.
        const queue_was_empty = self.batch_publisher.pending_events.isEmpty();

        while (true) {
            self.batch_publisher.pending_events.push(slot_idx) catch |err| {
                if (err == error.QueueFull) {
                    retry_count += 1;

                    if (retry_count % max_retries_before_fatal_check == 0) {
                        if (self.batch_publisher.hasFatalError()) {
                            log.err("🔴 Flush thread fatal error during commit release", .{});
                            self.batch_publisher.events[slot_idx].reset();
                            self.batch_publisher.free_slots.push(slot_idx) catch {};
                            return error.PublisherFatalError;
                        }
                    }

                    if (nanoNow() - timer_start > watchdog_timeout_ns) {
                        log.err("🔴 FATAL: Flush thread blocked >30s during commit release", .{});
                        self.batch_publisher.events[slot_idx].reset();
                        self.batch_publisher.free_slots.push(slot_idx) catch {};
                        self.batch_publisher.fatal_error.store(true, .seq_cst);
                        return error.FlushThreadStalled;
                    }

                    if (retry_count == 1 or retry_count % 100 == 0) {
                        log.warn("⚠️ Pending queue full during commit release (retry #{d})", .{retry_count});
                    }
                    std.Thread.yield() catch {};
                    continue;
                }

                self.batch_publisher.events[slot_idx].reset();
                self.batch_publisher.free_slots.push(slot_idx) catch {};
                return err;
            };
            break;
        }

        // Only the empty→non-empty transition wakes the flush thread — see this
        // function's opening comment for why signalling on every push was worse, not
        // better.
        if (queue_was_empty) {
            self.batch_publisher.signalNewWork();
        }

        log.debug("Slot {d} released to publisher", .{slot_idx});
    }

    /// Return a packed slot to the free pool without publishing.
    /// Call on connection loss or when discarding an incomplete transaction.
    pub fn discardSlot(self: *EventProcessor, slot_idx: u32) void {
        self.batch_publisher.events[slot_idx].reset();
        self.batch_publisher.free_slots.push(slot_idx) catch {};
    }

    /// The slot starts streaming, at boot or after a lost connection, and sends again what it had not confirmed.
    /// JetStream must then keep all of it or none. With ids made of the WAL position alone it kept a part: changes
    /// batched differently the second time had a new id and were stored again, while a change that travelled alone
    /// had its old id and was dropped as a repeat, so the older value came last and every replica ended on it
    /// (2026-12-31: PostgreSQL killed under 50 writes a second, 43 rows of 745). Kept whole, a replay ends on the
    /// newest value. A batch's id is made of these, so it changes too; descriptors and mappings are never batched.
    pub fn newSession(self: *EventProcessor, io: std.Io) void {
        io.random(std.mem.asBytes(&self.session));
    }

    /// Acquire a free slot and pack event data into the ring-buffer slab.
    /// Returns the slot index. Does NOT push to pending_events.
    fn acquireAndFillSlot(
        self: *EventProcessor,
        subject: []const u8,
        table: []const u8,
        operation: []const u8,
        msg_id: []const u8,
        relation_id: u32,
        decoded_values: std.ArrayList(pgoutput.Column),
        lsn: u64,
    ) !u32 {
        log.debug("📥 Packing event into slot: {s} {s}", .{ operation, table });

        // Get a free slot from the ring buffer with backpressure retry + watchdog
        // Exit if flush thread has fatal error (NATS dead) to prevent infinite spinning
        var retry_count: usize = 0;
        const max_retries_before_fatal_check = Config.Retry.spins_before_fatal_check;
        const timer_start: u64 = nanoNow();
        var last_warn_ns: u64 = 0;
        const watchdog_timeout_ns = std.time.ns_per_s * 30; // 30 second hard timeout

        const slot_idx = while (true) {
            if (self.batch_publisher.free_slots.pop()) |idx| {
                break idx;
            }

            retry_count += 1;

            // 1. Check if flush thread has encountered a fatal error (e.g., NATS permanently down)
            if (retry_count % max_retries_before_fatal_check == 0) {
                if (self.batch_publisher.hasFatalError()) {
                    log.err("🔴 Flush thread has fatal error - aborting event processing", .{});
                    return error.PublisherFatalError;
                }
                // The queue gauge is otherwise written only AFTER a successful flush —
                // so the one state an operator most needs to see (the ring full, the
                // bridge halted on backpressure, the publisher parked on a dead broker)
                // froze the gauge at its pre-outage value. /metrics read 0% while WAL
                // dammed behind the slot (measured: cascade.py, 892 rows held, 810 KB
                // of retained WAL, queue gauge flat 0). Refresh it from the halt loop
                // itself, on the same cadence as the fatal check.
                if (self.metrics) |m| m.updateQueueUsage(self.batch_publisher.getQueueUsage());
            }

            // 2. Watchdog: Hard timeout if flush thread is completely stuck (NATS client hung)
            {
                if (nanoNow() - timer_start > watchdog_timeout_ns) {
                    log.err("🔴 FATAL: ring full for >30s without a publish (NATS unavailable or hung) - shutting down; the replication slot replays what was not acknowledged", .{});
                    self.batch_publisher.fatal_error.store(true, .seq_cst);
                    return error.FlushThreadStalled;
                }
            }

            // Said once at the first retry, then once a SECOND — not every hundred
            // retries. A 75,000-row transaction against an 8,192-slot ring halts the
            // reader nine times per transaction and spins ~100,000 retries a second on
            // the yield; "every hundred" wrote 924,000 lines in a fifteen-minute burst
            // (§10er), a thousand a second, the one thing a log must never do.
            const now_ns = nanoNow();
            if (retry_count == 1 or now_ns - last_warn_ns >= std.time.ns_per_s) {
                last_warn_ns = now_ns;
                log.warn(
                    "⚠️ Ring buffer full ({d} slots): back-pressuring the WAL reader, {d} ms so far ({d} retries)",
                    .{ self.batch_publisher.events.len, @divFloor(now_ns - timer_start, std.time.ns_per_ms), retry_count },
                );
            }

            // Yield to the flush thread; past the first thousand retries the wait is
            // the broker's, not a scheduling hiccup, and a spinning yield only heats
            // a core — sleep a tenth of a millisecond instead.
            if (retry_count < 1000) std.Thread.yield() catch {} else utils.sleep(100 * std.time.ns_per_us);
        };

        // Success - got a free slot! Worth a line only when the halt was long enough
        // to have been said above; the routine nine-per-transaction halts stay at debug.
        if (retry_count > 0) {
            const halted_ns = nanoNow() - timer_start;
            if (halted_ns >= std.time.ns_per_s) {
                log.info("Ring buffer slot available after {d} ms ({d} retries), resuming", .{ @divFloor(halted_ns, std.time.ns_per_ms), retry_count });
            } else {
                log.debug("ring: slot after {d} retries", .{retry_count});
            }
        }

        // Get mutable reference to the pre-allocated event slot
        const event = &self.batch_publisher.events[slot_idx];

        // Reset event to clear any previous data
        event.reset();

        // Copy strings into inline buffers (zero heap allocation!)
        try event.setSubject(subject);
        try event.setTable(table);
        try event.setOperation(operation);
        try event.setMsgId(msg_id);
        event.session = self.session;

        // Set remaining fields
        event.relation_id = relation_id;
        event.lsn = lsn;

        // Pack columns into data_buffer (zero heap allocation!)
        for (decoded_values.items) |column| {
            event.addColumn(column.name, column.value) catch |err| {
                if (err == error.BufferOverflow) {
                    // This used to `@panic`, on the reasoning that stopping was the only
                    // way to avoid ACKing an LSN whose row never reached NATS. The
                    // invariant was right; the mechanism was not:
                    //
                    //   * the row sits *before* any later ACK, so a restart re-reads it
                    //     and panics again — under any supervisor that is a crash loop,
                    //     with every other table stopped too;
                    //   * "raise BASE_BUF" has a ceiling (2^20 = 1 MB, and NATS's
                    //     default max_payload is 1 MB), so for a genuinely large row it
                    //     is not a fix at all, just an infinite retry for the operator.
                    //
                    // Suspending the table instead is the same answer this bridge
                    // already gives for a keyless table or an undecodable column type:
                    // the client is told its data for THIS table is frozen at THIS LSN
                    // and everything else keeps replicating. ACKing past the row is then
                    // safe precisely because recovery is a snapshot re-seed, not WAL
                    // replay — nothing is silently lost, it is explicitly withheld.
                    log.err("🔴 Row too large for the event buffer on table '{s}' — column '{s}' did not fit", .{ table, column.name });
                    event.reset();
                    self.batch_publisher.free_slots.push(slot_idx) catch {};
                    return error.RowTooLarge;
                }
                // Other errors - return slot and propagate
                if (err == error.TooManyColumns) {
                    // Suspended one level up, where the relation and arena live (§10df).
                    event.reset();
                    self.batch_publisher.free_slots.push(slot_idx) catch {};
                    return err;
                }
                log.err("Failed to pack column '{s}': {}", .{ column.name, err });
                event.reset();
                self.batch_publisher.free_slots.push(slot_idx) catch {};
                return err;
            };
        }

        log.debug("Event packed into slot {d} ({d} columns)", .{ slot_idx, event.column_count });
        return @intCast(slot_idx);
    }

    /// Process a DDL event, query PostgreSQL for the new schema, perform SQLite transformation,
    /// and pack it into the ring buffer directly to the KV schemas subject.
    /// Does this table declare a tombstone column?
    ///
    /// Read from the catalogue, the same source `mutation_listener` uses to decide whether a
    /// client's delete becomes an UPDATE — so the two cannot disagree about whether a
    /// table soft-deletes.
    ///
    /// Used to suppress the sweeper's reaps on the CDC path: a table that soft-deletes
    /// only ever produces a physical DELETE from the sweeper, and clients removed that row
    /// when the tombstone update arrived.
    ///
    /// ⚠️ Deliberately *not* "does the table have a column called deleted_at". A column
    /// nobody configured is an ordinary nullable timestamp, deletes on that table are
    /// physical and real, and suppressing them would strand rows in every replica.
    /// Best-effort NATS-side prune when a table is DROPPED — the omar-replay
    /// finding (NOTES.md): the schema tombstone tells LIVE clients the table died,
    /// but the generation chain (manifest + objects), the
    /// INIT chunks and the CDC retention all survive under the reused name, and a
    /// FRESH client seeds ghosts from whichever it hits first. This prunes all four
    /// on the same event that publishes the tombstone.
    ///
    /// Every step is advisory: a failed prune logs and moves on — the WAL path must
    /// never stall or die on broker housekeeping. Coverage is boot-scoped like the
    /// stream reconciliation: the open tenant always, plus every boot-known tenant
    /// when the table was tenant-routed; a tenant born after boot keeps its
    /// artifacts until its backend prunes them (the dyntenant contract).
    ///
    /// ⚠️ Purging CDC retention is deliberate data loss for OFFLINE clients: they
    /// reconnect to the tombstone and drop the table anyway — the retained rows
    /// could only ever have been ghosts.
    /// A revoked mapping — `DELETE FROM zebridge_user_tenants` — purges the principal's
    /// `$KV.tenants.<principal>` key, so the next `resolveTenant()` reads "no mapping"
    /// and lands on the open tenant, exactly the state a principal with no row has.
    /// Direct KV API rather than the ring slot: a KV delete is a header
    /// (`KV-Operation: PURGE`) on an empty message, and the slot path carries neither.
    /// Advisory like every broker housekeeping step: a failure logs, the WAL path goes
    /// on, and the stale key is at worst what it was before 2026-08-29 (NOTES §1.12).
    pub fn purgeTenantKey(self: *EventProcessor, principal: []const u8) void {
        const publ = self.publisher orelse return;
        const borrowed = publ.borrow() orelse return;
        defer borrowed.release();
        const js = borrowed.js;
        if (js.kvBucket(self.topology.kv_tenants)) |kv_const| {
            var kv = kv_const;
            defer kv.deinit();
            if (kv.purge(principal, .{})) |_| {
                log.info("🧹 $KV.{s}.{s} purged — mapping revoked", .{ self.topology.kv_tenants, principal });
            } else |err| log.warn("🧹 $KV.{s}.{s}: purge failed: {s} — the stale mapping stands", .{ self.topology.kv_tenants, principal, @errorName(err) });
        } else |err| log.warn("🧹 tenants bucket unreachable for a revoked mapping ({s}): {s}", .{ principal, @errorName(err) });
    }

    /// §10dm: the ban. A revoked mapping is announced on the principal's OWN verdict
    /// channel — `mutation_ack.<principal>.revoked`, a subject every client already
    /// subscribes to and the VERDICTS stream retains — so a live client hangs up NOW
    /// and a reconnecting one finds the verdict again. Cooperative by nature: it is
    /// the immediate rung for clients built on the libraries; the account JWT's
    /// revocation (`--revoke --conf`) stays the enforcement, expiry the backstop.
    ///
    /// A JetStream publish, not a core one: the PubAck says the ban is STORED (a
    /// missing VERDICTS stream is an error here, not a silent drop), and a re-grant
    /// right behind it cannot purge before the ban lands (`liftRevoked`).
    pub fn publishRevoked(self: *EventProcessor, principal: []const u8) void {
        const publ = self.publisher orelse return;
        const borrowed = publ.borrow() orelse return;
        defer borrowed.release();
        const js = borrowed.js;
        var buf: [256]u8 = undefined;
        const subject = std.fmt.bufPrint(&buf, "{s}.{s}.revoked", .{ self.topology.mutation_ack_prefix, principal }) catch return;
        // §10kn: `--revoke --purge` recorded before the mapping delete that brought us
        // here: the libraries then delete the device's replica and identity too.
        var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena_state.deinit();
        const purge = self.purgeRequested(arena_state.allocator(), principal);
        const body = if (purge)
            "{\"status\":\"revoked\",\"reason\":\"mapping removed by the operator\",\"purge\":true}"
        else
            "{\"status\":\"revoked\",\"reason\":\"mapping removed by the operator\"}";
        var res = js.publish(subject, body, .{}) catch |err| {
            log.warn("⛔ '{s}': the ban could not be stored on {s} ({s}) — its live clients read until expiry or the JWT revocation", .{ principal, subject, @errorName(err) });
            return;
        };
        res.deinit();
        log.info("⛔ '{s}' revoked — the ban is on {s}: its live clients hang up, a reconnecting one finds it retained{s}", .{ principal, subject, if (purge) "; it asks them to delete their local data" else "" });
    }

    /// §10kn: whether the latest `bridge --revoke` of `principal` asked for a purge.
    /// False when the question cannot be asked: a missed purge leaves data on a device
    /// that is already cut off, a wrong one would delete data nobody asked to delete.
    fn purgeRequested(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8) bool {
        return self.askAbout(arena, principal, "SELECT EXISTS (SELECT 1 FROM public.zebridge_purges WHERE principal = $1)::text") orelse false;
    }

    /// §10jj: the ban's undo. A principal that gets a mapping back (its first membership
    /// after none) must not keep finding `mutation_ack.<principal>.revoked` for the rest
    /// of the stream's max-age: its clients would refuse to connect for two hours. The
    /// ban's retention is the ONLY state a re-grant has to undo — the KV key is written
    /// by the same INSERT. Advisory like the ban itself: a failure logs, and the ban
    /// ages out on its own. The JWT revocation (`--revoke --conf`) is untouched: a
    /// revoked KEY stays revoked; this lifts only the cooperative mapping ban.
    ///
    /// §10kb: never for a principal with a revoked key. `bridge --revoke` stamps the keys,
    /// and such a name is dead for good — `/enroll` and `/renew` refuse it — so a mapping
    /// put back by hand must not reopen the door for the revoked device's unexpired JWT.
    /// Returns whether a ban was lifted.
    pub fn liftRevoked(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8) bool {
        // Is there a ban at all? A new device has none, and this runs in the replication loop,
        // everyone's changes behind it: NATS is asked first, on this machine, and PostgreSQL,
        // maybe far away, only about a principal that is banned. No answer: nothing is lifted. A
        // purge would only wait as long again, and a ban kept too long is the safe side.
        const banned = self.banRetained(principal) catch |err| {
            log.warn("⛔ '{s}' mapped, but NATS did not say whether a ban is retained ({s}) — if there is one it stays, and its clients refuse to connect, until it ages out (2 h at most) or the bridge restarts", .{ principal, @errorName(err) });
            return false;
        };
        if (!banned) return false;
        if (self.hasRevokedKey(arena, principal)) {
            log.warn("⛔ '{s}' mapped again, but it has a revoked key — the ban stays (a revoked name is dead for good; give the person a new principal)", .{principal});
            return false;
        }
        const publ = self.publisher orelse return false;
        const borrowed = publ.borrow() orelse return false;
        defer borrowed.release();
        const js = borrowed.js;
        var buf: [256]u8 = undefined;
        const subject = std.fmt.bufPrint(&buf, "{s}.{s}.revoked", .{ self.topology.mutation_ack_prefix, principal }) catch return false;
        if (js.purgeStream(self.topology.stream_verdicts, .{ .filter = subject })) |res| {
            var r = res;
            defer r.deinit();
            if (r.value.purged > 0) log.info("✅ '{s}' mapped again — the ban on {s} is lifted", .{ principal, subject });
            return r.value.purged > 0;
        } else |err| log.warn("⛔ '{s}' mapped again, but the ban on {s} could not be lifted ({s}) — its clients refuse to connect until it ages out", .{ principal, subject, @errorName(err) });
        return false;
    }

    fn banRetained(self: *EventProcessor, principal: []const u8) !bool {
        const publ = self.publisher orelse return false;
        const borrowed = publ.borrow() orelse return error.NotConnected;
        defer borrowed.release();
        var buf: [256]u8 = undefined;
        const subject = try std.fmt.bufPrint(&buf, "{s}.{s}.revoked", .{ self.topology.mutation_ack_prefix, principal });
        const msg = borrowed.js.getMsg(self.topology.stream_verdicts, .{ .last_by_subj = subject }) catch |err| return if (err == error.NoMessageFound) false else err;
        msg.deinit();
        return true;
    }

    /// §10kb: whether any key of `principal` is revoked — the same test `/enroll` applies
    /// to an invite. True when the question cannot be asked: keeping a ban that should
    /// have gone costs a wait until it ages out; lifting one that should stay reopens a
    /// revoked device.
    fn hasRevokedKey(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8) bool {
        return self.askAbout(arena, principal, "SELECT EXISTS (SELECT 1 FROM public.zebridge_principal_keys WHERE principal = $1 AND revoked_at IS NOT NULL)::text") orelse true;
    }

    /// A yes/no question about a principal ($1), null when PostgreSQL gave no answer.
    ///
    /// On a kept connection: this runs in the replication loop, once per mapping added or
    /// removed, and everyone's rows wait behind it. With a dial each time, a remote PostgreSQL
    /// got about six mappings a second out of it while 4,000 clients enrolled at eleven
    /// (2026-12-29), and 4,000 mappings removed at once held replication for ten minutes
    /// (2026-12-30). Only the connection is kept, never an answer; one that died in between
    /// is replaced once.
    fn askAbout(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8, sql: [:0]const u8) ?bool {
        const p_z = arena.dupeSentinel(u8, principal, 0) catch return null;
        const params = [_]?[*:0]const u8{p_z.ptr};
        while (true) {
            const kept = self.lookup_conn != null;
            if (!kept) {
                var standard_pg_config = self.pg_config.*;
                standard_pg_config.replication = false;
                self.lookup_conn = pg_conn.connect(arena, standard_pg_config) catch return null;
            }
            const res = c.PQexecParams(self.lookup_conn, sql.ptr, 1, null, &params, null, null, 0);
            defer c.PQclear(res);
            if (c.PQresultStatus(res) == c.PGRES_TUPLES_OK and c.PQntuples(res) == 1) {
                self.lookup_used_s = utils.nowUnix();
                return std.mem.eql(u8, std.mem.span(c.PQgetvalue(res, 0, 0)), "true");
            }
            self.closeLookup();
            if (!kept) return null;
        }
    }

    fn closeLookup(self: *EventProcessor) void {
        if (self.lookup_conn) |conn| c.PQfinish(conn);
        self.lookup_conn = null;
    }

    /// From the replication loop, now and then: a connection left idle for long may be dead
    /// without saying so, and the next enrollment would wait on it.
    pub fn closeIdleLookup(self: *EventProcessor) void {
        if (utils.nowUnix() - self.lookup_used_s >= Config.Http.enroll_pg_idle_seconds) self.closeLookup();
    }

    /// §10jj, the boot side of `liftRevoked`: a principal re-mapped while this bridge was
    /// down has its INSERT in WAL the bridge may never replay as a first membership (the
    /// boot backfill loads the roster first). One STREAM.INFO lists every stored ban;
    /// each one whose principal holds a membership now is lifted. Bans are few — one per
    /// revoked principal inside the max-age — so this is one request plus a purge each.
    fn liftStaleBans(self: *EventProcessor, arena: std.mem.Allocator) usize {
        const publ = self.publisher orelse return 0;
        const borrowed = publ.borrow() orelse return 0;
        defer borrowed.release();
        const js = borrowed.js;
        const api = js.apiSubject(arena, "STREAM.INFO.{s}", .{self.topology.stream_verdicts}) catch return 0;
        const body = std.fmt.allocPrint(arena, "{{\"subjects_filter\":\"{s}.*.revoked\"}}", .{self.topology.mutation_ack_prefix}) catch return 0;
        const reply = js.nc.request(api, body, js.opts.request_timeout) catch |err| {
            log.warn("⛔ could not list stored bans on {s} ({s}) — a principal re-mapped while this bridge was down stays banned until the ban ages out", .{ self.topology.stream_verdicts, @errorName(err) });
            return 0;
        };
        defer reply.deinit();
        const Info = struct { state: ?struct { subjects: ?std.json.ArrayHashMap(u64) = null } = null };
        const info = std.json.parseFromSliceLeaky(Info, arena, reply.data, .{ .ignore_unknown_fields = true }) catch return 0;
        const subjects = (info.state orelse return 0).subjects orelse return 0;
        var lifted: usize = 0;
        const prefix_len = self.topology.mutation_ack_prefix.len + 1;
        for (subjects.map.keys()) |subj| {
            if (subj.len <= prefix_len + ".revoked".len) continue;
            const principal = subj[prefix_len .. subj.len - ".revoked".len];
            const held = self.roster.get(principal) orelse continue;
            if (held.items.len == 0) continue;
            if (self.liftRevoked(arena, principal)) lifted += 1;
        }
        return lifted;
    }

    /// `dropped_inc`: the incarnation the DROP ended — its event row says, or the boot
    /// reconcile reads it with the table's absence (none recorded: 0). null: no bound. A chain of a LATER incarnation is never touched: the cleanup reads a
    /// manifest, keeps it if its incarnation is newer, deletes the objects it names (named
    /// per incarnation, so never a later chain's), and purges the key only at the revision
    /// it read — a replacement published in between survives the purge.
    fn pruneDroppedTable(self: *EventProcessor, arena: std.mem.Allocator, table: []const u8, dropped_inc: ?i64) void {
        const publ = self.publisher orelse return;
        const borrowed = publ.borrow() orelse return;
        defer borrowed.release();
        const js = borrowed.js;

        const open = self.topology.open_tenant;
        const tenant_scoped = self.tenant_rules.contains(table);

        var purges: usize = 0;
        var objects: usize = 0;
        var keys: usize = 0;
        var kept: usize = 0;

        // One tenant's worth of artifacts. `null` stream names mean "the public
        // pair" (open-tenant rows and untenanted rows both land there).
        const Step = struct { tenant: []const u8, cdc_stream: ?[]const u8 };
        var steps: std.ArrayList(Step) = .empty;
        defer steps.deinit(arena);
        steps.append(arena, .{ .tenant = open, .cdc_stream = null }) catch return;
        if (tenant_scoped) for (self.topology.tenants) |t| {
            steps.append(arena, .{ .tenant = t, .cdc_stream = t }) catch continue;
        };

        for (steps.items) |step| {
            var name_buf: [256]u8 = undefined;

            // ── CDC retention ────────────────────────────────────────────────
            // Untenanted rows: `cdc.<tbl>.>` in CDC_PUBLIC. Tenant-routed rows:
            // `cdc.<tenant>.<tbl>.>` — open tenant's in CDC_PUBLIC, others in CDC_<T>.
            {
                const stream = if (step.cdc_stream) |t| blk: {
                    const prefix = self.topology.cdc_stream_prefix;
                    // tenant AS-IS: stream names match the JWT tag (lowercase).
                    @memcpy(name_buf[0..prefix.len], prefix);
                    @memcpy(name_buf[prefix.len..][0..t.len], t);
                    break :blk name_buf[0 .. prefix.len + t.len];
                } else self.topology.cdc_stream_public;
                const tenant_filter = std.fmt.allocPrint(arena, "{s}.{s}.{s}.>", .{ self.topology.subject_cdc_prefix, step.tenant, table }) catch return;
                if (js.purgeStream(stream, .{ .filter = tenant_filter })) |res| {
                    var r = res;
                    r.deinit();
                    purges += 1;
                } else |err| log.warn("🧹 prune '{s}': CDC purge on {s} failed: {s}", .{ table, stream, @errorName(err) });
                if (step.cdc_stream == null and !tenant_scoped) {
                    const bare = std.fmt.allocPrint(arena, "{s}.{s}.>", .{ self.topology.subject_cdc_prefix, table }) catch return;
                    if (js.purgeStream(stream, .{ .filter = bare })) |res| {
                        var r = res;
                        r.deinit();
                        purges += 1;
                    } else |err| log.warn("🧹 prune '{s}': CDC purge on {s} failed: {s}", .{ table, stream, @errorName(err) });
                }
            }

            const key = std.fmt.allocPrint(arena, "{s}.{s}", .{ step.tenant, table }) catch return;

            // ── chain objects, manifest-driven, THEN the manifest ────────────
            // The manifest is the only pointer to the object names, so it is read
            // first and purged last — the reverse of the producer's swap order.
            if (js.kvBucket(self.topology.kv_generations)) |kv_const| {
                var kv = kv_const;
                defer kv.deinit();
                if (kv.get(key)) |entry_const| {
                    var entry = entry_const;
                    defer entry.deinit();
                    // A later incarnation's chain — a bridge restarted after the recreate
                    // built it at its boot tick before the replay reached this DROP, or the
                    // producer published it while this ran — is not this DROP's to remove.
                    const man_inc = manifestIncarnation(arena, entry.value);
                    if (dropped_inc) |d| if (man_inc > d) {
                        kept += 1;
                        continue;
                    };
                    // ZB_TEST_PRUNE_SLEEP_MS (recreate_recovery.py check 8, fault builds only):
                    // held between the manifest's read and its removal, while the test
                    // re-creates the table and the producer publishes the new chain.
                    if (comptime @import("build_options").test_faults) if (std.c.getenv("ZB_TEST_PRUNE_SLEEP_MS")) |v| {
                        const ms = std.fmt.parseInt(u64, std.mem.span(v), 10) catch 0;
                        log.info("🧹 test: prune of '{s}' held {d} ms after reading {s} (incarnation {d})", .{ table, ms, key, man_inc });
                        utils.sleep(ms * std.time.ns_per_ms);
                    };
                    objects += self.deleteChainObjects(arena, js, entry.value);
                    if (purgeKeyAt(arena, js, &kv, key, entry.revision)) {
                        keys += 1;
                    } else |err| {
                        // Not at the revision read: a newer manifest stands — leave it.
                        log.info("🧹 prune '{s}': {s} moved since it was read ({s}) — the newer manifest stays", .{ table, key, @errorName(err) });
                        kept += 1;
                    }
                } else |_| {} // no manifest — nothing to point at
            } else |err| log.warn("🧹 prune '{s}': generations bucket unreachable: {s}", .{ table, @errorName(err) });
        }

        log.info("🧹 drop prune for '{s}' (incarnation {?d}): {d} stream purge(s), {d} chain object(s), {d} KV key(s); {d} later chain(s) left", .{ table, dropped_inc, purges, objects, keys, kept });
    }

    /// A manifest's `incarnation` (0 when it has none: a chain from before the field).
    fn manifestIncarnation(arena: std.mem.Allocator, bytes: []const u8) i64 {
        const v = std.json.parseFromSliceLeaky(std.json.Value, arena, bytes, .{}) catch return 0;
        if (v != .object) return 0;
        const i = v.object.get("incarnation") orelse return 0;
        return if (i == .integer) i.integer else 0;
    }

    /// Purge a KV key only if its last revision is still `revision` — a compare-and-set
    /// (KV's own purge has none): the PURGE is published with the expected last subject
    /// sequence, and the server refuses it once anything newer was written to the key.
    fn purgeKeyAt(arena: std.mem.Allocator, js: anytype, kv: anytype, key: []const u8, revision: u64) !void {
        const subject = try std.fmt.allocPrint(arena, "{s}{s}", .{ kv.subject_prefix, key });
        const msg = try js.nc.newMsg();
        defer msg.deinit();
        try msg.setSubject(subject, true);
        try msg.headerSet("KV-Operation", "PURGE");
        try msg.headerSet("Nats-Rollup", "sub");
        const result = try js.publishMsg(msg, .{ .expected_last_subject_seq = revision });
        result.deinit();
    }

    /// Delete every object a chain manifest names. Returns how many went.
    fn deleteChainObjects(self: *EventProcessor, arena: std.mem.Allocator, js: anytype, manifest_bytes: []const u8) usize {
        _ = self;
        const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, manifest_bytes, .{}) catch return 0;
        const root = switch (parsed) {
            .object => |o| o,
            else => return 0,
        };
        const bucket = if (root.get("bucket")) |b| switch (b) {
            .string => |x| x,
            else => return 0,
        } else return 0;

        var osm = js.objectStoreManager();
        var store = osm.openStore(bucket) catch return 0;
        defer store.deinit();

        var gone: usize = 0;
        if (root.get("full")) |f| switch (f) {
            .object => |fo| if (fo.get("object")) |n| switch (n) {
                .string => |name| {
                    store.delete(name) catch {};
                    gone += 1;
                },
                else => {},
            },
            else => {},
        };
        if (root.get("deltas")) |ds| switch (ds) {
            .array => |arr| for (arr.items) |d| switch (d) {
                .object => |dobj| if (dobj.get("object")) |n| switch (n) {
                    .string => |name| {
                        store.delete(name) catch {};
                        gone += 1;
                    },
                    else => {},
                },
                else => {},
            },
            else => {},
        };
        return gone;
    }

    pub fn hasTombstone(self: *const EventProcessor, table: []const u8) bool {
        const cols = self.sync_rules.get(table) orelse return false;
        return cols.len > 1 and cols[1].len > 0;
    }

    /// Append `"version_column"` and `"tombstone_column"` to a schema descriptor.
    ///
    /// The bridge resolves both from the catalogue (falling back to the global default
    /// version column), and until now kept the answer to itself — a descriptor carried
    /// `pk_columns` but never said *which* column a client must send as `version`, nor
    /// whether deletes on this table are soft. Both are required to write to the table
    /// (PROTOCOL.md §7.4), so leaving them out meant the write contract could not be
    /// derived from the wire at all: it lived in the bridge operator's env file.
    ///
    /// `version_column` is **null when the named column does not exist on the table**,
    /// which is the honest way to say "outbound-only" — the mutation path would reject
    /// every write with `NoVersionColumn`, and a client is better off knowing before it
    /// queues an edit than after.
    fn appendWriteContract(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        json_str: *std.ArrayList(u8),
        table: []const u8,
        column_names: []const []const u8,
    ) !void {
        // §10df: the table's seed epoch. A client compares it with the one it stored
        // at seed time; higher means "forget your watermark, seed a fresh full".
        const epoch: i64 = if (self.cat) |cat| (cat.epochs.get(table) orelse 0) else 0;
        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"seed_epoch\":{d}", .{epoch}));

        var version_name: []const u8 = Config.Sync.default_version_column;
        var tombstone_name: ?[]const u8 = null;
        var tiebreak_name: ?[]const u8 = null;
        if (self.sync_rules.get(table)) |cols| {
            if (cols.len > 0 and cols[0].len > 0) version_name = cols[0];
            if (cols.len > 1 and cols[1].len > 0) tombstone_name = cols[1];
            if (cols.len > 2 and cols[2].len > 0) tiebreak_name = cols[2];
        }

        const has = struct {
            fn f(names: []const []const u8, want: []const u8) bool {
                for (names) |n| if (std.mem.eql(u8, n, want)) return true;
                return false;
            }
        }.f;

        // How long a client should wait before calling a write unconfirmed.
        //
        // Derived from the bridge's own retry budget, because the client cannot see it:
        // `mutation_max_deliver` attempts, one second apart, plus the CDC batch window,
        // plus slack for the round trip. Published so a client stops guessing — raising
        // `max_deliver` used to silently make every client's timeout wrong, and the
        // symptom was writes reported "unconfirmed" seconds before their echo arrived.
        //
        // ⚠️ A floor, not a promise: a genuinely transient failure that recovers on the
        // last attempt lands right at this number. A client should treat expiry as "not
        // yet confirmed", never as "refused" — the verdict channel is what says refused.
        const timeout_ms: u64 = @as(u64, @intCast(Config.Nats.mutation_max_deliver)) * 1000 +
            @as(u64, @intCast(Config.Batch.max_age_ms)) + 2000;
        try json_str.appendSlice(arena, try std.fmt.allocPrint(
            arena,
            ",\"mutation_timeout_ms\":{d}",
            .{timeout_ms},
        ));

        // ⚠️ The widest row this deployment can carry, published so a client can check
        // **before** sending rather than discovering by rejection. A mutation above this
        // is refused (`RowTooLargeToReplicate`) — the write would store a row CDC cannot
        // pack, which suspends the table for every client.
        //
        // Published rather than documented because it is a deployment setting: `BASE_BUF`
        // differs between installations and an operator may raise it. A client that
        // hardcoded the number would be wrong the day that happened, and a consumer author
        // has no way to read the bridge's environment.
        //
        // ⚠️ A ceiling on the *encoded row*, which is larger than the payload a client
        // sends — the CDC event carries every column plus its name. Treat it as an upper
        // bound to stay under, not a budget to fill.
        try json_str.appendSlice(arena, try std.fmt.allocPrint(
            arena,
            ",\"max_row_bytes\":{d}",
            .{self.event_buf_bytes},
        ));

        if (has(column_names, version_name)) {
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                ",\"version_column\":\"{s}\"",
                .{version_name},
            ));
        } else {
            try json_str.appendSlice(arena, ",\"version_column\":null");
        }

        if (tombstone_name) |t| {
            if (has(column_names, t)) {
                try json_str.appendSlice(arena, try std.fmt.allocPrint(
                    arena,
                    ",\"tombstone_column\":\"{s}\"",
                    .{t},
                ));
            } else {
                try json_str.appendSlice(arena, ",\"tombstone_column\":null");
            }
        } else {
            try json_str.appendSlice(arena, ",\"tombstone_column\":null");
        }

        // Clients may skip an own CDC copy only with the server-stamped writer identity.
        // Never guess a conventional name, and never advertise a missing column.
        if (tiebreak_name) |name| {
            if (has(column_names, name)) {
                try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"tiebreak_column\":\"{s}\"", .{name}));
            } else try json_str.appendSlice(arena, ",\"tiebreak_column\":null");
        } else try json_str.appendSlice(arena, ",\"tiebreak_column\":null");

        try json_str.appendSlice(arena, ",\"ordering\":1");

        // The incarnation a client stamps its writes with, and the bridge checks them
        // against: advertised once the administrator turned the switch on (every worker
        // that consumes writes enforces it by then; see `lock_incarnations`). Advertised
        // (or the policy unreadable) with no identity to state: `"incarnation": null` and
        // writes withheld below. Omitting the key would read as "no enforcement", and a
        // client would queue an unstamped write the gate cannot judge.
        var withhold_writes = false;
        if (self.cat) |cat| switch (cat.advert(table)) {
            .none => {},
            .stamp => |n| try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"incarnation\":{d}", .{n})),
            .withheld => {
                try json_str.appendSlice(arena, ",\"incarnation\":null");
                withhold_writes = true;
            },
        };

        // The catalogue's `tenant_col`: which column scopes this table's rows by tenant, or `null` for
        // a table every principal reads and writes the same content of (system tables,
        // genuinely public business tables alike). Published so a client can tell the two
        // apart per table instead of assuming its own tenant everywhere — before this, a
        // client's snapshot key for a tenant-agnostic table like `users` used its own
        // tenant unconditionally, so five principals ended up caching five redundant
        // snapshots of identical content instead of sharing one.
        if (self.tenant_rules.get(table)) |rule| {
            if (rule.len > 0 and has(column_names, rule[0])) {
                try json_str.appendSlice(arena, try std.fmt.allocPrint(
                    arena,
                    ",\"tenant_column\":\"{s}\"",
                    .{rule[0]},
                ));
            } else {
                try json_str.appendSlice(arena, ",\"tenant_column\":null");
            }
        } else {
            try json_str.appendSlice(arena, ",\"tenant_column\":null");
        }

        // NOTES.md §1.11: whether this table accepts edge writes at all, from the same
        // verdict preflight already computes (a usable version column, the writer's
        // actual grant, and not a database-allocated key — `logVerdict`/`reportTable`).
        // `null` means "not yet reported" (a table that raced this publish before its
        // own DDL event landed), not "not writable" — a client should not treat the two
        // the same, so the field is omitted rather than defaulted to `false`.
        if (withhold_writes) {
            try json_str.appendSlice(arena, ",\"writable\":false");
        } else if (self.writable.get(table)) |w| {
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                ",\"writable\":{s}",
                .{if (w) "true" else "false"},
            ));
        } else {
            try json_str.appendSlice(arena, ",\"writable\":null");
        }
    }

    pub fn packDdlToSlot(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        tuple_data: pgoutput.TupleData,
        wal_end: u64,
    ) !?u32 {
        // Decode zebridge_ddl_events tuple
        const decoded = try pgoutput.decodeTuple(arena, tuple_data, rel.columns, self.types);

        var target_table: ?[]const u8 = null;
        var command_tag: ?[]const u8 = null;
        var schema_def: ?[]const u8 = null;
        // A DROP's row: the incarnation it ended (NULL — not catalogued — reads as 0).
        var dropped_inc: i64 = 0;
        for (decoded.items) |col| {
            if (std.mem.eql(u8, col.name, "table_name")) {
                if (col.value == .text) target_table = col.value.text;
            } else if (std.mem.eql(u8, col.name, "command_tag")) {
                if (col.value == .text) command_tag = col.value.text;
            } else if (std.mem.eql(u8, col.name, "incarnation")) {
                dropped_inc = switch (col.value) {
                    .int64 => |v| v,
                    .int32 => |v| v,
                    .text, .numeric => |t| std.fmt.parseInt(i64, t, 10) catch 0,
                    else => 0,
                };
            } else if (std.mem.eql(u8, col.name, "schema_def")) {
                // JSONB decodes to .jsonb; tolerate .text in case the column type
                // is ever changed to json/text.
                schema_def = switch (col.value) {
                    .jsonb => |j| j,
                    .text => |t| t,
                    else => null,
                };
            }
        }

        if (target_table == null) return null;

        // Trim optional quotes or public schema prefix
        var clean_table = target_table.?;
        if (std.mem.startsWith(u8, clean_table, "public.")) {
            clean_table = clean_table[7..];
        }

        // `zebridge_user_tenants` publishes NO schema, ever — not at boot (below)
        // and not from DDL. Its rows are diverted to `$KV.tenants.<principal>` and
        // never reach `cdc.<table>.*`, so a descriptor would hand every client an
        // empty local table plus the roster table's shape — the disclosure the
        // principal-keyed KV bucket exists to avoid. (The empty table measured in
        // every browser replica was exactly this leak.)
        if (std.mem.eql(u8, clean_table, "zebridge_user_tenants")) return null;

        log.info("🔍 Processing DDL event for table '{s}' ({s})", .{
            clean_table,
            command_tag orelse "UNKNOWN",
        });

        // DROP TABLE carries no schema — the object is gone. Publish a tombstone
        // rather than deleting the KV key: a client that reconnects after the drop
        // must still learn the table went away so it can drop its local replica.
        // A vanished key is indistinguishable from "never seen".
        if (command_tag) |tag| {
            if (std.mem.eql(u8, tag, "DROP TABLE")) {
                self.undefine(clean_table);
                const tombstone = try std.fmt.allocPrint(
                    arena,
                    "{{\"table\":\"{s}\",\"dropped\":true,\"lsn\":{d}}}",
                    .{ clean_table, wal_end },
                );
                const kv_subject = try Topology.render(arena, self.topology.kv_schemas_subject_pattern, &.{.{ .name = "table", .value = clean_table }}, null);
                const msg_id = try std.fmt.allocPrint(arena, "schema-drop-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });

                var drop_cols: std.ArrayList(pgoutput.Column) = .empty;
                try drop_cols.append(arena, .{ .name = "schema", .value = .{ .text = tombstone } });

                const slot_idx = try self.acquireAndFillSlot(
                    kv_subject,
                    clean_table,
                    "SCHEMA",
                    msg_id,
                    rel.relation_id,
                    drop_cols,
                    wal_end,
                );

                // A dropped table cannot be refused: there is nothing left to refuse.
                // Without this the registry keeps announcing a table that no longer
                // exists — `logStatus` repeats it every metrics interval forever, and
                // `shouldDrop` would silently drop events for a *new* table that later
                // reuses the name. Every other refusal lifts through a DDL event
                // carrying a fixed schema; a DROP carries none, so it must lift here.
                self.refused.clear(clean_table);

                // The tombstone tells clients the table died; this clears what the
                // tombstone cannot reach — the ghosts a FRESH client would seed from.
                self.pruneDroppedTable(arena, clean_table, dropped_inc);

                log.info("🗑️  DROP TABLE tombstone published for '{s}'", .{clean_table});
                return slot_idx;
            }
        }

        // The schema travels in the WAL row itself, captured by the event trigger
        // inside the DDL transaction. Deliberately NOT re-queried here: querying at
        // processing time reads the catalog as of "now", not as of this LSN, which
        // mis-orders bursts of DDL and reports today's schema when replaying old WAL
        // after a restart.
        const raw = schema_def orelse {
            log.warn("⚠️ DDL event for '{s}' has no schema_def — is the event trigger current? Skipping.", .{clean_table});
            return null;
        };

        const parsed = std.json.parseFromSlice(std.json.Value, arena, raw, .{}) catch |err| {
            log.err("Failed to parse schema_def for '{s}': {}", .{ clean_table, err });
            return null;
        };
        defer parsed.deinit();

        if (parsed.value != .object) {
            log.warn("⚠️ schema_def for '{s}' is not an object — skipping", .{clean_table});
            return null;
        }

        const cols_val = parsed.value.object.get("columns") orelse {
            log.warn("⚠️ schema_def for '{s}' has no columns — skipping", .{clean_table});
            return null;
        };
        if (cols_val != .array or cols_val.array.items.len == 0) {
            log.warn("⚠️ schema_def for '{s}' has an empty column list — skipping", .{clean_table});
            return null;
        }
        // §10ff: only the columns the publication carries. The DDL trigger describes
        // the table as it stood inside its own transaction — for the ALTERs that
        // zebridge_enable issues, before its ADD TABLE ran — so the column list is
        // applied here, at publish time, where the publication is settled. (The boot
        // descriptor filters the same way in its query.)
        const columns = self.publishedColumns(arena, clean_table, cols_val.array.items);

        // Re-emit as `{ pg: {...}, sqlite: {...}, pk }`. The Postgres shape is copied
        // through as captured; the SQLite dialect is derived here so the mapping stays
        // in one testable place (schema_mapper.zig) rather than in plpgsql.
        var json_str: std.ArrayList(u8) = .empty;

        // RENAME COLUMN hints (§1.2), forwarded at the root like `table`: they describe
        // the transition between two schema generations, not either dialect's shape.
        // `{"new_name": "old_name"}`, produced by the event trigger's attnum diff.
        // Without this a client reads a rename as drop+add and nulls every existing
        // value of the renamed column. Absent on boot schemas and on any event that
        // renamed nothing — same absent-means-nothing convention as `required`.
        var renamed_json: []const u8 = "";
        if (parsed.value.object.get("renamed")) |rv| {
            if (rv == .object and rv.object.count() > 0) {
                var rbuf: std.ArrayList(u8) = .empty;
                try rbuf.appendSlice(arena, "\"renamed\":{");
                var it = rv.object.iterator();
                var first = true;
                while (it.next()) |entry| {
                    if (entry.value_ptr.* != .string) continue;
                    if (!first) try rbuf.appendSlice(arena, ",");
                    first = false;
                    try rbuf.appendSlice(arena, try std.fmt.allocPrint(
                        arena,
                        "\"{s}\":\"{s}\"",
                        .{ entry.key_ptr.*, entry.value_ptr.*.string },
                    ));
                }
                try rbuf.appendSlice(arena, "},");
                renamed_json = rbuf.items;
            }
        }

        // Name the table in the payload as well as the KV key. The key stays
        // authoritative, but every other payload in the protocol is self-describing
        // (CDC events, snapshot chunks, and this schema's own tombstone all carry
        // "table") — a schema value that does not name itself is the odd one out, and
        // is useless once it travels without its key (logs, caches, forwarding).
        try json_str.appendSlice(arena, try std.fmt.allocPrint(
            arena,
            "{{\"table\":\"{s}\",{s}\"pg\":{{\"columns\":[",
            .{ clean_table, renamed_json },
        ));
        // Column names, kept so the write contract can say whether the configured
        // version/tombstone columns actually exist on this table.
        var column_names: std.ArrayList([]const u8) = .empty;
        for (columns, 0..) |col_val, i| {
            const name = if (col_val == .object) col_val.object.get("name") else null;
            const ty = if (col_val == .object) col_val.object.get("type") else null;
            if (name == null or ty == null or name.? != .string or ty.? != .string) continue;

            // Consume the bridge-facing facts here and do NOT forward them: the KV
            // value is the client contract, and a client has no use for an OID.
            self.recordColumnType(col_val);

            // `required` = NOT NULL with no DEFAULT: the columns a write must carry.
            // Forwarded, not derived, so the descriptor and PostgreSQL cannot disagree.
            // Absent on a database whose trigger predates the field, which reads as
            // "not required" — the same answer the descriptor gave before it existed.
            const required = if (col_val == .object) col_val.object.get("required") else null;
            const is_required = required != null and required.? == .bool and required.?.bool;

            if (i > 0) try json_str.appendSlice(arena, ",");
            try column_names.append(arena, name.?.string);
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                "{{\"name\":\"{s}\",\"type\":\"{s}\",\"required\":{s}",
                .{ name.?.string, ty.?.string, if (is_required) "true" else "false" },
            ));
            try appendDefaultField(arena, &json_str, col_val);
            try json_str.append(arena, '}');
        }

        try json_str.appendSlice(arena, "]},\"sqlite\":{\"columns\":[");
        for (columns, 0..) |col_val, i| {
            const name = if (col_val == .object) col_val.object.get("name") else null;
            const ty = if (col_val == .object) col_val.object.get("type") else null;
            if (name == null or ty == null or name.? != .string or ty.? != .string) continue;

            // `required` travels in BOTH dialects. It used to be emitted only in `pg`,
            // so a client building its local table from `sqlite` produced
            //   CREATE TABLE users ("id" INTEGER NOT NULL PRIMARY KEY, "name" TEXT, ...)
            // where `name` is NOT NULL upstream — the replica accepted rows PostgreSQL
            // then refused. Measured: a mutate() applied locally and came back
            // `null value in column "inserted_at" violates not-null constraint`. The
            // information to refuse it locally was already computed and thrown away.
            // SQLite has NOT NULL natively; nothing about the target engine blocked it.
            const sq_required = if (col_val == .object) col_val.object.get("required") else null;
            const sq_is_required = sq_required != null and sq_required.? == .bool and sq_required.?.bool;

            if (i > 0) try json_str.appendSlice(arena, ",");
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                "{{\"name\":\"{s}\",\"type\":\"{s}\",\"required\":{s}",
                .{ name.?.string, schema_mapper.pgToSqliteType(ty.?.string), if (sq_is_required) "true" else "false" },
            ));
            try appendDefaultField(arena, &json_str, col_val);
            try json_str.append(arena, '}');
        }
        try json_str.appendSlice(arena, "] ");

        // Validate here, not only at boot. preflight.zig checks the publication at
        // startup, but a table created *while the bridge runs* is never seen by it —
        // and that is the common case, since migrations run after the bridge is up.
        // The DDL event already carries the schema, so the same defect is detectable
        // at exactly the moment it is introduced.
        const identity: []const u8 = if (parsed.value.object.get("replica_identity")) |ri|
            (if (ri == .string) ri.string else "unknown")
        else
            "unknown";

        // `pk` is the full key, in key order: null/absent means genuinely no primary
        // key; one element is fully supported; several is a composite key.
        const pk_cols: []const std.json.Value = blk: {
            const v = parsed.value.object.get("pk") orelse break :blk &.{};
            if (v != .array) break :blk &.{};
            break :blk v.array.items;
        };

        // Refuse tables with no primary key. Not a warning: without a key, DELETE can
        // only be expressed as a full-row match, which removes *every* duplicate where
        // PostgreSQL removed one — the replica diverges destructively and silently.
        // A composite key has none of that ambiguity and is fully supported, snapshots
        // included — pagination compares the whole key as a row value.
        if (pk_cols.len == 0) {
            log.err(
                "🔴 REFUSING '{s}': no primary key (REPLICA IDENTITY {s}). Rows cannot be identified, so DELETE would match on every column and could remove more rows than PostgreSQL did. No schema will be published and its CDC events will be dropped. Fix with a migration adding a primary key.",
                .{ clean_table, identity },
            );
            self.refused.refuse(clean_table, .no_primary_key) catch |err| {
                // The registry is full: we cannot track the drop, so say so and keep
                // going rather than losing the DDL event entirely.
                log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
            };

            const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });
            return try self.publishSuspension(
                arena,
                clean_table,
                RefusedTables.Reason.no_primary_key.wireName(),
                msg_id,
                rel.relation_id,
                wal_end,
            );
        }

        // Refuse a table whose CDC subject has nowhere to go — neither tenant-scoped
        // nor marked public in the catalogue. Checked *before* attempting to
        // publish anything for it: found live, a publish to an unrouted subject does
        // not fail fast, it blocks for the full publish timeout, retries the identical
        // dead end, and enough of that exhausts the bridge's retry budget and
        // self-terminates. Refusing here turns a bridge-wide outage into a named,
        // immediate, per-table refusal instead.
        //
        // ⚠️ `zebridge_user_tenants` is exempt, not `isInternalTable` (it still needs
        // every other check — no-PK, version columns, writability). Its row changes
        // never touch `cdc.<table>.<op>` at all: they are transformed into
        // `$KV.tenants.<principal>` by a dedicated path elsewhere in this file, which
        // has nothing to do with the CDC stream subject filter this check is about —
        // deliberately, so the tenant roster is never broadcast (NOTES.md §…, the
        // roster-disclosure leak `$KV.tenants` exists to avoid).
        if (!std.mem.eql(u8, clean_table, "zebridge_user_tenants") and
            !self.topology.isCdcRoutable(clean_table, self.tenant_rules.contains(clean_table)))
        {
            log.err(
                "🔴 REFUSING '{s}': not tenant-scoped and no catalogue row marks it public — its CDC subject matches no stream. Publishing would block on every write. Declare it (zebridge_enable with public_reason or tenant_col) — the bridge reloads on the catalogue row, no restart (§10bj).",
                .{clean_table},
            );
            self.refused.refuse(clean_table, .no_cdc_subject) catch |err| {
                log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
            };

            const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });
            return try self.publishSuspension(
                arena,
                clean_table,
                RefusedTables.Reason.no_cdc_subject.wireName(),
                msg_id,
                rel.relation_id,
                wal_end,
            );
        }

        // Wider than one event can carry (§10df): refuse here, on the descriptor, so the
        // first row is never even attempted — and lift only when a later DDL fits.
        if (columns.len > self.batch_publisher.events[0].columns.len) {
            log.err("🔴 REFUSING '{s}': {d} columns, more than the {d} one CDC event can carry — restart the bridge (MAX_COLUMNS re-detects) or set MAX_COLUMNS", .{ clean_table, columns.len, self.batch_publisher.events[0].columns.len });
            self.refused.refuse(clean_table, .too_many_columns) catch |err| {
                log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
            };
            const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });
            return try self.publishSuspension(arena, clean_table, RefusedTables.Reason.too_many_columns.wireName(), msg_id, rel.relation_id, wal_end);
        }

        // Reaching here means the table has a key. If it was refused before, this DDL
        // event is the migration that fixed it — resume without a restart.
        self.refused.clear(clean_table);

        if (self.transition_rules.contains(clean_table) and !std.mem.eql(u8, identity, "full")) {
            log.warn(
                "⚠️  '{s}' has TRANSITION_RULES but REPLICA IDENTITY {s}: no old tuple is sent for non-key updates, so transitions can NEVER fire",
                .{ clean_table, identity },
            );
        }

        // The key is NOT in here: it lives at the root (below). It used to sit inside
        // this object because the SQLite clients consumed it first, which left a
        // PGlite-style client reaching into another dialect's block for a fact about
        // the table. One copy, one home — changed while there is no installed base to
        // keep the duplicate alive for.

        // Close the sqlite object, then attach the LSN at the root. Clients need the
        // ordering key: KV and CDC are independent subscriptions, so without it a
        // consumer cannot tell whether a CDC event precedes or follows this schema
        // and the bridge's ordering guarantee stops at the wire.
        try json_str.appendSlice(arena, "}");

        // The key, at the root — where every other dialect-independent fact lives. It
        // comes from pg_index, a fact about the table, not about either dialect. `pk`
        // stays a single string for the common case and is null for a composite key —
        // a client cannot identify rows from one column of a two-column key, so
        // claiming one would be worse than admitting none. `pk_columns` always carries
        // the whole key, in key order.
        if (pk_cols.len == 1 and pk_cols[0] == .string) {
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                ",\"pk\":\"{s}\"",
                .{pk_cols[0].string},
            ));
        } else {
            try json_str.appendSlice(arena, ",\"pk\":null");
        }
        try json_str.appendSlice(arena, ",\"pk_columns\":[");
        for (pk_cols, 0..) |col, i| {
            if (col != .string) continue;
            if (i > 0) try json_str.appendSlice(arena, ",");
            try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{col.string}));
        }
        try json_str.appendSlice(arena, "]");
        try json_str.appendSlice(arena, try std.fmt.allocPrint(
            arena,
            ",\"replica_identity\":\"{s}\"",
            .{identity},
        ));
        // Secondary indexes, forwarded verbatim from the DDL trigger: dialect-neutral
        // and at the root, because CREATE [UNIQUE] INDEX is the same statement in
        // PostgreSQL/PGlite and SQLite (NOTES §10c). Absent on a database whose
        // trigger predates the field, which reads as "no indexes" — the same answer
        // the descriptor gave before it existed.
        // ⚠️ Except the replica identity of a tenant-scoped table — the UNIQUE (tenant, pk)
        // index the bridge requires (`<t>_zb_ri`, preflight). A replica holds ONE tenant,
        // so on the client that index says nothing the primary key does not, and it costs
        // a second random b-tree on every live insert: measured 2026-09-26 on a 3M-row
        // replica with random keys, half of the page reads and half of the dirty pages
        // (NOTES §10ja). Clients drop an index the descriptor no longer names.
        const tenant_col: ?[]const u8 = if (self.tenant_rules.get(clean_table)) |rule| (if (rule.len > 0) rule[0] else null) else null;
        if (parsed.value.object.get("indexes")) |ix| {
            if (ix == .array) {
                try json_str.appendSlice(arena, ",\"indexes\":[");
                var emitted: usize = 0;
                for (ix.array.items) |entry| {
                    if (entry != .object) continue;
                    const ix_name = entry.object.get("name") orelse continue;
                    const ix_cols = entry.object.get("columns") orelse continue;
                    if (ix_name != .string or ix_cols != .array or ix_cols.array.items.len == 0) continue;
                    const uniq = entry.object.get("unique");
                    const is_uniq = uniq != null and uniq.? == .bool and uniq.?.bool;
                    if (is_uniq and isTenantIdentityIndex(ix_cols.array.items, tenant_col, pk_cols)) {
                        log.debug("descriptor '{s}': index '{s}' is the tenant replica identity — not mirrored on clients", .{ clean_table, ix_name.string });
                        continue;
                    }

                    if (emitted > 0) try json_str.appendSlice(arena, ",");
                    try json_str.appendSlice(arena, try std.fmt.allocPrint(
                        arena,
                        "{{\"name\":\"{s}\",\"unique\":{s},\"columns\":[",
                        .{ ix_name.string, if (is_uniq) "true" else "false" },
                    ));
                    for (ix_cols.array.items, 0..) |cv, ci| {
                        if (cv != .string) continue;
                        if (ci > 0) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{cv.string}));
                    }
                    try json_str.appendSlice(arena, "]}");
                    emitted += 1;
                }
                try json_str.appendSlice(arena, "]");
            }
        }
        // Foreign keys, forwarded from the trigger, which has already filtered them
        // to what SQLite can satisfy (NOTES §10d).
        if (parsed.value.object.get("foreign_keys")) |fks| {
            if (fks == .array) {
                try json_str.appendSlice(arena, ",\"foreign_keys\":[");
                var fk_emitted: usize = 0;
                for (fks.array.items) |entry| {
                    if (entry != .object) continue;
                    const fk_name = entry.object.get("name") orelse continue;
                    const fk_cols = entry.object.get("columns") orelse continue;
                    const fk_ref = entry.object.get("references") orelse continue;
                    const fk_pcols = entry.object.get("parent_columns") orelse continue;
                    if (fk_name != .string or fk_ref != .string) continue;
                    if (fk_cols != .array or fk_pcols != .array) continue;
                    // Matching arity or the constraint is nonsense; refusing to emit it
                    // is better than shipping a CREATE TABLE the client cannot run.
                    if (fk_cols.array.items.len == 0 or fk_cols.array.items.len != fk_pcols.array.items.len) continue;

                    if (fk_emitted > 0) try json_str.appendSlice(arena, ",");
                    try json_str.appendSlice(arena, try std.fmt.allocPrint(
                        arena,
                        "{{\"name\":\"{s}\",\"references\":\"{s}\",\"columns\":[",
                        .{ fk_name.string, fk_ref.string },
                    ));
                    for (fk_cols.array.items, 0..) |cv, ci| {
                        if (cv != .string) continue;
                        if (ci > 0) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{cv.string}));
                    }
                    try json_str.appendSlice(arena, "],\"parent_columns\":[");
                    for (fk_pcols.array.items, 0..) |cv, ci| {
                        if (cv != .string) continue;
                        if (ci > 0) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{cv.string}));
                    }
                    try json_str.appendSlice(arena, "]}");
                    fk_emitted += 1;
                }
                try json_str.appendSlice(arena, "]");
            }
        }
        // The edge-writability verdict, asked BEFORE this descriptor is written: it carries
        // `writable`, and clients refuse new edits on `false`. Asked after, it described the
        // previous event — a re-created table's ALTER from `zebridge_enable` (whose grants
        // are committed by the time its event is decoded) still published the CREATE's
        // `false`, and nothing republished it. Preflight runs once and only sees what the
        // publication held then, so this is also where the ✍️/⚠️ lines appear for a table
        // that appeared after boot. Best-effort: a failed report must never cost the event.
        self.reportEdgeWritability(clean_table);
        try self.appendWriteContract(arena, &json_str, clean_table, column_names.items);
        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"lsn\":{d}}}", .{wal_end}));

        if (self.defined_at.get(clean_table)) |at| if (wal_end < at) {
            log.info("'{s}': a migration from before this start, replayed: the definition published since is newer", .{clean_table});
            return null;
        };

        // Create subject: $KV.schemas.{table}
        const kv_subject = try Topology.render(arena, self.topology.kv_schemas_subject_pattern, &.{.{ .name = "table", .value = clean_table }}, null);
        const msg_id = try std.fmt.allocPrint(arena, "schema-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });

        if (!self.descriptorFits(json_str.items.len)) {
            const suspend_id = try std.fmt.allocPrint(arena, "schema-suspend-size-{s}-{d}-r{d}", .{ clean_table, wal_end, self.run });
            return try self.refuseSchemaTooLarge(arena, clean_table, json_str.items.len, suspend_id, rel.relation_id, wal_end);
        }

        var dummy_cols: std.ArrayList(pgoutput.Column) = .empty;
        try dummy_cols.append(arena, .{ .name = "schema", .value = .{ .text = json_str.items } });

        // Acquire slot and pack!
        const slot_idx = try self.acquireAndFillSlot(
            kv_subject,
            clean_table,
            "SCHEMA",
            msg_id,
            rel.relation_id,
            dummy_cols,
            wal_end,
        );

        log.info("✅ DDL schema mapped and published to KV for '{s}'", .{clean_table});
        return slot_idx;
    }

    /// Publish a suspension notice for a refused table.
    ///
    /// Shaped like the DROP TABLE tombstone, not like a schema: it carries no columns,
    /// because a client must not build a table from it. But it is deliberately a
    /// distinct state from `dropped` — the table still exists upstream and will come
    /// back the moment someone adds a primary key, so a client must not destroy local
    /// data over it the way it does for a tombstone.
    ///
    /// Withholding the schema silently was not enough: a client that already holds rows
    /// has no way to learn its table went stale, and a fresh client would read the last
    /// good schema, build the table, and wait forever for rows that are being dropped.
    /// The smallest BASE_BUF whose event buffer holds a descriptor of `len` bytes behind
    /// its column name (`schema`), which is what the packer requires.
    fn baseBufFor(len: usize) u6 {
        var n: u6 = 0;
        while ((@as(usize, 1) << n) < len + "schema".len) n += 1;
        return n;
    }

    /// Whether a descriptor of `len` bytes fits one event.
    fn descriptorFits(self: *const EventProcessor, len: usize) bool {
        return "schema".len + len <= self.batch_publisher.events[0].data_buffer.len;
    }

    /// A descriptor wider than one event: refuse THIS table, publish its suspension, and
    /// let every other table carry on — the answer a too-wide row already gets.
    fn refuseSchemaTooLarge(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        clean_table: []const u8,
        descriptor_len: usize,
        msg_id: []const u8,
        relation_id: u32,
        lsn: u64,
    ) !u32 {
        log.err("🔴 REFUSING '{s}': its schema descriptor is {d} bytes, the event buffer {d} — clients cannot build the table. Restart with BASE_BUF={d} or more; a DDL that narrows the table lifts it live. Every other table keeps replicating.", .{
            clean_table, descriptor_len, self.batch_publisher.events[0].data_buffer.len, baseBufFor(descriptor_len),
        });
        self.refused.refuse(clean_table, .schema_too_large) catch |err| {
            log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
        };
        return self.publishSuspension(arena, clean_table, RefusedTables.Reason.schema_too_large.wireName(), msg_id, relation_id, lsn);
    }

    fn publishSuspension(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        clean_table: []const u8,
        reason: []const u8,
        msg_id: []const u8,
        relation_id: u32,
        lsn: u64,
    ) !u32 {
        self.undefine(clean_table);
        // ⚠️ `"writable":false`, always — not read from the registry. A suspended
        // table can never be safely written to regardless of what preflight concluded
        // about its grant: CDC drops every event for it at the source, so an optimistic
        // write would never be confirmed or corrected (§1.6c/§1.6d). The client-side
        // `suspended` gate already blocks this independently; this field exists so a
        // client checking `writable` alone — without also checking `suspended` — does
        // not read a merely-absent field as "unknown, might be writable".
        const payload = try std.fmt.allocPrint(
            arena,
            "{{\"table\":\"{s}\",\"suspended\":true,\"reason\":\"{s}\",\"lsn\":{d},\"writable\":false}}",
            .{ clean_table, reason, lsn },
        );
        const kv_subject = try Topology.render(arena, self.topology.kv_schemas_subject_pattern, &.{.{ .name = "table", .value = clean_table }}, null);

        var cols: std.ArrayList(pgoutput.Column) = .empty;
        try cols.append(arena, .{ .name = "schema", .value = .{ .text = payload } });

        return self.acquireAndFillSlot(kv_subject, clean_table, "SCHEMA", msg_id, relation_id, cols, lsn);
    }

    /// `zebridge_user_tenants` (principal, tenant_id) → `$KV.tenants.<principal>`, a bare
    /// tenant string, never a JSON payload. Mirrors `packDdlToSlot`, with two
    /// differences: the value is a plain string a client reads directly (no JSON
    /// wrapping — `$KV.tenants` is not a schema-shaped bucket), and there is no
    /// tombstone case, because a DELETE from this table takes a different path: the
    /// caller in bridge.zig routes it to `purgeTenantKey`, which deletes the
    /// principal's KV key outright — a revoked mapping reads as "no mapping" on the
    /// client's next connect. (An earlier version left the entry stale; that gap is
    /// closed, this comment used to document it.)
    ///
    /// Called only for INSERT and UPDATE (the caller passes the NEW row's tuple data
    /// either way) — both mean "this principal's tenant is now this value", which is
    /// exactly what the KV bucket should hold, so one function serves both operations.
    ///
    /// ⚠️ Not validated for NATS subject legality the way `zebridge_guard_tenant()`
    /// validates an application table's tenant column on write. That trigger is
    /// attached per tenant-scoped *application* table, not to `zebridge_user_tenants`
    /// itself — a malformed `tenant_id` here (a dot, a space) would currently reach
    /// this KV bucket unchecked. Not a routing hazard the way it would be for CDC (this
    /// bucket is a lookup, not a subject a row is published on), but still worth
    /// guarding if this table ever gets a DBA-facing insert path less careful than a
    /// manual `INSERT`.
    /// §10js: whether a mapping since the last call named a tenant the topology did not
    /// list — its stream must be reconciled.
    pub fn takeNewTenant(self: *EventProcessor) bool {
        defer self.new_tenant_seen = false;
        return self.new_tenant_seen;
    }

    pub fn packTenantToKvSlot(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        tuple_data: pgoutput.TupleData,
        wal_end: u64,
    ) !?u32 {
        const row = try rosterRow(arena, rel, tuple_data, self.types) orelse return null;
        if (std.mem.eql(u8, row.principal, catalogue.sensors_principal)) {
            // Known or not, the tenant's streams are asked about again: it has no readings stream yet.
            self.forgetStream(row.tenant);
            self.new_tenant_seen = true;
            log.info("📟 tenant '{s}' has sensors — reconciling its readings stream", .{row.tenant});
            return null;
        }
        // §10js: a tenant not known to have its streams is born with this row — its
        // CDC_<tenant> stream may not exist. The caller turns this into a catalogue
        // reload, which re-reads the tenants from the data and reconciles the streams.
        if (!std.mem.eql(u8, row.tenant, self.topology.open_tenant)) {
            if (!self.streams_ready.contains(row.tenant)) {
                self.new_tenant_seen = true;
                log.info("🆕 tenant '{s}' is new (first mapping: '{s}') — reconciling its stream", .{ row.tenant, row.principal });
            } else if (self.tenantMembers(row.tenant) == 0) {
                // Known, but nobody was mapped to it: its stream may have gone while it
                // stood empty (deleted by hand, a cleanup). Reconcile as for a new tenant:
                // create-when-missing makes it again, a stream still there is unchanged.
                // Without this its first member again found no stream, and its rows
                // stopped the bridge until a restart recreated it.
                self.forgetStream(row.tenant);
                self.new_tenant_seen = true;
                log.info("🆕 tenant '{s}' has a member again ('{s}') after none — reconciling its stream", .{ row.tenant, row.principal });
            }
        }
        if (std.mem.eql(u8, row.principal, sweeper_principal)) return null;
        const first = self.rosterLen(row.principal) == 0;
        try self.rosterAdd(row.principal, row.tenant);
        // §10jj: none → one is a re-grant when the principal was revoked; lift its ban.
        if (first) _ = self.liftRevoked(arena, row.principal);
        const slot_idx = try self.packRosterSet(arena, row.principal, rel.relation_id, wal_end);
        log.info("✅ tenant mapping published to KV: '{s}' ∋ '{s}' ({d} membership(s))", .{ row.principal, row.tenant, self.rosterLen(row.principal) });
        return slot_idx;
    }

    /// §10fn: a roster row is gone (DELETE, or the OLD side of a key UPDATE). One
    /// membership fewer is a LEAVE — the set is republished without it; the last one
    /// gone is the revocation the DELETE always meant: the key is purged and the ban
    /// published on the principal's verdict channel (§10dm).
    pub fn packTenantRemoval(
        self: *EventProcessor,
        arena: std.mem.Allocator,
        rel: pgoutput.RelationMessage,
        tuple_data: pgoutput.TupleData,
        wal_end: u64,
        revoke_when_empty: bool,
    ) !?u32 {
        const row = try rosterRow(arena, rel, tuple_data, self.types) orelse return null;
        if (std.mem.eql(u8, row.principal, sweeper_principal) or std.mem.eql(u8, row.principal, catalogue.sensors_principal)) return null; // no key to purge, no ban to publish
        self.rosterRemove(row.principal, row.tenant);
        if (self.rosterLen(row.principal) > 0) {
            const slot_idx = try self.packRosterSet(arena, row.principal, rel.relation_id, wal_end);
            log.info("✅ tenant mapping published to KV: '{s}' ∌ '{s}' ({d} membership(s) left)", .{ row.principal, row.tenant, self.rosterLen(row.principal) });
            return slot_idx;
        }
        if (revoke_when_empty) {
            self.purgeTenantKey(row.principal);
            self.publishRevoked(row.principal);
        }
        // The key is purged directly, not through the ring: tell the publisher, in WAL
        // order, that this principal holds no tenant any more (`BatchPublisher.members`
        // decides whether a missing stream is a fault). Never published.
        return try self.packRosterNote(arena, row.principal, "[]", rel.relation_id, wal_end);
    }

    /// The publisher's own roster note: `<roster_note_prefix><principal>` with the principal's set
    /// (`[]`: no tenants). Never published: it tells the publisher who is mapped (`BatchPublisher.members`).
    fn packRosterNote(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8, tenants: []const u8, relation_id: u32, wal_end: u64) !u32 {
        const subject = try std.fmt.allocPrint(arena, "{s}{s}", .{ @import("batch_publisher.zig").roster_note_prefix, principal });
        const msg_id = try std.fmt.allocPrint(arena, "roster-{s}-{d}", .{ principal, wal_end });
        var cols: std.ArrayList(pgoutput.Column) = .empty;
        try cols.append(arena, .{ .name = "tenants", .value = .{ .text = tenants } });
        return try self.acquireAndFillSlot(subject, principal, "TENANT", msg_id, relation_id, cols, wal_end);
    }

    const RosterRow = struct { principal: []const u8, tenant: []const u8 };

    fn rosterRow(arena: std.mem.Allocator, rel: pgoutput.RelationMessage, tuple_data: pgoutput.TupleData, types: anytype) !?RosterRow {
        const decoded = try pgoutput.decodeTuple(arena, tuple_data, rel.columns, types);
        var principal: ?[]const u8 = null;
        var tenant_id: ?[]const u8 = null;
        for (decoded.items) |col| {
            if (std.mem.eql(u8, col.name, "principal")) {
                if (col.value == .text) principal = col.value.text;
            } else if (std.mem.eql(u8, col.name, "tenant_id")) {
                if (col.value == .text) tenant_id = col.value.text;
            }
        }
        if (principal == null or tenant_id == null) return null;
        return .{ .principal = principal.?, .tenant = tenant_id.? };
    }

    fn rosterAdd(self: *EventProcessor, principal: []const u8, tenant: []const u8) !void {
        const gop = try self.roster.getOrPut(self.allocator, principal);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, principal);
            gop.value_ptr.* = .empty;
        }
        for (gop.value_ptr.items) |t| if (std.mem.eql(u8, t, tenant)) return;
        try gop.value_ptr.append(self.allocator, try self.allocator.dupe(u8, tenant));
        std.mem.sort([]const u8, gop.value_ptr.items, {}, lessStr);
    }

    fn rosterRemove(self: *EventProcessor, principal: []const u8, tenant: []const u8) void {
        const list = self.roster.getPtr(principal) orelse return;
        for (list.items, 0..) |t, i| if (std.mem.eql(u8, t, tenant)) {
            self.allocator.free(list.orderedRemove(i));
            return;
        };
    }

    /// How many principals are mapped to `tenant` (the roster is small: a scan).
    fn tenantMembers(self: *EventProcessor, tenant: []const u8) usize {
        var n: usize = 0;
        var it = self.roster.valueIterator();
        while (it.next()) |list| {
            for (list.items) |t| if (std.mem.eql(u8, t, tenant)) {
                n += 1;
                break;
            };
        }
        return n;
    }

    fn rosterLen(self: *EventProcessor, principal: []const u8) usize {
        return if (self.roster.get(principal)) |l| l.items.len else 0;
    }

    fn lessStr(_: void, x: []const u8, y: []const u8) bool {
        return std.mem.lessThan(u8, x, y);
    }

    /// The principal's set as the KV value: a JSON array, sorted, `["acme","globex"]`.
    /// A client follows every tenant listed; the JWT's tags are minted from the same
    /// roster, so what it may read and what it is told to read agree.
    fn packRosterSet(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8, relation_id: u32, wal_end: u64) !u32 {
        const tenants: []const []const u8 = if (self.roster.get(principal)) |list| list.items else &.{};
        const value = try Topology.tenantsValue(arena, tenants);
        const kv_subject = try Topology.render(
            arena,
            self.topology.kv_tenants_subject_pattern,
            &.{.{ .name = "principal", .value = principal }},
            null,
        );
        const msg_id = try std.fmt.allocPrint(arena, "tenant-{s}-{d}", .{ principal, wal_end });
        var cols: std.ArrayList(pgoutput.Column) = .empty;
        try cols.append(arena, .{ .name = "tenants", .value = .{ .text = value } });
        return self.acquireAndFillSlot(kv_subject, principal, "TENANT", msg_id, relation_id, cols, wal_end) catch |err| {
            if (err != error.RowTooLarge) return err;
            return self.oversizedRoster(arena, principal, tenants.len, value.len, relation_id, wal_end);
        };
    }

    /// A tenant set too long for one event. The bridge goes on: the row is in the slot, so stopping here stops
    /// every restart too. The note it sends instead does not parse, which the publisher answers by counting every
    /// tenant as mapped (`setMembers`): no row is skipped as a tenant's that nobody reads.
    fn oversizedRoster(self: *EventProcessor, arena: std.mem.Allocator, principal: []const u8, n: usize, bytes: usize, relation_id: u32, wal_end: u64) !u32 {
        log.err("🔴 '{s}' is mapped to {d} tenants: the list ({d} bytes) does not fit one event and is NOT published — its devices keep the last one they read. Raise BASE_BUF, or map it to fewer tenants", .{ principal, n, bytes });
        return self.packRosterNote(arena, principal, "too long", relation_id, wal_end);
    }

    fn tenantBootPause(comptime gate: [:0]const u8, principal: ?[]const u8) void {
        if (comptime @import("build_options").test_faults) {
            const file = std.c.getenv(gate) orelse return;
            if (principal) |key| if (!std.mem.eql(u8, key, std.fs.path.basename(std.mem.span(file)))) return;
            log.info("{s}: holding tenant reconciliation", .{gate});
            while (std.c.access(file, 0) == 0) utils.sleep(20 * std.time.ns_per_ms);
        }
    }

    /// One-shot boot backfill of `$KV.tenants.*` from every row already in
    /// `zebridge_user_tenants` — replication only carries *changes*, so a mapping
    /// inserted before this boot needs its own pass, mirroring `publishBootSchemas`.
    ///
    /// Guarded on the table existing: a readonly-profile deployment (`init.core` only,
    /// no `init.write`) never creates `zebridge_user_tenants`, and that is a valid
    /// shape, not a misconfiguration — skip rather than fail the whole boot on
    /// something this deployment does not need.
    pub fn publishBootTenants(self: *EventProcessor, allocator: std.mem.Allocator) !void {
        var arena_state = std.heap.ArenaAllocator.init(allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        var standard_pg_config = self.pg_config.*;
        standard_pg_config.replication = false;

        const conn = pg_conn.connect(arena, standard_pg_config) catch |err| {
            log.err("Failed to connect to Postgres for boot tenant fetch: {}", .{err});
            return error.PgConnectionFailed;
        };
        defer c.PQfinish(conn);

        const exists_res = c.PQexec(conn, "SELECT to_regclass('public.zebridge_user_tenants') IS NOT NULL");
        defer c.PQclear(exists_res);
        if (c.PQresultStatus(exists_res) != c.PGRES_TUPLES_OK or c.PQntuples(exists_res) == 0) {
            log.warn("Could not check for zebridge_user_tenants; skipping boot tenant backfill", .{});
            return;
        }
        if (!std.mem.eql(u8, std.mem.span(c.PQgetvalue(exists_res, 0, 0)), "t")) {
            log.info("zebridge_user_tenants not present — skipping boot tenant backfill (readonly profile, or write half not installed)", .{});
            return;
        }

        const result = c.PQexec(conn, "SELECT principal, tenant_id FROM public.zebridge_user_tenants WHERE principal NOT IN ('" ++ sweeper_principal ++ "', '" ++ catalogue.sensors_principal ++ "') ORDER BY principal");
        defer c.PQclear(result);
        if (c.PQresultStatus(result) != c.PGRES_TUPLES_OK) {
            log.warn("⚠️ Failed to query zebridge_user_tenants for boot backfill: {s}", .{c.PQerrorMessage(conn)});
            return;
        }

        const num_rows: i32 = c.PQntuples(result);
        tenantBootPause("ZB_TEST_TENANT_AFTER_SNAPSHOT", null);

        // Stamped with the boot LSN like the schema backfill: a bare per-principal id
        // is the same Nats-Msg-Id on every boot, and a restart inside the duplicate
        // window would keep the previous boot's set.
        const boot_lsn: u64 = blk: {
            const lsn_res = c.PQexec(conn, "SELECT public.zebridge_wal_head()::text");
            defer c.PQclear(lsn_res);
            if (c.PQresultStatus(lsn_res) != c.PGRES_TUPLES_OK or c.PQntuples(lsn_res) == 0) break :blk 0;
            break :blk parsePgLsnText(std.mem.span(c.PQgetvalue(lsn_res, 0, 0)));
        };
        // §10fn: the whole roster first, then ONE put per principal with its set.
        var r: i32 = 0;
        while (r < num_rows) : (r += 1) {
            try self.rosterAdd(std.mem.span(c.PQgetvalue(result, r, 0)), std.mem.span(c.PQgetvalue(result, r, 1)));
        }
        // A key that already holds the principal's set is not put again: every put tells its
        // principal the membership changed (`BatchPublisher.noticeMembership`), and a boot
        // that changed nothing must not tell every principal so. The publisher still gets the
        // set as a roster note: it learns who is mapped from these events only, and without
        // them a deleted tenant stream would read as "nobody mapped" and its rows be skipped.
        // A key that cannot be read is put. A notice lost with a stopped bridge is not this
        // pass's to reissue: the roster row it belonged to was never confirmed, and the slot
        // replays it.
        // Read under the borrow, queue after it: a slot can wait for room in the ring, the
        // ring for the flush thread, and the flush thread for a reconnect that waits for
        // this borrow.
        var same: std.StringHashMapUnmanaged(void) = .empty;
        if (self.publisher) |publ| if (publ.borrow()) |borrowed| {
            defer borrowed.release();
            if (borrowed.js.kvBucket(self.topology.kv_tenants)) |kv_const| {
                var kv = kv_const;
                defer kv.deinit();
                var it = self.roster.iterator();
                while (it.next()) |e| {
                    if (e.value_ptr.items.len == 0) continue;
                    var entry = kv.get(e.key_ptr.*) catch continue;
                    defer entry.deinit();
                    if (std.mem.eql(u8, entry.value, try Topology.tenantsValue(arena, e.value_ptr.items)))
                        try same.put(arena, e.key_ptr.*, {});
                }
            } else |_| {}
        };
        var published: usize = 0;
        var unchanged: usize = 0;
        var pit = self.roster.iterator();
        while (pit.next()) |e| {
            if (e.value_ptr.items.len == 0) continue;
            if (same.contains(e.key_ptr.*)) {
                const value = try Topology.tenantsValue(arena, e.value_ptr.items);
                const slot_idx = self.packRosterNote(arena, e.key_ptr.*, value, 0, boot_lsn) catch |err| switch (err) {
                    error.RowTooLarge => try self.oversizedRoster(arena, e.key_ptr.*, e.value_ptr.items.len, value.len, 0, boot_lsn),
                    else => return err,
                };
                try self.releaseSlotToQueue(slot_idx);
                unchanged += 1;
                continue;
            }
            const slot_idx = try self.packRosterSet(arena, e.key_ptr.*, 0, boot_lsn);
            try self.releaseSlotToQueue(slot_idx);
            published += 1;
        }

        // §10gz: the other direction, which the boot pass never did. Publishing what
        // EXISTS leaves a key for a principal whose LAST membership was deleted while
        // this bridge was down: the purge rides that DELETE's WAL (`purgeTenantKey`),
        // and WAL the bridge never read — or a restarted feed discarded — carries it to
        // nobody. The stale key then resolves the revoked principal to its old tenant
        // for ever, which is exactly the rung `--revoke`'s mapping step is supposed to
        // pull. Measured on the dev stack: 25 tenants deleted with the bridge down,
        // `$KV.tenants.mapper` still answered after the next boot.
        var stale: usize = 0;
        if (self.publisher) |publ| if (publ.borrow()) |borrowed| {
            defer borrowed.release();
            const js = borrowed.js;
            if (js.kvBucket(self.topology.kv_tenants)) |kv_const| {
                var kv = kv_const;
                defer kv.deinit();
                if (kv.keys()) |res| {
                    defer res.deinit();
                    for (res.value) |key| {
                        const held = self.roster.get(key);
                        if (held != null and held.?.items.len > 0) continue;
                        // /enroll commits the membership and puts the key before returning.
                        // Read its revision FIRST, then check membership on a fresh PG snapshot.
                        // An enrollment after that check supersedes this conditional purge.
                        var entry = kv.get(key) catch |err| {
                            if (err != error.KeyNotFound) log.warn("cannot read tenant key '{s}' for boot reconciliation: {s}", .{ key, @errorName(err) });
                            continue;
                        };
                        defer entry.deinit();
                        const params = [_]?[*:0]const u8{try arena.dupeSentinel(u8, key, 0)};
                        const current = c.PQexecParams(conn, "SELECT 1 FROM public.zebridge_user_tenants WHERE principal = $1 LIMIT 1", 1, null, &params, null, null, 0);
                        defer c.PQclear(current);
                        if (c.PQresultStatus(current) != c.PGRES_TUPLES_OK) {
                            log.warn("cannot verify tenant membership for '{s}': {s}", .{ key, c.PQerrorMessage(conn) });
                            continue;
                        }
                        // The sweeper's, from a bridge that still published it.
                        if (c.PQntuples(current) != 0 and !std.mem.eql(u8, key, sweeper_principal)) continue;
                        tenantBootPause("ZB_TEST_TENANT_BEFORE_PURGE", key);
                        purgeKeyAt(arena, js, &kv, key, entry.revision) catch |err| {
                            if (err != error.StreamWrongLastSequence) log.warn("cannot reconcile tenant key '{s}': {s}", .{ key, @errorName(err) });
                            continue;
                        };
                        log.info("🧹 $KV.{s}.{s} purged at boot — no current membership", .{ self.topology.kv_tenants, key });
                        stale += 1;
                    }
                } else |err| log.warn("🧹 could not list $KV.{s} to reconcile deletions: {s} — a mapping deleted while this bridge was down would stand", .{ self.topology.kv_tenants, @errorName(err) });
            } else |err| log.warn("🧹 tenants bucket unreachable at boot ({s}) — deletions not reconciled", .{@errorName(err)});
        };

        tenantBootPause("ZB_TEST_TENANT_BEFORE_REPLAY", null);
        const lifted = self.liftStaleBans(arena);
        log.info("✅ Boot tenant backfill published to KV for {d} principal(s) ({d} unchanged, {d} membership row(s)), {d} stale key(s) purged, {d} ban(s) lifted", .{ published, unchanged, num_rows, stale, lifted });
    }

    /// §10gz: the DELETING direction of the `$KV.schemas` mirror, which boot never had.
    ///
    /// A DROP TABLE publishes its tombstone from the DDL event — off the WAL. A table
    /// dropped while this bridge was DOWN, or whose DROP rode WAL a restarted feed
    /// discarded, tombstones nobody: the key stands for ever, and every client that
    /// ever connects creates the table locally and then waits on a chain that will
    /// never be built. A client that had already seeded it keeps its rows, so "dropped
    /// upstream" never reaches the replica at all.
    ///
    /// Measured on the dev stack: 53 of 71 keys named tables that no longer existed,
    /// and both reference clients logged `still no chain (480s)` for each of them.
    ///
    /// The rule is unambiguous — the key names a table `to_regclass` cannot find — and
    /// the answer is the same tombstone the DDL path publishes, not a purge: a vanished
    /// key is indistinguishable from "never seen", and a client that holds the table
    /// needs to be TOLD.
    pub fn reconcileDroppedSchemas(self: *EventProcessor, allocator: std.mem.Allocator) !void {
        var arena_state = std.heap.ArenaAllocator.init(allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        const publ = self.publisher orelse return;
        // The keys under a borrow, the rest after it: the loop queues slots (a slot can
        // wait for the flush thread, the flush thread for a reconnect, the reconnect for
        // every borrow), and `pruneDroppedTable` borrows on its own.
        var candidates: std.ArrayList([]const u8) = .empty;
        var listed_count: usize = 0;
        {
            const borrowed = publ.borrow() orelse return;
            defer borrowed.release();
            var kv = borrowed.js.kvBucket(self.topology.kv_schemas) catch |err| {
                log.warn("🗑️ schemas bucket unreachable at boot ({s}) — drops not reconciled", .{@errorName(err)});
                return;
            };
            defer kv.deinit();
            const listed = kv.keys() catch |err| {
                log.warn("🗑️ could not list $KV.{s} to reconcile drops: {s} — a table dropped while this bridge was down would stand", .{ self.topology.kv_schemas, @errorName(err) });
                return;
            };
            defer listed.deinit();
            listed_count = listed.value.len;
            for (listed.value) |key| {
                if (Preflight.isInternalTable(key)) continue;
                // Already a tombstone: leave it. Re-publishing one every boot would hand
                // every client the same death notice for ever and churn the bucket.
                if (kv.get(key)) |entry_const| {
                    var entry = entry_const;
                    defer entry.deinit();
                    if (std.mem.find(u8, entry.value, "\"dropped\":true") != null) continue;
                } else |_| {}
                try candidates.append(arena, try arena.dupe(u8, key));
            }
        }

        var standard_pg_config = self.pg_config.*;
        standard_pg_config.replication = false;
        const conn = pg_conn.connect(arena, standard_pg_config) catch |err| {
            log.warn("🗑️ no connection to check dropped tables ({s}) — drops not reconciled", .{@errorName(err)});
            return;
        };
        defer c.PQfinish(conn);

        const boot_lsn: u64 = blk: {
            const lsn_res = c.PQexec(conn, "SELECT public.zebridge_wal_head()::text");
            defer c.PQclear(lsn_res);
            if (c.PQresultStatus(lsn_res) != c.PGRES_TUPLES_OK or c.PQntuples(lsn_res) == 0) break :blk 0;
            break :blk parsePgLsnText(std.mem.span(c.PQgetvalue(lsn_res, 0, 0)));
        };

        var tombstoned: usize = 0;
        log.debug("🗑️ reconcile: {d} key(s) in $KV.{s}", .{ listed_count, self.topology.kv_schemas });
        for (candidates.items) |key| {
            const key_z = try arena.dupeSentinel(u8, key, 0);
            const params = [_]?[*:0]const u8{key_z.ptr};
            // Absent, and the incarnation that ended, in ONE statement: the bound for the
            // cleanup below. A table re-created after this answer is a later incarnation
            // whose chain the cleanup must not touch — the producer is already running
            // and may publish it before the cleanup reads the manifest, where a
            // compare-and-set cannot help (nothing moves after that read).
            const pr = c.PQexecParams(conn, "SELECT to_regclass(format('%I.%I', 'public', $1::text)) IS NOT NULL, " ++
                "COALESCE((SELECT incarnation FROM public.zebridge_incarnations WHERE tbl = $1::text), 0)::text", 1, null, &params[0], null, null, 0);
            defer c.PQclear(pr);
            if (c.PQresultStatus(pr) != c.PGRES_TUPLES_OK or c.PQntuples(pr) == 0) continue;
            if (!std.mem.eql(u8, std.mem.span(c.PQgetvalue(pr, 0, 0)), "f")) continue;
            const ended_inc = std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(pr, 0, 1)), 10) catch 0;

            const tombstone = try std.fmt.allocPrint(arena, "{{\"table\":\"{s}\",\"dropped\":true,\"lsn\":{d}}}", .{ key, boot_lsn });
            const kv_subject = try Topology.render(arena, self.topology.kv_schemas_subject_pattern, &.{.{ .name = "table", .value = key }}, null);
            const msg_id = try std.fmt.allocPrint(arena, "schema-drop-boot-{s}-{d}", .{ key, boot_lsn });
            var drop_cols: std.ArrayList(pgoutput.Column) = .empty;
            try drop_cols.append(arena, .{ .name = "schema", .value = .{ .text = tombstone } });
            const slot_idx = self.acquireAndFillSlot(kv_subject, key, "SCHEMA", msg_id, 0, drop_cols, boot_lsn) catch |err| {
                log.warn("🗑️ '{s}' is gone but its tombstone could not be packed ({s})", .{ key, @errorName(err) });
                continue;
            };
            try self.releaseSlotToQueue(slot_idx);
            self.refused.clear(key);
            // ZB_TEST_BOOT_PRUNE_SLEEP_MS (recreate_recovery.py check 9, fault builds only):
            // held after the absence was read and before the manifest is, while the test
            // re-creates the table and the running producer publishes its chain.
            if (comptime @import("build_options").test_faults) if (std.c.getenv("ZB_TEST_BOOT_PRUNE_SLEEP_MS")) |v| {
                const ms = std.fmt.parseInt(u64, std.mem.span(v), 10) catch 0;
                log.info("🗑️ test: boot cleanup of '{s}' held {d} ms before reading its manifests (incarnation {d} ended)", .{ key, ms, ended_inc });
                utils.sleep(ms * std.time.ns_per_ms);
            };
            self.pruneDroppedTable(arena, key, ended_inc);
            tombstoned += 1;
            log.info("🗑️ '{s}' is in $KV.{s} but no longer in PostgreSQL — tombstone published, chain and streams pruned", .{ key, self.topology.kv_schemas });
        }
        if (tombstoned > 0)
            log.info("✅ {d} schema key(s) reconciled: their tables were dropped while no bridge was reading the WAL", .{tombstoned});
    }

    /// Publish schemas for all monitored tables on boot.
    /// Fault build: the column query of the table named in the file `ZB_TEST_SCHEMA_FAIL_FILE`
    /// fails while the file exists (incarnation_gate.py, a partial publication).
    fn schemaReadFailInjected(table: []const u8) bool {
        if (comptime !@import("build_options").test_faults) return false;
        const path = std.c.getenv("ZB_TEST_SCHEMA_FAIL_FILE") orelse return false;
        var buf: [256]u8 = undefined;
        const f = std.c.fopen(path, "r") orelse return false;
        defer _ = std.c.fclose(f);
        const n = std.c.fread(&buf, 1, buf.len, f);
        const want = std.mem.trim(u8, buf[0..n], " \n\r\t");
        if (!std.mem.eql(u8, want, table)) return false;
        log.warn("ZB_TEST_SCHEMA_FAIL_FILE fired for '{s}'", .{table});
        return true;
    }

    /// Fault build: PostgreSQL goes away between the column query of the table named in the file
    /// `ZB_TEST_SCHEMA_LOST_FILE` and the queries after it (descriptor_unread.py).
    fn loseConnectionInjected(conn: ?*c.PGconn, table: []const u8) void {
        if (comptime !@import("build_options").test_faults) return;
        const path = std.c.getenv("ZB_TEST_SCHEMA_LOST_FILE") orelse return;
        var buf: [256]u8 = undefined;
        const f = std.c.fopen(path, "r") orelse return;
        defer _ = std.c.fclose(f);
        const n = std.c.fread(&buf, 1, buf.len, f);
        if (!std.mem.eql(u8, std.mem.trim(u8, buf[0..n], " \n\r\t"), table)) return;
        log.warn("ZB_TEST_SCHEMA_LOST_FILE fired for '{s}'", .{table});
        c.PQclear(c.PQexec(conn, "SELECT pg_terminate_backend(pg_backend_pid())"));
    }

    /// Whether one of the queries behind a descriptor failed. An error is not an empty answer: a key that
    /// could not be read was published as no key, and every client emptied the table and discarded its
    /// queued writes (2026-12-31, PostgreSQL killed between the column query and the key query).
    fn descriptorQueryFailed(conn: ?*c.PGconn, result: ?*c.PGresult, table: []const u8, what: []const u8) bool {
        if (c.PQresultStatus(result) == c.PGRES_TUPLES_OK) return false;
        log.warn("⚠️ Failed to query the {s} of {s}: {s} — its published descriptor stands", .{ what, table, c.PQerrorMessage(conn) });
        return true;
    }

    /// After a tombstone or a suspension the slot's next definition counts again, older than the start or not.
    fn undefine(self: *EventProcessor, table: []const u8) void {
        if (self.defined_at.fetchRemove(table)) |kv| self.allocator.free(kv.key);
    }

    pub fn publishBootSchemas(
        self: *EventProcessor,
        allocator: std.mem.Allocator,
        monitored_tables: []const []const u8,
    ) !void {
        if (monitored_tables.len == 0) return;

        var arena_state = std.heap.ArenaAllocator.init(allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        log.info("📋 Extracting and publishing schemas for {d} monitored tables on boot...", .{monitored_tables.len});

        var standard_pg_config = self.pg_config.*;
        standard_pg_config.replication = false;

        const conn = pg_conn.connect(arena, standard_pg_config) catch |err| {
            log.err("Failed to connect to Postgres for boot schema fetch: {}", .{err});
            return error.PgConnectionFailed;
        };
        defer c.PQfinish(conn);

        // One WAL position for the whole boot pass, read before any schema is sent.
        // Taking it once (rather than per table) keeps every boot schema on a single
        // consistent watermark, and taking it *before* publishing means the stamp can
        // only be older than reality — never claim to describe WAL we have not seen.
        const boot_lsn = blk: {
            const lsn_res = c.PQexec(conn, "SELECT public.zebridge_wal_head()::text");
            defer c.PQclear(lsn_res);
            if (c.PQresultStatus(lsn_res) != c.PGRES_TUPLES_OK or c.PQntuples(lsn_res) == 0) {
                log.warn("Could not read current WAL LSN for boot schemas; stamping 0", .{});
                break :blk 0;
            }
            break :blk parsePgLsnText(std.mem.span(c.PQgetvalue(lsn_res, 0, 0)));
        };
        if (self.run == 0) self.run = boot_lsn;

        // Tables whose shape could not be read: the pass goes on with the others, then says
        // so (`SchemaUnread`), so a caller that keeps a retry list does not drop them — a
        // stored descriptor left as it was may still invite unstamped writes. A table
        // PostgreSQL confirms is gone is not one of them: its tombstone stands.
        var unread: usize = 0;
        // Descriptors too wide for one event: refused one by one below, summed up once.
        const TooWide = struct { table: []const u8, len: usize };
        var too_wide: std.ArrayList(TooWide) = .empty;

        for (monitored_tables) |target_table| {
            var clean_table = target_table;
            if (std.mem.startsWith(u8, clean_table, "public.")) {
                clean_table = clean_table[7..];
            }

            if (Preflight.isInternalTable(clean_table)) {
                log.debug("Skipping boot schema for internal table '{s}'", .{clean_table});
                continue;
            }

            // The roster table: rows are diverted to `$KV.tenants.<principal>`, so a
            // schema descriptor here would only leak its shape and grow an empty
            // table in every replica — see the same guard on the DDL path.
            if (std.mem.eql(u8, clean_table, "zebridge_user_tenants")) {
                log.debug("Skipping boot schema for '{s}' (rows divert to the tenants KV; no descriptor published)", .{clean_table});
                continue;
            }

            // preflight refused this table before any thread started, and a refusal
            // means its schema is withheld — publishing it here would hand clients a
            // table they can never receive rows for, and would contradict the refusal
            // message. This pass builds its own schema JSON and so needs its own guard.
            // A table that no longer EXISTS gets no descriptor of any kind (§10dj): its
            // tombstone stands. Measured: every probe table dropped with the bridge up
            // left a `suspended: no_primary_key` over its tombstone — a ghost key each
            // fresh TypeScript client waited 90 s on — because the catalogue DELETE
            // that followed the DROP put it on this list.
            {
                // ⚠️ `$1::text`, and the cast is the whole check. `format`'s arguments are
                // VARIADIC "any", so an untyped parameter cannot be resolved and the
                // statement fails with `could not determine data type of parameter $1` —
                // the result is then not TUPLES_OK, this guard falls through, and the
                // descriptor of a table that no longer exists is published again. Which
                // is one way a stale key came BACK after being tombstoned. Measured
                // 2026-09-17 while adding `reconcileDroppedSchemas`, which hit the same
                // wall and silently tombstoned nothing.
                const tbl_z = try arena.dupeSentinel(u8, clean_table, 0);
                const params = [_]?[*:0]const u8{tbl_z.ptr};
                const pr = c.PQexecParams(conn, "SELECT to_regclass(format('%I.%I', 'public', $1::text)) IS NOT NULL", 1, null, &params[0], null, null, 0);
                defer c.PQclear(pr);
                if (c.PQresultStatus(pr) == c.PGRES_TUPLES_OK and c.PQntuples(pr) > 0 and std.mem.eql(u8, std.mem.span(c.PQgetvalue(pr, 0, 0)), "f")) {
                    log.info("'{s}' no longer exists — no descriptor published, its tombstone stands", .{clean_table});
                    // The documented retirement is DROP TABLE, then the catalogue DELETE
                    // (MIGRATIONS.md). The DROP lifts any refusal; the DELETE then lands
                    // here via the catalogue reload, which refused the table as
                    // `no_cdc_subject` — and `logStatus` repeated it for a table that
                    // no longer exists (2026-09-25). Nothing is left to refuse.
                    self.refused.clear(clean_table);
                    continue;
                }
            }

            if (self.refused.isRefused(clean_table)) {
                // Its OWN reason (§10dj): this used to say `no_primary_key` for every
                // refusal, and a client told the wrong reason fixes the wrong thing.
                const reason = self.refused.reasonFor(clean_table) orelse RefusedTables.Reason.no_primary_key;
                log.warn("⚠️  Withholding boot schema for refused table '{s}' — publishing suspension ({s})", .{ clean_table, reason.wireName() });
                // No column or PK queries: we are not describing a shape, only saying
                // the table is not replicating.
                // The WAL position in the id (§10dk): the reload republishes through here too, and a
                // constant id fell into JetStream's duplicate window — the second suspension was
                // dropped as a repeat and the bucket kept the clean descriptor published between.
                const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-boot-{s}-{d}", .{ clean_table, boot_lsn });
                const slot_idx = try self.publishSuspension(
                    arena,
                    clean_table,
                    reason.wireName(),
                    msg_id,
                    0,
                    boot_lsn,
                );
                try self.releaseSlotToQueue(slot_idx);
                continue;
            }

            const query = try utils.allocPrintZ(
                arena,
                \\SELECT a.attname,
                \\       -- §10fl: the declared dimensions (`int[][]` is `integer[]` to
                \\       -- format_type; attndims keeps the count) — a DuckDB list is typed by depth
                \\       format_type(a.atttypid, a.atttypmod) || repeat('[]', greatest(a.attndims - 1, 0)) AS data_type,
                \\       a.atttypid,
                \\       t.typtype,
                \\       (a.attnotnull AND NOT a.atthasdef) AS required,
                \\       public.zebridge_constant_default(pg_get_expr(d.adbin, d.adrelid)) AS dflt
                \\FROM pg_attribute a
                \\JOIN pg_type t ON t.oid = a.atttypid
                \\LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
                \\WHERE a.attrelid = '"{s}"."{s}"'::regclass
                \\  AND a.attnum > 0
                \\  AND NOT a.attisdropped
                \\  AND COALESCE((SELECT pt.attnames IS NULL OR a.attname = ANY(pt.attnames)
                \\                  FROM pg_publication_tables pt
                \\                 WHERE pt.pubname = '{s}' AND pt.schemaname = '{s}' AND pt.tablename = '{s}'), true)
                \\ORDER BY a.attnum;
            ,
                .{ "public", clean_table, self.publication, "public", clean_table },
            );

            const result = c.PQexec(conn, query.ptr);
            defer c.PQclear(result);

            if (schemaReadFailInjected(clean_table) or c.PQresultStatus(result) != c.PGRES_TUPLES_OK) {
                log.warn("⚠️ Failed to query schema for {s}: {s}", .{ clean_table, c.PQerrorMessage(conn) });
                unread += 1;
                continue;
            }

            loseConnectionInjected(conn, clean_table);

            const num_rows: i32 = c.PQntuples(result);
            if (num_rows == 0) {
                log.warn("⚠️ No schema found for table {s}", .{clean_table});
                unread += 1;
                continue;
            }
            // §10dk: wider than one event can carry — the same verdict the DDL path
            // gives, HERE, so a restart does not publish a clean descriptor over a table
            // whose first row will suspend it.
            if (@as(usize, @intCast(num_rows)) > self.batch_publisher.events[0].columns.len) {
                log.err("🔴 REFUSING '{s}' at boot: {d} columns, more than the {d} one CDC event can carry (MAX_COLUMNS) — drop columns, or restart with a larger MAX_COLUMNS", .{ clean_table, num_rows, self.batch_publisher.events[0].columns.len });
                self.refused.refuse(clean_table, .too_many_columns) catch |err| {
                    log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
                };
                const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-boot-cols-{s}-{d}", .{ clean_table, boot_lsn });
                const slot_idx = try self.publishSuspension(arena, clean_table, RefusedTables.Reason.too_many_columns.wireName(), msg_id, 0, boot_lsn);
                try self.releaseSlotToQueue(slot_idx);
                continue;
            }

            var json_str: std.ArrayList(u8) = .empty;
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                "{{\"table\":\"{s}\",\"pg\":{{\"columns\":[",
                .{clean_table},
            ));

            var column_names: std.ArrayList([]const u8) = .empty;
            // §10dk: the decoder's verdict on every column, HERE — a column it refuses
            // used to be found at the table's first row after boot, so a restart
            // published a clean descriptor over a table whose next event suspends it.
            var unsupported: ?[]const u8 = null;
            var rechecked = false;
            var r: i32 = 0;
            while (r < num_rows) : (r += 1) {
                if (r > 0) try json_str.appendSlice(arena, ",");
                const col_name = std.mem.span(c.PQgetvalue(result, r, 0));
                const data_type = std.mem.span(c.PQgetvalue(result, r, 1));

                // Tables that have had no DDL since startup never produce a DDL event,
                // so this pass is the only chance to learn their exotic types. Without
                // it the decoder would refuse a perfectly good enum column until the
                // next ALTER.
                const oid_text = std.mem.span(c.PQgetvalue(result, r, 2));
                const typtype_text = std.mem.span(c.PQgetvalue(result, r, 3));
                if (std.fmt.parseInt(u32, oid_text, 10)) |oid| {
                    if (typtype_text.len > 0) {
                        self.types.record(oid, typtype_text[0]) catch |err| {
                            log.warn("could not record type OID {d}: {}", .{ oid, err });
                        };
                    }
                    if (unsupported == null and self.types.verdict(oid) == .refuse) {
                        // An extension created after this bridge booted (CREATE EXTENSION
                        // postgis on a running stack, then a table with a geometry column)
                        // has OIDs the boot lookup never saw: look again before refusing.
                        // Measured 2026-10-05: charge_points refused, 16,173 live events
                        // dropped, until a restart. Once per pass: a second unknown type
                        // in the same pass is unknown for good.
                        if (!rechecked) {
                            rechecked = true;
                            Preflight.registerExtensionBinaryTypes(conn);
                        }
                        if (self.types.verdict(oid) == .refuse) unsupported = col_name;
                    }
                } else |_| {}

                try column_names.append(arena, col_name);
                // `attnotnull AND NOT atthasdef` — the catalog form of "NOT NULL with no
                // DEFAULT", matching what the DDL trigger computes from information_schema.
                const required_txt = std.mem.span(c.PQgetvalue(result, r, 4));
                const is_required = std.mem.eql(u8, required_txt, "t");
                const col_json = try std.fmt.allocPrint(
                    arena,
                    "{{\"name\":\"{s}\",\"type\":\"{s}\",\"required\":{s}",
                    .{ col_name, data_type, if (is_required) "true" else "false" },
                );
                try json_str.appendSlice(arena, col_json);
                if (c.PQgetisnull(result, r, 5) == 0) {
                    try json_str.appendSlice(arena, ",\"default\":\"");
                    try appendJsonEscaped(arena, &json_str, std.mem.span(c.PQgetvalue(result, r, 5)));
                    try json_str.append(arena, '"');
                }
                try json_str.append(arena, '}');
            }

            if (unsupported) |col| {
                log.err("🔴 REFUSING '{s}' at boot: column '{s}' has a type the CDC decoder does not implement and that is not an enum — change or drop the column", .{ clean_table, col });
                self.refused.refuse(clean_table, .unsupported_column_type) catch |err| {
                    log.err("🔴 Could not record refusal for '{s}': {}", .{ clean_table, err });
                };
                const msg_id = try std.fmt.allocPrint(arena, "schema-suspend-boot-type-{s}-{d}", .{ clean_table, boot_lsn });
                const slot_idx = try self.publishSuspension(arena, clean_table, RefusedTables.Reason.unsupported_column_type.wireName(), msg_id, 0, boot_lsn);
                try self.releaseSlotToQueue(slot_idx);
                continue;
            }

            try json_str.appendSlice(arena, "]},\"sqlite\":{\"columns\":[");

            r = 0;
            while (r < num_rows) : (r += 1) {
                if (r > 0) try json_str.appendSlice(arena, ",");
                const col_name = std.mem.span(c.PQgetvalue(result, r, 0));
                const data_type = std.mem.span(c.PQgetvalue(result, r, 1));
                // Same column index the `pg` loop above reads: NOT NULL travels in
                // both dialects, or a client building from `sqlite` loses it (§10c).
                const sq_required = std.mem.eql(u8, std.mem.span(c.PQgetvalue(result, r, 4)), "t");

                const col_json = try std.fmt.allocPrint(
                    arena,
                    "{{\"name\":\"{s}\",\"type\":\"{s}\",\"required\":{s}",
                    .{ col_name, schema_mapper.pgToSqliteType(data_type), if (sq_required) "true" else "false" },
                );
                try json_str.appendSlice(arena, col_json);
                if (c.PQgetisnull(result, r, 5) == 0) {
                    try json_str.appendSlice(arena, ",\"default\":\"");
                    try appendJsonEscaped(arena, &json_str, std.mem.span(c.PQgetvalue(result, r, 5)));
                    try json_str.append(arena, '"');
                }
                try json_str.append(arena, '}');
            }
            try json_str.appendSlice(arena, "] ");

            // Close the sqlite object first: like the DDL path, the key lives at the
            // ROOT — it is a fact about the table (pg_index), not the SQLite dialect.
            try json_str.appendSlice(arena, "}");

            // ⚠️ The WHOLE key, in key order — this used to filter on
            // `array_length(i.indkey, 1) = 1`, so a composite-key table that saw no DDL
            // since bridge start published `pk: null` and no `pk_columns` at all: a
            // client would build it with no primary key and every upsert's ON CONFLICT
            // would misfire. The DDL path already carried the full key; boot now
            // matches it.
            const pk_query = try utils.allocPrintZ(
                arena,
                \\SELECT a.attname
                \\FROM pg_index i
                \\JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
                \\JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                \\WHERE i.indrelid = '"{s}"."{s}"'::regclass
                \\  AND i.indisprimary
                \\ORDER BY k.ord;
            ,
                .{ "public", clean_table },
            );
            const pk_result = c.PQexec(conn, pk_query.ptr);
            defer c.PQclear(pk_result);
            if (descriptorQueryFailed(conn, pk_result, clean_table, "key")) {
                unread += 1;
                continue;
            }

            // Emit pk unconditionally — null when there is no single-column primary
            // key. See the DDL path for why omission is not an acceptable encoding.
            const pk_rows: i32 = c.PQntuples(pk_result);
            if (pk_rows == 1) {
                const pk_name = std.mem.span(c.PQgetvalue(pk_result, 0, 0));
                try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"pk\":\"{s}\"", .{pk_name}));
            } else {
                try json_str.appendSlice(arena, ",\"pk\":null");
            }
            try json_str.appendSlice(arena, ",\"pk_columns\":[");
            var pk_i: i32 = 0;
            while (pk_i < pk_rows) : (pk_i += 1) {
                if (pk_i > 0) try json_str.appendSlice(arena, ",");
                try json_str.appendSlice(arena, try std.fmt.allocPrint(
                    arena,
                    "\"{s}\"",
                    .{std.mem.span(c.PQgetvalue(pk_result, pk_i, 0))},
                ));
            }
            try json_str.appendSlice(arena, "]");

            // Secondary indexes — the same list the DDL trigger builds, queried here
            // because a table that emitted no DDL since boot never goes through that
            // path. NOT NULL taught this lesson the hard way: fixing only one of the
            // two schema paths gives new tables the field and silently leaves every
            // table present at boot with the old shape (NOTES §10c).
            //
            // Same exclusions as the trigger: the PK is inline, and partial /
            // expression / non-btree indexes carry PostgreSQL syntax with no SQLite
            // equivalent. Dropping one costs a scan, never a wrong row. And
            // `<table>_zb_version`, zebridge_enable's index for the producer's delta
            // query (§10gc): a replica never reads by version (§10gd).
            const ix_query = try utils.allocPrintZ(
                arena,
                \\SELECT ci.relname, i.indisunique,
                \\       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
                \\          FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                \\          JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum)
                \\FROM pg_index i
                \\JOIN pg_class ci ON ci.oid = i.indexrelid
                \\JOIN pg_am am ON am.oid = ci.relam
                \\WHERE i.indrelid = '"{s}"."{s}"'::regclass
                \\  AND NOT i.indisprimary AND i.indpred IS NULL AND i.indexprs IS NULL
                \\  AND am.amname = 'btree'
                \\  AND ci.relname NOT LIKE '%\_zb\_version'
                \\ORDER BY ci.relname;
            ,
                .{ "public", clean_table },
            );
            const ix_result = c.PQexec(conn, ix_query.ptr);
            defer c.PQclear(ix_result);
            if (descriptorQueryFailed(conn, ix_result, clean_table, "indexes")) {
                unread += 1;
                continue;
            }
            // The tenant replica identity is not mirrored (see packDdlToSlot): the pk
            // names as the query above returned them, for the same predicate.
            const boot_tenant_col: ?[]const u8 = if (self.tenant_rules.get(clean_table)) |rule| (if (rule.len > 0) rule[0] else null) else null;
            var boot_pk: std.ArrayList([]const u8) = .empty;
            {
                var i: i32 = 0;
                while (i < pk_rows) : (i += 1) try boot_pk.append(arena, std.mem.span(c.PQgetvalue(pk_result, i, 0)));
            }
            try json_str.appendSlice(arena, ",\"indexes\":[");
            {
                const ix_rows = c.PQntuples(ix_result);
                var ix_i: i32 = 0;
                var ix_emitted: usize = 0;
                while (ix_i < ix_rows) : (ix_i += 1) {
                    const cols_csv = std.mem.span(c.PQgetvalue(ix_result, ix_i, 2));
                    if (cols_csv.len == 0) continue;
                    if (std.mem.eql(u8, std.mem.span(c.PQgetvalue(ix_result, ix_i, 1)), "t")) {
                        var names: std.ArrayList([]const u8) = .empty;
                        var split = std.mem.splitScalar(u8, cols_csv, ',');
                        while (split.next()) |cname| if (cname.len > 0) try names.append(arena, cname);
                        if (isTenantIdentityIndexNames(names.items, boot_tenant_col, boot_pk.items)) {
                            log.debug("descriptor '{s}': index '{s}' is the tenant replica identity — not mirrored on clients", .{ clean_table, std.mem.span(c.PQgetvalue(ix_result, ix_i, 0)) });
                            continue;
                        }
                    }
                    if (ix_emitted > 0) try json_str.appendSlice(arena, ",");
                    try json_str.appendSlice(arena, try std.fmt.allocPrint(
                        arena,
                        "{{\"name\":\"{s}\",\"unique\":{s},\"columns\":[",
                        .{
                            std.mem.span(c.PQgetvalue(ix_result, ix_i, 0)),
                            if (std.mem.eql(u8, std.mem.span(c.PQgetvalue(ix_result, ix_i, 1)), "t")) "true" else "false",
                        },
                    ));
                    var it = std.mem.splitScalar(u8, cols_csv, ',');
                    var first = true;
                    while (it.next()) |cname| {
                        if (cname.len == 0) continue;
                        if (!first) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{cname}));
                        first = false;
                    }
                    try json_str.appendSlice(arena, "]}");
                    ix_emitted += 1;
                }
            }
            try json_str.appendSlice(arena, "]");

            // Foreign keys — same filter as the DDL trigger, queried here because a
            // table that emitted no DDL since boot never goes through that path.
            // Both paths, every time (§10c's rule).
            const fk_query = try utils.allocPrintZ(
                arena,
                \\SELECT con.conname, pc.relname,
                \\       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
                \\          FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                \\          JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum),
                \\       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
                \\          FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, ord)
                \\          JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum)
                \\FROM pg_constraint con
                \\JOIN pg_class pc ON pc.oid = con.confrelid
                \\WHERE con.conrelid = '"{s}"."{s}"'::regclass
                \\  AND con.contype = 'f'
                \\  AND EXISTS (SELECT 1 FROM public.zebridge_catalogue cat WHERE cat.tbl = pc.relname)
                \\  AND EXISTS (
                \\      SELECT 1 FROM pg_index i
                \\      JOIN pg_class ci ON ci.oid = i.indexrelid
                \\      JOIN pg_am am ON am.oid = ci.relam
                \\      WHERE i.indrelid = con.confrelid AND i.indisunique
                \\        AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname = 'btree'
                \\        AND i.indkey::int2[] @> con.confkey::int2[]
                \\        AND con.confkey::int2[] @> i.indkey::int2[])
                \\ORDER BY con.conname;
            ,
                .{ "public", clean_table },
            );
            const fk_result = c.PQexec(conn, fk_query.ptr);
            defer c.PQclear(fk_result);
            if (descriptorQueryFailed(conn, fk_result, clean_table, "foreign keys")) {
                unread += 1;
                continue;
            }
            try json_str.appendSlice(arena, ",\"foreign_keys\":[");
            {
                const fk_rows = c.PQntuples(fk_result);
                var fk_i: i32 = 0;
                var fk_emitted: usize = 0;
                while (fk_i < fk_rows) : (fk_i += 1) {
                    const ccsv = std.mem.span(c.PQgetvalue(fk_result, fk_i, 2));
                    const pcsv = std.mem.span(c.PQgetvalue(fk_result, fk_i, 3));
                    if (ccsv.len == 0 or pcsv.len == 0) continue;
                    if (fk_emitted > 0) try json_str.appendSlice(arena, ",");
                    try json_str.appendSlice(arena, try std.fmt.allocPrint(
                        arena,
                        "{{\"name\":\"{s}\",\"references\":\"{s}\",\"columns\":[",
                        .{ std.mem.span(c.PQgetvalue(fk_result, fk_i, 0)), std.mem.span(c.PQgetvalue(fk_result, fk_i, 1)) },
                    ));
                    var cit = std.mem.splitScalar(u8, ccsv, ',');
                    var cfirst = true;
                    while (cit.next()) |cn| {
                        if (cn.len == 0) continue;
                        if (!cfirst) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{cn}));
                        cfirst = false;
                    }
                    try json_str.appendSlice(arena, "],\"parent_columns\":[");
                    var pit = std.mem.splitScalar(u8, pcsv, ',');
                    var pfirst = true;
                    while (pit.next()) |pn| {
                        if (pn.len == 0) continue;
                        if (!pfirst) try json_str.appendSlice(arena, ",");
                        try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, "\"{s}\"", .{pn}));
                        pfirst = false;
                    }
                    try json_str.appendSlice(arena, "]}");
                    fk_emitted += 1;
                }
            }
            try json_str.appendSlice(arena, "]");

            // Replica identity, so a boot schema carries the same fields as a
            // DDL-driven one. A client must not have to know which path produced its
            // schema in order to know what UPDATE/DELETE will contain.
            const ri_query = try utils.allocPrintZ(
                arena,
                \\SELECT CASE relreplident
                \\         WHEN 'd' THEN 'default' WHEN 'f' THEN 'full'
                \\         WHEN 'n' THEN 'nothing' WHEN 'i' THEN 'index'
                \\       END
                \\FROM pg_class WHERE oid = '"{s}"."{s}"'::regclass;
            ,
                .{ "public", clean_table },
            );
            const ri_result = c.PQexec(conn, ri_query.ptr);
            defer c.PQclear(ri_result);
            if (descriptorQueryFailed(conn, ri_result, clean_table, "replica identity")) {
                unread += 1;
                continue;
            }
            const identity: []const u8 = if (c.PQntuples(ri_result) > 0)
                std.mem.span(c.PQgetvalue(ri_result, 0, 0))
            else
                "unknown";

            // Boot schemas describe tables that emitted no DDL event, so there is no
            // wal_end to inherit. Stamp the current WAL position: the schema is valid
            // from here, which lets a client compare it against CDC lsns the same way
            // it would a DDL-driven schema.
            try json_str.appendSlice(arena, try std.fmt.allocPrint(
                arena,
                ",\"replica_identity\":\"{s}\"",
                .{identity},
            ));
            try self.appendWriteContract(arena, &json_str, clean_table, column_names.items);
            try json_str.appendSlice(arena, try std.fmt.allocPrint(arena, ",\"lsn\":{d}}}", .{boot_lsn}));

            const kv_subject = try Topology.render(arena, self.topology.kv_schemas_subject_pattern, &.{.{ .name = "table", .value = clean_table }}, null);
            // ⚠️ Suffixed with the boot LSN, like the DDL path's `schema-{table}-{wal_end}`.
            // A bare `schema-boot-<table>` is the same Nats-Msg-Id on every boot, so a
            // bridge restart inside the stream's duplicate window had its boot schemas
            // silently deduplicated — the KV kept the previous boot's value, and a
            // schema-shape change deployed with a quick restart never reached clients.
            // ⚠️ …and with the table's seed epoch. The catalogue reload republishes through
            // this pass too (§10df: "seed epoch moved — descriptor republished"), and
            // when nothing has written WAL since the boot pass the head is the SAME LSN:
            // the republished descriptor — the one telling clients to re-seed — carried
            // the boot descriptor's id and was dropped as a duplicate. Measured
            // 2026-09-17 (column_flood.py): `$KV.schemas` said seed_epoch 0 while the
            // catalogue said 1, and neither client ever re-seeded.
            const epoch_for_id: i64 = if (self.cat) |cat| (cat.epochs.get(clean_table) orelse 0) else 0;
            const msg_id = try std.fmt.allocPrint(arena, "schema-boot-{s}-{d}-e{d}", .{ clean_table, boot_lsn, epoch_for_id });

            if (!self.descriptorFits(json_str.items.len)) {
                const suspend_id = try std.fmt.allocPrint(arena, "schema-suspend-boot-size-{s}-{d}", .{ clean_table, boot_lsn });
                const s_idx = try self.refuseSchemaTooLarge(arena, clean_table, json_str.items.len, suspend_id, 0, boot_lsn);
                try self.releaseSlotToQueue(s_idx);
                try too_wide.append(arena, .{ .table = clean_table, .len = json_str.items.len });
                continue;
            }

            var dummy_cols: std.ArrayList(pgoutput.Column) = .empty;
            try dummy_cols.append(arena, .{ .name = "schema", .value = .{ .text = json_str.items } });

            const slot_idx = try self.acquireAndFillSlot(
                kv_subject,
                clean_table,
                "SCHEMA",
                msg_id,
                0, // Dummy relation_id
                dummy_cols,
                0, // Dummy LSN
            );

            try self.releaseSlotToQueue(slot_idx);
            self.undefine(clean_table);
            const key = try self.allocator.dupe(u8, clean_table);
            errdefer self.allocator.free(key);
            try self.defined_at.put(self.allocator, key, boot_lsn);
            log.info("✅ Boot schema published to KV for '{s}'", .{clean_table});
        }

        // One line for the operator who reads only the end of the boot: every table,
        // its size, and the one setting that fits them all.
        if (too_wide.items.len > 0) {
            var list: std.ArrayList(u8) = .empty;
            var widest: usize = 0;
            for (too_wide.items, 0..) |t, i| {
                if (i > 0) try list.appendSlice(arena, ", ");
                try list.appendSlice(arena, try std.fmt.allocPrint(arena, "{s} {d} B", .{ t.table, t.len }));
                widest = @max(widest, t.len);
            }
            log.err("🔴 {d} table(s) refused at boot (schema_too_large): their descriptors are wider than the {d}-byte event buffer — {s}. BASE_BUF={d} fits them all; every other table replicates.", .{
                too_wide.items.len, self.batch_publisher.events[0].data_buffer.len, list.items, baseBufFor(widest),
            });
        }
        if (unread > 0) {
            log.warn("📋 {d} table(s) could not be read for their descriptors — reported, so the caller retries them", .{unread});
            return error.SchemaUnread;
        }
    }
};

/// The (tenant, pk…) UNIQUE index a tenant-scoped table carries as its replica
/// identity: exactly the tenant column plus every primary-key column, in any order.
fn isTenantIdentityIndexNames(cols: []const []const u8, tenant_col: ?[]const u8, pk_cols: []const []const u8) bool {
    const tc = tenant_col orelse return false;
    if (pk_cols.len == 0 or cols.len != pk_cols.len + 1) return false;
    var tenant_seen = false;
    for (cols) |cname| {
        if (std.mem.eql(u8, cname, tc)) {
            tenant_seen = true;
            continue;
        }
        var in_pk = false;
        for (pk_cols) |pc| if (std.mem.eql(u8, pc, cname)) {
            in_pk = true;
        };
        if (!in_pk) return false;
    }
    return tenant_seen;
}

/// The same over the DDL trigger's JSON (strings only; anything else is not that index).
fn isTenantIdentityIndex(cols: []const std.json.Value, tenant_col: ?[]const u8, pk_cols: []const std.json.Value) bool {
    var cbuf: [16][]const u8 = undefined;
    var pbuf: [16][]const u8 = undefined;
    if (cols.len > cbuf.len or pk_cols.len > pbuf.len) return false;
    for (cols, 0..) |cv, i| {
        if (cv != .string) return false;
        cbuf[i] = cv.string;
    }
    for (pk_cols, 0..) |pv, i| {
        if (pv != .string) return false;
        pbuf[i] = pv.string;
    }
    return isTenantIdentityIndexNames(cbuf[0..cols.len], tenant_col, pbuf[0..pk_cols.len]);
}

test "isTenantIdentityIndex: the (tenant, pk) unique index and nothing else" {
    const S = std.json.Value;
    const pk = [_]S{.{ .string = "uid" }};
    const ri = [_]S{ .{ .string = "tenant_id" }, .{ .string = "uid" } };
    const ri_rev = [_]S{ .{ .string = "uid" }, .{ .string = "tenant_id" } };
    const other = [_]S{ .{ .string = "tenant_id" }, .{ .string = "email" } };
    const wider = [_]S{ .{ .string = "tenant_id" }, .{ .string = "uid" }, .{ .string = "age" } };
    try std.testing.expect(isTenantIdentityIndex(&ri, "tenant_id", &pk));
    try std.testing.expect(isTenantIdentityIndex(&ri_rev, "tenant_id", &pk));
    try std.testing.expect(!isTenantIdentityIndex(&other, "tenant_id", &pk));
    try std.testing.expect(!isTenantIdentityIndex(&wider, "tenant_id", &pk));
    try std.testing.expect(!isTenantIdentityIndex(&ri, null, &pk)); // a public table: mirror everything
}

test "baseBufFor: the smallest buffer that holds the descriptor behind its column name" {
    // fuel_stations' descriptor, 2,139 bytes: 2,145 with "schema" — past 2 KB, inside 4 KB.
    try std.testing.expectEqual(@as(u6, 12), EventProcessor.baseBufFor(2139));
    try std.testing.expectEqual(@as(u6, 11), EventProcessor.baseBufFor(2048 - "schema".len));
    try std.testing.expectEqual(@as(u6, 12), EventProcessor.baseBufFor(2048 - "schema".len + 1));
    // charge_points' 4,221-byte DDL descriptor on Supabase: 8 KB.
    try std.testing.expectEqual(@as(u6, 13), EventProcessor.baseBufFor(4221));
}

test "streams_ready: only the tenants not known yet are asked about, all of them once NATS was away" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var topo = Topology.Topology.for_tests;
    topo.tenants = &.{ "acme", "beta", "globex" };
    var ep: EventProcessor = undefined;
    ep.allocator = std.testing.allocator;
    ep.topology = &topo;
    ep.streams_ready = .empty;
    defer ep.streams_ready.deinit(std.testing.allocator);

    try std.testing.expectEqual(@as(usize, 3), (try ep.tenantsWithoutStreams(a)).len);
    for ([_][]const u8{ "acme", "beta", "acme" }) |t| try ep.noteStreams(t);
    const left = try ep.tenantsWithoutStreams(a);
    try std.testing.expectEqual(@as(usize, 1), left.len);
    try std.testing.expectEqualStrings("globex", left[0]);
    ep.forgetStream("beta");
    ep.forgetStream("nobody");
    try std.testing.expectEqual(@as(usize, 2), (try ep.tenantsWithoutStreams(a)).len);
    ep.forgetStreams();
    try std.testing.expectEqual(@as(usize, 3), (try ep.tenantsWithoutStreams(a)).len);
}

test "write contract publishes only the configured, present tiebreak column" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var sync = Config.EventClassification.TransitionRules.init(a);
    var tenants = Config.EventClassification.TransitionRules.init(a);
    var writable = WritableTables.Registry.init(a);
    var ep: EventProcessor = undefined;
    ep.cat = null;
    ep.sync_rules = &sync;
    ep.tenant_rules = &tenants;
    ep.writable = &writable;
    ep.event_buf_bytes = 4096;
    try sync.put("configured", &.{ "v", "", "custom_writer" });
    for ([_][]const u8{ "configured", "missing", "unconfigured" }) |table| {
        if (std.mem.eql(u8, table, "missing")) try sync.put(table, &.{ "v", "", "not_here" });
        var buf: std.ArrayList(u8) = .empty;
        try buf.appendSlice(a, "{\"table\":\"test\"");
        try ep.appendWriteContract(a, &buf, table, &.{ "id", "v", "custom_writer" });
        try buf.append(a, '}');
        const doc = (try std.json.parseFromSlice(std.json.Value, a, buf.items, .{})).value;
        const col = doc.object.get("tiebreak_column") orelse return error.MissingWriterContract;
        if (std.mem.eql(u8, table, "configured")) try std.testing.expectEqualStrings("custom_writer", col.string) else try std.testing.expect(col == .null);
    }
}
