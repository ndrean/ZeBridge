const ordered_ingress = @import("ordered_ingress.zig");
const std = @import("std");
const admission = @import("mutation_admission.zig");
const nats = @import("nats");
const nats_endpoint = @import("nats_endpoint.zig");
const Topology = @import("topology.zig");
const CatalogEpoch = @import("catalog_epoch.zig").CatalogEpoch;
const verdict_stats = @import("verdict_stats.zig");
const log = std.log.scoped(.mutation_listener);
const config = @import("config.zig");
const pg_conn = @import("pg_conn.zig");
const utils = @import("utils.zig");
const rate_limit = @import("rate_limit.zig");
const receipts = @import("receipts.zig");
const ingress_stats = @import("ingress_stats.zig");
const ack_limit = @import("ack_limit.zig");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;

/// What the catalog says about one edge-writable table.
///
/// **Every identifier the bridge puts into SQL comes from here, never from the client.**
/// A mutation payload supplies values; the table name arrives as a subject token the
/// broker vouched for; and the column and key names are read from `pg_attribute` /
/// `pg_index`. Before this, `INSERT INTO "{s}"` interpolated a client-supplied string,
/// so a table named `x" ; DROP TABLE …` closed the quote.
/// What became of a write that PostgreSQL accepted without error — PROTOCOL.md §7.1.
///
/// ⚠️ All three are *successes* at the SQL level. A client cannot tell them apart from the
/// row count alone, and the difference decides what it does with the edit still sitting in
/// its outbox: drop it quietly, or tell the user their row is gone.
const WriteOutcome = enum {
    /// Rows changed. The client pops and forgets.
    applied,
    /// Zero rows, and the row is still there, undeleted — the last-write-wins guard
    /// refused because a newer version is stored. The client pops **without reverting**:
    /// the winning row arrives over CDC.
    stale,
    /// Zero rows because the row is not there to write: physically gone, or carrying a
    /// tombstone. The one case LWW cannot decide for the user, so the client surfaces it.
    row_deleted,

    fn wireName(self: WriteOutcome) []const u8 {
        return switch (self) {
            .applied => "accepted",
            .stale => "stale",
            .row_deleted => "row_deleted",
        };
    }
};

/// Which clamp expression a version column needs, if any — PROTOCOL.md §7.2.
///
/// Read from `pg_attribute.atttypid` rather than guessed from the column name: the same
/// `updated_at` is `timestamptz` in one schema and naive `timestamp` in the next, and
/// Ecto's `timestamps(type: :utc_datetime_usec)` produces the naive one despite the name.
const VersionType = enum {
    /// `timestamptz` (oid 1184) — an absolute instant, comparable to `now()` directly.
    timestamptz,
    /// `timestamp` (oid 1114) — no zone. Compared against `now() AT TIME ZONE 'UTC'`,
    /// because the protocol requires clients to send UTC for this column (§7.2) and
    /// comparing against local `now()` would clamp by the server's offset.
    timestamp_naive,
    /// §10fj: an integer counter (int2/int4/int8). Its "future" is a value far above
    /// the stored one — the eternal winner: a client that writes 2^62 freezes the row
    /// for everyone, since nothing is ever greater. Capped, like a timestamp, at one
    /// step: a fresh row stores at most 1, an update or a delete at most stored + 1.
    /// The write still wins if it is newer; only the value recorded is bounded, and
    /// the verdict says what was stored (`version_clamped`).
    integer,
    /// Anything else. Not clamped: no notion of a future to bound.
    other,

    fn fromOid(oid: u32) VersionType {
        return switch (oid) {
            1184 => .timestamptz,
            1114 => .timestamp_naive,
            20, 21, 23 => .integer,
            else => .other,
        };
    }

    /// How to render the stored value so it matches what CDC puts on the wire.
    ///
    /// ⚠️ Not the column itself. `RETURNING "updated_at"` hands back libpq's text output —
    /// `2026-08-19 05:54:11.363299+00`, space-separated — which is precisely the shape
    /// PROTOCOL.md §7.2 warns clients never to match, because the bridge does not emit it
    /// anywhere else. A client that stored a verdict's version verbatim would hold a
    /// string that disagrees with the CDC rendering of the very same column, and its own
    /// comparisons would quietly stop lining up with the feed.
    ///
    /// So the verdict is rendered here, in the same ISO 8601 shape §7.2 documents:
    /// `T` separator, six fractional digits, and a zone suffix that follows the column
    /// type — `Z` for `timestamptz`, nothing for naive `timestamp`.
    fn wireFormat(self: VersionType) ?struct { prefix: []const u8, suffix: []const u8 } {
        return switch (self) {
            .timestamptz => .{
                .prefix = "to_char(",
                .suffix = " AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US') || 'Z'",
            },
            .timestamp_naive => .{
                .prefix = "to_char(",
                .suffix = ", 'YYYY-MM-DD\"T\"HH24:MI:SS.US')",
            },
            // An integer version has no notation question: it is already its own text.
            .integer, .other => null,
        };
    }

    /// The cast a raw parameter needs to be comparable with the stored column.
    fn castSuffix(self: VersionType) ?[]const u8 {
        return switch (self) {
            .timestamptz => "::timestamptz",
            .timestamp_naive => "::timestamp",
            .integer => "::bigint",
            .other => null,
        };
    }

    /// The SQL that caps a client's value at the database's clock plus the tolerance,
    /// as the two halves that wrap the parameter placeholder. Null when the type has no
    /// meaningful future.
    ///
    /// Split rather than formatted because the placeholder index is only known at
    /// runtime, and a format string must be comptime-known.
    fn clampExpr(self: VersionType) ?struct { prefix: []const u8, suffix: []const u8 } {
        return switch (self) {
            .timestamptz => .{
                .prefix = "LEAST(",
                .suffix = "::timestamptz, now() + interval '" ++
                    config.Sync.version_future_tolerance ++ "')",
            },
            .timestamp_naive => .{
                .prefix = "LEAST(",
                .suffix = "::timestamp, (now() AT TIME ZONE 'UTC') + interval '" ++
                    config.Sync.version_future_tolerance ++ "')",
            },
            // §10fj: a fresh row is one step ahead of nothing.
            .integer => .{ .prefix = "LEAST(", .suffix = "::bigint, 1)" },
            .other => null,
        };
    }
};

/// What a column's TEXT form has to look like, which is not the same question as what
/// the value is.
///
/// The bridge binds every parameter as text and lets PostgreSQL parse it with the
/// column's own input function — so a msgpack array destined for `text[]` must arrive
/// as `{a,b}` and the SAME array destined for `jsonb` must arrive as `["a","b"]`.
/// Those literals are not interchangeable, so the target type decides, and the value
/// alone cannot.
const ColKind = union(enum) {
    scalar,
    /// json / jsonb: any msgpack value serialises, objects included.
    json,
    /// A PostgreSQL array type: `{…}` literal, quoted per element.
    array,
    /// §10ex: bytea — a client's `bin` binds as the `\x…` hex text bytea's input reads.
    bytea,
    /// §10ex: PostGIS geometry/geography — a client's `bin` (EWKB) binds as bare hex,
    /// which the geometry input function reads as EWKB.
    geometry,
    /// §10fg: pgvector — a client's `bin` is the wire shape (little-endian, no header,
    /// see pgoutput.BinShape) and binds as the text form pgvector's input reads:
    /// `[1,2,3]`, `{1:0.5,3:2}/5` (1-based indices in the text form).
    vector,
    halfvec,
    sparsevec,
    /// §10fg: bit(n) — a client's `bin` is the packed bits; the text form is '0101',
    /// trimmed to the declared length (the payload), since bit(3) refuses eight bits.
    bit: i32,
};

/// Bytes as hex text, with an optional prefix — the text form PostgreSQL's bytea
/// (`\x…`) and geometry (bare EWKB hex) input functions read.
fn hexText(alloc: std.mem.Allocator, prefix: []const u8, bytes: []const u8) error{OutOfMemory}![:0]u8 {
    const digits = "0123456789abcdef";
    var out = try alloc.allocSentinel(u8, prefix.len + bytes.len * 2, 0);
    @memcpy(out[0..prefix.len], prefix);
    for (bytes, 0..) |b, i| {
        out[prefix.len + i * 2] = digits[b >> 4];
        out[prefix.len + i * 2 + 1] = digits[b & 0x0f];
    }
    return out;
}

/// §10fg: little-endian floats (f32 for `vector`, f16 for `halfvec`) as `[1,2.5,-3]`.
/// A blob whose length is not a whole number of elements is a client bug, refused by
/// the shape rather than read past its end.
fn vectorText(alloc: std.mem.Allocator, bytes: []const u8, comptime F: type) ![:0]u8 {
    const size = @sizeOf(F);
    if (bytes.len % size != 0) return error.InvalidVector;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try out.append(alloc, '[');
    var i: usize = 0;
    while (i < bytes.len) : (i += size) {
        if (i > 0) try out.append(alloc, ',');
        const bits = std.mem.readInt(@Int(.unsigned, size * 8), bytes[i..][0..size], .little);
        try out.print(alloc, "{d}", .{@as(F, @bitCast(bits))});
    }
    try out.append(alloc, ']');
    return out.toOwnedSliceSentinel(alloc, 0);
}

/// §10fg: the sparsevec wire shape (u32 dim, u32 nnz, indices, float32s) as pgvector's
/// `{i:v,...}/dim` — indices 1-based in the text form, 0-based on the wire.
fn sparsevecText(alloc: std.mem.Allocator, bytes: []const u8) ![:0]u8 {
    if (bytes.len < 8) return error.InvalidVector;
    const dim = std.mem.readInt(u32, bytes[0..4], .little);
    const nnz: usize = std.mem.readInt(u32, bytes[4..8], .little);
    if (bytes.len != 8 + nnz * 8) return error.InvalidVector;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    for (0..nnz) |k| {
        if (k > 0) try out.append(alloc, ',');
        const idx = std.mem.readInt(u32, bytes[8 + k * 4 ..][0..4], .little);
        const val: f32 = @bitCast(std.mem.readInt(u32, bytes[8 + nnz * 4 + k * 4 ..][0..4], .little));
        try out.print(alloc, "{d}:{d}", .{ idx + 1, val });
    }
    try out.print(alloc, "}}/{d}", .{dim});
    return out.toOwnedSliceSentinel(alloc, 0);
}

/// §10fg: packed bits (MSB first) as '0101…', trimmed to the column's declared length
/// when it has one — the wire pads bit(3) to a byte, and bit(3) refuses eight.
fn bitText(alloc: std.mem.Allocator, bytes: []const u8, nbits: i32) ![:0]u8 {
    const all = bytes.len * 8;
    const n: usize = if (nbits > 0 and @as(usize, @intCast(nbits)) < all) @intCast(nbits) else all;
    var out = try alloc.allocSentinel(u8, n, 0);
    for (0..n) |i| out[i] = if ((bytes[i / 8] >> @intCast(7 - (i % 8))) & 1 == 1) '1' else '0';
    return out;
}

test "§10fg: a client's vector blob binds as pgvector's text form" {
    const a = std.testing.allocator;
    const v = try vectorText(a, &[_]u8{ 0, 0, 0x80, 0x3f, 0, 0, 0x20, 0xc0 }, f32);
    defer a.free(v);
    try std.testing.expectEqualStrings("[1,-2.5]", v);
    const h = try vectorText(a, &[_]u8{ 0x00, 0x3e, 0x00, 0xbc }, f16);
    defer a.free(h);
    try std.testing.expectEqualStrings("[1.5,-1]", h);
    try std.testing.expectError(error.InvalidVector, vectorText(a, &[_]u8{ 1, 2, 3 }, f32));
    const s = try sparsevecText(a, &[_]u8{ 5, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0x3f });
    defer a.free(s);
    try std.testing.expectEqualStrings("{3:0.5}/5", s);
    const b = try bitText(a, &[_]u8{0xa5}, 8);
    defer a.free(b);
    try std.testing.expectEqualStrings("10100101", b);
    const b3 = try bitText(a, &[_]u8{0xa0}, 3);
    defer a.free(b3);
    try std.testing.expectEqualStrings("101", b3);
}

/// A msgpack payload as JSON, for a json/jsonb column.
fn writeJsonPayload(
    alloc: std.mem.Allocator,
    out: *std.ArrayList(u8),
    p: @import("msgpack").Payload,
) error{OutOfMemory}!void {
    switch (p) {
        .nil => try out.appendSlice(alloc, "null"),
        .bool => |b| try out.appendSlice(alloc, if (b) "true" else "false"),
        .int => |i| try out.print(alloc, "{d}", .{i}),
        .uint => |u| try out.print(alloc, "{d}", .{u}),
        .float => |f| try out.print(alloc, "{d}", .{f}),
        .str => |v| try writeJsonString(alloc, out, v.value()),
        .bin => |v| try writeJsonString(alloc, out, v.value()),
        .arr => |items| {
            try out.append(alloc, '[');
            for (items, 0..) |item, i| {
                if (i > 0) try out.append(alloc, ',');
                try writeJsonPayload(alloc, out, item);
            }
            try out.append(alloc, ']');
        },
        .map => |m| {
            try out.append(alloc, '{');
            var it = m.map.iterator();
            var first = true;
            while (it.next()) |e| {
                if (e.key_ptr.* != .str) continue; // a non-string key has no JSON form
                if (!first) try out.append(alloc, ',');
                first = false;
                try writeJsonString(alloc, out, e.key_ptr.str.value());
                try out.append(alloc, ':');
                try writeJsonPayload(alloc, out, e.value_ptr.*);
            }
            try out.append(alloc, '}');
        },
        else => try out.appendSlice(alloc, "null"),
    }
}

fn writeJsonString(alloc: std.mem.Allocator, out: *std.ArrayList(u8), v: []const u8) error{OutOfMemory}!void {
    try out.append(alloc, '"');
    for (v) |ch| switch (ch) {
        '"' => try out.appendSlice(alloc, "\\\""),
        '\\' => try out.appendSlice(alloc, "\\\\"),
        '\n' => try out.appendSlice(alloc, "\\n"),
        '\r' => try out.appendSlice(alloc, "\\r"),
        '\t' => try out.appendSlice(alloc, "\\t"),
        else => if (ch < 0x20) try out.print(alloc, "\\u{x:0>4}", .{ch}) else try out.append(alloc, ch),
    };
    try out.append(alloc, '"');
}

/// A msgpack array as a PostgreSQL array literal: `{a,b}`, nesting as `{{1,2}}`.
///
/// ⚠️ Every element is DOUBLE-QUOTED unless it is NULL. That is not laziness — an
/// unquoted element ends at a comma or a brace, so a string containing `,` `{` `}` `"`
/// `\` or leading whitespace would silently split into several elements or corrupt the
/// literal. Quoting always is both correct and shorter than deciding when to.
fn writeArrayLiteral(
    alloc: std.mem.Allocator,
    out: *std.ArrayList(u8),
    p: @import("msgpack").Payload,
) error{OutOfMemory}!void {
    switch (p) {
        .arr => |items| {
            try out.append(alloc, '{');
            for (items, 0..) |item, i| {
                if (i > 0) try out.append(alloc, ',');
                try writeArrayLiteral(alloc, out, item);
            }
            try out.append(alloc, '}');
        },
        .nil => try out.appendSlice(alloc, "NULL"), // unquoted: quoted is the STRING "NULL"
        .bool => |b| try out.appendSlice(alloc, if (b) "\"t\"" else "\"f\""),
        .int => |i| try out.print(alloc, "\"{d}\"", .{i}),
        .uint => |u| try out.print(alloc, "\"{d}\"", .{u}),
        .float => |f| try out.print(alloc, "\"{d}\"", .{f}),
        .str => |v| try writeArrayElement(alloc, out, v.value()),
        .bin => |v| try writeArrayElement(alloc, out, v.value()),
        else => try out.appendSlice(alloc, "NULL"),
    }
}

fn writeArrayElement(alloc: std.mem.Allocator, out: *std.ArrayList(u8), v: []const u8) error{OutOfMemory}!void {
    try out.append(alloc, '"');
    for (v) |ch| switch (ch) {
        '"' => try out.appendSlice(alloc, "\\\""),
        '\\' => try out.appendSlice(alloc, "\\\\"),
        else => try out.append(alloc, ch),
    };
    try out.append(alloc, '"');
}

const TableMeta = struct {
    /// Primary key columns in key order — the `ON CONFLICT` target.
    pk_cols: [][]const u8,
    /// Every column, so a payload naming something else can be rejected before SQL.
    columns: [][]const u8,
    /// Parallel to `columns`: how each one's text form must be shaped. Read from the
    /// catalog with everything else, so it is re-read on a DDL epoch change like the
    /// rest of this struct.
    col_kinds: []ColKind,
    /// The column compared for last-write-wins.
    version_col: []const u8,
    /// Optional catalogue `tiebreak_col`: where the winning writer's id is stored, so
    /// equal versions can be broken instead of rejected. Null means no tiebreak — a tie
    /// is refused, which is the safe default and the behaviour before this existed.
    client_col: ?[]const u8 = null,
    /// The tombstone column, when the table has one. Null means a delete is physical.
    tombstone_col: ?[]const u8,
    /// What the version column actually is, read from the catalog. Decides whether a
    /// future-dated version can be clamped — an integer version has no future.
    version_type: VersionType = .other,
    /// The catalog epoch these facts were read at. Not equal to the current epoch means
    /// DDL has crossed the replication stream since, so they are re-read rather than
    /// trusted. See `catalog_epoch.zig`.
    epoch: u64 = 0,
    /// The columns the publication carries, when that is fewer than the table's: a
    /// `zebridge_enable(columns => …)` list. Null means every column travels. A client
    /// may write only what it can see — a column kept off the replicas is the server's
    /// alone, and the write path refuses it like an unknown one.
    published: ?[][]const u8 = null,

    fn deinit(self: *TableMeta, allocator: std.mem.Allocator) void {
        for (self.pk_cols) |col| allocator.free(col);
        allocator.free(self.pk_cols);
        for (self.columns) |col| allocator.free(col);
        allocator.free(self.columns);
        allocator.free(self.col_kinds);
        allocator.free(self.version_col);
        if (self.client_col) |cc| allocator.free(cc);
        if (self.tombstone_col) |t| allocator.free(t);
        if (self.published) |list| {
            for (list) |col| allocator.free(col);
            allocator.free(list);
        }
    }

    /// A column a client may set: one of the table's, and one the publication carries.
    fn clientWritable(self: *const TableMeta, name: []const u8) bool {
        if (!self.hasColumn(name)) return false;
        const list = self.published orelse return true;
        for (list) |col| {
            if (std.mem.eql(u8, col, name)) return true;
        }
        return false;
    }

    /// The kind of `name`, or `.scalar` when the column is unknown — an unknown column
    /// is rejected elsewhere, and guessing `.scalar` here keeps that the single place
    /// that decides it.
    fn kindOf(self: *const TableMeta, name: []const u8) ColKind {
        for (self.columns, 0..) |col, i| {
            if (std.mem.eql(u8, col, name)) return self.col_kinds[i];
        }
        return .scalar;
    }

    fn hasColumn(self: *const TableMeta, name: []const u8) bool {
        for (self.columns) |col| {
            if (std.mem.eql(u8, col, name)) return true;
        }
        return false;
    }

    fn isPk(self: *const TableMeta, name: []const u8) bool {
        for (self.pk_cols) |col| {
            if (std.mem.eql(u8, col, name)) return true;
        }
        return false;
    }
};

/// Append a quoted SQL identifier, doubling any embedded `"`.
///
/// Every identifier reaching SQL passes through here. The names themselves come from the
/// catalog, so the escaping is belt-and-braces rather than the primary defence — but it
/// is what makes that claim checkable in one place.
fn appendIdent(out: *std.ArrayList(u8), alloc: std.mem.Allocator, ident: []const u8) !void {
    try out.append(alloc, '"');
    for (ident) |ch| {
        if (ch == '"') try out.append(alloc, '"');
        try out.append(alloc, ch);
    }
    try out.append(alloc, '"');
}

/// The clock of ack renewals and of the lanes' wait and busy times: monotonic, so a wall
/// clock set back does not stop renewals (a step over ack wait − a third of it would
/// redeliver every held write), and counting suspended time, as the server's ack deadline does.
const ingress_clock: std.Io.Clock = .boot;

/// One mutation, as parsed from its subject and payload.
/// A lane's inbox: the messages the `Dispatcher` routed to it, in stream order. Bounded in
/// COUNT only — a queue's depth says nothing about time: one message behind a held
/// application transaction waits as long as that transaction does. What keeps a waiting
/// message from being redelivered is `renew` (an in-progress ack every third of the ack
/// wait), which covers what is queued here and the batch the lane is executing; the
/// Dispatcher calls it, so a lane blocked in PostgreSQL still has its deadlines extended.
///
/// Ownership: a message is the Dispatcher's until `tryPush` took it, the lane's once
/// `popBatch` returned it (the lane frees it after `endBatch`); in between it belongs to
/// the queue, and `leave` releases it unacked when the lane leaves early.
pub const LaneQueue = struct {
    pub const capacity = 2 * config.Nats.mutation_pull_batch;
    /// `since_ms` moves at each renewal; `at_ms` is when the message was queued.
    const Entry = struct { msg: *nats.JetStreamMessage, since_ms: i64, at_ms: i64 };

    io: std.Io,
    /// This lane's number in `ingress_stats` (set before the lane starts).
    index: usize = 0,
    mutex: std.Io.Mutex = .init,
    not_empty: std.Io.Condition = .init,
    not_full: std.Io.Condition = .init,
    ring: [capacity]Entry = undefined,
    head: usize = 0,
    len: usize = 0,
    /// Set by the Dispatcher at a stop, or by the lane when it leaves: no more pushes.
    closed: bool = false,
    /// Set by the lane as it leaves: nothing will be acked through this lane any more.
    finished: bool = false,
    /// The batch the lane is applying right now (its own buffer; cleared by `endBatch`
    /// BEFORE the messages are freed, so a renewal never touches a freed message).
    executing: []const *nats.JetStreamMessage = &.{},
    executing_since_ms: i64 = 0,
    batch_start_ms: i64 = 0,

    fn nowMs(self: *LaneQueue) i64 {
        return ingress_clock.now(self.io).toMilliseconds();
    }

    /// Queues as many of `msgs` as fit, in order, without waiting: the count taken.
    /// `Closed` when the lane is gone (nothing was taken).
    pub fn tryPush(self: *LaneQueue, msgs: []const *nats.JetStreamMessage) error{Closed}!usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.closed) return error.Closed;
        const now = self.nowMs();
        const n = @min(msgs.len, capacity - self.len);
        for (msgs[0..n]) |m| {
            self.ring[(self.head + self.len) % capacity] = .{ .msg = m, .since_ms = now, .at_ms = now };
            self.len += 1;
        }
        if (n > 0) self.not_empty.broadcast(self.io);
        return n;
    }

    /// Up to `out.len` messages, waiting at most `timeout` for the first; 0 on a timeout
    /// or when the queue is closed and empty. What is returned is `executing` until
    /// `endBatch`.
    pub fn popBatch(self: *LaneQueue, out: []*nats.JetStreamMessage, timeout: std.Io.Timeout) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.len == 0 and !self.closed) self.not_empty.waitTimeout(self.io, &self.mutex, timeout) catch {};
        const n = @min(self.len, out.len);
        const now = self.nowMs();
        var waited_ms: i64 = 0;
        for (out[0..n]) |*slot| {
            slot.* = self.ring[self.head].msg;
            waited_ms += now - self.ring[self.head].at_ms;
            self.head = (self.head + 1) % capacity;
        }
        self.len -= n;
        if (n > 0) {
            self.executing = out[0..n];
            self.executing_since_ms = now;
            self.batch_start_ms = now;
            self.not_full.broadcast(self.io);
            ingress_stats.noteBatch(self.index, n, @intCast(@max(0, waited_ms)));
        }
        return n;
    }

    /// The lane is done with the batch `popBatch` returned; call before freeing it.
    pub fn endBatch(self: *LaneQueue) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.executing.len > 0) ingress_stats.noteBusy(self.index, @intCast(@max(0, self.nowMs() - self.batch_start_ms)));
        self.executing = &.{};
    }

    /// Extends the ack deadline of every queued message that has waited `after_ms` or
    /// longer since its last extension, and of the executing batch likewise: the count.
    pub fn renew(self: *LaneQueue, after_ms: i64) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const now = self.nowMs();
        var n: usize = 0;
        for (0..self.len) |i| {
            const e = &self.ring[(self.head + i) % capacity];
            if (now - e.since_ms < after_ms) continue;
            e.msg.inProgress() catch {};
            e.since_ms = now;
            n += 1;
        }
        if (self.executing.len > 0 and now - self.executing_since_ms >= after_ms) {
            for (self.executing) |m| if (!m.acked.load(.acquire)) {
                m.inProgress() catch {};
                n += 1;
            };
            self.executing_since_ms = now;
        }
        return n;
    }

    /// The Dispatcher, with nowhere to put a message for this lane: waits for a pop.
    pub fn waitSpace(self: *LaneQueue, timeout: std.Io.Timeout) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.len == capacity and !self.closed) self.not_full.waitTimeout(self.io, &self.mutex, timeout) catch {};
    }

    /// No more pushes; a waiting pop returns what is left, then 0.
    pub fn close(self: *LaneQueue) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.closed = true;
        self.not_empty.broadcast(self.io);
        self.not_full.broadcast(self.io);
    }

    /// The lane's last word: closed, and nothing more will be acked through it.
    pub fn finish(self: *LaneQueue) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.closed = true;
        self.finished = true;
        self.not_empty.broadcast(self.io);
        self.not_full.broadcast(self.io);
    }

    /// The lane's exit: closed, what is queued freed without an ack (redelivered after its ack
    /// wait, at the head of the next boot's pull, §10eb), finished — under one lock: a queue
    /// closed only after the drain took a push in between that was neither freed nor acked. The count.
    pub fn leave(self: *LaneQueue) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.closed = true;
        self.finished = true;
        const n = self.freeQueued();
        self.not_empty.broadcast(self.io);
        self.not_full.broadcast(self.io);
        return n;
    }

    fn freeQueued(self: *LaneQueue) usize {
        const n = self.len;
        for (0..self.len) |i| self.ring[(self.head + i) % capacity].msg.deinit();
        self.len = 0;
        return n;
    }

    pub fn isClosed(self: *LaneQueue) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.closed;
    }

    pub fn isFinished(self: *LaneQueue) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.finished;
    }

    pub fn depth(self: *LaneQueue) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.len;
    }
};

/// The lane for a message: one lane per (principal, client), so a client's writes are
/// applied in stream order by one PostgreSQL session and an ordered write finds its
/// predecessor in its own batch or already committed — parking is for the exceptions
/// (a refused or rate-limited predecessor), not the rule. The client is the fourth
/// token of a `zb1-` message ID, already escaped (no literal `-`); a legacy ID hashes
/// by principal alone. What cannot be routed goes to lane 0, which refuses it as before.
pub fn routeLane(subject: []const u8, id: ?[]const u8, prefix: []const u8, leaf_prefix: []const u8, lanes: usize) usize {
    if (lanes <= 1) return 0;
    const parsed = admission.route(subject, prefix, leaf_prefix) catch return 0;
    var h = std.hash.Wyhash.init(0);
    h.update(parsed.principal);
    h.update(&.{0});
    if (id) |i| if (std.mem.startsWith(u8, i, "zb1-")) {
        var tokens = std.mem.splitScalar(u8, i, '-');
        _ = tokens.next(); // zb1
        _ = tokens.next(); // t<ms>
        _ = tokens.next(); // operation
        if (tokens.next()) |client| h.update(client);
    };
    return @intCast(h.final() % lanes);
}

/// The one puller (§10cs, revised): fetches the durable `bridge_mutations_worker` and
/// routes every fresh ORDERED delivery to its client's lane (`routeLane`); unordered ones
/// go in whole chunks to the lane with the most room (`spread`). Lanes used to pull the durable
/// themselves and JetStream spread one client's writes over all of them, so with the
/// ordered envelope 97–99% of a backlog's writes found their predecessor in flight in
/// another lane and parked; ingress then ran at the park sweep's rate (measured: 100
/// clients, 8 lanes, 14.2k → 108 writes/s). Owns the NATS connection the messages are
/// acked through, the §10eb boot wait, the §10ec stop drain and the ack renewals.
///
/// Distribution never blocks on one lane: what a full lane cannot take waits in that lane's
/// pending buffer here, in order, while every other lane is served. The one limit is the
/// Dispatcher's own memory: with `budget` writes pending in all (a stream dominated by one
/// held client), it stops pulling until a lane takes something, and then no client gets
/// anything new. Unrelated clients that share the held client's lane wait with it (fixed
/// hashing); per-client scheduling can follow if that collision proves costly.
///
/// Affinity covers FRESH deliveries only. A parked write is released by whichever lane the
/// sweep elects (`sweepParked`): that path is protected by the receipts and the durable
/// predecessor check, not by routing, and so are reordered arrivals, retries, crashes and
/// a second bridge on the same database. Routing makes parking rare; it does not replace
/// the checks.
pub const Dispatcher = struct {
    const Pending = struct { msg: *nats.JetStreamMessage, since_ms: i64 };
    /// Pending writes in all, over every lane, before the puller pauses.
    pub fn budget(lanes: usize) usize {
        return lanes * LaneQueue.capacity;
    }
    /// An ack deadline is extended once it has waited this long: a third of the ack wait,
    /// so two renewals can be lost before a message is redelivered.
    const renew_after_ms: i64 = @intCast(config.Nats.mutation_ack_wait_ns / std.time.ns_per_ms / 3);

    allocator: std.mem.Allocator,
    endpoint: config.Nats.Endpoint,
    endpoint_topology: *const Topology.Topology,
    io: std.Io,
    should_stop: *std.atomic.Value(bool),
    lanes: []const *MutationListener,
    /// Ordered writes, per lane by routing key.
    pending: []std.ArrayList(Pending),
    /// Unordered writes: no lane of their own, handed out in chunks to whichever lane
    /// has the most room (`spread`).
    spill: std.ArrayList(Pending) = .empty,
    /// Where `spread`'s tie-break starts: lanes of equal depth take chunks in turn.
    cursor: usize = 0,
    /// The spill is served before the ordered writes at the next flush (`flush`).
    spill_turn: bool = false,
    /// Scratch for `ordered_ingress.wantsAffinity`, reset per message.
    scratch: std.heap.ArenaAllocator,
    /// Spill + every lane's pending.
    pending_total: usize = 0,
    last_renew_ms: i64 = 0,
    /// The bridge's startup-fault flag (its exit code), raised by `fail`.
    boot_fatal: ?*std.atomic.Value(bool) = null,
    thread: ?std.Thread = null,

    pub fn init(allocator: std.mem.Allocator, endpoint: config.Nats.Endpoint, topology: *const Topology.Topology, io: std.Io, should_stop: *std.atomic.Value(bool), lanes: []const *MutationListener) !*Dispatcher {
        // A lane waits on its queue until it is closed: a Dispatcher that never comes up must
        // close them, or the lanes' join never returns (as in `start`).
        errdefer for (lanes) |lane| lane.queue.close();
        const self = try allocator.create(Dispatcher);
        errdefer allocator.destroy(self);
        const pending = try allocator.alloc(std.ArrayList(Pending), lanes.len);
        for (pending) |*p| p.* = .empty;
        self.* = .{ .allocator = allocator, .endpoint = endpoint, .endpoint_topology = topology, .io = io, .should_stop = should_stop, .lanes = lanes, .pending = pending, .scratch = .init(allocator) };
        return self;
    }

    pub fn deinit(self: *Dispatcher) void {
        self.scratch.deinit();
        self.spill.deinit(self.allocator);
        for (self.pending) |*p| p.deinit(self.allocator);
        self.allocator.free(self.pending);
        self.allocator.destroy(self);
    }

    pub fn start(self: *Dispatcher) !void {
        self.thread = std.Thread.spawn(.{}, run, .{self}) catch |err| {
            self.closeLanes(); // a lane waits on its queue until it is closed
            return err;
        };
    }

    pub fn join(self: *Dispatcher) void {
        if (self.thread) |th| th.join();
    }

    fn closeLanes(self: *Dispatcher) void {
        for (self.lanes) |lane| lane.queue.close();
    }

    fn nowMs(self: *Dispatcher) i64 {
        return ingress_clock.now(self.io).toMilliseconds();
    }

    /// Fresh deliveries: an ordered write (or a malformed one, which its lane refuses) into
    /// its lane's pending buffer by routing key; an unordered write into the spill. Affinity
    /// is the price of the ordering promise — one client's writes in one session — and an
    /// unordered write never asked for it (measured: one client over 8 lanes, 11.4k →
    /// 3.0k writes/s when every write had it). Its row conflicts are settled by version,
    /// as they were before ordering existed.
    fn absorb(self: *Dispatcher, messages: []const *nats.JetStreamMessage) void {
        const prefix = self.endpoint_topology.subject_mutations_prefix;
        const leaf = self.endpoint_topology.leaf_prefix;
        const now = self.nowMs();
        const t0 = std.Io.Clock.awake.now(self.io);
        var ordered: usize = 0;
        for (messages) |m| {
            const id = MutationListener.msgIdOf(m);
            const list = if (self.lanes.len <= 1) &self.pending[0] else blk: {
                defer _ = self.scratch.reset(.retain_capacity);
                if (!ordered_ingress.wantsAffinity(self.scratch.allocator(), m.msg.data, id orelse "")) break :blk &self.spill;
                ordered += 1;
                const subject = admission.originalSubject(m.msg, prefix, leaf) catch "";
                break :blk &self.pending[routeLane(subject, id, prefix, leaf, self.lanes.len)];
            };
            list.append(self.allocator, .{ .msg = m, .since_ms = now }) catch {
                m.deinit(); // unacked: redelivered after its ack wait
                continue;
            };
            self.pending_total += 1;
        }
        const elapsed = t0.durationTo(std.Io.Clock.awake.now(self.io));
        ingress_stats.noteRouted(ordered, if (self.lanes.len <= 1) 0 else messages.len - ordered, @intCast(@max(0, elapsed.toNanoseconds())));
        _ = ingress_stats.fetched.fetchAdd(messages.len, .monotonic);
    }

    /// The spill, in chunks of up to one pull batch, each to the lane with the shallowest
    /// queue (ties in turn from `cursor`), so a lane is handed a batch it can apply in one
    /// transaction rather than a trickle. Depth is the one signal: a lane held in a long
    /// transaction with an empty queue still looks free, and takes a chunk that then waits
    /// behind it (renewed, not redelivered).
    /// shortcut: depth ignores the executing batch, upgrade to "depth + executing" if a
    /// held lane proves to swallow unordered chunks in the benchmarks.
    fn spread(self: *Dispatcher) usize {
        var total: usize = 0;
        while (self.spill.items.len > 0) {
            var best: ?usize = null;
            var best_depth: usize = LaneQueue.capacity;
            for (0..self.lanes.len) |i| {
                const k = (self.cursor + i) % self.lanes.len;
                const d = self.lanes[k].queue.depth();
                if (d < best_depth) {
                    best = k;
                    best_depth = d;
                }
            }
            const k = best orelse return total; // every lane is full
            var group: [config.Nats.mutation_pull_batch]*nats.JetStreamMessage = undefined;
            const want = @min(self.spill.items.len, group.len);
            for (self.spill.items[0..want], 0..) |e, i| group[i] = e.msg;
            const taken = self.lanes[k].queue.tryPush(group[0..want]) catch {
                self.laneLost(k);
                return total; // what is left is freed at the stop
            };
            self.spill.replaceRangeAssumeCapacity(0, taken, &.{});
            self.pending_total -= taken;
            total += taken;
            self.cursor = (k + 1) % self.lanes.len;
            if (taken == 0) return total;
        }
        return total;
    }

    fn laneLost(self: *Dispatcher, k: usize) void {
        if (self.should_stop.load(.seq_cst)) return;
        log.err("🔴 ingress lane {d} stopped while writes were routed to it: stopping the bridge (they are redelivered at the next boot)", .{k});
        self.should_stop.store(true, .seq_cst);
    }

    /// Every lane gets what it has room for, in order; a lane that left takes the bridge
    /// down with it (its principals would otherwise never be served again).
    fn flush(self: *Dispatcher) void {
        // Bounded service: ordered writes first, except that once they have taken room
        // while unordered writes waited, the next room any lane frees goes to the spill.
        // Ordered-first alone starves the spill under sustained ordered load on every lane
        // (each slot a pop frees is refilled from that lane's pending before `spread` runs).
        if (self.spill_turn) {
            if (self.spread() > 0) self.spill_turn = false;
            _ = self.pushOrdered();
        } else if (self.pushOrdered() > 0 and self.spill.items.len > 0) {
            self.spill_turn = true;
        } else _ = self.spread();
        for (self.lanes, 0..) |lane, k| ingress_stats.noteQueued(k, lane.queue.depth());
        ingress_stats.notePending(self.pending_total);
    }

    /// Each lane's pending ordered writes, as far as its queue has room: the count taken.
    fn pushOrdered(self: *Dispatcher) usize {
        var total: usize = 0;
        for (self.lanes, self.pending, 0..) |lane, *p, k| {
            if (p.items.len > 0) {
                var group: [LaneQueue.capacity]*nats.JetStreamMessage = undefined;
                const want = @min(p.items.len, group.len);
                for (p.items[0..want], 0..) |e, i| group[i] = e.msg;
                const taken = lane.queue.tryPush(group[0..want]) catch {
                    self.laneLost(k);
                    for (p.items) |e| e.msg.deinit();
                    self.pending_total -= p.items.len;
                    p.clearRetainingCapacity();
                    continue;
                };
                p.replaceRangeAssumeCapacity(0, taken, &.{});
                self.pending_total -= taken;
                total += taken;
            }
        }
        return total;
    }

    /// Once a second: the ack deadlines of what has waited a third of the ack wait,
    /// pending here, queued in a lane or executing in one.
    fn renewIfDue(self: *Dispatcher) void {
        const now = self.nowMs();
        if (now - self.last_renew_ms < 1000) return;
        self.last_renew_ms = now;
        var n: usize = 0;
        for (self.pending) |*p| n += renewList(p, now);
        n += renewList(&self.spill, now);
        for (self.lanes) |lane| n += lane.queue.renew(renew_after_ms);
        if (n > 0) _ = ingress_stats.renewals.fetchAdd(n, .monotonic);
    }

    fn renewList(list: *std.ArrayList(Pending), now: i64) usize {
        var n: usize = 0;
        for (list.items) |*e| if (now - e.since_ms >= renew_after_ms) {
            e.msg.inProgress() catch {};
            e.since_ms = now;
            n += 1;
        };
        return n;
    }

    fn lanesFinished(self: *Dispatcher) bool {
        for (self.lanes) |lane| if (!lane.queue.isFinished()) return false;
        return true;
    }

    /// How long a fetch may wait: the normal pull when nothing is held, and a short one
    /// while fetched writes wait for a lane. A fetch the server cannot answer (the consumer
    /// at its max_ack_pending) blocks for its whole timeout, and a dispatcher blocked
    /// there refills no queue: measured, one ordered client on 8 lanes left its lane
    /// idle ~1.2 s of 3.1 s, against ~0.6 s of 2.4 s on 1 lane. Never `.none`: nats.zig
    /// sends no `expires` then, and the fetch waits forever.
    const fetch_ms = 500;
    const held_fetch_ms = 10;

    /// One turn of the pull loop: hand out what is held, then at most one bounded wait
    /// (for room, or a fetch). `consumer` is the pull subscription (a fake in tests).
    fn step(self: *Dispatcher, consumer: anytype) void {
        self.flush();
        self.renewIfDue();
        if (self.pending_total >= budget(self.lanes.len)) {
            _ = ingress_stats.budget_waits.fetchAdd(1, .monotonic);
            self.waitRoom(100);
            return;
        }
        const held = self.pending_total > 0;
        if (held and !self.hasRoom()) {
            // Every queue a held write may go to is full: wait for a pop, not in a loop.
            self.waitRoom(held_fetch_ms);
            if (self.hasRoom()) return; // the next turn's flush takes it
        }
        _ = ingress_stats.fetches.fetchAdd(1, .monotonic);
        if (held) _ = ingress_stats.fetches_held.fetchAdd(1, .monotonic);
        const ms: i64 = if (held) held_fetch_ms else fetch_ms;
        // ⚠️ Status frames (408, 409, idle heartbeats) are handled by the library now
        // — it recognises them and does not surface them as messages.
        var batch = consumer.fetch(config.Nats.mutation_pull_batch, .{ .duration = .{ .raw = .fromMilliseconds(ms), .clock = .awake } }) catch return;
        // The messages are the lanes' to free; only the array is ours.
        defer batch.allocator.free(batch.messages);
        if (batch.messages.len == 0) {
            // Idle: the fetch waited out its expiry; a pause before the next, as the
            // lanes used to (a pull loop with no pause capped ingress at ~10 writes/s).
            // Not while writes are held: their lane may have room by now.
            if (!held) utils.sleep(config.Nats.mutation_pull_idle_ms * std.time.ns_per_ms);
            return;
        }
        self.absorb(batch.messages);
    }

    /// A held write could be pushed now: its lane (ordered) or any lane (the spill) has room.
    fn hasRoom(self: *Dispatcher) bool {
        for (self.lanes, self.pending) |lane, p| if (p.items.len > 0 and lane.queue.depth() < LaneQueue.capacity) return true;
        if (self.spill.items.len > 0) for (self.lanes) |lane| if (lane.queue.depth() < LaneQueue.capacity) return true;
        return false;
    }

    /// Waits up to `ms` for a pop in the first lane holding work (the spill: the cursor's).
    fn waitRoom(self: *Dispatcher, ms: i64) void {
        const t = std.Io.Timeout{ .duration = .{ .raw = .fromMilliseconds(ms), .clock = .awake } };
        for (self.lanes, self.pending) |lane, p| {
            if (p.items.len > 0) return lane.queue.waitSpace(t);
        }
        self.lanes[self.cursor].queue.waitSpace(t);
    }

    fn run(self: *Dispatcher) void {
        defer log.info("🛑 Mutation dispatcher stopped", .{});
        // Whatever ends this thread, the lanes must not wait for a push that never comes —
        // and a bridge whose ingress is gone must not look alive to its supervisor.
        defer self.closeLanes();
        errdefer self.should_stop.store(true, .seq_cst);

        // Pull, not push: the bridge fetches when it is ready, so a burst cannot outrun
        // the PostgreSQL apply loop, and the position lives in the durable so a restart
        // resumes where it stopped.
        var conn_nats = nats.Connection.init(self.allocator, self.io, .{
            .user = self.endpoint.user,
            .password = self.endpoint.pass,
            .nkey_seed = self.endpoint.seed,
            .user_creds = self.endpoint.creds,
            .tls = nats_endpoint.tlsOptions(self.endpoint),
            .ping_interval = config.Nats.ping_interval,
        });
        // The lanes ack through this connection: it closes only after the last lane has
        // finished (the wait at the end of this function), never on an early return.
        defer conn_nats.deinit();
        const url = self.endpoint.dialUrl(self.allocator) catch |err| return self.fail(err);
        defer self.allocator.free(url);
        conn_nats.connect(url) catch |err| return self.fail(err);
        var js = nats.JetStream.init(&conn_nats, .{ .domain = self.endpoint.js_domain });

        // An existing durable at the old default is raised in place first, or the subscribe
        // below would find a mismatch (it checks every field it asks for).
        ack_limit.ensure(js, self.allocator, self.endpoint_topology.stream_mutations, "bridge_mutations_worker") catch |err| return self.fail(err);
        // §10eb: the previous instance may have died with writes in flight — fetched,
        // applied or not, never acked. JetStream redelivers those only when their ack
        // wait expires, while NEWER messages flow to this instance at once: a DELETE
        // landed before the UPDATE of the same row that preceded it on the stream
        // (measured under the wasp: row_deleted for a write published 260 ms before
        // the delete). Per-row order across a crash holds only if the in-flight ones
        // are redelivered FIRST, so they are asked back before the first pull
        // (`ack_limit.giveBack`, before the subscribe, which compares the ack wait);
        // if NATS refuses, wait one ack wait, as before.
        {
            const pending: usize = if (js.getConsumerInfo(self.endpoint_topology.stream_mutations, "bridge_mutations_worker")) |ci| blk: {
                var info = ci;
                defer info.deinit();
                break :blk info.value.num_ack_pending;
            } else |_| 0;
            const given = ack_limit.giveBack(js, self.allocator, self.endpoint_topology.stream_mutations, "bridge_mutations_worker", pending > 0) catch |err| return self.fail(err);
            if (given) {
                log.info("Mutation dispatcher: {d} write(s) were in flight when the previous instance stopped — given back at once, judged before anything newer (§10eb)", .{pending});
            } else if (pending > 0) {
                const wait_ms = config.Nats.mutation_ack_wait_ns / std.time.ns_per_ms + 500;
                log.info("Mutation dispatcher: {d} write(s) were in flight when the previous instance stopped — waiting {d} ms for their redelivery, so they are judged before anything newer (§10eb)", .{ pending, wait_ms });
                var slept: u64 = 0;
                while (slept < wait_ms and !self.should_stop.load(.seq_cst)) : (slept += 100) utils.sleep(100 * std.time.ns_per_ms);
            }
        }

        // `.stream` given explicitly rather than derived from the subject: grammar.json
        // names it, and the lookup path allocates a name the subscription then owns (see
        // nats.zig/NOTES.md #1).
        const consumer = js.pullSubscribe(
            self.endpoint_topology.mutations_subject_wildcard,
            "bridge_mutations_worker",
            .{
                .stream = self.endpoint_topology.stream_mutations,
                .config = .{
                    .ack_policy = .explicit,
                    .deliver_policy = .all,
                    // The server-side half of the poison-pill guard: even a failure the
                    // bridge wrongly classifies as retryable stops after this many
                    // attempts.
                    .max_deliver = config.Nats.mutation_max_deliver,
                    .ack_wait = config.Nats.mutation_ack_wait_ns,
                    .max_ack_pending = config.Nats.mutation_max_ack_pending,
                    .filter_subject = self.endpoint_topology.mutations_subject_wildcard,
                },
            },
        ) catch |err| return self.fail(err);
        defer consumer.deinit();

        log.info("Mutation dispatcher: pulling for {d} lane(s), routed by principal and client; up to {d} write(s) pending", .{ self.lanes.len, budget(self.lanes.len) });
        while (!self.should_stop.load(.seq_cst)) self.step(consumer);

        // §10ec: a clean stop leaves nothing in flight. The batch in hand is queued
        // and judged by its lane; what can remain is the last PULL REQUEST, still parked
        // at the server for up to its expiry after a fetch returned early — writes
        // published into that window are delivered to a subscription nobody reads,
        // and count as in flight until their ack wait runs out (two of them, measured
        // under the wasp at 15 writes/s). So: NO new pull (a new one would park in
        // turn — "until a pull comes back empty" never ends under a steady writer),
        // and read the inbox for what the parked request still delivers, until it
        // has been silent for longer than that request can live. A crash (kill -9)
        // still leaves in-flight writes; the boot drain (§10eb) covers that.
        var judged: usize = 0;
        const quiet = std.Io.Timeout{ .duration = .{ .raw = .fromMilliseconds(600), .clock = .awake } };
        while (consumer.nextDelivered(quiet) catch null) |jm| {
            self.absorb(&.{jm});
            judged += 1;
        }
        if (judged > 0) log.info("Mutation listener: stopping — {d} write(s) the parked pull still delivered, judged before exit (§10ec)", .{judged});
        // What fits in the lanes' queues is judged before they stop; what does not is left
        // unacked for the next boot (§10eb) rather than waited for behind a held transaction.
        self.flush();
        if (self.pending_total > 0) {
            log.info("Mutation dispatcher: stopping — {d} fetched write(s) left for the next boot (§10eb)", .{self.pending_total});
            _ = ingress_stats.dropped_at_stop.fetchAdd(self.pending_total, .monotonic);
            for (self.pending) |*p| {
                for (p.items) |e| e.msg.deinit();
                p.clearRetainingCapacity();
            }
            for (self.spill.items) |e| e.msg.deinit();
            self.spill.clearRetainingCapacity();
            self.pending_total = 0;
        }
        self.closeLanes();
        // The lanes drain their queues and ack through this connection: stay, renewing
        // their deadlines, until the last has finished.
        while (!self.lanesFinished()) {
            self.renewIfDue();
            utils.sleep(200 * std.time.ns_per_ms);
        }
    }

    /// Only startup paths fail (connect, subscribe, the ack limit): a fault of configuration,
    /// which must not exit 0 like a requested stop.
    fn fail(self: *Dispatcher, err: anyerror) void {
        log.err("🔴 Mutation dispatcher: cannot pull mutations ({s}) — stopping the bridge", .{@errorName(err)});
        if (self.boot_fatal) |f| f.store(true, .release);
        self.should_stop.store(true, .seq_cst);
    }
};

const Mutation = struct {
    principal: []const u8,
    table: []const u8,
    operation: Operation,

    const Operation = enum { insert, update, delete };
};

pub const MutationListener = struct {
    allocator: std.mem.Allocator,
    thread: ?std.Thread = null,
    /// The one connection description every component shares. Held by pointer, like the
    /// snapshot listener does: this used to copy `pg_host`/`pg_port`/… out of
    /// RuntimeConfig and rebuild a conninfo string by hand, which silently ignored
    /// `DATABASE_READER_URL` (kept in `PgConf.db_url`) and `sslmode`. With a URL set, every
    /// other component connected where it said and this thread dialled the PG_* defaults.
    pg_config: *const pg_conn.PgConf,
    /// Wire names, read from grammar.json at startup. See src/topology.zig.
    endpoint_topology: *const Topology.Topology,
    /// Where NATS is, resolved once in `bridge.zig`. This used to be `nats_host` read
    /// straight off RuntimeConfig **with no port at all**, so `NATS_URL` was ignored on
    /// this path alone and ingress dialled `NATS_HOST:4222` while everything else went
    /// where the URL said. See `Config.Nats.Endpoint`.
    endpoint: config.Nats.Endpoint,
    io: std.Io,
    should_stop: *std.atomic.Value(bool),
    /// table -> catalog facts, resolved on first use. See `TableMeta`.
    meta_cache: std.StringHashMap(TableMeta),
    /// Bumped by the replication thread on every DDL event, so a cached `TableMeta` can
    /// be recognised as stale without first failing a statement.
    catalog_epoch: *const CatalogEpoch,
    /// The CDC per-event buffer, `2^BASE_BUF`. A mutation larger than this describes a row
    /// the change feed could never carry back out — see `handleMutation`.
    event_buf_bytes: usize,
    /// Why the last `exec` failed, kept so the verdict can say more than "it failed".
    ///
    /// Fixed buffers rather than allocations: this is written on an error path that must
    /// not itself be able to fail, and read a few microseconds later on the same thread.
    /// `PQerrorMessage` points into the connection and is overwritten by the next call,
    /// so it has to be copied *now* or not at all.
    /// §10fk: the ingress rate limit, shared by every lane; and the principal →
    /// tenant memory it keys the second bucket on (read from
    /// `zebridge_user_tenants` on first sight, "" when the principal has none).
    limiter: *rate_limit.Limiter,
    /// This bridge's publication: a table's column list is read from it, not from any
    /// other publication that happens to name the table.
    publication: []const u8,
    tenant_cache: std.StringHashMap([]const u8),
    /// Throttle for the refusal log line: one per second at most, with the count.
    limit_log_ms: i64 = 0,
    limit_log_n: u64 = 0,
    last_sqlstate_buf: [8]u8 = undefined,
    last_sqlstate_len: usize = 0,
    last_error_buf: [220]u8 = undefined,
    last_error_len: usize = 0,
    /// The version PostgreSQL actually stored, read back via `RETURNING`. Differs from
    /// what the client sent exactly when the clamp fired, which is the case PROTOCOL.md
    /// §7.2 promises to report. Sticky like the buffers above, and cleared with them.
    last_version_buf: [64]u8 = undefined,
    last_version_len: usize = 0,
    /// True when PostgreSQL stored something other than what the client sent, which for a
    /// successful write means the future-version clamp fired.
    last_clamped: bool = false,
    /// §10km: `zebridge_gc_watermark.watermark` in Unix microseconds, read INSIDE the transaction
    /// of each batch and each single attempt, under the shared floor lock; null only when there is
    /// no row (nothing was ever reaped), and then there is no floor to enforce. A read that fails
    /// fails the attempt: the guard is never silently off. See `readGcFloor`.
    gc_watermark_us: ?i64 = null,
    /// What actually became of the last successfully-executed write — the three outcomes
    /// PROTOCOL.md §7.1 tells clients to key their outbox on.
    last_outcome: WriteOutcome = .applied,
    /// When the receipt partitions are next maintained (epoch seconds; 0: at once).
    receipts_due_at: i64 = 0,
    park_sweep_at: i64 = 0,
    /// No release search before this (ms, awake clock): twice what the last one took goes to the lane's own writes.
    park_rest_until: i64 = 0,
    /// How many lanes share the parked writes; this one's share is its queue's index.
    lanes: usize = 1,
    ordered_work_claimed: bool = false,
    /// IDs whose claim released a parked row into a credit that owes the verdict (see
    /// `creditOwnsVerdict`), for the current batch and its sweep; cleared after them.
    credit_verdicts: std.StringHashMapUnmanaged(void) = .empty,
    parked_replay: bool = false,
    parked_attempt: bool = false,
    /// Batches replayed message by message since the last warning, and when it was.
    replayed_batches: u64 = 0,
    replay_logged_at: i64 = 0,
    /// Why the last batch failed, when PostgreSQL refused a write of it (see `judge`).
    refusal: Refusal = .none,
    /// The writes in hand passed `admit`: a replay does not charge them again.
    admitted: bool = false,
    /// Non-null while `applyBatched` has a pipeline open: routes `exec()` into
    /// send-only mode. Always null on the per-message path.
    batch_ctx: ?*BatchCtx = null,
    /// What the Dispatcher routed to this lane, in stream order (see `Dispatcher`).
    queue: LaneQueue,

    pub fn init(
        allocator: std.mem.Allocator,
        pg_config: *const pg_conn.PgConf,
        endpoint: config.Nats.Endpoint,
        topology: *const Topology.Topology,
        io: std.Io,
        should_stop: *std.atomic.Value(bool),
        catalog_epoch: *const CatalogEpoch,
        event_buf_bytes: usize,
        limiter: *rate_limit.Limiter,
        publication: []const u8,
    ) !*MutationListener {
        const self = try allocator.create(MutationListener);

        self.* = .{
            .allocator = allocator,
            .pg_config = pg_config,
            .endpoint = endpoint,
            .endpoint_topology = topology,
            .io = io,
            .should_stop = should_stop,
            .meta_cache = std.StringHashMap(TableMeta).init(allocator),
            .catalog_epoch = catalog_epoch,
            .event_buf_bytes = event_buf_bytes,
            .limiter = limiter,
            .publication = publication,
            .tenant_cache = std.StringHashMap([]const u8).init(allocator),
            .queue = .{ .io = io },
        };

        return self;
    }

    pub fn deinit(self: *MutationListener) void {
        self.clearCreditVerdicts();
        self.credit_verdicts.deinit(self.allocator);
        var it = self.meta_cache.iterator();
        while (it.next()) |e| {
            self.allocator.free(e.key_ptr.*);
            e.value_ptr.deinit(self.allocator);
        }
        self.meta_cache.deinit();
        var tit = self.tenant_cache.iterator();
        while (tit.next()) |e| {
            self.allocator.free(e.key_ptr.*);
            self.allocator.free(e.value_ptr.*);
        }
        self.tenant_cache.deinit();
        self.allocator.destroy(self);
    }

    pub fn start(self: *MutationListener) !void {
        self.thread = try std.Thread.spawn(.{}, listenLoop, .{self});
    }

    pub fn join(self: *MutationListener) void {
        if (self.thread) |th| {
            th.join();
        }
    }

    fn listenLoop(self: *MutationListener) void {
        log.info("Mutation listener thread started. Connecting to NATS and PostgreSQL...", .{});
        // Leaving, for whatever reason: what is still queued goes back unacked, and the
        // Dispatcher learns that nothing more will be acked through this lane.
        defer {
            const left = self.queue.leave();
            if (left > 0) log.info("Mutation listener: stopping — {d} queued write(s) left for the next boot (§10eb)", .{left});
        }

        // 1. Connect to PostgreSQL (dedicated connection for mutations — the WAL
        //    stream's connection is in replication mode and cannot run ordinary SQL).
        //    `connInfo` is the shared builder, so DATABASE_READER_URL and sslmode apply here
        //    exactly as they do everywhere else.
        const conninfo = self.pg_config.connInfo(self.allocator, false) catch |err| {
            log.err("Mutation listener: cannot build connection string: {}", .{err});
            return;
        };
        defer self.allocator.free(conninfo);

        const conn = c.PQconnectdb(conninfo.ptr);
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            log.err("Mutation listener: Failed to connect to PostgreSQL: {s}", .{c.PQerrorMessage(conn)});
            c.PQfinish(conn);
            return;
        }
        defer c.PQfinish(conn);
        receipts.watchStandbyWaits(conn);
        // Asked of libpq rather than read back from the config fields: with
        // DATABASE_READER_URL set those fields hold the unused PG_* defaults, so printing them
        // would report a host this connection never dialled.
        // Role included: the whole point of the ingress connection is that it is NOT
        // the replication role, and a log line that cannot show which one connected
        // cannot show that the split is working.
        log.info("Mutation listener: connected to PostgreSQL {s}:{s} as '{s}'.", .{
            c.PQhost(conn), c.PQport(conn), c.PQuser(conn),
        });

        // 2. Connect to NATS: this lane's connection carries its verdicts, dead letters
        //    and park notices. The pull itself is the Dispatcher's (one puller, lanes
        //    keyed by principal and client); what it hands over is acked through the
        //    message's own connection.
        const conn_nats = self.allocator.create(nats.Connection) catch |err| {
            log.err("Mutation listener: out of memory: {}", .{err});
            return;
        };
        defer self.allocator.destroy(conn_nats);

        conn_nats.* = nats.Connection.init(self.allocator, self.io, .{
            .user = self.endpoint.user,
            .password = self.endpoint.pass,
            .nkey_seed = self.endpoint.seed,
            .user_creds = self.endpoint.creds,
            .tls = nats_endpoint.tlsOptions(self.endpoint),
            .ping_interval = config.Nats.ping_interval,
        });
        defer conn_nats.deinit();

        const url = self.endpoint.dialUrl(self.allocator) catch return;
        defer self.allocator.free(url);
        conn_nats.connect(url) catch |err| {
            log.err("Mutation listener: Failed to connect to NATS: {}", .{err});
            return;
        };

        log.info("Mutation listener: ✅ Ready! Pulling mutations from JetStream...", .{});

        // 3. The lane's loop: what the Dispatcher queued for this lane, a batch at a time,
        //    until the queue is closed and empty (the Dispatcher closes it after its §10ec
        //    drain, so a clean stop judges everything that was delivered).
        var queued: [config.Nats.mutation_pull_batch]*nats.JetStreamMessage = undefined;
        while (true) {
            // Ensure PostgreSQL connection is alive
            if (c.PQstatus(conn) == c.CONNECTION_BAD) {
                if (self.queue.isClosed()) break; // what is still queued is redelivered at the next boot (§10eb)
                log.warn("Mutation listener: PostgreSQL connection lost. Attempting to reconnect...", .{});
                c.PQreset(conn);
                if (c.PQstatus(conn) != c.CONNECTION_OK) {
                    log.err("Mutation listener: Reconnection failed: {s}", .{c.PQerrorMessage(conn)});
                    utils.sleep(2 * std.time.ns_per_s);
                    continue; // Skip pulling until we reconnect
                }
                log.info("Mutation listener: Reconnected to PostgreSQL.", .{});
            }
            // Before the first write and daily after: every claim needs its month's partition.
            self.maintainReceiptsIfDue(conn);
            self.sweepParked(conn, conn_nats);

            // A whole batch at a time: at depth >= 2 the batched apply amortizes
            // the WAL flush and the round trips (§10cr measured the one-at-a-time
            // ceiling at ~50 mutations/s while PostgreSQL coasted); a single
            // message takes the per-message path, so light load keeps today's
            // exact semantics — and so does every failure, via the replay below.
            const n = self.queue.popBatch(&queued, .{ .duration = .{ .raw = .fromMilliseconds(500), .clock = .awake } });
            if (n == 0) {
                if (self.queue.isClosed()) break;
                continue;
            }
            const messages = queued[0..n];
            defer {
                self.queue.endBatch(); // before the free: a renewal must never see a freed message
                for (messages) |m| m.deinit();
            }

            self.ordered_work_claimed = false;
            if (messages.len > 1) {
                var admitted_buf: [config.Nats.mutation_pull_batch]*nats.JetStreamMessage = undefined;
                const lane: Judge = .{ .self = self, .conn = conn, .conn_nats = conn_nats };
                const writes = self.admit(conn, conn_nats, messages, &admitted_buf);
                self.admitted = true;
                defer self.admitted = false;
                var splits: usize = max_splits;
                judge(lane, *nats.JetStreamMessage, writes, &splits);
            } else for (messages) |msg| self.processOne(conn, conn_nats, msg);

            if (self.ordered_work_claimed) self.park_sweep_at = 0;
            self.sweepParked(conn, conn_nats);
            self.clearCreditVerdicts();
        }

        // Every other thread announces its exit — a shutdown where one thread goes
        // quiet without saying so is indistinguishable from one that is stuck.
        log.info("🛑 Mutation listener stopped", .{});
    }

    const Refusal = union(enum) {
        none,
        /// This write's own statement.
        write: *nats.JetStreamMessage,
        /// A constraint checked at COMMIT: it does not say which write broke it.
        commit,
    };

    /// `judge`'s two ways to apply writes, on this lane's connections.
    const Judge = struct {
        self: *MutationListener,
        conn: ?*c.PGconn,
        conn_nats: *nats.Connection,

        fn batch(j: Judge, msgs: []const *nats.JetStreamMessage) !void {
            return j.self.applyBatched(j.conn, j.conn_nats, msgs);
        }
        fn one(j: Judge, msg: *nats.JetStreamMessage) void {
            j.self.processOne(j.conn, j.conn_nats, msg);
        }
        fn refusal(j: Judge) Refusal {
            return j.self.refusal;
        }
        /// Said, at most once a second with a count: a replay is correct but one write at a
        /// time, so batches that keep failing look like a slow bridge and nothing else.
        fn replaying(j: Judge, err: anyerror) void {
            const self = j.self;
            self.replayed_batches +|= 1;
            const now = std.Io.Clock.real.now(self.io).toSeconds();
            if (now == self.replay_logged_at) return;
            log.warn("⚠️  {d} batch(es) replayed one write at a time, latest because: {s}", .{ self.replayed_batches, @errorName(err) });
            self.replay_logged_at = now;
            self.replayed_batches = 0;
        }
    };

    /// Batches that may fail on a refused write before the rest goes one write at a time.
    const max_splits = 16;

    /// Every write of `msgs`, in order. A failed batch rolled back whole and answered nobody
    /// (after an ambiguous COMMIT its writes are found by their receipts), so its writes are
    /// judged again. When PostgreSQL refused one of them, that one alone goes through
    /// `processOne` and the others stay in batches: a single write costs three round trips, and
    /// one broken foreign key used to make up to 255 good writes pay them, one after the other.
    /// Any other failure, or too many refusals: one write at a time, where the full retry,
    /// dead-letter and verdict machinery decides.
    fn judge(lane: anytype, comptime Msg: type, msgs: []const Msg, splits: *usize) void {
        var rest = msgs;
        while (rest.len > 1) {
            if (lane.batch(rest)) |_| return else |err| {
                const at: ?usize = if (splits.* == 0) null else switch (lane.refusal()) {
                    .none => null,
                    .write => |w| std.mem.findScalar(Msg, rest, w),
                    .commit => rest.len / 2,
                };
                const k = at orelse {
                    lane.replaying(err);
                    break;
                };
                splits.* -= 1;
                const alone = lane.refusal() == .write;
                judge(lane, Msg, rest[0..k], splits);
                if (alone) lane.one(rest[k]);
                rest = rest[k + @intFromBool(alone) ..];
            }
        }
        for (rest) |msg| lane.one(msg);
    }

    /// Errors a retry can never fix.
    ///
    /// The distinction is the whole poison-pill guard: a transient failure (PostgreSQL
    /// restarting, a lock timeout) deserves redelivery, while a payload that does not
    /// decode will fail identically forever. `max_deliver` bounds the mistake in either
    /// direction, but classifying correctly is what keeps a healthy queue moving.
    ///
    /// `MutationFailed` — any SQL error — is deliberately treated as *transient*: it
    /// covers both a lost connection and a constraint violation, and until the reply
    /// channel exists there is no way to tell a client which one it hit. `max_deliver`
    /// catches the permanent ones after five attempts.
    fn isPermanent(err: anyerror) bool {
        return switch (err) {
            error.InvalidPayloadFormat,
            error.MissingTable,
            error.InvalidTableFormat,
            error.MissingOperation,
            error.InvalidOperationFormat,
            error.MissingHLC,
            error.InvalidHLCFormat,
            error.MissingPrimaryKey,
            error.InvalidPrimaryKeyFormat,
            error.MissingData,
            error.InvalidDataFormat,
            error.UnsupportedPayloadType,
            // Subject-shaped and schema-shaped refusals: the same bytes will be refused
            // identically every time.
            error.MalformedSubject,
            error.UnknownOperation,
            error.ForbiddenTable,
            error.UnknownColumn,
            error.KeyChange,
            error.RowTooLargeToReplicate,
            error.PredatesGcWatermark,
            error.TableIncarnationChanged,
            error.InvalidIncarnation,
            error.MissingVersion,
            error.NoVersionColumn,
            error.NoTombstoneColumn,
            error.NoPrimaryKey,
            // The client did nothing wrong: the table's key shape makes edge writes
            // unsafe, and only a migration can change that.
            error.DbAllocatedKey,
            => true,
            else => false,
        };
    }

    /// Publish the rejected mutation to `mutation_error.<table>` so the failure is
    /// visible to whoever sent it, rather than vanishing on ACK.
    ///
    /// Best effort by design: if this publish fails there is nothing useful left to do,
    /// and refusing to ACK would restore the infinite loop it exists to prevent.
    fn deadLetter(
        self: *MutationListener,
        conn_nats: *nats.Connection,
        msg: *nats.JetStreamMessage,
        payload: []const u8,
        err: anyerror,
    ) void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();

        // The table is parsed from the subject rather than the payload: the payload is
        // exactly what failed to parse, so it cannot be trusted to name itself.
        //
        // ⚠️ But the *subject* may be the thing that failed, so its token positions cannot
        // be trusted either. Reading position 2 blindly turned
        // `mutation.test_types.insert` — a client still on the 3-token grammar — into a
        // dead-letter on `mutation_error.insert`: a table that does not exist, on a
        // subject nobody is listening to. The client never learns why its write vanished.
        //
        // So the token count is checked first, and an unparseable subject is routed to
        // `unknown` — honest, and at least a subject an operator can subscribe to.
        const subject = admission.originalSubject(msg.msg, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch msg.msg.subject;
        const parsed_route = admission.route(subject, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch null;
        const table: []const u8 = if (parsed_route) |route| route.table else "unknown";

        // Named field, like the snapshot subject patterns: topology writes
        // "{[table]s}", so the argument is a struct, not a tuple.
        const err_subject = Topology.render(alloc, self.endpoint_topology.mutation_error_pattern, &.{.{ .name = "table", .value = table }}, null) catch return;
        const body = std.fmt.allocPrint(
            alloc,
            "{{\"error\":\"{s}\",\"subject\":\"{s}\",\"bytes\":{d}}}",
            .{ @errorName(err), subject, payload.len },
        ) catch return;

        // Published on the consumer's own connection — the same trick the snapshot
        // listener uses for `init.snap.error.<table>`. An earlier note here claimed the
        // pull consumer could not publish; it can (`nats.Consumer.PUBLISH`), and
        // `mutation_error.>` is one of the MUTATIONS stream's subjects, so the message
        // is stored rather than dropped for want of a stream.
        //
        // ⚠️ The subject sits deliberately *outside* `mutation.>`, which is what the
        // ingress consumer filters on. Republishing a failure under that prefix would
        // feed it straight back to this loop — a poison pill with a feedback loop.
        conn_nats.publish(err_subject, body) catch |perr| {
            log.err("↩️  dead-letter publish to {s} failed ({}): {s}", .{ err_subject, perr, body });
            return;
        };
        // `debug`, not `warn`. The failure itself is already reported at error level by
        // the caller, and the verdict that goes to the client is logged at info — so this
        // line was the third of three for one event. It is also the least informative of
        // them: `mutation_error.<table>` carries no SQLSTATE and no msg_id, and since
        // clients are no longer granted that subject its only audience is an operator
        // watching the per-table feed, who can see the message on the stream itself.
        //
        // ⚠️ A *failed* dead-letter publish stays at error level above: that one means an
        // operator's failure feed has a hole in it, which nothing else would report.
        log.debug("↩️  dead-letter → {s}: {s}", .{ err_subject, body });
    }

    /// Publish a per-write verdict to `mutation_ack.<principal>.<msg_id>`.
    ///
    /// This is the piece that closes the loop, and it exists because nothing else could:
    ///
    ///  - a **PubAck** is emitted by the server at publish time and means "stored", not
    ///    "applied" — the bridge may not have been running;
    ///  - a **`-NAK`** is a fixed token addressed to the server, with no payload and no
    ///    route back to a publisher who is not subscribed to anything;
    ///  - the **`$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES`** advisory does carry the
    ///    stream sequence, but it is ephemeral, lives in a system subject space no client
    ///    should be granted, and says only "five attempts", never why.
    ///
    /// So the verdict is an ordinary message on an ordinary subject: durable in VERDICTS
    /// for as long as the stream keeps it, which is what lets a client that was offline
    /// collect the verdicts it missed — the one thing none of the three above can do.
    ///
    /// ⚠️ Keyed by the client's `Nats-Msg-Id`, and **silently skipped without one**. A
    /// verdict nobody can match to a queued write is noise, and inventing a key would be
    /// worse: it would look addressed while reaching no one.
    fn publishVerdict(
        self: *MutationListener,
        conn_nats: *nats.Connection,
        msg: *nats.JetStreamMessage,
        principal: []const u8,
        status: []const u8,
        reason: []const u8,
    ) void {
        self.publishVerdictExtra(conn_nats, msg, principal, status, reason, "");
    }

    /// `publishVerdict` with `extra` spliced into the body — a leading comma and a
    /// field, like `,"retry_after_ms":250` — for a verdict that says more than the
    /// fixed set (§10fk).
    fn publishVerdictExtra(
        self: *MutationListener,
        conn_nats: *nats.Connection,
        msg: *nats.JetStreamMessage,
        principal: []const u8,
        status: []const u8,
        reason: []const u8,
        extra: []const u8,
    ) void {
        // Counted first: a verdict nobody can address still happened (§10ji).
        verdict_stats.record(status, reason);
        const msg_id = msgIdOf(msg) orelse {
            log.debug("no Nats-Msg-Id on this mutation; no verdict addressable", .{});
            return;
        };
        if (self.creditOwnsVerdict(msg_id, status)) {
            _ = (if (self.parked_replay) &ingress_stats.credit_verdicts_sweep else &ingress_stats.credit_verdicts_lane).fetchAdd(1, .monotonic);
            self.park_sweep_at = 0; // the next sweep delivers it, after its PubAck
            log.debug("📮 verdict for {s} left to its park credit", .{msg_id});
            return;
        }

        // ⚠️ Client-supplied, and it becomes the last token of a subject. A value carrying
        // a dot silently adds tokens; `*` and `>` publish as literals but match broadly
        // when someone subscribes with them. The principal comes first in the pattern, so
        // a crafted id cannot climb above `alice` — but it can reshape what follows, and a
        // verdict on a subject nobody expects is a verdict nobody receives.
        //
        // No verdict rather than a sanitised one: the client matches on the id it chose,
        // so a rewritten id would arrive unmatchable. Its own id, its own problem.
        // The same rule as admission and the receipt check (up to 512 bytes), not the
        // 128-byte bound for tenant tokens: an escaped zb1 ID is often longer than 128,
        // and a shorter bound here committed the write but never answered it.
        if (!admission.validMessageId(msg_id)) {
            log.warn(
                "⚠️  Nats-Msg-Id is not a valid subject token ('{s}'): no verdict can be addressed for this write",
                .{msg_id},
            );
            return;
        }

        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();

        const subject = Topology.render(alloc, self.endpoint_topology.mutation_ack_pattern, &.{
            .{ .name = "principal", .value = principal },
            .{ .name = "msg_id", .value = msg_id },
        }, null) catch return;

        // `seq` is included even though the subject already identifies the write: it is
        // the number the client got back in its PubAck, so it lets a client correlate
        // without having stored the msg_id it chose — and it is what an operator greps
        // for when reconciling against `nats stream view MUTATIONS`.
        const seq: u64 = msg.metadata.sequence.stream;

        const body = std.fmt.allocPrint(
            alloc,
            "{{\"status\":\"{s}\",\"reason\":\"{s}\",\"sqlstate\":\"{s}\",\"detail\":\"{s}\",\"seq\":{d},\"version\":\"{s}\"{s}}}",
            .{ status, reason, self.lastSqlstate(), self.lastError(), seq, self.lastVersion(), extra },
        ) catch return;

        // ⚠️ Outside `mutation.>`, like the dead-letter subject and for the same reason:
        // the ingress consumer filters on that prefix, so a verdict published under it
        // would be consumed by this loop as if it were a write — a feedback loop that
        // ends in a poison pill.
        conn_nats.publish(subject, body) catch |perr| {
            log.err("verdict publish to {s} failed ({}): {s}", .{ subject, perr, body });
            return;
        };
        // Per write, so debug: at production rates these two lines are the log (the
        // decision of the wasp session, 2026-09-08). Refusals keep their info lines.
        log.debug("📮 verdict → {s}: {s}", .{ subject, body });
    }

    /// §10fk: the ingress rate limit. A write with no token is NAK'd with the delay
    /// of its place in the queue (rate_limit.zig: the bucket's debt), and JetStream
    /// redelivers it once, then — the client sees nothing but a slower verdict.
    /// Past the delivery limit it is acknowledged and answered `failed`, reason
    /// `rate_limited`, with `retry_after_ms`. Not "ack and tell the client to retry":
    /// its re-publish of the same Nats-Msg-Id inside the stream's duplicate window
    /// is dropped silently (measured: the outbox stuck on its old verdict for the
    /// whole window). Two buckets, the principal's and its tenant's, so one loud
    /// phone cannot spend a whole tenant's budget alone and a tenant cannot crowd
    /// out the others. True when the message was handled here.
    fn rateLimited(self: *MutationListener, conn: ?*c.PGconn, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, mutation: Mutation) bool {
        if (self.parked_replay or self.admitted) return false;
        if (!self.limiter.enabled()) return false;
        // A redelivery was charged when it was refused (the bucket's debt), and a
        // redelivery for any other reason was admitted once already: no second toll.
        if (msg.metadata.num_delivered > 1) return false;
        const now_ms = utils.unixMillis();
        var tenant_key_buf: [160]u8 = undefined;
        const tenant = self.tenantOf(conn, mutation.principal);
        const tenant_key: []const u8 = if (tenant.len > 0)
            std.fmt.bufPrint(&tenant_key_buf, "tenant:{s}", .{tenant}) catch mutation.principal
        else
            mutation.principal;
        const wait = self.limiter.takeTwo(mutation.principal, tenant_key, now_ms) orelse return false;
        log.debug("🚦 refused [{s}] {s} (delivery {d}, stream seq {d}): retry after {d} ms", .{ mutation.principal, msgIdOf(msg) orelse "-", msg.metadata.num_delivered, msg.metadata.sequence.stream, wait });
        if (msg.metadata.num_delivered >= config.Nats.mutation_max_deliver) {
            var extra_buf: [48]u8 = undefined;
            const extra = std.fmt.bufPrint(&extra_buf, ",\"retry_after_ms\":{d}", .{wait}) catch "";
            self.clearFailure();
            self.publishVerdictExtra(conn_nats, msg, mutation.principal, "failed", "rate_limited", extra);
            msg.ack() catch {};
        } else {
            msg.nakWithDelay(std.Io.Duration.fromMilliseconds(@intCast(wait))) catch {
                msg.nak() catch {};
            };
        }
        // one line per second at most, with the count since the last one
        self.limit_log_n += 1;
        if (now_ms - self.limit_log_ms >= 1000) {
            log.info("🚦 rate limited {d} write(s) in the last second (latest: [{s}] on '{s}', retry after {d} ms; {d} in total)", .{ self.limit_log_n, mutation.principal, mutation.table, wait, self.limiter.limited_total.load(.monotonic) });
            self.limit_log_ms = now_ms;
            self.limit_log_n = 0;
        }
        return true;
    }

    /// The principal's tenant from `zebridge_user_tenants`, remembered per lane;
    /// "" when it has none (or the catalogue cannot be asked right now). §10fn: a
    /// member of several tenants is charged on its FIRST (sorted) — the bucket is a
    /// flood limit, not a permission, and one principal drawing on one shared
    /// bucket is the honest shape (the roster is a set; the limiter keys one string).
    fn tenantOf(self: *MutationListener, conn: ?*c.PGconn, principal: []const u8) []const u8 {
        if (self.tenant_cache.get(principal)) |t| return t;
        const cn = conn orelse return "";
        var pbuf: [128]u8 = undefined;
        const pz = std.fmt.bufPrintSentinel(&pbuf, "{s}", .{principal}, 0) catch return "";
        const params = [_]?[*:0]const u8{pz.ptr};
        const res = c.PQexecParams(cn, "SELECT tenant_id::text FROM public.zebridge_user_tenants WHERE principal = $1 ORDER BY tenant_id LIMIT 1", 1, null, &params[0], null, null, 0);
        defer c.PQclear(res);
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) return "";
        const t: []const u8 = if (c.PQntuples(res) > 0) std.mem.span(c.PQgetvalue(res, 0, 0)) else "";
        const key = self.allocator.dupe(u8, principal) catch return "";
        const val = self.allocator.dupe(u8, t) catch {
            self.allocator.free(key);
            return "";
        };
        self.tenant_cache.put(key, val) catch {
            self.allocator.free(key);
            self.allocator.free(val);
            return "";
        };
        return val;
    }

    /// One message through the FULL per-message machinery: parse, refuse,
    /// apply in its own implicit transaction, verdict, ack/NAK — extracted
    /// verbatim from the pull loop when the batched path arrived (§10cr), and
    /// still the path every message takes at queue depth 1 and on batch replay.
    /// Called only with an idle writer connection: park's counters cannot leak into
    /// application SQL. Its autocommit completes before JetStream is acknowledged.
    fn parkWaiting(self: *MutationListener, a: std.mem.Allocator, conn: ?*c.PGconn, nc: *nats.Connection, msg: *nats.JetStreamMessage, mutation: Mutation, route: []const u8, predecessor: ?[:0]const u8) void {
        if (c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) return self.receiptTrouble(conn, nc, msg, mutation.principal);
        const principal = a.dupeSentinel(u8, mutation.principal, 0) catch return;
        const id = a.dupeSentinel(u8, msgIdOf(msg).?, 0) catch return;
        const state = ordered_ingress.park(a, conn, principal, id, route, msg.msg.data, predecessor, msg.metadata.sequence.stream) catch return self.receiptTrouble(conn, nc, msg, mutation.principal);
        self.answerParked(a, conn, nc, msg, principal, id, state);
    }

    fn answerParked(self: *MutationListener, a: std.mem.Allocator, conn: ?*c.PGconn, nc: *nats.Connection, msg: *nats.JetStreamMessage, principal: [:0]const u8, id: [:0]const u8, state: []const u8) void {
        if (std.mem.eql(u8, state, "parked")) {
            _ = ingress_stats.parked.fetchAdd(1, .monotonic);
            // A lost ack: JetStream redelivers the parked write into an ordinary lane batch.
            if (faultAt(.park_before_ack)) std.process.exit(70);
            msg.ack() catch {};
            const target = Topology.render(a, self.endpoint_topology.mutation_ack_pattern, &.{ .{ .name = "principal", .value = principal }, .{ .name = "msg_id", .value = id } }, null) catch return;
            const subject = std.fmt.allocPrint(a, "{s}.held", .{target}) catch return;
            const lease_ms: u64 = @as(u64, @intCast(config.Nats.mutation_max_deliver)) * 1000 + @as(u64, @intCast(config.Batch.max_age_ms)) + 2000;
            const notice = std.fmt.allocPrint(a, "{{\"status\":\"held\",\"lease_ms\":{d}}}", .{lease_ms}) catch return;
            nc.publish(subject, notice) catch {};
            return;
        }
        if (std.mem.eql(u8, state, "backlog_full")) {
            self.clearFailure();
            self.publishVerdict(nc, msg, principal, "failed", "DependencyBacklogFull");
            msg.ack() catch {};
            return;
        }
        // State changed while waiting for quota, or a conflicting resend won.
        // Re-enter the locked gate; never run based solely on park's observation.
        self.processOne(conn, nc, msg);
    }

    fn deliverParkVerdicts(self: *MutationListener, conn: ?*c.PGconn, nc: *nats.Connection) void {
        if (c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) return;
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const publication = a.dupeSentinel(u8, self.publication, 0) catch return;
        const share = a.dupeSentinel(u8, std.fmt.allocPrint(a, "{d}", .{self.queue.index}) catch return, 0) catch return;
        const shares = a.dupeSentinel(u8, std.fmt.allocPrint(a, "{d}", .{self.lanes}) catch return, 0) catch return;
        const args = [_]?[*:0]const u8{ publication.ptr, share.ptr, shares.ptr };
        const r = c.PQexecParams(conn, "SELECT credit_id,principal,message_id,outcome::text FROM zebridge_private.pending_park_verdicts($1,$2::int,$3::int)", 3, null, &args, null, null, 0);
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
            log.warn("park verdict scan failed: {s}", .{c.PQerrorMessage(conn)});
            return;
        }
        if (c.PQntuples(r) == 0) return;
        // These outcomes were read, not committed here: as for a duplicate, replicated first.
        receipts.exec(conn, "BEGIN", null) catch return;
        receipts.commitReplicated(conn) catch |err| {
            receipts.rollback(conn);
            log.warn("park verdict delivery deferred: {s}", .{@errorName(err)});
            return;
        };
        // Recorded once, for those published: a commit each held the release to some 700 a second.
        // A stop before it publishes them again, which a client takes as the duplicate it is.
        var sent: std.ArrayList(u8) = .empty;
        sent.ensureTotalCapacity(a, 21 * @as(usize, @intCast(c.PQntuples(r))) + 2) catch return; // an i64, its comma
        sent.appendAssumeCapacity('{');
        defer if (sent.items.len > 1) {
            sent.items[sent.items.len - 1] = '}'; // over the last comma
            sent.appendAssumeCapacity(0);
            const ids = [_]?[*:0]const u8{sent.items[0 .. sent.items.len - 1 :0].ptr};
            const done = c.PQexecParams(conn, "SELECT zebridge_private.park_verdict_delivered(x) FROM unnest($1::bigint[]) x", 1, null, &ids, null, null, 0);
            defer c.PQclear(done);
            if (c.PQresultStatus(done) != c.PGRES_TUPLES_OK) log.warn("park verdict accounting deferred: {s}", .{c.PQerrorMessage(conn)});
        };
        // All sent, then the PubAcks collected: one at a time, a cluster's 12 ms each held eight lanes to
        // some 700 a second, and a backlog of a minute took four.
        const inbox = nc.newInbox(self.allocator) catch return;
        defer self.allocator.free(inbox);
        const acks = nc.subscribeSync(std.fmt.allocPrint(a, "{s}.*", .{inbox}) catch return) catch |err| {
            log.warn("park verdict delivery deferred: {s}", .{@errorName(err)});
            return;
        };
        defer acks.deinit();
        var owed: usize = 0;
        var i: c_int = 0;
        while (i < c.PQntuples(r)) : (i += 1) {
            const principal = std.mem.span(c.PQgetvalue(r, i, 1));
            const id = std.mem.span(c.PQgetvalue(r, i, 2));
            const subject = Topology.render(a, self.endpoint_topology.mutation_ack_pattern, &.{ .{ .name = "principal", .value = principal }, .{ .name = "msg_id", .value = id } }, null) catch break;
            // The reply's last token is the credit: an answer names the verdict it confirms.
            const reply = std.fmt.allocPrint(a, "{s}.{s}", .{ inbox, std.mem.span(c.PQgetvalue(r, i, 0)) }) catch break;
            nc.publishRequest(subject, reply, std.mem.span(c.PQgetvalue(r, i, 3))) catch |err| {
                log.warn("park verdict delivery deferred: {s}", .{@errorName(err)});
                break;
            };
            owed += 1;
        }
        const until = std.Io.Clock.awake.now(self.io).toMilliseconds() + config.Nats.publish_ack_timeout_ms;
        while (owed > 0) : (owed -= 1) {
            const left = until - std.Io.Clock.awake.now(self.io).toMilliseconds();
            const ack = acks.nextMsgTimeout(.{ .duration = .{ .raw = .fromMilliseconds(@max(left, 1)), .clock = .awake } }) catch |err| {
                log.warn("park verdict delivery deferred: {d} without their PubAck ({s})", .{ owed, @errorName(err) });
                return;
            };
            defer ack.deinit();
            if (ack.status_code > 0 or std.mem.find(u8, ack.data, "\"error\"") != null) {
                log.warn("park verdict delivery deferred: status {d} {s}", .{ ack.status_code, ack.data });
                continue;
            }
            sent.print(a, "{s},", .{ack.subject[inbox.len + 1 ..]}) catch return;
        }
    }

    /// A lane's turn at the parked writes, before its own again. At 2 s, with every lane at it, the other
    /// devices' writes waited 2 s (p95) while 30,000 were released; at half a second 1.1 s, a tenth slower.
    const sweep_ms = 500;

    fn sweepParked(self: *MutationListener, conn: ?*c.PGconn, nc: *nats.Connection) void {
        const now = std.Io.Clock.real.now(self.io).toSeconds();
        if (self.parked_replay or now < self.park_sweep_at or std.Io.Clock.awake.now(self.io).toMilliseconds() < self.park_rest_until) return;
        self.park_sweep_at = now + 1;
        if (c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) return;
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const publication = a.dupeSentinel(u8, self.publication, 0) catch return;
        const share = a.dupeSentinel(u8, std.fmt.allocPrint(a, "{d}", .{self.queue.index}) catch return, 0) catch return;
        const shares = a.dupeSentinel(u8, std.fmt.allocPrint(a, "{d}", .{self.lanes}) catch return, 0) catch return;
        // One holder a share. A bridge with another number of lanes cuts them otherwise and takes other locks: the
        // same write may then be tried twice, which its receipt lock settles.
        const key = a.dupeSentinel(u8, std.fmt.allocPrint(a, "{s}:{s}/{s}", .{ self.publication, share, shares }) catch return, 0) catch return;
        const vals = [_]?[*:0]const u8{key.ptr};
        const elected = c.PQexecParams(conn, "SELECT zebridge_private.try_park_sweeper($1)", 1, null, &vals, null, null, 0);
        defer c.PQclear(elected);
        if (c.PQresultStatus(elected) != c.PGRES_TUPLES_OK or c.PQntuples(elected) != 1) {
            log.warn("park sweeper election failed: {s}", .{c.PQerrorMessage(conn)});
            return;
        }
        if (!std.mem.eql(u8, std.mem.span(c.PQgetvalue(elected, 0, 0)), "t")) return;
        defer {
            const released = c.PQexecParams(conn, "SELECT zebridge_private.leave_park_sweeper($1)", 1, null, &vals, null, null, 0);
            if (c.PQresultStatus(released) != c.PGRES_TUPLES_OK) c.PQreset(conn); // never strand a session lock
            c.PQclear(released);
        }
        self.deliverParkVerdicts(conn, nc);
        ordered_ingress.settle(conn) catch |err| {
            log.warn("park credit settlement deferred: {s}", .{@errorName(err)});
            return;
        };
        // A batch with parked work about asks for a search at once: 1 ms with a few parked, 250 ms with
        // 150,000 (a crashed hub), when the searches left the lanes a quarter of their time.
        const searched = std.Io.Clock.awake.now(self.io).toMilliseconds();
        // Binary result retains bytea exactly; all other columns are UTF-8 strings.
        const r = c.PQexecParams(conn, "SELECT principal,message_id,route,payload,headers::text FROM zebridge_private.parked_mutations_ready($1,4096,$2::int,$3::int)", 3, null, &[_]?[*:0]const u8{ publication.ptr, share.ptr, shares.ptr }, null, null, 1);
        const found = std.Io.Clock.awake.now(self.io).toMilliseconds();
        self.park_rest_until = found + 2 * (found - searched);
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
            log.warn("park release scan failed: {s}", .{c.PQerrorMessage(conn)});
            return;
        }
        const n: usize = @intCast(c.PQntuples(r));
        const messages = a.alloc(nats.Message, n) catch return;
        const js_messages = a.alloc(nats.JetStreamMessage, n) catch return;
        const pointers = a.alloc(*nats.JetStreamMessage, n) catch return;
        var initialized: usize = 0;
        defer for (messages[0..initialized]) |*m| m.deinit();
        for (0..n) |i| {
            const row: c_int = @intCast(i);
            messages[i] = nats.Message.init(a);
            initialized += 1;
            messages[i].subject = std.mem.span(c.PQgetvalue(r, row, 2));
            messages[i].data = c.PQgetvalue(r, row, 3)[0..@intCast(c.PQgetlength(r, row, 3))];
            messages[i].headerSet("Nats-Msg-Id", std.mem.span(c.PQgetvalue(r, row, 1))) catch return;
            const h = std.json.parseFromSliceLeaky(struct { seq: u64 = 0 }, a, std.mem.span(c.PQgetvalue(r, row, 4)), .{ .ignore_unknown_fields = true }) catch return;
            js_messages[i] = .{ .msg = &messages[i], .nc = nc, .metadata = .{ .sequence = .{ .stream = h.seq }, .num_delivered = 2 } };
            pointers[i] = &js_messages[i];
        }
        self.parked_replay = true;
        defer self.parked_replay = false;
        // Whole chains, a batch at a time. The lane's own writes wait meanwhile; the next sweep finds the rest.
        const until = std.Io.Clock.awake.now(self.io).toMilliseconds() + sweep_ms;
        var at: usize = 0;
        while (at < n and std.Io.Clock.awake.now(self.io).toMilliseconds() < until) {
            const batch = pointers[at..@min(n, at + 256)];
            at += batch.len;
            self.replayParked(conn, nc, batch, a);
            ordered_ingress.settle(conn) catch |err| log.warn("park credit settlement deferred: {s}", .{@errorName(err)});
            // Still elected: the verdicts of what the replay just released (left to their credits).
            self.deliverParkVerdicts(conn, nc);
        }
    }

    fn replayParked(self: *MutationListener, conn: ?*c.PGconn, nc: *nats.Connection, batch: []const *nats.JetStreamMessage, a: std.mem.Allocator) void {
        self.applyBatched(conn, nc, batch) catch {
            for (batch) |msg| {
                self.parked_attempt = false;
                self.processOne(conn, nc, msg);
                if (!self.parked_attempt) continue;
                // Only a real application attempt may spend this budget. If it
                // committed, there is no parked row and this is an idempotent no-op.
                const route = parseSubject(msg.msg.subject, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch continue;
                const principal = a.dupeSentinel(u8, route.principal, 0) catch continue;
                const id = a.dupeSentinel(u8, msgIdOf(msg).?, 0) catch continue;
                const args = [_]?[*:0]const u8{ principal.ptr, id.ptr };
                const f = c.PQexecParams(conn, "SELECT zebridge_private.fail_parked_mutation($1,$2)", 2, null, &args, null, null, 0);
                if (c.PQresultStatus(f) != c.PGRES_TUPLES_OK) log.warn("park execution-attempt accounting deferred", .{});
                c.PQclear(f);
            }
        };
    }

    /// A claim's credit, remembered by ID. Only the statuses whose transaction the bridge then
    /// commits: any other rolls back, and the credit with it.
    fn noteClaim(self: *MutationListener, id: []const u8, claim: receipts.Claim) void {
        const committed = switch (claim.status) {
            .claimed, .duplicate, .predecessor_unknown, .invalid_predecessor => true,
            else => false,
        };
        if (claim.released and committed) {
            if (self.credit_verdicts.contains(id)) return;
            const key = self.allocator.dupe(u8, id) catch return; // shortcut: on OOM the verdict is sent twice, as before
            self.credit_verdicts.put(self.allocator, key, {}) catch self.allocator.free(key);
        } else if (self.credit_verdicts.fetchRemove(id)) |kv| self.allocator.free(kv.key);
    }

    /// For a released write, the park credit publishes the terminal verdict
    /// (`deliverParkVerdicts`, settled after its PubAck). If the bridge stops after JetStream
    /// stores the verdict but before PostgreSQL records delivery, recovery may publish it
    /// again. Sending it here as well gave every released write two (ingress_release.py).
    /// `failed` follows a full rollback, which took the credit with it: that one is still ours.
    fn creditOwnsVerdict(self: *MutationListener, msg_id: []const u8, status: []const u8) bool {
        return !std.mem.eql(u8, status, "failed") and self.credit_verdicts.contains(msg_id);
    }

    fn clearCreditVerdicts(self: *MutationListener) void {
        var it = self.credit_verdicts.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.credit_verdicts.clearRetainingCapacity();
    }

    fn processOne(self: *MutationListener, conn: ?*c.PGconn, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage) void {
        const payload = msg.msg.data;

        // Subject first: it carries the identity, the table and the verb, and
        // all three are refused before a byte of the payload is decoded.
        const subject = admission.originalSubject(msg.msg, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch {
            msg.ack() catch {};
            return;
        };
        const mutation = parseSubject(subject, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch |err| {
            // `warn`, not `err` — and not `info` either. Client-caused like the
            // refusals below, so it is not the operator's to fix. But it is the
            // one client fault where **nobody is told**: the principal lives in
            // the subject, and the subject is what failed to parse, so there is
            // no address to send a verdict to. Worth keeping visible for exactly
            // that reason.
            log.warn("⚠️  Malformed mutation subject '{s}' ({}): dead-lettering, and no verdict is addressable", .{ subject, err });
            self.deadLetter(conn_nats, msg, payload, err);
            msg.ack() catch {};
            return;
        };

        if (isForbiddenTable(mutation.table)) {
            // Policy, not a fault: a client reaching for this table is refused by
            // design. Worth tracing — it is the one refusal that would matter if
            // it ever *succeeded* — but it asks nothing of the operator.
            log.info(
                "⛔ '{s}' refused writes to '{s}': the bridge's own table, where a forged row would publish a fabricated schema to every client",
                .{ mutation.principal, mutation.table },
            );
            self.deadLetter(conn_nats, msg, payload, error.ForbiddenTable);
            self.refuseForbidden(conn_nats, msg, mutation.principal);
            return;
        }
        if (!hasValidMessageId(msg)) {
            refuseUnidentified(self, conn_nats, msg, payload, mutation);
            return;
        }
        if (self.rateLimited(conn, conn_nats, msg, mutation)) return;

        // Each attempt starts with no remembered reason, so a verdict can only
        // ever quote a failure from *this* message.
        self.clearFailure();

        // The receipt first, before the table's metadata, grants or the GC watermark are
        // consulted: a write that already committed is answered from its receipt even if
        // its table changed or went since. One explicit transaction holds the claim, the
        // write and its outcome, so all three commit together or not at all.
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const principal_z = a.dupeSentinel(u8, mutation.principal, 0) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        const id_z = a.dupeSentinel(u8, msgIdOf(msg).?, 0) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        // Three exchanges when it succeeds: (1) BEGIN, the claim, SAVEPOINT, the GC floor and
        // the incarnation; (2) the write and its classify; (3) the outcome, the deferred
        // constraints, COMMIT.
        const envelope = ordered_ingress.parse(a, payload, id_z) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        const publication_z = a.dupeSentinel(u8, self.publication, 0) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        const stamped_table: ?[:0]const u8 = if (envelope.incarnation == null) null else a.dupeSentinel(u8, mutation.table, 0) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        var begun = receipts.begin(a, conn, principal_z, id_z, subject, payload, if (envelope.ordered) .{ .predecessor = envelope.predecessor, .publication = publication_z } else null, stamped_table) catch
            return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        defer begun.deinit();
        var claim = begun.claim;
        self.noteClaim(id_z, claim);
        if (claim.status == .waiting) {
            receipts.rollback(conn);
            self.parkWaiting(a, conn, conn_nats, msg, mutation, subject, envelope.predecessor);
            return;
        }
        if (envelope.ordered and claim.park_work and claim.status == .claimed) self.ordered_work_claimed = true;
        const dependency_unknown = claim.status == .predecessor_unknown;
        const bad_predecessor = claim.status == .invalid_predecessor;
        if (dependency_unknown or bad_predecessor) claim.status = .claimed;
        if (claim.status == .claimed and (dependency_unknown or bad_predecessor or envelope.refusal != null)) {
            self.clearFailure();
            const status: []const u8 = if (dependency_unknown) "indeterminate" else "rejected";
            const reason: []const u8 = if (dependency_unknown) "PredecessorUnknown" else if (bad_predecessor) "InvalidPredecessor" else @errorName(envelope.refusal.?);
            const result = receipts.outcomeJson(a, .{ .status = status, .reason = reason }) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
            receipts.finishOne(conn, principal_z, id_z, claim.fingerprint.?, result) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
            receipts.commit(conn, null) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
            self.publishVerdict(conn_nats, msg, mutation.principal, status, reason);
            msg.ack() catch {};
            return;
        }
        if (claim.status == .expired or claim.status == .exhausted or claim.status == .duplicate) {
            // An ordered lookup may have released a park into a credit, even without
            // claiming an application write. Keep that deletion on terminal exits.
            if (claim.status == .duplicate) {
                receipts.commitReplicated(conn) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
            } else if (envelope.ordered) receipts.commit(conn, null) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        }
        if (claim.status != .claimed) {
            receipts.rollback(conn); // the claim inserted nothing
            self.answerUnclaimed(a, conn_nats, msg, mutation, claim);
            msg.ack() catch {};
            return;
        }
        requireTransaction(conn) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        // The floor, taken in THIS transaction and under the shared floor lock (see `readGcFloor`).
        self.readGcFloor(begun.floor) catch {
            receipts.rollback(conn);
            self.clearFailure();
            self.retryOrFail(conn_nats, msg, mutation.principal, "GcFloorUnavailable");
            return;
        };
        // The incarnation gate (see `applyBatched`), in THIS transaction: the lock it takes
        // holds until COMMIT. A confirmed change is this write's durable outcome.
        if (envelope.incarnation) |stamp| switch (checkIncarnation(begun.incarnation, mutation.table, stamp)) {
            .current => pauseAt(.incarnation_pause),
            .changed => {
                log.info("⛔ Mutation refused [{s}] on '{s}': made against incarnation {d}, the table is another one now (not retrying)", .{ mutation.principal, mutation.table, stamp });
                if (!self.recordRejection(a, conn, principal_z, id_z, claim.fingerprint, "TableIncarnationChanged")) return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
                self.deadLetter(conn_nats, msg, payload, error.TableIncarnationChanged);
                self.publishVerdict(conn_nats, msg, mutation.principal, "rejected", "TableIncarnationChanged");
                msg.ack() catch {};
                return;
            },
            .unknown => {
                receipts.rollback(conn);
                self.clearFailure();
                self.retryOrFail(conn_nats, msg, mutation.principal, "IncarnationUnavailable");
                return;
            },
        };

        self.parked_attempt = self.parked_replay;
        self.handleMutation(mutation, payload, conn) catch |err| {
            // A SQLSTATE the server returned and we recognise as permanent ends the
            // retries now: waiting cannot change a privilege or a constraint.
            const hopeless = sqlstateIsPermanent(self.lastSqlstate());
            // Retrying a malformed payload cannot help: the bytes will not
            // improve. Before this split, one bad message NAK'd forever at one
            // attempt per second and the queue never advanced past it.
            if (isPermanent(err) or hopeless) {
                if (isOperatorFault(err)) {
                    // One line for every operator fault: the specific reason was
                    // already logged where it was detected (`tableMeta`), and
                    // `DbAllocatedKey` is not a catalogue disagreement — it is
                    // the table's key shape — so this stays generic.
                    log.err(
                        "🔴 '{s}' cannot accept writes ({}): only a migration or a zebridge_enable change can fix this. Preflight reports it at boot; see the line above for the reason.",
                        .{ mutation.table, err },
                    );
                } else if (hopeless) {
                    // `info`: PostgreSQL evaluated the statement and refused it, which is
                    // the boundary doing its job; if the *grant* were the mistake,
                    // preflight would already have said so at boot.
                    log.info("⛔ Mutation refused [{s}] on '{s}': SQLSTATE {s} (not retrying)", .{ mutation.principal, mutation.table, self.lastSqlstate() });
                } else {
                    // Traced, not raised: the client is the only one who can fix a
                    // payload, and the verdict below is how they are told.
                    log.info("⛔ Mutation refused [{s}] on '{s}': {} (not retrying)", .{ mutation.principal, mutation.table, err });
                }
                // The refusal is this write's outcome: its receipt records it, so a retry
                // is answered `rejected` without running again.
                if (!self.recordRejection(a, conn, principal_z, id_z, claim.fingerprint, @errorName(err))) return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
                self.deadLetter(conn_nats, msg, payload, err);
                self.publishVerdict(conn_nats, msg, mutation.principal, "rejected", @errorName(err));
                // ACK, not NACK: the message is handled — badly, but finally.
                msg.ack() catch {};
                return;
            }

            // Transient: nothing is recorded, so the next attempt claims afresh.
            receipts.rollback(conn);
            // Every other SQL error lands here, and gets the full retry budget. On the
            // last attempt the bridge stops pretending it is transient: it says why and
            // ACKs. The delivery count is parsed off the ack subject by the library.
            if (msg.metadata.num_delivered >= config.Nats.mutation_max_deliver) {
                log.err(
                    "🔴 Mutation failed on the last of {d} attempts [{s}] on '{s}': {} ({s})",
                    .{ config.Nats.mutation_max_deliver, mutation.principal, mutation.table, err, self.lastSqlstate() },
                );
                self.deadLetter(conn_nats, msg, payload, err);
                // `failed` is not definitive, so it has no receipt: the client may retry.
                self.publishVerdict(conn_nats, msg, mutation.principal, "failed", @errorName(err));
                msg.ack() catch {};
                return;
            }
            if (self.parked_replay) return;
            log.err("Failed to handle mutation, will retry: {}", .{err});
            retryLater(msg);
            utils.sleep(1 * std.time.ns_per_s);
            return;
        };

        const outcome = receipts.outcomeJson(a, .{
            .status = self.last_outcome.wireName(),
            .reason = if (self.last_clamped) "version_clamped" else "",
            .version = self.lastVersion(),
        }) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        requireTransaction(conn) catch return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);

        // The application's deferred constraints are checked before COMMIT, while this
        // write can still be rolled back alone: at COMMIT their failure would take the
        // receipt with it. When enabled, the guard is closed first, so its check passes.
        var failure: receipts.Failure = .{};
        const fp = claim.fingerprint orelse return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
        receipts.finishCommit(a, conn, principal_z, id_z, fp, outcome, faultAt(.commit_before_receipts), &failure) catch |err| switch (err) {
            error.DeferredRefused => {
                const sqlstate = std.mem.sliceTo(&failure.sqlstate, 0);
                self.rememberFailure(sqlstate, failure.message[0..failure.message_len]);
                if (!sqlstateIsPermanent(sqlstate)) {
                    receipts.rollback(conn);
                    log.err("Deferred constraint check failed ({s}), will retry", .{sqlstate});
                    return self.retryOrFail(conn_nats, msg, mutation.principal, "MutationFailed");
                }
                log.info("⛔ Mutation refused at its deferred constraints [{s}] on '{s}': SQLSTATE {s}", .{ mutation.principal, mutation.table, sqlstate });
                if (!self.recordRejection(a, conn, principal_z, id_z, claim.fingerprint, "MutationFailed")) return self.receiptTrouble(conn, conn_nats, msg, mutation.principal);
                self.deadLetter(conn_nats, msg, payload, error.MutationFailed);
                self.publishVerdict(conn_nats, msg, mutation.principal, "rejected", "MutationFailed");
                msg.ack() catch {};
                return;
            },
            error.ReceiptInfrastructure => return self.receiptTrouble(conn, conn_nats, msg, mutation.principal),
            else => {
                // Refused or lost at COMMIT: nothing is answered. The redelivery claims
                // again and finds the receipt if the commit did happen.
                receipts.rollback(conn);
                log.warn("⚠️  COMMIT failed for [{s}] on '{s}': retried, and answered from its receipt if it committed", .{ mutation.principal, mutation.table });
                return self.retryOrFail(conn_nats, msg, mutation.principal, "CommitFailed");
            },
        };

        if (self.parked_replay and faultAt(.ordered_after_commit)) std.process.exit(70);

        // ⚠️ A verdict on **every** write that PostgreSQL accepted, not only the
        // ones that changed something. PROTOCOL.md §7.1 makes a client's outbox
        // rule "pop only on a definitive reply", and the three definitive replies
        // are all successes at the SQL level — `accepted`, `stale`, `row_deleted`.
        if (self.last_clamped) {
            log.info(
                "🕒 clamped a version too far ahead [{s}] on '{s}' → {s}",
                .{ mutation.principal, mutation.table, self.lastVersion() },
            );
        }
        self.publishVerdict(
            conn_nats,
            msg,
            mutation.principal,
            self.last_outcome.wireName(),
            if (self.last_clamped) "version_clamped" else "",
        );

        msg.ack() catch {};
    }

    const BatchCtx = struct {
        arena: std.heap.ArenaAllocator,
        pending: std.ArrayList(Pending) = .empty,
        entered: bool = false,
        /// The first pending write of the open pipeline segment: a batch closes a segment
        /// to re-read a table's layout (no synchronous query in pipeline mode) and goes on.
        drain_from: usize = 0,

        const Pending = struct {
            msg: *nats.JetStreamMessage,
            principal: []const u8,
            table: []const u8,
            classify_sql: [:0]const u8,
            classify_params: []const ?[*:0]const u8,
            affected0: bool = false,
            outcome: WriteOutcome = .applied,
            clamped: bool = false,
            version_buf: [64]u8 = undefined,
            version_len: usize = 0,
        };
    };

    /// One fetched message of a batch, from validation to its verdict.
    const BatchItem = struct {
        msg: *nats.JetStreamMessage,
        mutation: Mutation,
        route: []const u8,
        principal_z: [:0]const u8,
        id_z: [:0]const u8,
        /// The batch's first message with this (principal, ID): itself, or the one a
        /// repeat is answered like.
        first: usize,
        claim: receipts.Claim = .{ .status = .claimed },
        /// Its index in the batch's pending writes, once sent.
        pending: ?usize = null,
        /// Refused before any of its SQL was sent (a payload the bridge cannot apply, a
        /// table that cannot take writes): its outcome is `rejected`, recorded with the
        /// batch, and the batch goes on.
        refused: ?anyerror = null,
        /// Its table's layout was re-read once for it already (a stale-cache candidate).
        rechecked: bool = false,
        envelope: ordered_ingress.Envelope = .{},
    };

    /// The fetched messages that are writes to apply, in order, copied to `out`. The others are
    /// answered here, once, however often a failed batch is judged again: a subject that says
    /// nothing, the bridge's own tables, no message ID, over the rate limit.
    fn admit(self: *MutationListener, conn: ?*c.PGconn, conn_nats: *nats.Connection, msgs: []const *nats.JetStreamMessage, out: []*nats.JetStreamMessage) []const *nats.JetStreamMessage {
        var n: usize = 0;
        for (msgs) |msg| {
            const payload = msg.msg.data;
            const subject = admission.originalSubject(msg.msg, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch {
                msg.ack() catch {};
                continue;
            };
            const mutation = parseSubject(subject, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix) catch |err| {
                log.warn("⚠️  Malformed mutation subject '{s}' ({}): dead-lettering, and no verdict is addressable", .{ subject, err });
                self.deadLetter(conn_nats, msg, payload, err);
                msg.ack() catch {};
                continue;
            };
            if (isForbiddenTable(mutation.table)) {
                log.info(
                    "⛔ '{s}' refused writes to '{s}': the bridge's own table, where a forged row would publish a fabricated schema to every client",
                    .{ mutation.principal, mutation.table },
                );
                self.deadLetter(conn_nats, msg, payload, error.ForbiddenTable);
                self.refuseForbidden(conn_nats, msg, mutation.principal);
                continue;
            }
            if (!hasValidMessageId(msg)) {
                refuseUnidentified(self, conn_nats, msg, payload, mutation);
                continue;
            }
            if (self.rateLimited(conn, conn_nats, msg, mutation)) continue;
            out[n] = msg;
            n += 1;
        }
        return out[0..n];
    }

    /// A fetched batch, in ONE explicit transaction across four pipeline rounds:
    ///
    ///   R1  BEGIN, every receipt key locked (`lock_receipts` takes them in hash order, so
    ///       concurrent batches never deadlock), then the claims, one per distinct
    ///       (principal, ID), predecessors before their successors
    ///   R2  the claimed writes, in fetch order, each after its own set_config
    ///   R3  only when a write touched zero rows: the classify probes (stale or deleted)
    ///   R4  every finish_receipts, then COMMIT, whose tag must say COMMIT
    ///
    /// A message that is not claimed (a duplicate, an expired or reused ID) never reaches
    /// R2: it is answered from its claim, and its table need not even exist any more. The
    /// table metadata is pre-warmed only for claimed writes, after R1 and outside pipeline
    /// mode (a cache miss issues its own synchronous query).
    ///
    /// Verdicts and acks come only after COMMIT is confirmed. Any failure rolls the whole
    /// transaction back, receipts included, and returns an error: the caller judges its
    /// writes again (see `judge`), which claims again. After an ambiguous COMMIT the
    /// replay is safe for the same reason: a committed write is found as a duplicate.
    ///
    /// Identities cannot bleed: every write and every classify probe begins with its own
    /// `set_config(zb.principal, is_local)`, re-scoping RLS inside the shared transaction.
    fn applyBatched(self: *MutationListener, conn: ?*c.PGconn, conn_nats: *nats.Connection, msgs: []const *nats.JetStreamMessage) !void {
        self.refusal = .none;
        var bc = BatchCtx{ .arena = std.heap.ArenaAllocator.init(self.allocator) };
        defer bc.arena.deinit();
        defer bc.pending.deinit(self.allocator);
        const a = bc.arena.allocator();

        var items: std.ArrayList(BatchItem) = .empty;
        defer items.deinit(self.allocator);

        for (msgs) |msg| {
            const subject = try admission.originalSubject(msg.msg, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix);
            const mutation = try parseSubject(subject, self.endpoint_topology.subject_mutations_prefix, self.endpoint_topology.leaf_prefix);
            const payload = msg.msg.data;
            const principal_z = try a.dupeSentinel(u8, mutation.principal, 0);
            const id_z = try a.dupeSentinel(u8, msgIdOf(msg).?, 0);
            var first = items.items.len;
            for (items.items, 0..) |it, k| {
                if (std.mem.eql(u8, it.principal_z, principal_z) and std.mem.eql(u8, it.id_z, id_z)) {
                    first = k;
                    break;
                }
            }
            const envelope = try ordered_ingress.parse(a, payload, id_z);
            try items.append(self.allocator, .{ .msg = msg, .mutation = mutation, .route = subject, .principal_z = principal_z, .id_z = id_z, .first = first, .envelope = envelope });
        }
        if (items.items.len == 0) return;

        // ── R1: BEGIN and the claims ──
        var order: std.ArrayList(usize) = .empty;
        for (items.items, 0..) |it, k| if (it.first == k) try order.append(a, k);
        // Stable topological order. Cycles remain at the end and the SQL gate parks
        // them; presence in this array alone never certifies predecessor completion.
        var sorted: std.ArrayList(usize) = .empty;
        while (sorted.items.len < order.items.len) {
            const before = sorted.items.len;
            for (order.items) |k| {
                if (std.mem.findScalar(usize, sorted.items, k) != null) continue;
                var blocked = false;
                if (items.items[k].envelope.predecessor) |pred| for (order.items) |j| {
                    if (std.mem.eql(u8, items.items[k].principal_z, items.items[j].principal_z) and std.mem.eql(u8, pred, items.items[j].id_z) and std.mem.findScalar(usize, sorted.items, j) == null) {
                        blocked = true;
                        break;
                    }
                };
                if (!blocked) try sorted.append(a, k);
            }
            if (sorted.items.len == before) {
                for (order.items) |k| if (std.mem.findScalar(usize, sorted.items, k) == null) {
                    try sorted.append(a, k);
                };
                break;
            }
        }
        order = sorted;
        // From here on, ANY error return (allocation failures included) leaves the
        // connection idle and outside any transaction, ready for the per-message replay.
        errdefer self.abandonTransaction(conn);
        // One lookup call for the whole batch, a principal per row: a function call costs
        // about 60 µs beyond its rows, and one call per principal made a batch from many
        // devices pay it per device. `order` is fetch order with each predecessor
        // moved before its successors; the lock order is `lock_receipts`' own, not this one.
        if (c.PQenterPipelineMode(conn) != 1) return error.MutationFailed;
        var sent_ok = c.PQsendQueryParams(conn, "BEGIN", 0, null, null, null, null, 0) == 1;
        // Every receipt key locked first, in one call, before any receipt is read: a
        // concurrent duplicate waits here and then finds the winner's receipt.
        {
            const principals = try a.alloc([:0]const u8, order.items.len);
            const ids = try a.alloc([:0]const u8, order.items.len);
            for (order.items, 0..) |k, n| {
                principals[n] = items.items[k].principal_z;
                ids[n] = items.items[k].id_z;
            }
            sent_ok = sent_ok and try receipts.sendLocks(a, conn, principals, ids);
        }
        {
            const span = order.items;
            const principals = try a.alloc([:0]const u8, span.len);
            const ids = try a.alloc([:0]const u8, span.len);
            const routes = try a.alloc([]const u8, span.len);
            const payloads = try a.alloc([]const u8, span.len);
            for (span, 0..) |k, n| {
                principals[n] = items.items[k].principal_z;
                ids[n] = items.items[k].id_z;
                routes[n] = items.items[k].route;
                payloads[n] = items.items[k].msg.msg.data;
            }
            const flags = try a.alloc(bool, span.len);
            const preds = try a.alloc(?[:0]const u8, span.len);
            var any_ordered = false;
            for (span, 0..) |k, n| {
                flags[n] = items.items[k].envelope.ordered;
                preds[n] = items.items[k].envelope.predecessor;
                any_ordered = any_ordered or flags[n];
            }
            sent_ok = sent_ok and (if (any_ordered) try receipts.sendOrderedClaims(a, conn, principals, ids, routes, payloads, flags, preds, try a.dupeSentinel(u8, self.publication, 0)) else try receipts.sendClaims(a, conn, principals, ids, routes, payloads));
        }
        // The GC floor, in the same round: after BEGIN, inside the transaction that will hold
        // the writes, under the shared floor lock until COMMIT (see `readGcFloor`). It was
        // its own round trip, one of four per batch, 17 ms each to a database in another
        // building; its result is read with the claims, before any write is built.
        sent_ok = sent_ok and c.PQsendQueryParams(conn, receipts.gc_floor_sql, 0, null, null, null, null, 0) == 1;
        // The incarnation gate, in the same round: every table a stamped write names, locked
        // until COMMIT (see `lock_incarnations`). Taken for repeats too, whose receipts win
        // over it below: a lock costs nothing they would notice.
        var stamped_tables: std.ArrayList([:0]const u8) = .empty;
        for (items.items) |it| if (it.envelope.incarnation != null) {
            for (stamped_tables.items) |t| {
                if (std.mem.eql(u8, t, it.mutation.table)) break;
            } else try stamped_tables.append(a, try a.dupeSentinel(u8, it.mutation.table, 0));
        };
        if (stamped_tables.items.len > 0) sent_ok = sent_ok and try sendIncarnationLocks(a, conn, stamped_tables.items);
        const rounds: usize = if (stamped_tables.items.len > 0) 5 else 4;
        var failed_at: usize = 0;
        if (!sent_ok or c.PQpipelineSync(conn) != 1) return error.MutationFailed;
        const r1 = try receipts.collect(a, conn, rounds, &failed_at);
        defer receipts.clearAll(r1);
        try self.leavePipeline(conn);
        if (failed_at == 3) {
            log.err("🔴 the GC floor could not be read ({s}) — writes are retried, not let through unchecked (re-apply init.write.template.sql if zebridge_gc_floor_acquire is missing)", .{c.PQerrorMessage(conn)});
            return error.MutationFailed;
        }
        // `collect` sets failed_at to the result count on success: an index only when a
        // result failed. An unstamped batch expects four, so 4 is its success, not the gate.
        if (failed_at != r1.len and failed_at == 4) {
            log.err("🔴 the table incarnations could not be read or locked ({s}) — stamped writes are retried, not let through unchecked (re-apply init.write.template.sql if zebridge_private.lock_incarnations is missing)", .{c.PQerrorMessage(conn)});
            return error.MutationFailed;
        }
        if (failed_at != r1.len) return error.ReceiptInfrastructure;
        try self.readGcFloor(r1[3]);
        if (faultAt(.oom_in_claims)) return error.OutOfMemory;
        if (faultAt(.reset_after_claims)) c.PQreset(conn); // the transaction and its claims are gone
        try requireTransaction(conn);
        {
            const claims = try a.alloc(receipts.Claim, order.items.len);
            try receipts.readClaims(a, r1[2], claims);
            for (order.items, claims) |k, claim| {
                items.items[k].claim = claim;
                self.noteClaim(items.items[k].id_z, claim);
            }
        }
        for (items.items, 0..) |*it, k| {
            if (it.first == k) continue;
            const f = items.items[it.first];
            const same = std.mem.eql(u8, f.route, it.route) and std.mem.eql(u8, f.msg.msg.data, it.msg.msg.data);
            it.claim = .{ .status = if (same) .repeat else .conflict };
        }

        for (items.items) |*it| {
            if (it.envelope.ordered and it.claim.park_work and it.claim.status == .claimed) self.ordered_work_claimed = true;
            if (it.claim.status == .predecessor_unknown) {
                it.claim.status = .claimed;
                it.refused = error.PredecessorUnknown;
            }
            if (it.claim.status == .invalid_predecessor) {
                it.claim.status = .claimed;
                it.refused = error.InvalidPredecessor;
            }
            if (it.claim.status == .claimed and it.envelope.refusal != null) it.refused = it.envelope.refusal;
        }
        // A claimed write's stamp against its table's incarnation. Each write gets its own
        // outcome: a stale one is refused, the others of the batch go on. An undecidable read
        // (no incarnation recorded) fails the batch: the replay retries each write alone.
        if (stamped_tables.items.len > 0) for (items.items) |*it| {
            if (it.claim.status != .claimed or it.refused != null) continue;
            const stamp = it.envelope.incarnation orelse continue;
            switch (incarnationRow(r1[4], it.mutation.table, stamp)) {
                .current => {},
                .changed => it.refused = error.TableIncarnationChanged,
                .unknown => {
                    log.warn("⚠️  no incarnation recorded for '{s}': its stamped writes are retried", .{it.mutation.table});
                    return error.MutationFailed;
                },
            }
        };
        if (stamped_tables.items.len > 0) pauseAt(.incarnation_pause);

        // Pre-warm the metas of the claimed writes only, outside pipeline mode. A table
        // that cannot take writes refuses its write here, deterministically, as long as
        // the transaction is intact; any other failure fails the batch.
        for (items.items) |*it| {
            if (it.claim.status != .claimed or it.refused != null) continue;
            _ = self.tableMeta(conn, it.mutation.table) catch |err| {
                if ((isPermanent(err) or isOperatorFault(err)) and c.PQtransactionStatus(conn) == c.PQTRANS_INTRANS) {
                    it.refused = err;
                    continue;
                }
                return err;
            };
        }

        // ── R2: the claimed writes, in fetch order ──
        // Only inside the transaction that holds the claims: sent after a lost one, they
        // would run in an implicit transaction of their own and commit with no receipt.
        try requireTransaction(conn);
        self.batch_ctx = &bc;
        {
            defer self.batch_ctx = null;
            var n: usize = 0;
            while (n < order.items.len) : (n +%= 1) {
                const it = &items.items[order.items[n]];
                if (it.claim.status != .claimed or it.refused != null) continue;
                self.clearFailure();
                const sent_before = bc.pending.items.len;
                self.handleMutation(it.mutation, it.msg.msg.data, conn) catch |err| {
                    const unsent = bc.pending.items.len == sent_before;
                    // A schema-shaped refusal may be a stale cached layout (a column added
                    // since it was read): close this segment, re-read the layout outside
                    // pipeline mode, still in the transaction, and retry this write once.
                    if (unsent and !it.rechecked and (err == error.UnknownColumn or err == error.MissingPrimaryKey)) {
                        if (bc.entered) {
                            try self.drainBatch(conn, &bc);
                            bc.entered = false;
                            bc.drain_from = bc.pending.items.len;
                            try requireTransaction(conn);
                        }
                        self.invalidate(it.mutation.table);
                        _ = try self.tableMeta(conn, it.mutation.table);
                        log.info("Mutation listener: '{s}' re-read from the catalog inside a batch after {s}; retrying that write once", .{ it.mutation.table, @errorName(err) });
                        try requireTransaction(conn);
                        it.rechecked = true;
                        n -%= 1; // the same write again (wrapping: the loop's +%= 1 lands back on it)
                        continue;
                    }
                    // Refused before any of its SQL was sent (nothing joined the batch's
                    // pending writes): a deterministic refusal is this write's outcome, and
                    // the others go on in order. Anything else ends the open pipeline
                    // cleanly, and the ROLLBACK that follows undoes what it ran.
                    if (unsent and (isPermanent(err) or isOperatorFault(err))) {
                        it.refused = err;
                        continue;
                    }
                    self.abortOpenPipeline(conn, &bc);
                    return err;
                };
                bc.pending.items[bc.pending.items.len - 1].msg = it.msg;
                it.pending = bc.pending.items.len - 1;
            }
        }
        // The last segment, if one is still open. A layout re-read may have closed it
        // already, so classification below does not depend on it.
        if (bc.entered) {
            try self.drainBatch(conn, &bc);
            try requireTransaction(conn);
        }
        // ── R3: every zero-affected write, of any segment, classified INSIDE the
        //    transaction. Skipping it would record such a write's default `accepted`
        //    when it was stale or its row deleted. ──
        var need = false;
        for (bc.pending.items) |pnd| need = need or pnd.affected0;
        if (need) {
            try self.classifyRound(conn, &bc);
            try requireTransaction(conn);
        }

        // ── R4: the outcomes and COMMIT ──
        var done: std.ArrayList(usize) = .empty;
        for (order.items) |k| if (items.items[k].pending != null or items.items[k].refused != null) try done.append(a, k);
        if (done.items.len == 0) {
            // Ordered expiry may have produced release credits. With writes below, their own
            // COMMIT covers the duplicates of the batch.
            const duplicates = for (items.items) |it| {
                if (it.claim.status == .duplicate) break true;
            } else false;
            if (duplicates) try receipts.commitReplicated(conn) else try receipts.commit(conn, null);
        } else {
            // The transaction must still hold the claims and the writes: a COMMIT sent
            // outside one answers only a warning, with the very tag COMMIT.
            try requireTransaction(conn);
            // One record call for every decided write in `order`, a principal per row.
            if (c.PQenterPipelineMode(conn) != 1) return error.MutationFailed;
            sent_ok = true;
            // Test fault: COMMIT after the writes, with no receipt (and no close_guard).
            const skip_receipts = faultAt(.commit_before_receipts);
            if (!skip_receipts) {
                const span = done.items;
                const principals = try a.alloc([:0]const u8, span.len);
                const ids = try a.alloc([:0]const u8, span.len);
                const fps = try a.alloc([:0]const u8, span.len);
                const outcomes = try a.alloc([:0]const u8, span.len);
                for (span, 0..) |k, n| {
                    principals[n] = items.items[k].principal_z;
                    ids[n] = items.items[k].id_z;
                    fps[n] = items.items[k].claim.fingerprint orelse return error.ReceiptInfrastructure;
                    if (items.items[k].refused) |err| {
                        outcomes[n] = try receipts.outcomeJson(a, .{ .status = if (err == error.PredecessorUnknown) "indeterminate" else "rejected", .reason = @errorName(err) });
                        continue;
                    }
                    const pnd = bc.pending.items[items.items[k].pending.?];
                    outcomes[n] = try receipts.outcomeJson(a, .{
                        .status = pnd.outcome.wireName(),
                        .reason = if (pnd.clamped) "version_clamped" else "",
                        .version = pnd.version_buf[0..pnd.version_len],
                    });
                }
                sent_ok = sent_ok and try receipts.sendFinishes(a, conn, principals, ids, fps, outcomes);
                if (faultAt(.oom_in_finishes)) return error.OutOfMemory; // the record queued, the pipeline open
            }
            // close_guard verifies the receipts are exactly the undecided set.
            const close = receipts.guard and !skip_receipts;
            if (close) sent_ok = sent_ok and c.PQsendQueryParams(conn, receipts.close_sql, 0, null, null, null, null, 0) == 1;
            const finishes = @as(usize, @intFromBool(!skip_receipts)) + @intFromBool(close);
            sent_ok = sent_ok and c.PQsendQueryParams(conn, "COMMIT", 0, null, null, null, null, 0) == 1;
            if (!sent_ok or c.PQpipelineSync(conn) != 1) return error.MutationFailed;
            // Lost before the COMMIT's answer: ambiguous. The replay claims again, and a
            // write that did commit is found as a duplicate.
            const r4 = try receipts.collect(a, conn, finishes + 1, &failed_at);
            defer receipts.clearAll(r4);
            try self.leavePipeline(conn);
            // A receipt or the guard refused (receipt trouble) or the COMMIT refused (a
            // deferred constraint, or B's open guard): nothing committed. The replay judges
            // each write alone.
            if (failed_at < finishes) return error.ReceiptInfrastructure;
            if (failed_at == finishes) {
                const state = c.PQresultErrorField(r4[finishes], c.PG_DIAG_SQLSTATE);
                if (state != null and std.mem.startsWith(u8, std.mem.span(state), "23")) self.refusal = .commit;
            }
            if (failed_at != r4.len or !receipts.committed(r4[finishes])) return error.MutationFailed;
        }

        if (self.parked_replay and faultAt(.ordered_after_commit)) std.process.exit(70);

        // ── Verdicts and acks, now that the outcomes are durable ──
        var waiting: std.ArrayList(usize) = .empty;
        for (items.items, 0..) |it, k| {
            const src = if (it.claim.status == .repeat) items.items[it.first] else it;
            if (src.claim.status == .claimed and src.refused != null) {
                const err = src.refused.?;
                self.clearFailure();
                if (it.claim.status == .claimed) {
                    if (isOperatorFault(err)) {
                        log.err("🔴 '{s}' cannot accept writes ({}): only a migration or a zebridge_enable change can fix this. Preflight reports it at boot; see the line above for the reason.", .{ it.mutation.table, err });
                    } else {
                        log.info("⛔ Mutation refused [{s}] on '{s}': {} (not retrying)", .{ it.mutation.principal, it.mutation.table, err });
                    }
                }
                if (err != error.PredecessorUnknown) self.deadLetter(conn_nats, it.msg, it.msg.msg.data, err);
                self.publishVerdict(conn_nats, it.msg, it.mutation.principal, if (err == error.PredecessorUnknown) "indeterminate" else "rejected", @errorName(err));
            } else if (src.claim.status == .claimed) {
                const pnd = bc.pending.items[src.pending.?];
                self.last_sqlstate_len = 0;
                self.last_error_len = 0;
                self.last_clamped = pnd.clamped;
                self.last_version_len = pnd.version_len;
                @memcpy(self.last_version_buf[0..pnd.version_len], pnd.version_buf[0..pnd.version_len]);
                if (pnd.clamped and it.claim.status == .claimed) {
                    log.info("🕒 clamped a future version [{s}] → {s}", .{ pnd.principal, self.lastVersion() });
                }
                self.publishVerdict(conn_nats, it.msg, it.mutation.principal, pnd.outcome.wireName(), if (pnd.clamped) "version_clamped" else "");
            } else if (src.claim.status == .waiting) {
                waiting.append(a, k) catch self.parkWaiting(a, conn, conn_nats, it.msg, it.mutation, it.route, it.envelope.predecessor);
                continue;
            } else {
                self.answerUnclaimed(a, conn_nats, it.msg, it.mutation, src.claim);
            }
            it.msg.ack() catch {};
        }
        if (waiting.items.len == 0) return;
        const states = self.parkBatch(a, conn, items.items, waiting.items) catch |err| {
            // One write may be what failed it: each alone, so the others are still parked.
            log.warn("⚠️  {d} waiting write(s) could not be parked together ({s}) — one at a time", .{ waiting.items.len, @errorName(err) });
            for (waiting.items) |k| {
                const it = items.items[k];
                self.parkWaiting(a, conn, conn_nats, it.msg, it.mutation, it.route, it.envelope.predecessor);
            }
            return;
        };
        for (waiting.items, states) |k, state| {
            const it = items.items[k];
            self.answerParked(a, conn, conn_nats, it.msg, it.principal_z, it.id_z, state);
        }
    }

    /// The writes of a batch that wait, parked in one call: each alone paid a round trip,
    /// 30 ms each to a database in another building, with its lane's other writes behind it.
    fn parkBatch(self: *MutationListener, a: std.mem.Allocator, conn: ?*c.PGconn, items: anytype, waiting: []const usize) ![]const []const u8 {
        _ = self;
        if (c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) return error.ReceiptInfrastructure;
        const n = waiting.len;
        const principals = try a.alloc([:0]const u8, n);
        const ids = try a.alloc([:0]const u8, n);
        const routes = try a.alloc([]const u8, n);
        const payloads = try a.alloc([]const u8, n);
        const preds = try a.alloc(?[:0]const u8, n);
        const sequences = try a.alloc(u64, n);
        for (waiting, 0..) |k, i| {
            const it = items[k];
            principals[i] = it.principal_z;
            ids[i] = it.id_z;
            routes[i] = it.route;
            payloads[i] = it.msg.msg.data;
            preds[i] = it.envelope.predecessor;
            sequences[i] = it.msg.metadata.sequence.stream;
        }
        return ordered_ingress.parkAll(a, conn, principals, ids, routes, payloads, preds, sequences);
    }

    /// Leave pipeline mode after a round. A connection that cannot is reset, which ends
    /// the transaction: that is an error, never a quiet continuation.
    fn leavePipeline(self: *MutationListener, conn: ?*c.PGconn) !void {
        _ = self;
        if (c.PQpipelineStatus(conn) == c.PQ_PIPELINE_OFF) return;
        while (c.PQgetResult(conn)) |r| c.PQclear(r);
        if (c.PQexitPipelineMode(conn) != 1) {
            log.err("🔴 Could not leave pipeline mode ({s}) — the connection will be reset", .{c.PQerrorMessage(conn)});
            c.PQreset(conn);
            return error.TransactionLost;
        }
    }

    /// The batch's transaction must still be open, between rounds: a reset or a lost
    /// connection ends it, and with it the claims.
    fn requireTransaction(conn: ?*c.PGconn) !void {
        if (c.PQtransactionStatus(conn) != c.PQTRANS_INTRANS) return error.TransactionLost;
    }

    /// Every error after BEGIN ends here. A pipeline still open is ended by a reset (the
    /// session ends, so does its transaction); otherwise ROLLBACK. Either way the
    /// connection is left idle and outside any transaction, or reset, before the replay.
    fn abandonTransaction(self: *MutationListener, conn: ?*c.PGconn) void {
        _ = self;
        if (c.PQpipelineStatus(conn) != c.PQ_PIPELINE_OFF) {
            log.warn("⚠️  batch abandoned with a pipeline open: resetting the writer connection", .{});
            c.PQreset(conn);
            return;
        }
        if (c.PQstatus(conn) != c.CONNECTION_OK) {
            c.PQreset(conn);
            return;
        }
        receipts.rollback(conn);
        if (c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) c.PQreset(conn);
    }

    /// Test-only fault injection: compiled in only with `-Dtest-faults=true` (the fault-test
    /// binary of scripts/scenarios/receipt_faults.py); every other build has none, and no
    /// environment variable can turn it on. ZB_TEST_FAULT picks the point; each fault that
    /// actually fires logs `ZB_TEST_FAULT <point> fired`, which the scenario asserts.
    /// commit_before_receipts fires once per process: the replay then runs normally, so
    /// the scenario sees what that one COMMIT left behind.
    const TestFault = enum { none, reset_after_claims, oom_in_claims, oom_in_finishes, commit_before_receipts, ordered_after_commit, park_before_ack, incarnation_pause };
    var test_fault: ?TestFault = null;
    var fired_once = false;
    fn faultAt(point: TestFault) bool {
        if (comptime !@import("build_options").test_faults) return false;
        if (testFault() != point) return false;
        if (point == .commit_before_receipts) {
            if (fired_once) return false;
            fired_once = true;
        }
        log.warn("ZB_TEST_FAULT {s} fired", .{@tagName(point)});
        return true;
    }
    /// Fault build: hold at `point` while the file `ZB_TEST_PAUSE_FILE` exists. The
    /// incarnation gate's window, between its check and the write, is held open this way so
    /// a test can run a DROP inside it and see it wait for the gate's lock.
    fn pauseAt(point: TestFault) void {
        if (!faultAt(point)) return;
        const path = std.c.getenv("ZB_TEST_PAUSE_FILE") orelse return;
        while (std.c.access(path, 0) == 0) utils.sleep(50 * std.time.ns_per_ms);
    }
    fn testFault() TestFault {
        if (test_fault) |f| return f;
        const v: []const u8 = if (std.c.getenv("ZB_TEST_FAULT")) |p| std.mem.span(p) else "";
        test_fault = std.meta.stringToEnum(TestFault, v) orelse .none;
        if (test_fault.? != .none) log.warn("⚠️  ZB_TEST_FAULT={s}: fault injection is ON (tests only)", .{v});
        return test_fault.?;
    }

    /// exec()'s send-only half: the principal + the write, queued into the open
    /// batch pipeline; the classify is copied aside for the deferred round.
    fn execBatchSend(
        self: *MutationListener,
        bc: *BatchCtx,
        conn: ?*c.PGconn,
        mutation: Mutation,
        sql_z: [:0]const u8,
        params: []const ?[*:0]const u8,
        classify_sql: []const u8,
        classify_params: []const ?[*:0]const u8,
    ) !void {
        if (!bc.entered) {
            if (c.PQenterPipelineMode(conn) != 1) {
                const msg_ptr = c.PQerrorMessage(conn);
                self.rememberFailure("", if (msg_ptr != null) std.mem.span(msg_ptr) else "");
                return error.MutationFailed;
            }
            bc.entered = true;
        }
        const a = bc.arena.allocator();
        const principal_z = try a.dupeSentinel(u8, mutation.principal, 0);
        const set_params = [_]?[*:0]const u8{principal_z.ptr};
        const set_sql = "SELECT set_config('" ++ config.Sync.principal_setting ++ "', $1, true)";
        if (c.PQsendQueryParams(conn, set_sql, 1, null, &set_params[0], null, null, 0) != 1 or
            c.PQsendQueryParams(
                conn,
                sql_z.ptr,
                @intCast(params.len),
                null,
                if (params.len > 0) &params[0] else null,
                null,
                null,
                0,
            ) != 1)
        {
            const msg_ptr = c.PQerrorMessage(conn);
            self.rememberFailure("", if (msg_ptr != null) std.mem.span(msg_ptr) else "");
            return error.MutationFailed;
        }
        // The classify materials outlive handleMutation's arena — copy them.
        const csql = try a.dupeSentinel(u8, classify_sql, 0);
        const cps = try a.alloc(?[*:0]const u8, classify_params.len);
        for (classify_params, 0..) |cp, k| {
            cps[k] = if (cp) |v| (try a.dupeSentinel(u8, std.mem.span(v), 0)).ptr else null;
        }
        try bc.pending.append(self.allocator, .{
            .msg = undefined, // the caller stamps it right after handleMutation returns
            .principal = mutation.principal,
            .table = mutation.table,
            .classify_sql = csql,
            .classify_params = cps,
        });
    }

    /// One sync for the whole batch, then N result-pairs read back in send order.
    /// Every safety rule here is inherited from exec()'s drain: null separators
    /// between statements, the trailing null AFTER the sync that must be consumed
    /// or `PQexitPipelineMode` fails and the connection wedges, ABORTED results
    /// for statements queued behind a failure, per-RESULT error messages.
    fn drainBatch(self: *MutationListener, conn: ?*c.PGconn, bc: *BatchCtx) !void {
        var exit_ok = true;
        defer if (exit_ok and c.PQexitPipelineMode(conn) != 1) {
            log.err("🔴 Could not leave pipeline mode ({s}) — the connection will be reset", .{c.PQerrorMessage(conn)});
            c.PQreset(conn);
        };

        if (c.PQpipelineSync(conn) != 1) {
            const msg_ptr = c.PQerrorMessage(conn);
            self.rememberFailure("", if (msg_ptr != null) std.mem.span(msg_ptr) else "");
            return error.MutationFailed;
        }

        var failed = false;
        var pi: usize = bc.drain_from; // which pending
        var stmt: usize = 0; // 0 = set_config, 1 = the write
        var nulls: usize = 0;
        const expect_stmts = (bc.pending.items.len - bc.drain_from) * 2;
        while (true) {
            const r = c.PQgetResult(conn);
            if (r == null) {
                nulls += 1;
                if (stmt == 1) {
                    pi += 1;
                    stmt = 0;
                } else stmt = 1;
                if (nulls > expect_stmts + 3) {
                    failed = true;
                    self.rememberFailure("", "connection closed while reading batch pipeline results");
                    log.err("🔴 Batch pipeline drained without a sync point — connection lost?", .{});
                    exit_ok = false;
                    c.PQreset(conn);
                    break;
                }
                continue;
            }
            defer c.PQclear(r);
            const st = c.PQresultStatus(r);
            if (st == c.PGRES_PIPELINE_SYNC) {
                while (true) {
                    const trailing = c.PQgetResult(conn);
                    if (trailing == null) break;
                    c.PQclear(trailing);
                }
                break;
            }
            if (st == c.PGRES_PIPELINE_ABORTED) {
                failed = true;
                continue;
            }
            if (st != c.PGRES_COMMAND_OK and st != c.PGRES_TUPLES_OK) {
                failed = true;
                const state = c.PQresultErrorField(r, c.PG_DIAG_SQLSTATE);
                const sqlstate: []const u8 = if (state != null) std.mem.span(state) else "";
                if (pi < bc.pending.items.len and (std.mem.eql(u8, sqlstate, "42703") or std.mem.eql(u8, sqlstate, "42P01"))) {
                    self.invalidate(bc.pending.items[pi].table);
                }
                const msg_ptr = c.PQresultErrorMessage(r);
                const msg_text: []const u8 = if (msg_ptr != null) std.mem.span(msg_ptr) else "";
                self.rememberFailure(sqlstate, msg_text);
                if (pi < bc.pending.items.len) {
                    if (sqlstate.len > 0) self.refusal = .{ .write = bc.pending.items[pi].msg };
                    log.info("⛔ Batched mutation refused [{s}] on '{s}': {s} — judged alone, the others stay in batches", .{ bc.pending.items[pi].principal, bc.pending.items[pi].table, msg_text });
                }
                continue;
            }
            if (stmt == 1 and pi < bc.pending.items.len) {
                const pnd = &bc.pending.items[pi];
                const tuples = std.mem.span(c.PQcmdTuples(r));
                pnd.affected0 = std.mem.eql(u8, tuples, "0");
                if (c.PQntuples(r) > 0 and c.PQgetisnull(r, 0, 0) == 0) {
                    const stored = std.mem.span(c.PQgetvalue(r, 0, 0));
                    pnd.version_len = @min(stored.len, pnd.version_buf.len);
                    @memcpy(pnd.version_buf[0..pnd.version_len], stored[0..pnd.version_len]);
                    if (c.PQnfields(r) > 1 and c.PQgetisnull(r, 0, 1) == 0) {
                        pnd.clamped = std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 1)), "t");
                    }
                }
            }
        }
        if (failed) return error.MutationFailed;
    }

    /// The deferred stale-vs-deleted disambiguation, only for writes that touched
    /// zero rows. Reads run AFTER the batch's commit, which is exactly what the
    /// question means: what state did the row END in.
    ///
    /// ⚠️ Each probe runs as its write's principal: on a tenant-scoped table the row is
    /// visible only under `zb.principal` (RLS, zb_tenant_write), and that setting is
    /// transaction-local to the write, gone after its commit. Unscoped, the probe found no
    /// row and every stale write of a batch was told `row_deleted` — the client then put
    /// its local copy back instead of reporting the edit lost (§10lz, shared_record.py:
    /// two queued writes sent on one reconnect). In pipeline mode the statements up to the
    /// sync share one implicit transaction, so a local set_config before each probe holds
    /// for it.
    fn classifyRound(self: *MutationListener, conn: ?*c.PGconn, bc: *BatchCtx) !void {
        _ = self;
        if (c.PQenterPipelineMode(conn) != 1) return error.MutationFailed;
        var exit_ok = true;
        defer if (exit_ok and c.PQexitPipelineMode(conn) != 1) {
            log.err("🔴 Could not leave pipeline mode after classify ({s}) — the connection will be reset", .{c.PQerrorMessage(conn)});
            c.PQreset(conn);
        };
        var expected: usize = 0;
        const set_sql = "SELECT set_config('" ++ config.Sync.principal_setting ++ "', $1, true)";
        for (bc.pending.items) |*pnd| {
            if (!pnd.affected0) continue;
            const principal_z = try bc.arena.allocator().dupeSentinel(u8, pnd.principal, 0);
            const set_params = [_]?[*:0]const u8{principal_z.ptr};
            if (c.PQsendQueryParams(conn, set_sql, 1, null, &set_params[0], null, null, 0) != 1) return error.MutationFailed;
            expected += 1;
            if (c.PQsendQueryParams(
                conn,
                pnd.classify_sql.ptr,
                @intCast(pnd.classify_params.len),
                null,
                if (pnd.classify_params.len > 0) &pnd.classify_params[0] else null,
                null,
                null,
                0,
            ) != 1) return error.MutationFailed;
            expected += 1;
        }
        if (c.PQpipelineSync(conn) != 1) return error.MutationFailed;

        var failed = false;
        var stmt: usize = 0; // statements finished: a set_config and a probe per affected0 pending
        var nulls: usize = 0;
        while (true) {
            const r = c.PQgetResult(conn);
            if (r == null) {
                nulls += 1;
                stmt += 1;
                if (nulls > expected + 3) {
                    failed = true;
                    exit_ok = false;
                    c.PQreset(conn);
                    break;
                }
                continue;
            }
            defer c.PQclear(r);
            const st = c.PQresultStatus(r);
            if (st == c.PGRES_PIPELINE_SYNC) {
                while (true) {
                    const trailing = c.PQgetResult(conn);
                    if (trailing == null) break;
                    c.PQclear(trailing);
                }
                break;
            }
            if (st == c.PGRES_PIPELINE_ABORTED) {
                failed = true;
                continue;
            }
            if (st != c.PGRES_TUPLES_OK) {
                failed = true;
                continue;
            }
            if (stmt % 2 == 0) continue; // the set_config before a probe
            const idx = stmt / 2; // the idx-th zero-affected pending, in send order
            var seen: usize = 0;
            for (bc.pending.items) |*pnd| {
                if (!pnd.affected0) continue;
                if (seen == idx) {
                    const row_exists = c.PQntuples(r) > 0;
                    const tombstoned = row_exists and c.PQgetisnull(r, 0, 0) == 0 and
                        std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 0)), "t");
                    const ours = row_exists and c.PQgetisnull(r, 0, 1) == 0 and
                        std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 1)), "t");
                    if (ours) log.info("🔁 redelivered write already applied [{s}] on '{s}' — accepted again (§10dy)", .{ pnd.principal, pnd.table });
                    pnd.outcome = if (ours) .applied else if (!row_exists or tombstoned) .row_deleted else .stale;
                    break;
                }
                seen += 1;
            }
        }
        if (failed) return error.MutationFailed;
    }

    /// A batch that dies after entering pipeline mode but before its sync leaves
    /// queued statements on the wire; the sync both delimits them and ROLLS BACK
    /// the implicit transaction they began. Drain everything, then exit.
    fn abortOpenPipeline(self: *MutationListener, conn: ?*c.PGconn, bc: *BatchCtx) void {
        _ = self;
        if (!bc.entered) return;
        if (c.PQpipelineSync(conn) == 1) {
            var guard: usize = 0;
            while (guard < 4096) : (guard += 1) {
                const r = c.PQgetResult(conn);
                if (r == null) continue;
                const st = c.PQresultStatus(r);
                c.PQclear(r);
                if (st == c.PGRES_PIPELINE_SYNC) {
                    while (true) {
                        const trailing = c.PQgetResult(conn);
                        if (trailing == null) break;
                        c.PQclear(trailing);
                    }
                    break;
                }
            }
        }
        if (c.PQexitPipelineMode(conn) != 1) {
            log.err("🔴 Could not leave pipeline mode after an aborted batch ({s}) — the connection will be reset", .{c.PQerrorMessage(conn)});
            c.PQreset(conn);
        }
    }

    /// Copy the reason out of libpq before the next call overwrites it.
    ///
    /// Truncation is deliberate and silent: a verdict is a signal, not a log. The full
    /// text is already on the operator's side via `log.err`, and a client only needs
    /// enough to tell "you may not do that" from "try again".
    fn rememberFailure(self: *MutationListener, sqlstate: []const u8, message: []const u8) void {
        const s_len = @min(sqlstate.len, self.last_sqlstate_buf.len);
        @memcpy(self.last_sqlstate_buf[0..s_len], sqlstate[0..s_len]);
        self.last_sqlstate_len = s_len;

        // ⚠️ **Only the first line.** libpq returns `ERROR: …\nDETAIL: …\nHINT: …`, and the
        // DETAIL can quote values from a row the client never wrote: a unique violation
        // reports `Key (email)=(alice@x.com) already exists`, which tells the writer that
        // such a row exists and what is in its key. The verdict goes to the client, so
        // that would turn a rejected write into a probe for other people's data.
        //
        // The first line is the actionable part anyway — it names the constraint and the
        // column ("null value in column \"inserted_at\" … violates not-null constraint"),
        // which is what a client author needs and what the schema descriptor cannot tell
        // them. The full text stays in the operator's log via `log.err`.
        const first_line = blk: {
            const nl = std.mem.findScalar(u8, message, '\n') orelse break :blk message;
            break :blk message[0..nl];
        };

        // Quotes would break the JSON body this ends up in, and libpq's messages are full
        // of them.
        var out: usize = 0;
        for (first_line) |ch| {
            if (out == self.last_error_buf.len) break;
            self.last_error_buf[out] = switch (ch) {
                '\n', '\r', '\t' => ' ',
                '"', '\\' => '\'',
                else => ch,
            };
            out += 1;
        }
        self.last_error_len = out;
    }

    /// Does this failure ask something of the **bridge's operator**?
    ///
    /// Log level is a message to whoever runs the bridge, so the question is not "how bad
    /// is this" but "can the person reading it act on it". Most mutation failures cannot
    /// be acted on by them at all:
    ///
    ///   `permission denied` on a table nobody granted   the boundary holding. It is what
    ///                                                   the operator configured, and a
    ///                                                   client testing it is ordinary
    ///                                                   traffic, not a fault.
    ///   a malformed payload, a missing key              a client bug. The verdict already
    ///                                                   went to the client, who is the
    ///                                                   only one who can fix it.
    ///   a constraint violation                          same: the row is wrong.
    ///
    /// These are the chain of custody working, and logging them at error level trains an
    /// operator to ignore the level — which is what makes a real one invisible later.
    ///
    /// What *is* theirs:
    ///
    ///   `NoVersionColumn` / `NoTombstoneColumn`         the catalogue names a column the
    ///                                                   schema does not have. Preflight
    ///                                                   says so at boot; if it reaches
    ///                                                   here, that warning was missed.
    ///   retries exhausted on a transient SQLSTATE       PostgreSQL is unreachable or
    ///                                                   unhealthy. Nobody else can fix it.
    ///
    /// ⚠️ The asymmetry is deliberate: a client-caused failure is *reported to the client*
    /// and merely traced for the operator, while an operator-caused one has no other
    /// channel — no verdict reaches anyone who can act on it.
    fn isOperatorFault(err: anyerror) bool {
        return switch (err) {
            // The schema and the catalogue disagree. Preflight reports this at boot; seeing
            // it at runtime means a table appeared later, or the warning went unread.
            error.NoVersionColumn,
            error.NoTombstoneColumn,
            error.NoPrimaryKey,
            // The client did nothing wrong: the table's key shape makes edge writes
            // unsafe, and only a migration can change that.
            error.DbAllocatedKey,
            => true,
            else => false,
        };
    }

    /// Is this SQLSTATE one that a retry can never fix?
    ///
    /// The bridge used to treat every SQL error as transient, on the stated grounds that
    /// `permission denied` and a dropped connection are indistinguishable. They are not —
    /// PostgreSQL says which is which, and libpq hands it over in a field this file
    /// already reads to invalidate the catalog cache:
    ///
    /// ```txt
    /// ERROR:  42501: permission denied for table users     ← class 42, will never succeed
    /// FATAL:  57P01: terminating connection …              ← class 57, reconnect and retry
    ///         server closed the connection unexpectedly    ← then no SQLSTATE at all
    /// ```
    ///
    /// Classifying costs one comparison and buys both directions of the budget:
    /// a privilege error is reported in milliseconds instead of burning five attempts,
    /// and the attempts it stops consuming can be spent on failures that might actually
    /// recover (`Retry.pg_reconnect_delay_seconds` alone is 5s — the old five-attempt
    /// budget could not outlast one reconnect).
    ///
    /// ⚠️ **Unknown means transient.** An empty SQLSTATE is libpq's own error, raised
    /// without the server ever answering, which is definitionally worth retrying. And an
    /// unrecognised class keeps the old behaviour: the cost of retrying a permanent error
    /// is a few seconds and a dead letter, while the cost of *not* retrying a transient
    /// one is a lost write. Only classes we are sure about are named here.
    fn sqlstateIsPermanent(sqlstate: []const u8) bool {
        if (sqlstate.len < 2) return false; // libpq-generated: the server never answered
        const class = sqlstate[0..2];

        // 42 access rule violation — insufficient_privilege, undefined_table/column.
        // 23 integrity constraint — not_null, foreign_key, unique, check.
        // 22 data exception — invalid text representation, numeric out of range.
        // 3F invalid_schema_name.  0A feature_not_supported.
        //
        // None of these change because time passed. A GRANT or a migration might fix
        // them, but that is an operator acting, not a retry succeeding — and the client
        // is better told now than in four seconds.
        const permanent = [_][]const u8{ "42", "23", "22", "3F", "0A" };
        for (permanent) |cls| {
            if (std.mem.eql(u8, class, cls)) return true;
        }
        return false;
    }

    /// Forget the previous message's failure.
    ///
    /// ⚠️ Called before **every** attempt, because the buffers are sticky by design — they
    /// hold the last SQL error so a verdict can quote it. Without clearing, a failure that
    /// never reaches SQL at all reports the previous *message's* reason: a real run
    /// produced `{"reason":"MissingPrimaryKey","sqlstate":"42501","detail":"permission
    /// denied for table users"}` — a payload-shape rejection on `test_types` wearing a
    /// privilege error from a different table sixteen seconds earlier.
    ///
    /// That is worse than no detail. An operator reading it chases the wrong table, and
    /// the verdict is confidently wrong rather than merely thin. Empty fields are the
    /// honest answer for an error that never touched PostgreSQL.
    fn clearFailure(self: *MutationListener) void {
        self.last_sqlstate_len = 0;
        self.last_error_len = 0;
        // ⚠️ The stored version is sticky for the same reason and must be cleared for the
        // same reason: without this a write whose guard rejected it (no RETURNING row)
        // would report the *previous* message's version as its own, which is the bug that
        // once made a verdict quote another table's SQLSTATE.
        self.last_version_len = 0;
        self.last_clamped = false;
        // Sticky like the rest: without this a write whose statement never ran
        // would report the previous message's outcome as its own.
        self.last_outcome = .applied;
    }

    fn lastSqlstate(self: *const MutationListener) []const u8 {
        return self.last_sqlstate_buf[0..self.last_sqlstate_len];
    }

    /// The version PostgreSQL stored, or empty when nothing was stored.
    fn lastVersion(self: *const MutationListener) []const u8 {
        return self.last_version_buf[0..self.last_version_len];
    }

    fn lastError(self: *const MutationListener) []const u8 {
        return self.last_error_buf[0..self.last_error_len];
    }

    // `parseAckMeta` and `AckMeta` lived here: they read the delivery count and stream
    // sequence out of the `$JS.ACK.…` reply subject, counting tokens from the end because
    // the layout shifts by two when a JetStream domain is configured. nats.zig parses
    // both into `msg.metadata` (and handles the domain form, with tests), so the hand
    // parser and its four tests are gone.

    /// The client's own `Nats-Msg-Id`, which is the only correlation token it chose
    /// itself — and therefore the only one it can match against a queued write without
    /// having stored a server-assigned number.
    ///
    /// JetStream consumes this header for deduplication; nothing surfaced it to the
    /// bridge before, so a verdict had no way to name the write it was about.
    fn msgIdOf(msg: *nats.JetStreamMessage) ?[]const u8 {
        if (std.mem.startsWith(u8, msg.msg.subject, "$ZB.")) return msg.msg.headerGet(admission.original_id_header);
        return msg.msg.headerGet("Nats-Msg-Id");
    }

    /// Every write the database accepts has a receipt, keyed by its original ID. Admission
    /// refuses a missing or invalid ID before storing the write; in direct mode
    /// (MUTATION_ADMISSION=0) JetStream has already acknowledged it, so the refusal lands
    /// here, before any SQL. Under admission, the same check catches a missing original-ID
    /// header. No ID is ever made up on the write's behalf.
    fn hasValidMessageId(msg: *nats.JetStreamMessage) bool {
        const id = msgIdOf(msg) orelse return false;
        return admission.validMessageId(id);
    }

    /// A receipt operation failed: a missing partition or schema, a refused claim or
    /// finish. Never the client's fault and never a rejection: roll back, log, retry. On the
    /// last delivery it ends like any transient failure: `failed` (no receipt, so the client
    /// keeps the write and retries) and an ACK. A NAK there would leave the write in the
    /// queue with nobody ever told.
    fn receiptTrouble(self: *MutationListener, conn: ?*c.PGconn, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, principal: []const u8) void {
        receipts.rollback(conn);
        log.err("🔴 a mutation receipt could not be claimed or recorded: the write is retried (check zebridge_private and its partitions)", .{});
        self.clearFailure();
        self.retryOrFail(conn_nats, msg, principal, "ReceiptUnavailable");
    }

    /// Redelivered in a second, by NATS's clock: the lane's own pause does not space the retries, another lane
    /// takes a write given back at once, and `mutation_max_deliver` was spent in a few seconds (sync_standby.py).
    fn retryLater(msg: *nats.JetStreamMessage) void {
        msg.nakWithDelay(.fromSeconds(1)) catch {
            msg.nak() catch {};
        };
    }

    /// Every retryable failure ends here. While deliveries remain: NAK, and a pause. On
    /// the last one JetStream stops redelivering, so the client is told: `failed` (never a
    /// receipt, so the write stays in its outbox and is sent again) and an ACK.
    fn retryOrFail(self: *MutationListener, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, principal: []const u8, reason: []const u8) void {
        if (self.parked_replay) return;
        if (msg.metadata.num_delivered >= config.Nats.mutation_max_deliver) {
            log.err("🔴 a write from '{s}' failed on its last delivery ({s}): answered `failed`, the client retries it", .{ principal, reason });
            self.publishVerdict(conn_nats, msg, principal, "failed", reason);
            msg.ack() catch {};
            return;
        }
        retryLater(msg);
        utils.sleep(1 * std.time.ns_per_s);
    }

    /// The write failed permanently after its claim: undo the write (the savepoint), keep
    /// the claim, record `rejected` with this failure, and commit. False: roll back.
    /// The lock and (when enabled) the guard were taken before the savepoint: both survive.
    fn recordRejection(self: *MutationListener, a: std.mem.Allocator, conn: ?*c.PGconn, principal_z: [:0]const u8, id_z: [:0]const u8, fingerprint: ?[:0]const u8, reason: []const u8) bool {
        const fp = fingerprint orelse {
            receipts.rollback(conn);
            return false;
        };
        receipts.exec(conn, "ROLLBACK TO SAVEPOINT zb_write", null) catch {
            receipts.rollback(conn);
            return false;
        };
        const outcome = receipts.outcomeJson(a, .{ .status = "rejected", .reason = reason, .sqlstate = self.lastSqlstate(), .detail = self.lastError() }) catch {
            receipts.rollback(conn);
            return false;
        };
        receipts.finishOne(conn, principal_z, id_z, fp, outcome) catch {
            receipts.rollback(conn);
            return false;
        };
        receipts.commit(conn, null) catch {
            receipts.rollback(conn);
            return false;
        };
        return true;
    }

    /// A write that was not claimed is answered without running it:
    ///   duplicate  its recorded verdict (the current message's `seq`)
    ///   conflict   `indeterminate` MessageIdReused: this ID already names another write
    ///   expired    `indeterminate` MessageIdExpired: this attempt did not execute; whether
    ///              an earlier one committed is unknown (its receipt is gone)
    ///   future     `failed` MessageIdFromFuture: retryable, a clock may have stepped back
    ///   invalid    `rejected` InvalidMessageId
    /// `indeterminate` settles the outbox without a revert: the client reconciles the row.
    fn answerUnclaimed(self: *MutationListener, a: std.mem.Allocator, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, mutation: Mutation, claim: receipts.Claim) void {
        self.clearFailure();
        switch (claim.status) {
            .duplicate => {
                const o = receipts.parseOutcome(a, claim.outcome orelse "") catch {
                    log.err("🔴 the receipt of a duplicate from '{s}' is unreadable: answered indeterminate", .{mutation.principal});
                    return self.publishVerdict(conn_nats, msg, mutation.principal, "indeterminate", "ReceiptUnreadable");
                };
                self.rememberFailure(o.sqlstate, o.detail);
                self.last_version_len = @min(o.version.len, self.last_version_buf.len);
                @memcpy(self.last_version_buf[0..self.last_version_len], o.version[0..self.last_version_len]);
                log.debug("🧾 duplicate from '{s}' on '{s}': answered from its receipt ({s})", .{ mutation.principal, mutation.table, o.status });
                self.publishVerdict(conn_nats, msg, mutation.principal, o.status, o.reason);
            },
            .conflict => {
                log.warn("⚠️  '{s}' reused a message ID for a different write on '{s}': not executed, answered indeterminate", .{ mutation.principal, mutation.table });
                self.publishVerdict(conn_nats, msg, mutation.principal, "indeterminate", "MessageIdReused");
            },
            .expired => {
                log.info("⌛ '{s}' retried a write older than the retry horizon on '{s}': not executed, answered indeterminate", .{ mutation.principal, mutation.table });
                self.publishVerdict(conn_nats, msg, mutation.principal, "indeterminate", "MessageIdExpired");
            },
            .future => {
                log.warn("⚠️  '{s}' sent a write dated ahead of this database's clock on '{s}': retryable", .{ mutation.principal, mutation.table });
                self.publishVerdict(conn_nats, msg, mutation.principal, "failed", "MessageIdFromFuture");
            },
            .invalid => self.publishVerdict(conn_nats, msg, mutation.principal, "rejected", "InvalidMessageId"),
            .exhausted => self.publishVerdict(conn_nats, msg, mutation.principal, "failed", "MutationAttemptsExhausted"),
            .claimed, .repeat, .waiting, .predecessor_unknown, .invalid_predecessor => unreachable,
        }
    }

    /// The receipt partitions: at the first pull and then daily, outside any transaction.
    /// A failure is retried a minute later; claims fail (and writes retry) meanwhile.
    fn maintainReceiptsIfDue(self: *MutationListener, conn: ?*c.PGconn) void {
        const now = std.Io.Clock.real.now(self.io).toSeconds();
        if (now < self.receipts_due_at) return;
        receipts.maintain(conn) catch {
            self.receipts_due_at = now + 60;
            return;
        };
        self.receipts_due_at = now + 24 * 3600;
    }

    /// No verdict can reach the client: verdicts are addressed by the very ID that is
    /// missing or unusable. The write is dead-lettered and the operator sees why.
    /// The answer to a write on a bridge-owned table: `rejected`, final. Without it the client was
    /// never told and kept the write in its outbox for ever, resending it on every reconnect.
    /// The failure fields are cleared first: this runs before `clearFailure`, and the verdict
    /// body would otherwise quote the previous write's SQLSTATE.
    fn refuseForbidden(self: *MutationListener, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, principal: []const u8) void {
        self.clearFailure();
        self.publishVerdict(conn_nats, msg, principal, "rejected", "ForbiddenTable");
        msg.ack() catch {};
    }

    fn refuseUnidentified(self: *MutationListener, conn_nats: *nats.Connection, msg: *nats.JetStreamMessage, payload: []const u8, mutation: Mutation) void {
        log.warn("⚠️  '{s}' wrote to '{s}' without a valid message ID: not executed, dead-lettered, and no verdict is addressable", .{ mutation.principal, mutation.table });
        self.deadLetter(conn_nats, msg, payload, error.InvalidMessageId);
        msg.ack() catch {};
    }

    // `headerValue` lived here: a hand-rolled parse of the raw header block, written
    // because the vendored client's `Headers.hiter()` silently yielded nothing (it is
    // `std.http.HeaderIterator`, which needs a trailing CRLF that `read_HMSG` had already
    // stripped). `msg.headerGet(name)` replaces it.

    /// Parse `mutation.<principal>.<table>.<operation>`.
    ///
    /// The subject is the **only** trusted source of these three: NATS authorizes
    /// subjects, not payloads, so a client granted `publish: ["mutation.alice.>"]`
    /// physically cannot write as anyone else — while a `table` field in the body is
    /// simply whatever the client typed. Reading them here is not the bridge trusting
    /// the client; it is reading a claim the broker already checked.
    /// `mutations_prefix` is passed rather than read from a constant: the prefix is a
    /// topology name now, and a parser that hardcoded "mutation" would accept subjects a
    /// renamed deployment never issues — and reject the ones it does.
    fn parseSubject(subject: []const u8, mutations_prefix: []const u8, leaf_prefix: []const u8) !Mutation {
        const parsed = try admission.route(subject, mutations_prefix, leaf_prefix);
        const principal = parsed.principal;
        const table = parsed.table;
        const op_text = parsed.operation;

        const operation: Mutation.Operation =
            if (std.mem.eql(u8, op_text, "insert")) .insert else if (std.mem.eql(u8, op_text, "update")) .update else if (std.mem.eql(u8, op_text, "delete")) .delete else return error.UnknownOperation;

        return .{ .principal = principal, .table = table, .operation = operation };
    }

    /// Tables the ingress path must never write, whatever any grant says.
    ///
    /// `zebridge_ddl_events` is the escalation path: a forged row there makes the bridge
    /// publish a fabricated schema, suspension or tombstone to **every** client. The SQL
    /// helper refuses to grant on it, and this refuses again — a privilege check and a
    /// name check fail in different ways, and this one costs nothing.
    ///
    /// ⚠️ `zebridge_gc_watermark` was NOT on this list, and that was exploitable. Proven
    /// 2026-08-28 against the compose stack: `alice`, an ordinary principal whose only
    /// publish grant is `mutation.alice.>`, sent one envelope to
    /// `mutation.alice.zebridge_gc_watermark.update` and PostgreSQL changed —
    ///
    ///     watermark     2026-08-28  ->  2020-01-01
    ///     threshold_ms  0           ->  999999999
    ///     ✅ mutation applied [alice] on 'zebridge_gc_watermark' (1 row)
    ///
    /// Nothing else stood in the way: the table is in `zebridge_catalogue` (so the
    /// listener resolves its identifiers), and `bridge_writer` holds UPDATE on it
    /// BECAUSE THE SWEEPER NEEDS IT — that grant cannot be revoked, which is exactly why
    /// the name check has to exist. The watermark bounds the offline window for every
    /// client, so moving it is a global act by one principal.
    ///
    /// `zebridge_user_tenants` is the principal→tenant roster: a forged row is
    /// cross-tenant privilege escalation.
    ///
    /// `zebridge_invites` is the enrollment table, and `bridge_writer` holds
    /// SELECT+UPDATE on it because redeeming an invite stamps `used_at`. UPDATE covers
    /// every column, so a client who knows any code — their own, already spent — could
    /// clear `used_at` to replay it, push `expires_at` out, or rewrite
    /// `principal`/`tenant_id`/`role` and enrol as somebody else in another tenant.
    ///
    /// ⚠️ Both of those were reachable only BY ACCIDENT: neither is in
    /// `zebridge_catalogue`, so the listener fails to resolve their identifiers. That
    /// is not a control — it is a property of a config table that a future migration
    /// could change without anyone connecting it to this. `zebridge_gc_watermark` IS in
    /// the catalogue, which is the whole difference between the three, and it is the
    /// one that was actually exploited (§10aq).
    ///
    /// The rule is the NAMESPACE, not a list: every `zebridge_` table is the bridge's (the
    /// catalogue, the invites, the GC floor, the key roster, the purges, whatever the next
    /// release adds), and `schema_migrations` is the migration tool's. A list of names had to
    /// be remembered at each new table (it was missing `zebridge_principal_keys` and
    /// `zebridge_purges`, protected only by their absence from the catalogue). The case of the
    /// client-chosen token is ignored. NOTES "Bridge-owned tables an upgrade creates".
    fn isForbiddenTable(table: []const u8) bool {
        return std.ascii.startsWithIgnoreCase(table, "zebridge_") or std.ascii.eqlIgnoreCase(table, "schema_migrations");
    }

    /// Read a table's identifiers from the catalog, once, and remember them.
    ///
    /// Cached because a mutation is already one synchronous round trip and this would
    /// double it. Two signals drop it, and it takes both to cover a DDL change:
    ///
    ///   * a statement failing with `42703 undefined_column` / `42P01 undefined_table` —
    ///     the *removal* case, where the cached list still names something gone;
    ///   * a payload refused as `UnknownColumn` / `MissingPrimaryKey` (`handleMutation`) —
    ///     the *addition* case, which never reaches PostgreSQL and so produces no
    ///     SQLSTATE to react to.
    ///
    /// Neither is a timer: nothing here polls the catalog.
    /// §10km: the GC floor the guard in `handleMutation` compares against, taken INSIDE the
    /// transaction that holds the write, under the shared floor lock (`zebridge_gc_floor_acquire`).
    /// The sweeper advances the floor under the exclusive lock and reaps only after that commits, so
    /// it waits for this transaction to finish first: a write that passed the floor cannot commit
    /// after a tombstone behind a newer floor is gone, and one that starts after the advance reads
    /// the new floor. Read before BEGIN, as it once was, the guard could pass a write against the
    /// old floor while the sweeper advanced and reaped, and the write then landed on a row whose
    /// tombstone was already gone. Whichever bridge receives the write reads the one row.
    ///
    /// It never silently switches the guard off: null means there is NO row (nothing was ever
    /// reaped); a read that fails — the function missing because init.write.template.sql was not
    /// re-applied, the connection gone — fails the attempt, which is retried. `res`: one row, null
    /// when nothing was ever reaped.
    fn readGcFloor(self: *MutationListener, res: ?*c.PGresult) !void {
        self.gc_watermark_us = null;
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
            log.err("🔴 the GC floor could not be read ({s}) — writes are retried, not let through unchecked (re-apply init.write.template.sql if zebridge_gc_floor_acquire is missing)", .{c.PQresultErrorMessage(res)});
            return error.MutationFailed;
        }
        if (c.PQntuples(res) != 1) return error.MutationFailed;
        if (c.PQgetisnull(res, 0, 0) == 1) return;
        self.gc_watermark_us = std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, 0, 0)), 10) catch return error.MutationFailed;
    }

    fn tableMeta(self: *MutationListener, conn: ?*c.PGconn, table: []const u8) !*const TableMeta {
        const epoch = self.catalog_epoch.current();
        if (self.meta_cache.getPtr(table)) |cached| {
            if (cached.epoch == epoch) return cached;
            // DDL crossed the stream since these were read. Cheaper to re-read one
            // catalog than to build a statement from a shape that has moved.
            self.invalidate(table);
        }

        const alloc = self.allocator;

        // `$1::regclass` resolves through search_path and errors on a table that does not
        // exist — so an unknown name is rejected by PostgreSQL's own parser rather than
        // by string matching here.
        const query =
            \\SELECT a.attname,
            \\       COALESCE(k.ord, 0) AS pk_ord,
            \\       a.atttypid::int AS type_oid,
            \\       -- `typcategory = 'A'` is PostgreSQL's own answer to "is this an
            \\       -- array type", which beats a hardcoded OID list that would miss
            \\       -- every domain and every user-defined array.
            \\       t.typcategory::text AS type_cat,
            \\       t.typname::text AS type_name,
            \\       (k.ord IS NOT NULL
            \\        AND pg_get_serial_sequence(a.attrelid::regclass::text, a.attname) IS NOT NULL)
            \\         AS key_from_sequence,
            \\       a.atttypmod AS type_mod
            \\FROM pg_attribute a
            \\JOIN pg_type t ON t.oid = a.atttypid
            \\LEFT JOIN pg_index i ON i.indrelid = a.attrelid AND i.indisprimary
            \\LEFT JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
            \\  ON k.attnum = a.attnum
            \\WHERE a.attrelid = $1::regclass
            \\  AND a.attnum > 0 AND NOT a.attisdropped
            \\ORDER BY a.attnum
        ;

        const table_z = try alloc.dupeSentinel(u8, table, 0);
        defer alloc.free(table_z);
        const params = [_]?[*:0]const u8{table_z.ptr};

        const res = c.PQexecParams(conn, query, 1, null, &params[0], null, null, 0);
        defer c.PQclear(res);

        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
            log.err("Mutation listener: cannot resolve '{s}': {s}", .{ table, c.PQerrorMessage(conn) });
            return error.UnknownTable;
        }
        const rows: usize = @intCast(c.PQntuples(res));
        if (rows == 0) return error.UnknownTable;

        var columns: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (columns.items) |col| alloc.free(col);
            columns.deinit(alloc);
        }
        var pk: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (pk.items) |col| alloc.free(col);
            pk.deinit(alloc);
        }

        // Key order, not column order: `ON CONFLICT (a,b)` and `(b,a)` name the same
        // index, but the cursor and every error message read better in key order.
        var ordered: [64]?[]const u8 = @splat(null);
        // Collected in the same pass so the version column's type is known without a
        // second query; matched by name below, once the catalogue has said which it is.
        var type_oids: std.ArrayList(u32) = .empty;
        defer type_oids.deinit(alloc);
        var kinds: std.ArrayList(ColKind) = .empty;
        errdefer kinds.deinit(alloc);
        var key_from_sequence = false;
        var r: usize = 0;
        while (r < rows) : (r += 1) {
            // ⚠️ Column indices, in the query's own order: 0 attname, 1 pk_ord,
            // 2 type_oid, 3 type_cat, 4 type_name, 5 key_from_sequence, 6 type_mod.
            // Adding the two type columns SHIFTED key_from_sequence from 3 to 5 — read
            // positionally, so a new column in the middle silently changes what every
            // later index means. New columns go at the END.
            const name = std.mem.span(c.PQgetvalue(res, @intCast(r), 0));
            const ord = std.fmt.parseInt(usize, std.mem.span(c.PQgetvalue(res, @intCast(r), 1)), 10) catch 0;
            const oid = std.fmt.parseInt(u32, std.mem.span(c.PQgetvalue(res, @intCast(r), 2)), 10) catch 0;
            const cat = std.mem.span(c.PQgetvalue(res, @intCast(r), 3));
            const tname = std.mem.span(c.PQgetvalue(res, @intCast(r), 4));
            if (std.mem.eql(u8, std.mem.span(c.PQgetvalue(res, @intCast(r), 5)), "t")) key_from_sequence = true;

            const kind: ColKind = if (std.mem.eql(u8, tname, "json") or std.mem.eql(u8, tname, "jsonb"))
                .json
            else if (std.mem.eql(u8, cat, "A"))
                .array
            else if (std.mem.eql(u8, tname, "bytea"))
                .bytea
            else if (std.mem.eql(u8, tname, "geometry") or std.mem.eql(u8, tname, "geography"))
                .geometry
            else if (std.mem.eql(u8, tname, "vector"))
                .vector
            else if (std.mem.eql(u8, tname, "halfvec"))
                .halfvec
            else if (std.mem.eql(u8, tname, "sparsevec"))
                .sparsevec
            else if (std.mem.eql(u8, tname, "bit"))
                .{ .bit = std.fmt.parseInt(i32, std.mem.span(c.PQgetvalue(res, @intCast(r), 6)), 10) catch -1 }
            else
                .scalar;

            const owned = try alloc.dupe(u8, name);
            try columns.append(alloc, owned);
            try type_oids.append(alloc, oid);
            try kinds.append(alloc, kind);
            if (ord > 0 and ord <= ordered.len) ordered[ord - 1] = owned;
        }
        for (ordered) |maybe| {
            const col = maybe orelse continue;
            try pk.append(alloc, try alloc.dupe(u8, col));
        }
        if (pk.items.len == 0) return error.NoPrimaryKey;

        // The CATALOGUE is the rule source (§10jz), read here — not from the bridge's
        // rule map, which the replication thread rewrites on a live enable (§10bj).
        // This struct is re-read on every catalog epoch, and a catalogue row bumps it,
        // so a changed rule reaches the write path without a restart. The tombstone is
        // optional (absent: deletes are physical); so is the tiebreak column, where
        // the winner's client_id is kept on equal versions.
        var version_name: []const u8 = config.Sync.default_version_column;
        var tombstone_name: ?[]const u8 = null;
        var client_name: ?[]const u8 = null;
        // Kept until the names are duped into `meta` below — the values point into it.
        var cat_res: ?*c.PGresult = null;
        defer if (cat_res) |res_| c.PQclear(res_);
        if (conn) |cn| {
            const tbl_z = try alloc.dupeSentinel(u8, table, 0);
            defer alloc.free(tbl_z);
            const cat_params = [_]?[*:0]const u8{tbl_z.ptr};
            cat_res = c.PQexecParams(cn, "SELECT version_col::text, COALESCE(tombstone_col::text, ''), COALESCE(tiebreak_col::text, '') FROM public.zebridge_catalogue WHERE tbl = $1", 1, null, &cat_params, null, null, 0);
            if (cat_res) |cr| {
                if (c.PQresultStatus(cr) == c.PGRES_TUPLES_OK and c.PQntuples(cr) == 1) {
                    const v = std.mem.span(c.PQgetvalue(cr, 0, 0));
                    const t = std.mem.span(c.PQgetvalue(cr, 0, 1));
                    const k = std.mem.span(c.PQgetvalue(cr, 0, 2));
                    if (v.len > 0) version_name = v;
                    if (t.len > 0) tombstone_name = t;
                    if (k.len > 0) client_name = k;
                }
            }
        }

        // The publication's column list (PostgreSQL 15+; 14 has none): what the replicas
        // see, and therefore all a client may write. THIS bridge's publication only: a
        // stray one naming the table with another list must not widen it (collist.py).
        // Read from the catalogs, matched by OID: `pg_publication_tables` casts every row's
        // name to regclass, which the writer role is refused for tables it cannot see
        // (measured: "permission denied for schema pg_toast"). `prattrs` is NULL when the
        // table has no list, and the query then returns no row: every column travels.
        var published: ?[][]const u8 = null;
        errdefer if (published) |list| {
            for (list) |col| alloc.free(col);
            alloc.free(list);
        };
        if (conn) |cn| if (c.PQserverVersion(cn) >= 150000) {
            const tbl_z = try alloc.dupeSentinel(u8, table, 0);
            defer alloc.free(tbl_z);
            const pub_z = try alloc.dupeSentinel(u8, self.publication, 0);
            defer alloc.free(pub_z);
            const pub_params = [_]?[*:0]const u8{ tbl_z.ptr, pub_z.ptr };
            const pres = c.PQexecParams(cn,
                \\SELECT a.attname::text FROM pg_publication_rel pr
                \\  JOIN pg_publication p ON p.oid = pr.prpubid
                \\  JOIN pg_attribute a ON a.attrelid = pr.prrelid AND a.attnum = ANY (pr.prattrs)
                \\ WHERE p.pubname = $2 AND pr.prrelid = $1::regclass
            , 2, null, &pub_params, null, null, 0);
            defer if (pres) |pr| c.PQclear(pr);
            if (pres == null or c.PQresultStatus(pres) != c.PGRES_TUPLES_OK) {
                // Closed, not open: a guard that cannot read its list must not let every
                // column through. The write is retried like any transient failure.
                log.err("'{s}': could not read the publication's column list ({s}) — refusing writes to it until it can", .{ table, if (pres != null) std.mem.span(c.PQresultErrorMessage(pres)) else "no result" });
                return error.ColumnListUnreadable;
            }
            const n: usize = @intCast(c.PQntuples(pres));
            if (n > 0) {
                var list: std.ArrayList([]const u8) = .empty;
                errdefer {
                    for (list.items) |col| alloc.free(col);
                    list.deinit(alloc);
                }
                for (0..n) |i| try list.append(alloc, try alloc.dupe(u8, std.mem.span(c.PQgetvalue(pres, @intCast(i), 0))));
                published = try list.toOwnedSlice(alloc);
            }
        };

        var version_type: VersionType = .other;
        for (columns.items, 0..) |col, i| {
            if (std.mem.eql(u8, col, version_name)) {
                version_type = VersionType.fromOid(type_oids.items[i]);
                break;
            }
        }

        var meta = TableMeta{
            .pk_cols = try pk.toOwnedSlice(alloc),
            .columns = try columns.toOwnedSlice(alloc),
            .version_col = try alloc.dupe(u8, version_name),
            .col_kinds = try kinds.toOwnedSlice(alloc),
            .version_type = version_type,
            .client_col = if (client_name) |cn| try alloc.dupe(u8, cn) else null,
            .tombstone_col = if (tombstone_name) |t| try alloc.dupe(u8, t) else null,
            .published = published,
        };
        published = null; // owned by `meta` now: its deinit frees it
        errdefer meta.deinit(alloc);

        // ⚠️ **Refused, not warned.** A client mints its own key (§7.2), and an explicit
        // value does not advance `nextval` — so every edge write to a sequence-backed key
        // plants a value the application's own next INSERT will collide with, and two
        // offline clients minting from the same small integers collide by construction.
        //
        // What makes it worse than the other refusals is that nothing fails: the upsert's
        // `ON CONFLICT DO UPDATE` overwrites whichever row was there first, and
        // last-write-wins picks between two rows that were never related. Silent
        // cross-row data loss, surfacing in the application months later.
        //
        // ⚠️ Scoped to the WRITE path on purpose. The table replicates outbound perfectly
        // well and its readers are not at risk, so refusing it in the shared registry
        // would drop CDC and snapshots for a hazard that only exists on ingress.
        //
        // The escape is a migration, not a flag: use a uuid key, or drop the DEFAULT and
        // assign each client a disjoint range (§7.2) — that turns the sequence off, which
        // is what this detects.
        if (key_from_sequence) {
            log.err(
                "🔴 '{s}': primary key is database-allocated (serial/identity), so edge writes are refused. A client-supplied key does not advance the sequence: writes would SUCCEED and then collide with the application's own inserts, overwriting unrelated rows through ON CONFLICT. Use a uuid key, or drop the column DEFAULT and assign clients disjoint ranges.",
                .{table},
            );
            return error.DbAllocatedKey;
        }

        if (!meta.hasColumn(meta.version_col)) {
            log.err(
                "🔴 '{s}' has no version column '{s}': it is outbound-only. Preflight lists the candidates; name one with zebridge_enable(version_col => …).",
                .{ table, meta.version_col },
            );
            return error.NoVersionColumn;
        }
        if (meta.tombstone_col) |t| {
            if (!meta.hasColumn(t)) return error.NoTombstoneColumn;
        }

        const key_owned = try alloc.dupe(u8, table);
        errdefer alloc.free(key_owned);
        meta.epoch = epoch;
        try self.meta_cache.put(key_owned, meta);
        return self.meta_cache.getPtr(table).?;
    }

    /// Forget one table's catalog facts, so the next mutation re-reads them.
    fn invalidate(self: *MutationListener, table: []const u8) void {
        if (self.meta_cache.fetchRemove(table)) |kv| {
            var meta = kv.value;
            self.allocator.free(kv.key);
            meta.deinit(self.allocator);
            log.info("Mutation listener: catalog cache dropped for '{s}'", .{table});
        }
    }

    /// Apply one mutation.
    ///
    /// Shape of the payload (PROTOCOL.md §7) — note what is **absent**: no table, no
    /// operation, no identity. Those are subject tokens.
    ///
    /// ```json
    /// { "key": {"id": 42}, "data": {…full row…}, "version": "…", "client_id": "c-8f3a" }
    /// ```
    fn handleMutation(
        self: *MutationListener,
        mutation: Mutation,
        payload_bytes: []const u8,
        conn: ?*c.PGconn,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const alloc = arena.allocator();

        // ── the ingress counterpart of the egress size guard ────────────────────
        //
        // ⚠️ A write the change feed cannot carry back out must not be applied. CDC packs
        // each row into a fixed `2^BASE_BUF` buffer; a row that overflows it suspends the
        // **whole table** for **every** client (`row_too_large`). So without this check a
        // single authorised writer could send one legal 50 KB row — under `max_payload`,
        // accepted by PostgreSQL, answered `accepted` — and quarantine a table everybody
        // else was reading. Measured before this existed.
        //
        // That is the wrong shape of failure: a bad write should cost its sender a
        // verdict, not cost every reader a table. Suspension is for a table whose *shape*
        // is wrong — a migration — which no client can cause.
        //
        // ⚠️ The size is **measured, never declared**. `payload_bytes` is what NATS
        // delivered; a `size` field in the envelope would be a number the sender chooses,
        // and the sender is exactly who this is guarding against. Same rule as `client_id`
        // (stamped from the envelope, not read from `data`) and the principal (a subject
        // token the broker vouched for).
        //
        // ⚠️ Deliberately a lower bound, not an estimate. The CDC event carries every
        // column plus its name, so it is always **larger** than this payload — meaning a
        // payload that already exceeds the buffer certainly will not fit, and no
        // legitimate write is refused. A row that is oversized for some *other* reason
        // (columns this mutation never touched) is not caught here and still suspends the
        // table, which is correct: that row was not created by this write.
        if (payload_bytes.len >= self.event_buf_bytes) {
            log.info(
                "⛔ Mutation refused [{s}] on '{s}': {d} bytes exceeds the {d}-byte CDC event buffer (BASE_BUF). Applying it would suspend the table for every reader.",
                .{ mutation.principal, mutation.table, payload_bytes.len, self.event_buf_bytes },
            );
            return error.RowTooLargeToReplicate;
        }

        // Was this served from cache? It decides whether a schema-shaped refusal below is
        // worth a second look: a meta just read from the catalog cannot be stale, so a
        // cold-cache payload that is simply wrong pays nothing extra.
        const meta_was_cached = if (self.meta_cache.getPtr(mutation.table)) |m|
            m.epoch == self.catalog_epoch.current()
        else
            false;
        const meta = try self.tableMeta(conn, mutation.table);

        var reader = std.Io.Reader.fixed(payload_bytes);
        var dummy_out: [0]u8 = .{};
        var writer = std.Io.Writer.fixed(&dummy_out);
        var packer = @import("msgpack").PackerIO.init(&reader, &writer);

        // A decode failure is PERMANENT by nature: the same bytes decode the same
        // way forever, so a truncated or garbage payload must dead-letter on first
        // delivery, never enter the transient-retry budget. Before this, a
        // truncated msgpack raised `error.EndOfStream`, which fell through to
        // "will retry" and was redelivered mutation_max_deliver times — a handful
        // of malformed messages stalled the single-consumer queue long enough to
        // block legitimate writes behind them (a poison-pill DoS on the mutation
        // lane, found by adversarial.py). Only OutOfMemory stays transient: it is
        // genuine memory pressure that a retry can outlast. Every other decode
        // error collapses to InvalidPayloadFormat, which isPermanent() already
        // dead-letters — future-proof against any error the msgpack lib adds.
        const payload = packer.read(alloc) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return error.InvalidPayloadFormat;
        };
        if (payload != .map) return error.InvalidPayloadFormat;
        const map = payload.map;

        const version_val = map.getByString("version") orelse return error.MissingVersion;
        const version_text = try self.payloadToString(alloc, version_val) orelse return error.MissingVersion;

        // ── §10km: a write from before the GC watermark is never applied ────────
        //
        // The sweeper reaps tombstones older than the watermark, and with them
        // PostgreSQL's memory that those rows were deleted. A write stamped at or before
        // it may target a reaped row, and applying it would resurrect a deleted row on
        // every replica. The clients refuse such a write themselves (PROTOCOL MUST 6),
        // but only with the watermark they last saw: a client back from a long sleep
        // that flushes before it has caught up holds an old one. So the bridge, which
        // reads the current watermark, refuses it too: `rejected`, reason
        // `PredatesGcWatermark`, and the client reverts its optimistic copy. Same rule
        // as the clients' gate: version <= watermark. A version that is not a timestamp
        // (an integer version column) is not compared.
        if (self.gc_watermark_us) |wm| if (versionMicros(std.mem.span(version_text))) |v| if (v <= wm) {
            log.info(
                "⛔ Mutation refused [{s}] on '{s}': version {s} predates the GC watermark — its tombstone may be reaped, and applying it could resurrect a deleted row",
                .{ mutation.principal, mutation.table, version_text },
            );
            return error.PredatesGcWatermark;
        };

        const key_val = map.getByString("key") orelse return error.MissingPrimaryKey;
        if (key_val != .map) return error.InvalidPrimaryKeyFormat;

        self.applyWithMeta(alloc, conn, meta, mutation, map, key_val.map, version_text) catch |err| {
            // ⚠️ These two are raised by comparing the payload against the *cached*
            // catalog, before any SQL runs — so PostgreSQL never sees the statement and
            // never answers `42703 undefined_column`, which is the only signal that
            // drops the cache. Without this second look the cache has no way to learn
            // about a column or a key that appeared after it was filled, and the refusal
            // is permanent: `ALTER TABLE … ADD COLUMN` publishes a schema saying the
            // column exists, every client migrates to it, and every write naming it is
            // refused until the bridge is restarted. Measured — see
            // scripts/scenarios/invalidate.py §1.
            //
            // The reverse case heals on its own: a *dropped* column is still in the
            // cached list, so the statement is built, PostgreSQL answers 42703, and the
            // existing invalidation fires.
            if (!meta_was_cached) return err;
            // Inside a batch the pipeline is open and the catalog cannot be read now: the
            // batch closes its segment, re-reads the layout and retries this write itself.
            if (self.batch_ctx != null) return err;
            if (err != error.UnknownColumn and err != error.MissingPrimaryKey) return err;

            self.invalidate(mutation.table);
            const fresh = try self.tableMeta(conn, mutation.table);
            log.info(
                "Mutation listener: '{s}' re-read from the catalog after {s}; retrying once",
                .{ mutation.table, @errorName(err) },
            );
            // Once. If the fresh catalog refuses it too, the payload is wrong rather than
            // the cache, and the verdict says so.
            return self.applyWithMeta(alloc, conn, fresh, mutation, map, key_val.map, version_text);
        };
    }

    /// The part of a mutation that depends on the table's shape, so it can be run twice
    /// against two different `meta` values without re-parsing the payload.
    fn applyWithMeta(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        conn: ?*c.PGconn,
        meta: *const TableMeta,
        mutation: Mutation,
        map: anytype,
        key_map: anytype,
        version_text: [*:0]const u8,
    ) !void {
        // Every key column must be present. A partial key would let `ON CONFLICT` match
        // a different row than the client meant, or a DELETE remove more rows than it
        // asked for.
        var key_values: std.ArrayList(?[*:0]const u8) = .empty;
        for (meta.pk_cols) |col| {
            const v = key_map.getByString(col) orelse return error.MissingPrimaryKey;
            const as_text = try self.payloadToString(alloc, v) orelse return error.MissingPrimaryKey;
            try key_values.append(alloc, as_text);
        }

        switch (mutation.operation) {
            .delete => try self.applyDelete(alloc, conn, meta, mutation, key_values.items, version_text),
            .update => try self.applyUpdate(alloc, conn, meta, mutation, map, version_text, key_values.items),
            .insert => try self.applyUpsert(alloc, conn, meta, mutation, map, version_text, key_values.items),
        }
    }

    /// "Is the row there, and is it deleted?" — asked of the same transaction, so its
    /// answer describes the state the write left behind.
    ///
    /// ⚠️ This exists because **`stale` and `row_deleted` are indistinguishable from the
    /// row count**: both are zero. Without it the bridge can only say "nothing changed",
    /// and a client cannot tell "someone else edited this, drop your copy" from "the row
    /// you are editing no longer exists, tell the user" — which PROTOCOL.md §7.1 makes it
    /// responsible for surfacing.
    ///
    /// Costs no round trip: it rides the same pipeline as the write, so the whole exchange
    /// is still one network turn. It does cost a primary-key lookup on every mutation,
    /// including the ones that succeeded, which is the price of being able to answer
    /// without a second exchange in the cases that did not.
    fn buildClassify(alloc: std.mem.Allocator, meta: *const TableMeta, table: []const u8) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        try out.appendSlice(alloc, "SELECT ");
        if (meta.tombstone_col) |tombstone| {
            try appendIdent(&out, alloc, tombstone);
            try out.appendSlice(alloc, " IS NOT NULL");
        } else {
            // No tombstone column, so the only kind of "deleted" this table has is the
            // row being absent — which the empty result already says.
            try out.appendSlice(alloc, "false");
        }
        try out.appendSlice(alloc, " AS zb_deleted, (");
        // §10dy: does the row carry THIS write's version? Then the write already landed
        // — a redelivery after the bridge died between commit and ack — and the honest
        // verdict is `accepted` again, not `stale` / `row_deleted` judged against the
        // state the write itself produced. Bound after the key, as $<pk count + 1>.
        try appendIdent(&out, alloc, meta.version_col);
        try out.appendSlice(alloc, try std.fmt.allocPrint(alloc, " = ${d}{s}) AS zb_ours FROM ", .{ meta.pk_cols.len + 1, meta.version_type.castSuffix() orelse "" }));
        try appendIdent(&out, alloc, table);
        try out.appendSlice(alloc, " WHERE ");
        for (meta.pk_cols, 0..) |col, i| {
            if (i > 0) try out.appendSlice(alloc, " AND ");
            try appendIdent(&out, alloc, col);
            try out.appendSlice(alloc, try std.fmt.allocPrint(alloc, " = ${d}", .{i + 1}));
        }
        return out.items;
    }

    /// The classify probe's parameters: the key, then the write's version (§10dy).
    fn classifyParams(alloc: std.mem.Allocator, key_values: []const ?[*:0]const u8, version_text: [*:0]const u8) ![]const ?[*:0]const u8 {
        const out = try alloc.alloc(?[*:0]const u8, key_values.len + 1);
        @memcpy(out[0..key_values.len], key_values);
        out[key_values.len] = version_text;
        return out;
    }

    /// `RETURNING "version"` — plus, when the column can be clamped, a boolean saying
    /// whether it *was*.
    ///
    /// ⚠️ The comparison is made by PostgreSQL against the raw parameter, not in Zig
    /// against the returned text. The two are the same instant in different notations
    /// (`2026-08-19T05:12:33.123456Z` from the client, `2026-08-19 05:12:33.123456+00`
    /// back from libpq), so a string comparison would report every single write as
    /// clamped.
    fn buildReturning(
        alloc: std.mem.Allocator,
        meta: *const TableMeta,
        version_param: usize,
    ) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        try out.appendSlice(alloc, " RETURNING ");
        if (meta.version_type.wireFormat()) |wire| {
            try out.appendSlice(alloc, wire.prefix);
            try appendIdent(&out, alloc, meta.version_col);
            try out.appendSlice(alloc, wire.suffix);
        } else {
            try appendIdent(&out, alloc, meta.version_col);
        }
        if (meta.version_type.castSuffix()) |cast| {
            try out.appendSlice(alloc, ", (");
            try appendIdent(&out, alloc, meta.version_col);
            try out.appendSlice(alloc, try std.fmt.allocPrint(
                alloc,
                " IS DISTINCT FROM ${d}{s}) AS zb_clamped",
                .{ version_param, cast },
            ));
        }
        return out.items;
    }

    /// `$n`, or the clamped form when this is a timestamp version column.
    ///
    /// PROTOCOL.md §7.2 tells clients "do not send a future timestamp… the bridge clamps
    /// and tells you what it used", and until this existed the bridge did neither. The
    /// consequence of not clamping is not a bad value, it is a **frozen row**: a version
    /// stored a year ahead makes `stored < incoming` false for every later write, from
    /// every client, with no error anywhere — the row simply stops accepting edits until
    /// wall-clock time passes it.
    ///
    /// ⚠️ Clamped in SQL rather than in Zig, deliberately. The comparison must be against
    /// the **database's** clock, because that is the clock every other writer's version
    /// comes from; a bridge-side check would compare against a third clock and could
    /// itself be skewed. It also costs no round trip, being part of the statement.
    ///
    /// ⚠️ The value is still a parameter. Only the *expression around* it is generated,
    /// so nothing client-supplied is ever concatenated into SQL.
    fn renderValuePlaceholder(
        alloc: std.mem.Allocator,
        meta: *const TableMeta,
        col: []const u8,
        n: usize,
    ) ![]const u8 {
        if (!std.mem.eql(u8, col, meta.version_col)) {
            return try std.fmt.allocPrint(alloc, "${d}", .{n});
        }
        return renderVersionExpr(alloc, meta, n);
    }

    /// `$n` wrapped in this table's clamp, or bare when the version type has no future.
    fn renderVersionExpr(alloc: std.mem.Allocator, meta: *const TableMeta, n: usize) ![]const u8 {
        const placeholder = try std.fmt.allocPrint(alloc, "${d}", .{n});
        const clamp = meta.version_type.clampExpr() orelse return placeholder;
        return try std.fmt.allocPrint(alloc, "{s}{s}{s}", .{ clamp.prefix, placeholder, clamp.suffix });
    }

    /// §10fj: the value the last-write-wins guard compares the stored version WITH.
    /// A timestamp compares with its clamped self (what it would store); an integer
    /// compares with the raw value — the write wins if it is newer — and what it
    /// stores is bounded separately (`versionStoreExpr`).
    fn versionGuardExpr(alloc: std.mem.Allocator, meta: *const TableMeta, n: usize) ![]const u8 {
        if (meta.version_type == .integer) return try std.fmt.allocPrint(alloc, "${d}::bigint", .{n});
        return renderVersionExpr(alloc, meta, n);
    }

    /// §10fj: what an UPDATE stores in the version column: the clamped timestamp, or
    /// for an integer at most one step above the stored value (`qualifier` names the
    /// existing row — the table in `ON CONFLICT DO UPDATE`, nothing in a plain UPDATE).
    fn versionStoreExpr(alloc: std.mem.Allocator, meta: *const TableMeta, qualifier: ?[]const u8, n: usize) ![]const u8 {
        if (meta.version_type != .integer) return renderVersionExpr(alloc, meta, n);
        var out: std.ArrayList(u8) = .empty;
        try out.appendSlice(alloc, try std.fmt.allocPrint(alloc, "LEAST(${d}::bigint, ", .{n}));
        if (qualifier) |q| {
            try appendIdent(&out, alloc, q);
            try out.appendSlice(alloc, ".");
        }
        try appendIdent(&out, alloc, meta.version_col);
        try out.appendSlice(alloc, " + 1)");
        return out.items;
    }

    /// INSERT … ON CONFLICT (<catalog pk>) DO UPDATE … WHERE stored.version < incoming.
    ///
    /// Column names come from `meta.columns`; the payload only decides which of them
    /// carry values. A payload naming a column the table does not have is rejected here
    /// rather than becoming SQL.
    fn applyUpsert(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        conn: ?*c.PGconn,
        meta: *const TableMeta,
        mutation: Mutation,
        map: anytype,
        version_text: [*:0]const u8,
        key_values: []const ?[*:0]const u8,
    ) !void {
        const data_val = map.getByString("data") orelse return error.MissingData;
        if (data_val != .map) return error.InvalidDataFormat;

        var cols: std.ArrayList([]const u8) = .empty;
        var vals: std.ArrayList(?[*:0]const u8) = .empty;

        var it = data_val.map.map.iterator();
        while (it.next()) |entry| {
            if (entry.key_ptr.* != .str) continue;
            const name = entry.key_ptr.str.value();
            // The catalog is the allowlist. An unknown name never reaches SQL.
            if (!meta.clientWritable(name)) {
                // The catalog is the allowlist and the client sent something outside it —
                // a client fault, reported to them by the verdict, so traced here rather
                // than raised. A column the publication leaves out is outside it too.
                log.info("⛔ '{s}' has no column '{s}'{s} — refusing mutation from '{s}'", .{ mutation.table, name, if (meta.hasColumn(name)) " the replicas can see" else "", mutation.principal });
                return error.UnknownColumn;
            }
            if (std.mem.eql(u8, name, meta.version_col)) continue; // set from `version`
            // Set from the envelope's `client_id`. Letting `data` carry it would let a
            // client claim any identity for tiebreaking purposes.
            if (meta.client_col) |cc| {
                if (std.mem.eql(u8, name, cc)) continue;
            }
            // §10kg: the key comes from `key`, below. Repeated here unchanged it is
            // skipped; a DIFFERENT value would insert one row while the verdict and the
            // client's copy name another — refused, as the UPDATE path refuses it.
            if (meta.isPk(name)) {
                const sent = try self.payloadToStringTyped(alloc, entry.value_ptr.*, meta.kindOf(name));
                for (meta.pk_cols, key_values) |pk, kv| {
                    if (!std.mem.eql(u8, pk, name)) continue;
                    const same = if (sent) |sv| (if (kv) |k| std.mem.eql(u8, std.mem.span(sv), std.mem.span(k)) else false) else (kv == null);
                    if (!same) {
                        log.info("⛔ '{s}': INSERT from '{s}' names key column '{s}' with a value other than its key", .{ mutation.table, mutation.principal, name });
                        return error.KeyChange;
                    }
                }
                continue;
            }
            try cols.append(alloc, name);
            // Typed: the column decides the text form (ColKind). Only the DATA binds
            // go through this — the version and the primary key are scalars by
            // definition, and routing them here would only add a lookup.
            try vals.append(alloc, try self.payloadToStringTyped(alloc, entry.value_ptr.*, meta.kindOf(name)));
        }

        // §10kg: the key columns, from `key` — always. `data` may leave them out (libzb
        // and zb-client-ts send it sparse), and a key left out was filled by the column's
        // DEFAULT: `gen_random_uuid()` gave the row a key the client never knew, so its
        // next UPDATE found nothing (`row_deleted`) and its local copy diverged.
        for (meta.pk_cols, key_values) |pk, kv| {
            try cols.append(alloc, pk);
            try vals.append(alloc, kv);
        }

        // The version is the bridge's to write, from the message's `version` field —
        // never from `data`, so a client cannot claim one value and stamp another.
        try cols.append(alloc, meta.version_col);
        try vals.append(alloc, version_text);

        // Same for the tiebreak column: stamped from the envelope's `client_id`, never
        // from `data`. Written on every upsert, because a row whose stored id is stale
        // would break ties against the wrong writer — and a NULL one loses every tie
        // (coalesced to '' in the guard), which would silently favour whoever wrote last
        // rather than whoever the rule says.
        //
        // ⚠️ Only when the table declares the column. `data` may not name it either: it is
        // in `meta.columns`, so a client *could* set it directly and choose which id it
        // appears to be — the same forgery the version column is protected from. Filtered
        // out of the data loop above for that reason.
        if (meta.client_col) |client_col| {
            const cid = if (map.getByString("client_id")) |v|
                try self.payloadToString(alloc, v)
            else
                null;
            try cols.append(alloc, client_col);
            try vals.append(alloc, cid);
        }

        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(alloc, "INSERT INTO ");
        try appendIdent(&sql, alloc, mutation.table);
        try sql.appendSlice(alloc, " (");
        for (cols.items, 0..) |col, i| {
            if (i > 0) try sql.appendSlice(alloc, ", ");
            try appendIdent(&sql, alloc, col);
        }
        try sql.appendSlice(alloc, ") VALUES (");
        for (cols.items, 0..) |col, i| {
            if (i > 0) try sql.appendSlice(alloc, ", ");
            try sql.appendSlice(alloc, try renderValuePlaceholder(alloc, meta, col, i + 1));
        }
        try sql.appendSlice(alloc, ") ON CONFLICT (");
        for (meta.pk_cols, 0..) |col, i| {
            if (i > 0) try sql.appendSlice(alloc, ", ");
            try appendIdent(&sql, alloc, col);
        }
        try sql.appendSlice(alloc, ") DO UPDATE SET ");
        var version_param: usize = 0;
        for (cols.items, 0..) |col, i| {
            if (std.mem.eql(u8, col, meta.version_col)) {
                version_param = i + 1;
                break;
            }
        }
        // §10fj: an integer version is compared raw and stored at most one step up —
        // EXCLUDED holds the VALUES clamp (at most 1, the fresh-row cap), which is
        // the wrong bound for an update, so the parameter itself is used here.
        const incoming: []const u8 = if (meta.version_type == .integer)
            try versionGuardExpr(alloc, meta, version_param)
        else
            try std.fmt.allocPrint(alloc, "EXCLUDED.\"{s}\"", .{meta.version_col});
        var set_count: usize = 0;
        for (cols.items) |col| {
            if (meta.isPk(col)) continue; // never reassign the key it matched on
            if (set_count > 0) try sql.appendSlice(alloc, ", ");
            try appendIdent(&sql, alloc, col);
            try sql.appendSlice(alloc, " = ");
            if (std.mem.eql(u8, col, meta.version_col) and meta.version_type == .integer) {
                try sql.appendSlice(alloc, try versionStoreExpr(alloc, meta, mutation.table, version_param));
            } else {
                try sql.appendSlice(alloc, "EXCLUDED.");
                try appendIdent(&sql, alloc, col);
            }
            set_count += 1;
        }
        // `IS NULL OR` because a NULL stored version makes the comparison NULL, which
        // would reject every write to a row that has never been stamped.
        try sql.appendSlice(alloc, " WHERE ");
        try appendIdent(&sql, alloc, mutation.table);
        try sql.appendSlice(alloc, ".");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " IS NULL OR ");
        try appendIdent(&sql, alloc, mutation.table);
        try sql.appendSlice(alloc, ".");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " < ");
        try sql.appendSlice(alloc, incoming);

        // ── The tie ────────────────────────────────────────────────────────────────
        //
        // `<` alone **rejects** equal versions, which is not a resolution: two replicas
        // holding different rows both refuse the other's write and stay divergent forever,
        // with no error anywhere. PROTOCOL.md §7.3 says the comparison is
        // `(version, client_id)` for exactly this reason.
        //
        // A tie is not exotic. It is the *normal* case for an integer version column
        // (`stored + 1` from two clients that read the same value), and it happens with
        // timestamps whenever two writes land in the same microsecond.
        //
        // The rule is arbitrary but must be **total and identical everywhere**: the higher
        // client_id wins. Any deterministic order works; what matters is that two replicas
        // given the same pair of writes reach the same row, which a rejection does not
        // guarantee and a coin flip actively breaks.
        //
        // ⚠️ Only when the table declares a column to store the winner's id (the
        // catalogue's `tiebreak_col`). Without one there is nothing to compare against — the
        // stored id has to be *on the row* — so a tie is refused exactly as before, which
        // is the safe default rather than a silent coin flip.
        if (meta.client_col) |client_col| {
            try sql.appendSlice(alloc, " OR (");
            try appendIdent(&sql, alloc, mutation.table);
            try sql.appendSlice(alloc, ".");
            try appendIdent(&sql, alloc, meta.version_col);
            try sql.appendSlice(alloc, " = ");
            try sql.appendSlice(alloc, incoming);
            try sql.appendSlice(alloc, " AND coalesce(");
            try appendIdent(&sql, alloc, mutation.table);
            try sql.appendSlice(alloc, ".");
            try appendIdent(&sql, alloc, client_col);
            try sql.appendSlice(alloc, ", '') < coalesce(EXCLUDED.");
            try appendIdent(&sql, alloc, client_col);
            try sql.appendSlice(alloc, ", ''))");
        }

        try self.exec(
            alloc,
            conn,
            mutation,
            sql.items,
            vals.items,
            try buildReturning(alloc, meta, version_param),
            try buildClassify(alloc, meta, mutation.table),
            try classifyParams(alloc, key_values, version_text),
        );
    }

    /// UPDATE <table> SET col1 = $1, … WHERE <pk> = $key AND (version guard [OR tie]).
    ///
    /// Not an upsert: `applyUpsert` builds `INSERT (cols from data) … ON CONFLICT DO
    /// UPDATE`, and PostgreSQL must be able to satisfy the INSERT branch even though only
    /// the UPDATE branch can ever fire for a row the client already knows exists — every
    /// NOT NULL column without a database-level default has to be present in `data` or the
    /// statement is rejected before ON CONFLICT is even considered. Measured: a genuine
    /// partial update — `{some_text, updated_at}` against a table whose `inserted_at` is
    /// NOT NULL with no DB default — failed `23502` even though the row already existed
    /// and `inserted_at` was never going to change. A real UPDATE has no INSERT branch to
    /// satisfy, so it only ever needs the columns actually changing.
    ///
    /// Same last-write-wins guard and tie-break as `applyUpsert`, just written against a
    /// bound parameter instead of `EXCLUDED` — there is no pseudo-table in a plain UPDATE.
    fn applyUpdate(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        conn: ?*c.PGconn,
        meta: *const TableMeta,
        mutation: Mutation,
        map: anytype,
        version_text: [*:0]const u8,
        key_values: []const ?[*:0]const u8,
    ) !void {
        const data_val = map.getByString("data") orelse return error.MissingData;
        if (data_val != .map) return error.InvalidDataFormat;

        var cols: std.ArrayList([]const u8) = .empty;
        var vals: std.ArrayList(?[*:0]const u8) = .empty;

        var it = data_val.map.map.iterator();
        while (it.next()) |entry| {
            if (entry.key_ptr.* != .str) continue;
            const name = entry.key_ptr.str.value();
            if (!meta.clientWritable(name)) {
                log.info("⛔ '{s}' has no column '{s}'{s} — refusing mutation from '{s}'", .{ mutation.table, name, if (meta.hasColumn(name)) " the replicas can see" else "", mutation.principal });
                return error.UnknownColumn;
            }
            if (meta.isPk(name)) {
                // The key it matched on is never reassigned. Repeating it in `data`
                // unchanged is fine (old clients did); a DIFFERENT value is a key change,
                // which an UPDATE cannot express — it used to be skipped in silence while
                // the client's optimistic copy moved the row (§10dv). Refused, permanently:
                // rename = delete + create, and the verdict says so.
                const sent = try self.payloadToStringTyped(alloc, entry.value_ptr.*, meta.kindOf(name));
                for (meta.pk_cols, key_values) |pk, kv| {
                    if (!std.mem.eql(u8, pk, name)) continue;
                    const same = if (sent) |s| (if (kv) |k| std.mem.eql(u8, std.mem.span(s), std.mem.span(k)) else false) else (kv == null);
                    if (!same) {
                        log.info("⛔ '{s}': UPDATE from '{s}' changes key column '{s}' — a key is never reassigned; delete and re-create", .{ mutation.table, mutation.principal, name });
                        return error.KeyChange;
                    }
                }
                continue;
            }
            if (std.mem.eql(u8, name, meta.version_col)) continue; // set from `version`
            if (meta.client_col) |cc| {
                if (std.mem.eql(u8, name, cc)) continue;
            }
            try cols.append(alloc, name);
            // Typed: the column decides the text form (ColKind). Only the DATA binds
            // go through this — the version and the primary key are scalars by
            // definition, and routing them here would only add a lookup.
            try vals.append(alloc, try self.payloadToStringTyped(alloc, entry.value_ptr.*, meta.kindOf(name)));
        }

        try cols.append(alloc, meta.version_col);
        try vals.append(alloc, version_text);

        if (meta.client_col) |client_col| {
            const cid = if (map.getByString("client_id")) |v|
                try self.payloadToString(alloc, v)
            else
                null;
            try cols.append(alloc, client_col);
            try vals.append(alloc, cid);
        }

        var version_param: usize = 0;
        var client_param: usize = 0;
        for (cols.items, 0..) |col, i| {
            if (std.mem.eql(u8, col, meta.version_col)) version_param = i + 1;
            if (meta.client_col) |cc| {
                if (std.mem.eql(u8, col, cc)) client_param = i + 1;
            }
        }
        // §10fj: the guard compares with the raw (integer) or clamped (timestamp)
        // value; the version column stores at most one step up.
        const version_expr = try versionGuardExpr(alloc, meta, version_param);

        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(alloc, "UPDATE ");
        try appendIdent(&sql, alloc, mutation.table);
        try sql.appendSlice(alloc, " SET ");
        for (cols.items, 0..) |col, i| {
            if (i > 0) try sql.appendSlice(alloc, ", ");
            try appendIdent(&sql, alloc, col);
            try sql.appendSlice(alloc, " = ");
            if (std.mem.eql(u8, col, meta.version_col)) {
                try sql.appendSlice(alloc, try versionStoreExpr(alloc, meta, null, i + 1));
            } else {
                try sql.appendSlice(alloc, try renderValuePlaceholder(alloc, meta, col, i + 1));
            }
        }
        try sql.appendSlice(alloc, " WHERE ");
        for (meta.pk_cols, key_values, 0..) |col, val, i| {
            if (i > 0) try sql.appendSlice(alloc, " AND ");
            try appendIdent(&sql, alloc, col);
            try sql.appendSlice(alloc, try std.fmt.allocPrint(alloc, " = ${d}", .{cols.items.len + i + 1}));
            try vals.append(alloc, val);
        }
        // Same "IS NULL OR stale" guard as the upsert and the delete: a stale update must
        // not win, and a never-stamped row must not refuse every write forever.
        try sql.appendSlice(alloc, " AND (");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " IS NULL OR ");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " < ");
        try sql.appendSlice(alloc, version_expr);
        if (meta.client_col) |client_col| {
            try sql.appendSlice(alloc, " OR (");
            try appendIdent(&sql, alloc, meta.version_col);
            try sql.appendSlice(alloc, " = ");
            try sql.appendSlice(alloc, version_expr);
            try sql.appendSlice(alloc, " AND coalesce(");
            try appendIdent(&sql, alloc, client_col);
            try sql.appendSlice(alloc, ", '') < coalesce(");
            try sql.appendSlice(alloc, try std.fmt.allocPrint(alloc, "${d}", .{client_param}));
            try sql.appendSlice(alloc, ", ''))");
        }
        try sql.appendSlice(alloc, ")");

        try self.exec(
            alloc,
            conn,
            mutation,
            sql.items,
            vals.items,
            try buildReturning(alloc, meta, version_param),
            try buildClassify(alloc, meta, mutation.table),
            try classifyParams(alloc, key_values, version_text),
        );
    }

    /// A delete from the edge is an **UPDATE**, not a DELETE and not an upsert.
    ///
    /// Not a DELETE: the `BEFORE DELETE` trigger stamps `now()`, which is *arrival* time
    /// — so a client that deleted at 09:00 and reconnected at 17:00 would beat a 10:00
    /// edit that should have won. The bridge stamps the client's own version instead.
    ///
    /// Not an upsert: if the row does not exist there is nothing to tombstone, and
    /// inserting one would create a phantom row of key columns and nulls.
    ///
    /// With no tombstone column the delete is physical, which is the documented weaker
    /// guarantee: an offline client's queued edit can then resurrect the row.
    fn applyDelete(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        conn: ?*c.PGconn,
        meta: *const TableMeta,
        mutation: Mutation,
        key_values: []const ?[*:0]const u8,
        version_text: [*:0]const u8,
    ) !void {
        var sql: std.ArrayList(u8) = .empty;
        var params: std.ArrayList(?[*:0]const u8) = .empty;

        // `$1` capped at the database's clock, exactly as the upsert caps it — see
        // `renderValuePlaceholder`. Used for the guard too, so the value a delete is
        // *compared* by is the value it would *store*; clamping only one of the two
        // would let a skewed client win a comparison it then does not record.
        //
        // ⚠️ The tombstone gets the same clamped expression. A future `deleted_at` is not
        // cosmetic: the sweeper reaps on `deleted_at < now() - threshold`, so a row
        // tombstoned a year ahead is never reaped and the soft delete never completes.
        // §10fj: an integer version compares raw and stores at most one step up; its
        // tombstone is stamped `now()` — a counter is not an instant the sweeper can
        // age (and `deleted_at = 5` was a type error before this existed).
        const version_expr = try versionGuardExpr(alloc, meta, 1);

        if (meta.tombstone_col) |tombstone| {
            try sql.appendSlice(alloc, "UPDATE ");
            try appendIdent(&sql, alloc, mutation.table);
            try sql.appendSlice(alloc, " SET ");
            try appendIdent(&sql, alloc, tombstone);
            try sql.appendSlice(alloc, " = ");
            try sql.appendSlice(alloc, if (meta.version_type == .integer) "now()" else version_expr);
            try sql.appendSlice(alloc, ", ");
            try appendIdent(&sql, alloc, meta.version_col);
            try sql.appendSlice(alloc, " = ");
            try sql.appendSlice(alloc, try versionStoreExpr(alloc, meta, null, 1));
            try params.append(alloc, version_text);
        } else {
            try sql.appendSlice(alloc, "DELETE FROM ");
            try appendIdent(&sql, alloc, mutation.table);
            try params.append(alloc, version_text);
        }

        try sql.appendSlice(alloc, " WHERE ");
        for (meta.pk_cols, key_values, 0..) |col, val, i| {
            if (i > 0) try sql.appendSlice(alloc, " AND ");
            try appendIdent(&sql, alloc, col);
            try sql.appendSlice(alloc, try std.fmt.allocPrint(alloc, " = ${d}", .{params.items.len + 1}));
            try params.append(alloc, val);
        }
        // Same last-write-wins guard as the upsert: a stale delete must not win.
        try sql.appendSlice(alloc, " AND (");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " IS NULL OR ");
        try appendIdent(&sql, alloc, meta.version_col);
        try sql.appendSlice(alloc, " < ");
        try sql.appendSlice(alloc, version_expr);
        try sql.appendSlice(alloc, ")");

        try self.exec(
            alloc,
            conn,
            mutation,
            sql.items,
            params.items,
            try buildReturning(alloc, meta, 1),
            try buildClassify(alloc, meta, mutation.table),
            try classifyParams(alloc, key_values, version_text),
        );
    }

    /// Run the statement, and heal the catalog cache when the schema has moved.
    fn exec(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        conn: ?*c.PGconn,
        mutation: Mutation,
        sql: []const u8,
        params: []const ?[*:0]const u8,
        /// Already-built `RETURNING …`, because only the caller knows which parameter
        /// index carries the version.
        returning: []const u8,
        /// Third statement in the pipeline: what state the row is in afterwards. See
        /// `buildClassify` — it is what separates `stale` from `row_deleted`.
        classify_sql: []const u8,
        classify_params: []const ?[*:0]const u8,
    ) !void {
        // ⚠️ `RETURNING` the version is not decoration: PROTOCOL.md §7.2 promises the
        // bridge "tells you what it used", and after a clamp the value the client sent is
        // not the value stored. Reading it back from the statement is the only account
        // that cannot drift — a bridge-side calculation would be guessing at what
        // PostgreSQL's `now()` was at the moment it evaluated.
        //
        // Returns no row when the last-write-wins guard rejects the write, which is the
        // same signal as the zero row count already handled below.
        var full: std.ArrayList(u8) = .empty;
        try full.appendSlice(alloc, sql);
        try full.appendSlice(alloc, returning);
        const sql_z = try alloc.dupeSentinel(u8, full.items, 0);
        log.debug("mutation [{s}] {s}", .{ mutation.principal, sql_z });

        // ── The principal, handed to PostgreSQL so its policies can use it ──────────
        //
        // Row-level security is what bounds *which rows* a principal may write, and a
        // policy can only reason about an identity the session carries. Without this the
        // whole write-scoping design is inert — and worse than inert: a policy reading
        // `current_setting('zb.principal', true)` gets NULL, the predicate evaluates to
        // NULL, and **every** write is refused with `new row violates row-level security
        // policy`. Enabling RLS would look like it broke the bridge.
        //
        // ⚠️ `SET LOCAL` is transaction-scoped, and outside a transaction PostgreSQL warns
        // and does nothing — so the statement must be wrapped. Under the batched apply
        // (§10cr) several mutations DO share one explicit transaction — safe only
        // because every trio begins with its own set_config, re-scoping the principal
        // before its statements run; drop that ordering and the second principal's
        // rows would be written under the first one's identity.
        //
        // `set_config(..., is_local => true)` rather than `SET LOCAL zb.principal = '…'`
        // because it takes the value as a **parameter**. The principal comes from the
        // subject and is vouched for by NATS, but building SQL by concatenation is how a
        // trusted value becomes an injection the day the trust assumption changes.
        // ── One network exchange, not four ──────────────────────────────────────
        //
        // ⚠️ These two statements MUST share a transaction. `set_config(…, is_local =>
        // true)` lasts until the transaction ends, and the RLS policies on the target
        // table read `zb.principal` back; sent as two transactions the setting would be
        // gone by the time the row is checked and **every** RLS-protected write would be
        // refused.
        //
        // The transaction is the pipeline's own: statements queued between two sync
        // points form one **implicit** transaction. That is stronger than the explicit
        // BEGIN/COMMIT this replaces — on error an implicit transaction rolls back what
        // ran and skips what was queued, whereas an explicit one leaves the session in a
        // failed-transaction state that needs a ROLLBACK before the connection is usable
        // again.
        //
        // Why at all: BEGIN, set_config, upsert, COMMIT were four separate round trips,
        // and on a remote PostgreSQL **round trips are the cost** — 4×RTT per row no
        // matter how fast the server is. Measured colocated, the catalog read looked like
        // 9% of a mutation; counted in round trips it is 25%, and that ratio is what
        // survives the move to a real network. Pipelining sends everything before reading
        // anything, so the same work costs one RTT.
        //
        // ⚠️ Client-side only: libpq ≥ 14 to **build**, and works against any server
        // speaking the v3 extended query protocol. It does not raise the PostgreSQL
        // version floor.
        // Batched pipelining (§10cs rungs 2+3): while a batch context is open,
        // exec() only SENDS — set_config + the write, NO classify (deferred to a
        // rare second round for zero-affected writes only) and NO sync. The whole
        // batch shares one sync — one implicit transaction, one fsync, one round
        // trip — and is drained by `drainBatch`.
        if (self.batch_ctx) |bc| {
            return self.execBatchSend(bc, conn, mutation, sql_z, params, classify_sql, classify_params);
        }

        if (c.PQenterPipelineMode(conn) != 1) {
            const msg_ptr = c.PQerrorMessage(conn);
            self.rememberFailure("", if (msg_ptr != null) std.mem.span(msg_ptr) else "");
            log.err("🔴 Could not enter pipeline mode for [{s}]: {s}", .{ mutation.principal, c.PQerrorMessage(conn) });
            return error.MutationFailed;
        }
        // Leaving the connection in pipeline mode would break every later statement on
        // it, so this unwinds on every path out — including the error returns below.
        //
        // ⚠️ Checked, not discarded. It fails when results are still unconsumed, and a
        // silent failure here is how the write path wedges: the connection stays in
        // pipeline mode and every subsequent mutation misaligns against it. Saying so is
        // the difference between a diagnosable stall and ingress simply going quiet.
        defer {
            if (c.PQexitPipelineMode(conn) != 1) {
                log.err(
                    "🔴 Could not leave pipeline mode ({s}) — the connection is unusable for further mutations and will be reset",
                    .{c.PQerrorMessage(conn)},
                );
                // Force the next iteration to notice: a reset is cheaper than a listener
                // that appears alive and accepts nothing.
                c.PQreset(conn);
            }
        }

        const principal_z = try alloc.dupeSentinel(u8, mutation.principal, 0);
        const set_params = [_]?[*:0]const u8{principal_z.ptr};
        const set_sql = "SELECT set_config('" ++ config.Sync.principal_setting ++ "', $1, true)";

        if (c.PQsendQueryParams(conn, set_sql, 1, null, &set_params[0], null, null, 0) != 1 or
            c.PQsendQueryParams(
                conn,
                sql_z.ptr,
                @intCast(params.len),
                null,
                if (params.len > 0) &params[0] else null,
                null,
                null,
                0,
            ) != 1 or
            c.PQsendQueryParams(
                conn,
                (alloc.dupeSentinel(u8, classify_sql, 0) catch return error.MutationFailed).ptr,
                @intCast(classify_params.len),
                null,
                if (classify_params.len > 0) &classify_params[0] else null,
                null,
                null,
                0,
            ) != 1 or
            c.PQpipelineSync(conn) != 1)
        {
            const msg_ptr = c.PQerrorMessage(conn);
            self.rememberFailure("", if (msg_ptr != null) std.mem.span(msg_ptr) else "");
            log.err("🔴 Could not dispatch the mutation for [{s}]: {s}", .{ mutation.principal, c.PQerrorMessage(conn) });
            return error.MutationFailed;
        }

        // Results arrive in the order the statements were queued, each terminated by a
        // null, with `PGRES_PIPELINE_SYNC` closing the whole exchange. Everything up to
        // that sync must be consumed or the connection cannot be reused — so this drains
        // even when the first statement already failed.
        var stmt_idx: usize = 0;
        var failed = false;
        var affected_buf: [24]u8 = undefined;
        var affected_len: usize = 0;
        var row_exists = false;
        var row_tombstoned = false;
        var row_ours = false; // §10dy: the row carries this write's version already

        while (true) {
            const r = c.PQgetResult(conn);
            if (r == null) {
                stmt_idx += 1;
                // Defensive: a connection that dies mid-drain returns null forever, and
                // the loop must not become the way the listener thread stops responding.
                // Three statements plus the sync means an honest run never reaches 5.
                if (stmt_idx > 5) {
                    failed = true;
                    self.rememberFailure("", "connection closed while reading pipeline results");
                    log.err("🔴 Pipeline drained without a sync point for [{s}] — connection lost?", .{mutation.principal});
                    break;
                }
                continue;
            }
            defer c.PQclear(r);

            const st = c.PQresultStatus(r);
            if (st == c.PGRES_PIPELINE_SYNC) {
                // ⚠️ The sync is not the last thing to read. libpq emits a trailing null
                // after it, and `PQexitPipelineMode` **fails while any result is
                // unconsumed** — leaving the connection in pipeline mode. The next
                // mutation then enters a pipeline that is already open, its results
                // misalign with the statements that produced them, and the listener
                // eventually blocks in `PQgetResult` waiting for a result the server has
                // already sent.
                //
                // Measured: PostgreSQL showed the session `idle` in `Client/ClientRead`
                // with the classify statement as its last query — the server finished and
                // was waiting, while the bridge waited for it. Ingress stopped, mutations
                // piled up unacked, and nothing logged an error.
                while (true) {
                    const trailing = c.PQgetResult(conn);
                    if (trailing == null) break;
                    c.PQclear(trailing);
                }
                break;
            }

            // Queued behind a statement that failed, so it never ran. The error was
            // already recorded from the statement that actually failed.
            if (st == c.PGRES_PIPELINE_ABORTED) {
                failed = true;
                continue;
            }

            if (st != c.PGRES_COMMAND_OK and st != c.PGRES_TUPLES_OK) {
                failed = true;
                const state = c.PQresultErrorField(r, c.PG_DIAG_SQLSTATE);
                const sqlstate: []const u8 = if (state != null) std.mem.span(state) else "";
                // 42703 undefined_column / 42P01 undefined_table: the cached layout is
                // stale, so drop it and let the retry re-read the catalog rather than
                // failing until the next restart.
                if (std.mem.eql(u8, sqlstate, "42703") or std.mem.eql(u8, sqlstate, "42P01")) {
                    self.invalidate(mutation.table);
                }
                // ⚠️ `PQresultErrorMessage`, not `PQerrorMessage`: in a pipeline the
                // connection-level message belongs to whichever statement failed last,
                // and the per-result message is the only one guaranteed to describe THIS
                // statement.
                const msg_ptr = c.PQresultErrorMessage(r);
                const msg_text: []const u8 = if (msg_ptr != null) std.mem.span(msg_ptr) else "";
                self.rememberFailure(sqlstate, msg_text);

                // Level by fault, like the caller: a SQLSTATE the server returned and we
                // know is permanent describes the client's row or the operator's policy,
                // and the client is told directly by the verdict — so it is traced, not
                // raised. A transient one means PostgreSQL is unhealthy or unreachable,
                // which nobody but the operator can act on, and which has no other
                // channel.
                //
                // ⚠️ Kept at full detail either way. This is the only place the *whole*
                // message survives: the verdict carries the first line alone, because its
                // DETAIL can quote rows the client never wrote.
                if (sqlstateIsPermanent(sqlstate)) {
                    log.info("⛔ Mutation refused [{s}] on '{s}': {s}", .{ mutation.principal, mutation.table, msg_text });
                } else {
                    log.err("🔴 Mutation failed [{s}] on '{s}': {s}", .{ mutation.principal, mutation.table, msg_text });
                }
                continue;
            }

            // The third statement answers "is the row there, and is it deleted".
            if (stmt_idx == 2) {
                row_exists = c.PQntuples(r) > 0;
                if (row_exists and c.PQgetisnull(r, 0, 0) == 0) {
                    row_tombstoned = std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 0)), "t");
                }
                if (row_exists and c.PQnfields(r) > 1 and c.PQgetisnull(r, 0, 1) == 0) {
                    row_ours = std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 1)), "t");
                }
                continue;
            }

            // The upsert is the second statement, and its tag carries the row count.
            // Copied out now because the result is cleared at the end of this iteration.
            if (stmt_idx == 1) {
                const tuples = std.mem.span(c.PQcmdTuples(r));
                affected_len = @min(tuples.len, affected_buf.len);
                @memcpy(affected_buf[0..affected_len], tuples[0..affected_len]);

                // The version PostgreSQL settled on, from `RETURNING`. Absent when the
                // guard rejected the write, in which case nothing was stored and there is
                // nothing to report.
                if (c.PQntuples(r) > 0 and c.PQgetisnull(r, 0, 0) == 0) {
                    const stored = std.mem.span(c.PQgetvalue(r, 0, 0));
                    self.last_version_len = @min(stored.len, self.last_version_buf.len);
                    @memcpy(self.last_version_buf[0..self.last_version_len], stored[0..self.last_version_len]);

                    // Second column, present only for clampable types: PostgreSQL's own
                    // verdict on whether it changed the client's value.
                    if (c.PQnfields(r) > 1 and c.PQgetisnull(r, 0, 1) == 0) {
                        self.last_clamped = std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 1)), "t");
                    }
                }
            }
        }

        if (failed) return error.MutationFailed;

        // 0 rows means the guard rejected it: the stored version is newer, so this write
        // lost. Not an error — it is last-write-wins working — but invisible to the
        // client until the reply channel exists.
        // Zero rows is not a failure — it is last-write-wins working — but *which* of the
        // two zero-row outcomes it is decides what the client does with the edit still in
        // its outbox, and only the row's state can say. PROTOCOL.md §7.1.
        const affected = affected_buf[0..affected_len];
        if (!std.mem.eql(u8, affected, "0")) {
            self.last_outcome = .applied;
            log.debug("✅ mutation applied [{s}] on '{s}' ({s} row)", .{ mutation.principal, mutation.table, affected });
        } else if (row_ours) {
            // §10dy: zero rows because the row already carries THIS write's version — a
            // redelivery after the bridge died between commit and ack. It landed.
            self.last_outcome = .applied;
            log.info("🔁 redelivered write already applied [{s}] on '{s}' — accepted again", .{ mutation.principal, mutation.table });
        } else if (!row_exists or row_tombstoned) {
            self.last_outcome = .row_deleted;
            log.info(
                "🪦 mutation on a deleted row [{s}] on '{s}': {s}",
                .{ mutation.principal, mutation.table, if (row_exists) "tombstoned" else "row is gone" },
            );
        } else {
            self.last_outcome = .stale;
            log.info("↩️  stale mutation [{s}] on '{s}': a newer version is stored", .{ mutation.principal, mutation.table });
        }
    }

    /// A value's text form for a column of `kind` — the typed entry point.
    ///
    /// Scalars are unchanged from before. What is new is that a msgpack ARRAY or MAP is
    /// no longer refused outright: it is rendered the way the target column's input
    /// function will read it.
    ///
    ///   json / jsonb   any value, as JSON            -> {"k":1}   ["a","b"]
    ///   array          a msgpack array, as a literal -> {a,b}     {{1,2}}
    ///   scalar         unchanged; an array or map is still UnsupportedPayloadType,
    ///                  because no scalar column can parse either
    ///
    /// ⚠️ The two literals are NOT interchangeable — `{a,b}` is not valid JSON and
    /// `["a","b"]` is not a valid array literal — which is exactly why this takes the
    /// column kind and cannot be decided from the value alone.
    fn payloadToStringTyped(
        self: *MutationListener,
        alloc: std.mem.Allocator,
        payload: @import("msgpack").Payload,
        kind: ColKind,
    ) !?[*:0]const u8 {
        return switch (kind) {
            .scalar => self.payloadToString(alloc, payload),
            // §10ex: bytes into a bytea column as `\x` hex; a client that already sends
            // the text form passes through payloadToString unchanged.
            .bytea => switch (payload) {
                .bin => |v| (try hexText(alloc, "\\x", v.value())).ptr,
                else => self.payloadToString(alloc, payload),
            },
            .geometry => switch (payload) {
                .bin => |v| (try hexText(alloc, "", v.value())).ptr,
                else => self.payloadToString(alloc, payload),
            },
            // §10fg: the wire shape back to pgvector's text form. A client that sends
            // the text form itself passes through.
            .vector => switch (payload) {
                .bin => |v| (try vectorText(alloc, v.value(), f32)).ptr,
                else => self.payloadToString(alloc, payload),
            },
            .halfvec => switch (payload) {
                .bin => |v| (try vectorText(alloc, v.value(), f16)).ptr,
                else => self.payloadToString(alloc, payload),
            },
            .sparsevec => switch (payload) {
                .bin => |v| (try sparsevecText(alloc, v.value())).ptr,
                else => self.payloadToString(alloc, payload),
            },
            .bit => |nbits| switch (payload) {
                .bin => |v| (try bitText(alloc, v.value(), nbits)).ptr,
                else => self.payloadToString(alloc, payload),
            },
            .json => switch (payload) {
                .nil => null,
                else => blk: {
                    var out: std.ArrayList(u8) = .empty;
                    defer out.deinit(alloc);
                    try writeJsonPayload(alloc, &out, payload);
                    break :blk (try out.toOwnedSliceSentinel(alloc, 0)).ptr;
                },
            },
            .array => switch (payload) {
                .nil => null,
                .arr => blk: {
                    var out: std.ArrayList(u8) = .empty;
                    defer out.deinit(alloc);
                    try writeArrayLiteral(alloc, &out, payload);
                    break :blk (try out.toOwnedSliceSentinel(alloc, 0)).ptr;
                },
                // A scalar into an array column: let PostgreSQL judge it rather than
                // inventing a one-element array the client did not ask for.
                else => self.payloadToString(alloc, payload),
            },
        };
    }

    fn payloadToString(self: *MutationListener, alloc: std.mem.Allocator, payload: @import("msgpack").Payload) !?[*:0]const u8 {
        _ = self;
        switch (payload) {
            .nil => return null,
            .bool => |b| return if (b) "true" else "false",
            .int => |i| {
                const s = try alloc.dupeSentinel(u8, try std.fmt.allocPrint(alloc, "{d}", .{i}), 0);
                return s.ptr;
            },
            .uint => |u| {
                const s = try alloc.dupeSentinel(u8, try std.fmt.allocPrint(alloc, "{d}", .{u}), 0);
                return s.ptr;
            },
            .float => |f| {
                const s = try alloc.dupeSentinel(u8, try std.fmt.allocPrint(alloc, "{d}", .{f}), 0);
                return s.ptr;
            },
            .str => |str| {
                const s = try alloc.dupeSentinel(u8, str.value(), 0);
                return s.ptr;
            },
            // §10ex: bytes into a column that is not bytea — text as they are; PostgreSQL
            // judges them like any other text.
            .bin => |b| {
                const s = try alloc.dupeSentinel(u8, b.value(), 0);
                return s.ptr;
            },
            else => return error.UnsupportedPayloadType,
        }
    }
};

/// §10km: a write's version as Unix microseconds, when it is a timestamp with a zone:
/// `YYYY-MM-DD` then `T` or a space, `HH:MM:SS`, an optional fraction (cut to
/// microseconds), then `Z` or `±HH`, `±HH:MM`, `±HHMM`. Anything else is null and is not
/// compared: an integer version, or a timestamp without a zone, whose instant is unknown.
fn versionMicros(text: []const u8) ?i64 {
    const s = std.mem.trim(u8, text, " ");
    if (s.len < 19 or s[4] != '-' or s[7] != '-' or s[13] != ':' or s[16] != ':') return null;
    if (s[10] != 'T' and s[10] != 't' and s[10] != ' ') return null;
    const num = struct {
        fn at(t: []const u8, from: usize, len: usize) ?i64 {
            if (from + len > t.len) return null;
            return std.fmt.parseInt(i64, t[from .. from + len], 10) catch null;
        }
    };
    const y = num.at(s, 0, 4) orelse return null;
    const mo = num.at(s, 5, 2) orelse return null;
    const d = num.at(s, 8, 2) orelse return null;
    const h = num.at(s, 11, 2) orelse return null;
    const mi = num.at(s, 14, 2) orelse return null;
    const sec = num.at(s, 17, 2) orelse return null;
    if (mo < 1 or mo > 12 or d < 1 or d > 31 or h > 23 or mi > 59 or sec > 60) return null;

    var i: usize = 19;
    var frac_us: i64 = 0;
    if (i < s.len and s[i] == '.') {
        i += 1;
        var digits: usize = 0;
        while (i < s.len and std.ascii.isDigit(s[i])) : (i += 1) {
            if (digits < 6) frac_us = frac_us * 10 + (s[i] - '0');
            digits += 1;
        }
        if (digits == 0) return null;
        var pad = digits;
        while (pad < 6) : (pad += 1) frac_us *= 10;
    }
    if (i >= s.len) return null; // no zone: not an instant
    var offset_s: i64 = 0;
    switch (s[i]) {
        'Z', 'z' => i += 1,
        '+', '-' => {
            const sign: i64 = if (s[i] == '+') 1 else -1;
            const oh = num.at(s, i + 1, 2) orelse return null;
            i += 3;
            var om: i64 = 0;
            if (i < s.len and s[i] == ':') i += 1;
            if (i < s.len) {
                om = num.at(s, i, 2) orelse return null;
                i += 2;
            }
            offset_s = sign * (oh * 3600 + om * 60);
        },
        else => return null,
    }
    if (i != s.len) return null;

    // Days from the civil date (Howard Hinnant's algorithm).
    const yy = if (mo <= 2) y - 1 else y;
    const era = @divFloor(yy, 400);
    const yoe = yy - era * 400;
    const doy = @divFloor(153 * @mod(mo + 9, 12) + 2, 5) + d - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    const days = era * 146097 + doe - 719468;
    const secs = days * 86400 + h * 3600 + mi * 60 + sec - offset_s;
    return secs * 1_000_000 + frac_us;
}

test "§10km: versionMicros reads every timestamp shape a version arrives in" {
    // The clients' canonical form, PostgreSQL's text form, and offsets all agree.
    try std.testing.expectEqual(@as(?i64, 1789885226474000), versionMicros("2026-09-20T06:20:26.474000Z"));
    try std.testing.expectEqual(@as(?i64, 1789885226474000), versionMicros("2026-09-20 06:20:26.474+00"));
    try std.testing.expectEqual(@as(?i64, 1789885226474000), versionMicros("2026-09-20T08:20:26.474+02:00"));
    try std.testing.expectEqual(@as(?i64, 1789885226474000), versionMicros("2026-09-20T01:20:26.474-0500"));
    try std.testing.expectEqual(@as(?i64, 1789885226474000), versionMicros("2026-09-20T06:20:26.474000999Z")); // cut, not rounded
    try std.testing.expectEqual(@as(?i64, 946684799999999), versionMicros("1999-12-31T23:59:59.999999Z"));
    try std.testing.expectEqual(@as(?i64, 0), versionMicros("1970-01-01T00:00:00Z"));
    // Not compared: an integer version, a timestamp without a zone, garbage.
    try std.testing.expectEqual(@as(?i64, null), versionMicros("42"));
    try std.testing.expectEqual(@as(?i64, null), versionMicros("2026-09-20T06:20:26.474"));
    try std.testing.expectEqual(@as(?i64, null), versionMicros("2026-13-20T06:20:26Z"));
    try std.testing.expectEqual(@as(?i64, null), versionMicros("2026-09-20T06:20:26.Z"));
}

test "clientWritable: a column the publication leaves out is refused like an unknown one" {
    var cols = [_][]const u8{ "uid", "body", "secret" };
    var kinds = [_]ColKind{ .scalar, .scalar, .scalar };
    var pubd = [_][]const u8{ "uid", "body" };
    var meta = TableMeta{ .pk_cols = &.{}, .columns = &cols, .col_kinds = &kinds, .version_col = "updated_at", .tombstone_col = null, .published = &pubd };
    try std.testing.expect(meta.clientWritable("body"));
    try std.testing.expect(!meta.clientWritable("secret")); // the table's, but not published
    try std.testing.expect(!meta.clientWritable("nope")); // not the table's at all
    meta.published = null; // no column list: every column of the table
    try std.testing.expect(meta.clientWritable("secret"));
}

test "hexText - bytea input form" {
    const a = std.testing.allocator;
    const h = try hexText(a, "\\x", &.{ 0x00, 0xde, 0xad, 0xff });
    defer a.free(h);
    try std.testing.expectEqualStrings("\\x00deadff", h);
}

const testing = std.testing;

test "subject - the grammar is the authorization surface" {
    const m = try MutationListener.parseSubject("mutation.a3f9c1.users.insert", "mutation", "lf-");
    try testing.expectEqualStrings("a3f9c1", m.principal);
    try testing.expectEqualStrings("users", m.table);
    try testing.expect(m.operation == .insert);
}

test "subject - wrong token count is refused, never truncated" {
    // Truncating a longer subject to the first four tokens would let
    // `mutation.alice.users.insert.extra` be read as a valid write.
    try testing.expectError(error.MalformedSubject, MutationListener.parseSubject("mutation.alice.users", "mutation", "lf-"));
    try testing.expectError(error.MalformedSubject, MutationListener.parseSubject("mutation.alice.users.insert.extra", "mutation", "lf-"));
    const scoped = try MutationListener.parseSubject("mutation.lf-leaf1.alice.users.insert", "mutation", "lf-");
    try testing.expectEqualStrings("lf-leaf1.alice", scoped.principal);
    try testing.expectError(error.MalformedSubject, MutationListener.parseSubject("cmd.alice.users.insert", "mutation", "lf-"));
    try testing.expectError(error.MalformedSubject, MutationListener.parseSubject("mutation..users.insert", "mutation", "lf-"));
    try testing.expectError(error.UnknownOperation, MutationListener.parseSubject("mutation.alice.users.truncate", "mutation", "lf-"));
}

test "the bridge's own tables are never writable from the edge" {
    // A forged row here publishes a fabricated schema to every client.
    try testing.expect(MutationListener.isForbiddenTable("zebridge_ddl_events"));
    try testing.expect(MutationListener.isForbiddenTable("schema_migrations"));
    try testing.expect(!MutationListener.isForbiddenTable("users"));
}

test "the whole zebridge_ namespace is forbidden, not a list of names: a table added later is covered" {
    // Reachable today only because they are not in the catalogue, which is not a control.
    for ([_][]const u8{ "zebridge_principal_keys", "zebridge_purges", "zebridge_gc_watermark", "zebridge_a_table_added_next_year" }) |t|
        try testing.expect(MutationListener.isForbiddenTable(t));
    // A client chooses the table token: the case of the name must not get it past the check.
    try testing.expect(MutationListener.isForbiddenTable("ZEBRIDGE_GC_WATERMARK"));
    try testing.expect(MutationListener.isForbiddenTable("Schema_Migrations"));
    // The prefix is the namespace, not a substring: a user table that merely contains it is theirs.
    try testing.expect(!MutationListener.isForbiddenTable("my_zebridge_notes"));
    try testing.expect(!MutationListener.isForbiddenTable("zebridge"));
}

test "identifiers are quoted, and an embedded quote cannot escape" {
    const alloc = testing.allocator;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(alloc);

    try appendIdent(&out, alloc, "users");
    try testing.expectEqualStrings("\"users\"", out.items);

    out.clearRetainingCapacity();
    try appendIdent(&out, alloc, "x\" ; DROP TABLE users; --");
    try testing.expectEqualStrings("\"x\"\" ; DROP TABLE users; --\"", out.items);
}

test "clearFailure: a verdict cannot inherit the previous message's reason" {
    // The exact sequence that produced the wrong verdict in a live run: a SQL failure on
    // one table, then a payload-shape rejection on another that never reaches SQL.
    var l: MutationListener = undefined;
    l.last_sqlstate_len = 0;
    l.last_error_len = 0;

    l.rememberFailure("42501", "ERROR:  permission denied for table users");
    try std.testing.expectEqualStrings("42501", l.lastSqlstate());

    l.clearFailure();
    try std.testing.expectEqualStrings("", l.lastSqlstate());
    try std.testing.expectEqualStrings("", l.lastError());
}

test "rememberFailure: newlines and quotes cannot break the JSON body" {
    // libpq routinely returns multi-line messages (`ERROR: ...\nDETAIL: ...`), and the
    // verdict is hand-built JSON.
    var l: MutationListener = undefined;
    l.last_sqlstate_len = 0;
    l.last_error_len = 0;

    l.rememberFailure("23502", "ERROR:  null value\nDETAIL:  Failing row contains \"x\"");
    const got = l.lastError();
    try std.testing.expect(std.mem.findScalar(u8, got, '\n') == null);
    try std.testing.expect(std.mem.findScalar(u8, got, '"') == null);
    try std.testing.expect(std.mem.find(u8, got, "null value") != null);
}

test "rememberFailure: an over-long message truncates instead of overflowing" {
    var l: MutationListener = undefined;
    l.last_sqlstate_len = 0;
    l.last_error_len = 0;

    const long: []const u8 = &@as([4096]u8, @splat('E'));
    l.rememberFailure("XX000", long);
    try std.testing.expect(l.lastError().len <= l.last_error_buf.len);
}

test "sqlstateIsPermanent: the case that motivated it" {
    // 42501 insufficient_privilege — a missing GRANT. Retrying cannot produce one.
    try std.testing.expect(MutationListener.sqlstateIsPermanent("42501"));
}

test "sqlstateIsPermanent: transient classes keep their retries" {
    // 57P01 is what a terminated backend reports; 08006 a lost connection; 40001 a
    // serialization failure and 40P01 a deadlock — the two cases where retrying is not
    // merely allowed but is the documented remedy. 53300 is too_many_connections.
    for ([_][]const u8{ "57P01", "08006", "08000", "40001", "40P01", "53300", "55P03" }) |st| {
        try std.testing.expect(!MutationListener.sqlstateIsPermanent(st));
    }
}

test "sqlstateIsPermanent: an absent SQLSTATE is transient, never permanent" {
    // libpq raises its own error when the server never answered, and leaves this empty.
    // Reading that as permanent would dead-letter every write made during an outage.
    try std.testing.expect(!MutationListener.sqlstateIsPermanent(""));
    try std.testing.expect(!MutationListener.sqlstateIsPermanent("4"));
}

test "sqlstateIsPermanent: constraint and data errors are permanent" {
    // 23502 not_null_violation is the `inserted_at` case; 23503 foreign_key; 23505 unique;
    // 22P02 invalid_text_representation (a malformed uuid). None improve with time.
    for ([_][]const u8{ "23502", "23503", "23505", "22P02", "42703", "42P01", "0A000" }) |st| {
        try std.testing.expect(MutationListener.sqlstateIsPermanent(st));
    }
}

test "sqlstateIsPermanent: an unknown class is treated as transient" {
    // Conservative on purpose: retrying a permanent error costs seconds and a dead
    // letter, while refusing to retry a transient one loses the write.
    try std.testing.expect(!MutationListener.sqlstateIsPermanent("XX000"));
    try std.testing.expect(!MutationListener.sqlstateIsPermanent("99999"));
}

test "rememberFailure: DETAIL never reaches the verdict" {
    // A unique violation's DETAIL names a value from a row the client did not write.
    // The verdict is client-facing, so it must not carry it.
    var l: MutationListener = undefined;
    l.last_sqlstate_len = 0;
    l.last_error_len = 0;

    l.rememberFailure(
        "23505",
        "ERROR:  duplicate key value violates unique constraint \"users_email_key\"\nDETAIL:  Key (email)=(alice@example.com) already exists.",
    );
    const got = l.lastError();
    try std.testing.expect(std.mem.find(u8, got, "alice@example.com") == null);
    try std.testing.expect(std.mem.find(u8, got, "DETAIL") == null);
    // The actionable half survives: which constraint was violated.
    try std.testing.expect(std.mem.find(u8, got, "users_email_key") != null);
}

test "rememberFailure: the column name survives for a NOT NULL violation" {
    // The one thing the schema descriptor cannot tell a client — which columns are
    // required — is exactly what this line supplies.
    var l: MutationListener = undefined;
    l.last_sqlstate_len = 0;
    l.last_error_len = 0;

    l.rememberFailure(
        "23502",
        "ERROR:  null value in column \"inserted_at\" of relation \"test_types\" violates not-null constraint\nDETAIL:  Failing row contains (uuid, null, secret).",
    );
    const got = l.lastError();
    try std.testing.expect(std.mem.find(u8, got, "inserted_at") != null);
    try std.testing.expect(std.mem.find(u8, got, "secret") == null);
}

// ─── array / json literal tests ─────────────────────────────────────────────
//
// The escaping is where this kind of code goes wrong, so the cases that matter are the
// ugly ones: an element containing the delimiters, a quote, a backslash, a NULL.

const mp = @import("msgpack");

fn arrLit(a: std.mem.Allocator, p: mp.Payload) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try writeArrayLiteral(a, &out, p);
    return out.toOwnedSlice(a);
}

fn jsonLit(a: std.mem.Allocator, p: mp.Payload) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try writeJsonPayload(a, &out, p);
    return out.toOwnedSlice(a);
}

test "array literal: scalars are quoted, NULL is not" {
    const a = std.testing.allocator;
    var arr = try mp.Payload.arrPayload(3, a);
    defer arr.free(a);
    try arr.setArrElement(0, try mp.Payload.strToPayload("soak", a));
    try arr.setArrElement(1, .{ .int = 42 });
    try arr.setArrElement(2, .{ .nil = {} });
    const got = try arrLit(a, arr);
    defer a.free(got);
    // NULL bare: quoted, it would be the four-character STRING "NULL".
    try std.testing.expectEqualStrings("{\"soak\",\"42\",NULL}", got);
}

test "array literal: an element containing the delimiters survives" {
    const a = std.testing.allocator;
    var arr = try mp.Payload.arrPayload(1, a);
    defer arr.free(a);
    // Unquoted, this would split into three elements and leave an unbalanced brace.
    try arr.setArrElement(0, try mp.Payload.strToPayload("a,b{c}d", a));
    const got = try arrLit(a, arr);
    defer a.free(got);
    try std.testing.expectEqualStrings("{\"a,b{c}d\"}", got);
}

test "array literal: quotes and backslashes are escaped" {
    const a = std.testing.allocator;
    var arr = try mp.Payload.arrPayload(1, a);
    defer arr.free(a);
    try arr.setArrElement(0, try mp.Payload.strToPayload("he said \"hi\" \\ bye", a));
    const got = try arrLit(a, arr);
    defer a.free(got);
    try std.testing.expectEqualStrings("{\"he said \\\"hi\\\" \\\\ bye\"}", got);
}

test "array literal: nesting" {
    const a = std.testing.allocator;
    var inner = try mp.Payload.arrPayload(2, a);
    try inner.setArrElement(0, .{ .int = 1 });
    try inner.setArrElement(1, .{ .int = 2 });
    var outer = try mp.Payload.arrPayload(1, a);
    defer outer.free(a);
    try outer.setArrElement(0, inner);
    const got = try arrLit(a, outer);
    defer a.free(got);
    try std.testing.expectEqualStrings("{{\"1\",\"2\"}}", got);
}

test "json: an object, with the string escapes jsonb needs" {
    const a = std.testing.allocator;
    var m = mp.Payload.mapPayload(a);
    defer m.free(a);
    try m.mapPut("cycle", .{ .int = 355 });
    try m.mapPut("quote", try mp.Payload.strToPayload("say \"hi\"", a));
    const got = try jsonLit(a, m);
    defer a.free(got);
    // Key order follows the map's iteration order, so assert on the pieces.
    try std.testing.expect(std.mem.find(u8, got, "\"cycle\":355") != null);
    try std.testing.expect(std.mem.find(u8, got, "\"quote\":\"say \\\"hi\\\"\"") != null);
    try std.testing.expect(got[0] == '{' and got[got.len - 1] == '}');
}

test "json: an array is a JSON array, NOT a PG array literal" {
    const a = std.testing.allocator;
    var arr = try mp.Payload.arrPayload(2, a);
    defer arr.free(a);
    try arr.setArrElement(0, try mp.Payload.strToPayload("a", a));
    try arr.setArrElement(1, .{ .int = 2 });
    const got = try jsonLit(a, arr);
    defer a.free(got);
    // The whole reason ColKind exists: the same value, two incompatible spellings.
    try std.testing.expectEqualStrings("[\"a\",2]", got);
    const as_array = try arrLit(a, arr);
    defer a.free(as_array);
    try std.testing.expectEqualStrings("{\"a\",\"2\"}", as_array);
}

test "routeLane: one lane per (principal, client); legacy IDs by principal; the unroutable to lane 0" {
    const p = "mutation";
    const a = routeLane("mutation.alice.rows.insert", "zb1-t1-INSERT-phone~2D1-rows-k1-x-v", p, "lf", 8);
    const b = routeLane("mutation.alice.other.update", "zb1-t2-UPDATE-phone~2D1-other-k1-y-v", p, "lf", 8);
    try testing.expectEqual(a, b); // the same client, whatever the table, ID or operation
    var apart = false;
    for (0..32) |i| {
        var id_buf: [64]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "zb1-t1-INSERT-c{d}-rows-k1-x-v", .{i});
        if (routeLane("mutation.alice.rows.insert", id, p, "lf", 8) != a) apart = true;
    }
    try testing.expect(apart); // another client of the same principal can land elsewhere
    try testing.expectEqual(routeLane("mutation.alice.rows.insert", "7f3a-legacy", p, "lf", 8), routeLane("mutation.alice.rows.delete", "other-legacy", p, "lf", 8));
    try testing.expectEqual(@as(usize, 0), routeLane("garbage", "zb1-t1-INSERT-c-rows-k1-x-v", p, "lf", 8));
    try testing.expectEqual(@as(usize, 0), routeLane("mutation.alice.rows.insert", null, p, "lf", 1));
    for (2..9) |lanes| try testing.expect(routeLane("mutation.alice.rows.insert", "zb1-t1-INSERT-phone~2D1-rows-k1-x-v", p, "lf", lanes) < lanes);
}

test "LaneQueue: FIFO, non-blocking push takes what fits, close wakes a waiting pop" {
    var q = LaneQueue{ .io = testing.io };
    var backing: [LaneQueue.capacity + 3]nats.Message = undefined;
    var msgs: [LaneQueue.capacity + 3]nats.JetStreamMessage = undefined;
    var ptrs: [LaneQueue.capacity + 3]*nats.JetStreamMessage = undefined;
    for (&msgs, &backing, 0..) |*m, *b, i| {
        b.* = nats.Message.init(testing.allocator);
        m.* = .{ .msg = b, .nc = undefined, .metadata = .{ .sequence = .{ .stream = i } } };
        ptrs[i] = m;
    }
    defer for (&backing) |*b| b.deinit();
    try testing.expectEqual(LaneQueue.capacity, try q.tryPush(&ptrs)); // three did not fit
    try testing.expectEqual(@as(usize, 0), try q.tryPush(ptrs[LaneQueue.capacity..]));
    var out: [5]*nats.JetStreamMessage = undefined;
    const quick = std.Io.Timeout{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } };
    try testing.expectEqual(@as(usize, 5), q.popBatch(&out, quick));
    for (out, 0..) |m, i| try testing.expectEqual(i, m.metadata.sequence.stream);
    try testing.expectEqual(@as(usize, 5), q.executing.len);
    q.endBatch();
    try testing.expectEqual(@as(usize, 3), try q.tryPush(ptrs[LaneQueue.capacity..])); // room again, order kept
    var rest: [LaneQueue.capacity]*nats.JetStreamMessage = undefined;
    try testing.expectEqual(LaneQueue.capacity - 2, q.popBatch(&rest, quick));
    try testing.expectEqual(@as(usize, 5), rest[0].metadata.sequence.stream);
    try testing.expectEqual(LaneQueue.capacity + 2, rest[LaneQueue.capacity - 3].metadata.sequence.stream);
    try testing.expectEqual(@as(usize, 0), q.popBatch(&rest, quick)); // empty: a timeout
    const Waiter = struct {
        fn go(queue: *LaneQueue, got: *usize) void {
            var buf: [1]*nats.JetStreamMessage = undefined;
            got.* = queue.popBatch(&buf, .none);
        }
    };
    var got: usize = 99;
    const t = try std.Thread.spawn(.{}, Waiter.go, .{ &q, &got });
    utils.sleep(20 * std.time.ns_per_ms);
    q.close();
    t.join();
    try testing.expectEqual(@as(usize, 0), got); // woken by close, nothing to take
    try testing.expectError(error.Closed, q.tryPush(ptrs[0..1]));
    try testing.expect(q.isClosed() and !q.isFinished());
    q.finish();
    try testing.expect(q.isFinished());
}

test "wantsAffinity: every ordered envelope (the first included) and every malformed one keep their lane" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const id = "zb1-t1-INSERT-c-rows-k1-x-v";
    // {"ordering":1,"client_id":"c","predecessor":nil}: a sequence's first write.
    const first = "\x83\xa8ordering\x01\xa9client_id\xa1c\xabpredecessor\xc0";
    try testing.expect(ordered_ingress.wantsAffinity(a, first, id));
    // The same with a predecessor.
    try testing.expect(ordered_ingress.wantsAffinity(a, "\x83\xa8ordering\x01\xa9client_id\xa1c\xabpredecessor\xa2p1", id));
    // Malformed: an unknown version, a predecessor without "ordering", a client the ID does not name.
    try testing.expect(ordered_ingress.wantsAffinity(a, "\x81\xa8ordering\x02", id));
    try testing.expect(ordered_ingress.wantsAffinity(a, "\x81\xabpredecessor\xc0", id));
    try testing.expect(ordered_ingress.wantsAffinity(a, first, "zb1-t1-INSERT-other-rows-k1-x-v"));
    // Unordered: no ordering fields, or not msgpack at all (its lane's validator rejects it).
    try testing.expect(!ordered_ingress.wantsAffinity(a, "\x81\xa1a\x01", id));
    try testing.expect(!ordered_ingress.wantsAffinity(a, "\xc1", id));
}

test "Dispatcher.spread: unordered writes go in whole batches to the shallowest lanes, in turn" {
    const n_spill = 600;
    const pre = 500;
    var backing: [n_spill + pre]nats.Message = undefined;
    var msgs: [n_spill + pre]nats.JetStreamMessage = undefined;
    for (&msgs, &backing, 0..) |*m, *b, i| {
        b.* = nats.Message.init(testing.allocator);
        m.* = .{ .msg = b, .nc = undefined, .metadata = .{ .sequence = .{ .stream = i } } };
    }
    defer for (&backing) |*b| b.deinit();
    var ls: [3]MutationListener = undefined;
    var lanes: [3]*MutationListener = undefined;
    for (&ls, 0..) |*l, i| {
        l.queue = .{ .io = testing.io, .index = i };
        lanes[i] = l;
    }
    var held: [pre]*nats.JetStreamMessage = undefined;
    for (&held, msgs[n_spill..]) |*p, *m| p.* = m;
    try testing.expectEqual(@as(usize, pre), try ls[1].queue.tryPush(&held)); // lane 1 is busy
    var stop = std.atomic.Value(bool).init(false);
    const d = try Dispatcher.init(testing.allocator, undefined, undefined, testing.io, &stop, &lanes);
    defer d.deinit();
    for (msgs[0..n_spill]) |*m| try d.spill.append(testing.allocator, .{ .msg = m, .since_ms = 0 });
    d.pending_total = n_spill;
    try testing.expectEqual(@as(usize, n_spill), d.spread());
    try testing.expectEqual(@as(usize, 0), d.spill.items.len);
    try testing.expectEqual(@as(usize, 0), d.pending_total);
    // A whole pull batch to lane 0, then one to lane 2 (lane 1 is deeper), then the 88
    // left to lane 0 again; the busy lane took none.
    const b = config.Nats.mutation_pull_batch;
    try testing.expectEqual(@as(usize, n_spill - b), ls[0].queue.depth());
    try testing.expectEqual(@as(usize, pre), ls[1].queue.depth());
    try testing.expectEqual(b, ls[2].queue.depth());
    var out: [LaneQueue.capacity]*nats.JetStreamMessage = undefined;
    const quick = std.Io.Timeout{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } };
    try testing.expectEqual(b, ls[0].queue.popBatch(out[0..b], quick)); // a full batch, in order
    for (out[0..b], 0..) |m, i| try testing.expectEqual(i, m.metadata.sequence.stream);
    ls[0].queue.endBatch();
}

test "Dispatcher.flush: under sustained ordered load on every lane an unordered write is still served" {
    const pool_n = 4096;
    const backing = try testing.allocator.alloc(nats.Message, pool_n);
    defer testing.allocator.free(backing);
    const msgs = try testing.allocator.alloc(nats.JetStreamMessage, pool_n);
    defer testing.allocator.free(msgs);
    for (msgs, backing, 0..) |*m, *b, i| {
        b.* = nats.Message.init(testing.allocator);
        m.* = .{ .msg = b, .nc = undefined, .metadata = .{ .sequence = .{ .stream = i } } };
    }
    defer for (backing) |*b| b.deinit();
    var next: usize = 0;
    var ls: [2]MutationListener = undefined;
    var lanes: [2]*MutationListener = undefined;
    for (&ls, 0..) |*l, i| {
        l.queue = .{ .io = testing.io, .index = i };
        lanes[i] = l;
    }
    var stop = std.atomic.Value(bool).init(false);
    const d = try Dispatcher.init(testing.allocator, undefined, undefined, testing.io, &stop, &lanes);
    defer d.deinit();
    const unordered = &msgs[pool_n - 1];
    try d.spill.append(testing.allocator, .{ .msg = unordered, .since_ms = 0 });
    d.pending_total = 1;
    var out: [config.Nats.mutation_pull_batch]*nats.JetStreamMessage = undefined;
    const quick = std.Io.Timeout{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } };
    var served_at: ?usize = null;
    for (0..6) |round| {
        // Every lane keeps a backlog of ordered writes larger than what a pop frees.
        for (d.pending) |*p| while (p.items.len < LaneQueue.capacity) {
            try p.append(testing.allocator, .{ .msg = &msgs[next], .since_ms = 0 });
            next += 1;
            d.pending_total += 1;
        };
        d.flush();
        if (d.spill.items.len == 0 and served_at == null) served_at = round;
        // One lane finishes a batch; the next flush sees the room it freed.
        const lane = &ls[round % 2].queue;
        _ = lane.popBatch(&out, quick);
        lane.endBatch();
    }
    // Round 0 fills both lanes from their pending while the spill waits, so the turn
    // passes; in round 1 the room lane 0 freed goes to the spill first. Ordered-first
    // alone never serves it here (every freed slot is refilled from pending).
    try testing.expectEqual(@as(?usize, 1), served_at);
}

test "credit verdicts: a released write's definitive verdict is left to its credit, only when its claim commits" {
    var l: MutationListener = undefined;
    l.allocator = testing.allocator;
    l.credit_verdicts = .empty;
    defer l.credit_verdicts.deinit(testing.allocator);
    defer l.clearCreditVerdicts();
    l.noteClaim("w1", .{ .status = .claimed, .released = true });
    try testing.expect(l.creditOwnsVerdict("w1", "accepted"));
    try testing.expect(l.creditOwnsVerdict("w1", "rejected"));
    try testing.expect(!l.creditOwnsVerdict("w1", "failed")); // after a full rollback: the credit went with it
    l.noteClaim("w2", .{ .status = .duplicate, .released = true });
    l.noteClaim("w3", .{ .status = .predecessor_unknown, .released = true });
    try testing.expect(l.creditOwnsVerdict("w2", "accepted") and l.creditOwnsVerdict("w3", "indeterminate"));
    l.noteClaim("w4", .{ .status = .conflict, .released = true }); // rolled back by the bridge
    try testing.expect(!l.creditOwnsVerdict("w4", "rejected"));
    l.noteClaim("w5", .{ .status = .claimed }); // never parked
    try testing.expect(!l.creditOwnsVerdict("w5", "accepted"));
    // The same write claimed again (a batch replayed one by one) without a release: ours again.
    l.noteClaim("w1", .{ .status = .claimed });
    try testing.expect(!l.creditOwnsVerdict("w1", "accepted"));
    l.noteClaim("w2", .{ .status = .duplicate, .released = true }); // idempotent
    l.clearCreditVerdicts();
    try testing.expect(!l.creditOwnsVerdict("w2", "accepted"));
}

test "LaneQueue.leave: what was queued is freed and no push can land after it" {
    var q = LaneQueue{ .io = testing.io };
    var b: [2]nats.Message = .{ nats.Message.init(testing.allocator), nats.Message.init(testing.allocator) };
    var m: [2]nats.JetStreamMessage = .{ .{ .msg = &b[0], .nc = undefined, .metadata = .{} }, .{ .msg = &b[1], .nc = undefined, .metadata = .{} } };
    const ptrs: [2]*nats.JetStreamMessage = .{ &m[0], &m[1] };
    try testing.expectEqual(@as(usize, 1), try q.tryPush(ptrs[0..1]));
    try testing.expectEqual(@as(usize, 1), q.leave());
    // The Dispatcher's next flush, racing the lane's exit: refused, not stranded in the ring.
    try testing.expectError(error.Closed, q.tryPush(ptrs[1..2]));
    try testing.expectEqual(@as(usize, 0), q.len);
    try testing.expect(q.isFinished());
    b[1].deinit();
}

test "Dispatcher.init: a failed init closes the lanes, which would otherwise wait for ever" {
    var lanes: [2]MutationListener = undefined;
    var ptrs: [2]*MutationListener = undefined;
    var stop = std.atomic.Value(bool).init(false);
    for (0..2) |fail_at| {
        for (&lanes, &ptrs) |*l, *p| {
            l.queue = .{ .io = testing.io };
            p.* = l;
        }
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_at });
        try testing.expectError(error.OutOfMemory, Dispatcher.init(failing.allocator(), undefined, undefined, testing.io, &stop, &ptrs));
        for (&lanes) |*l| try testing.expect(l.queue.isClosed());
    }
    for (&lanes) |*l| l.queue = .{ .io = testing.io };
    const d = try Dispatcher.init(testing.allocator, undefined, undefined, testing.io, &stop, &ptrs);
    defer d.deinit();
    for (&lanes) |*l| try testing.expect(!l.queue.isClosed()); // a good init leaves them open
}

test "LaneQueue: renewal times are on the monotonic clock, not the wall clock a step can move back" {
    var q = LaneQueue{ .io = testing.io };
    var b = nats.Message.init(testing.allocator);
    defer b.deinit();
    var m: nats.JetStreamMessage = .{ .msg = &b, .nc = undefined, .metadata = .{} };
    const ptr: [1]*nats.JetStreamMessage = .{&m};
    const before = std.Io.Clock.boot.now(testing.io).toMilliseconds();
    try testing.expectEqual(@as(usize, 1), try q.tryPush(&ptr));
    const after = std.Io.Clock.boot.now(testing.io).toMilliseconds();
    // On the wall clock the stamps would be Unix milliseconds (~1.7e12), far outside this window.
    try testing.expect(q.ring[0].since_ms >= before and q.ring[0].since_ms <= after);
    try testing.expect(q.ring[0].at_ms >= before and q.ring[0].at_ms <= after);
    var d: Dispatcher = undefined;
    d.io = testing.io;
    const now = d.nowMs();
    try testing.expect(now >= before and now <= std.Io.Clock.boot.now(testing.io).toMilliseconds());
}

test "Dispatcher.step: writes held for a full lane reach it when it frees room, not after a blocked fetch" {
    // A pull the server cannot answer (the consumer at its max_ack_pending) blocks for its
    // whole timeout and brings nothing back.
    const Stalled = struct {
        d: *Dispatcher,
        last_ms: i64 = 0,
        /// When a fetch first began with nothing held: the held writes were all pushed.
        emptied_at: ?i64 = null,
        pub fn fetch(self: *@This(), n: usize, t: std.Io.Timeout) !nats.MessageBatch {
            _ = n;
            if (self.d.pending_total == 0 and self.emptied_at == null) self.emptied_at = std.Io.Clock.awake.now(testing.io).toMilliseconds();
            self.last_ms = t.duration.raw.toMilliseconds();
            utils.sleep(@as(u64, @intCast(self.last_ms)) * std.time.ns_per_ms);
            return error.Timeout;
        }
    };
    const held_n = 10;
    const total = LaneQueue.capacity + held_n;
    var backing: [total]nats.Message = undefined;
    var msgs: [total]nats.JetStreamMessage = undefined;
    var ptrs: [total]*nats.JetStreamMessage = undefined;
    for (&msgs, &backing, &ptrs, 0..) |*m, *b, *p, i| {
        b.* = nats.Message.init(testing.allocator);
        m.* = .{ .msg = b, .nc = undefined, .metadata = .{ .sequence = .{ .stream = i } } };
        p.* = m;
    }
    defer for (&backing) |*b| b.deinit();
    var ls: [2]MutationListener = undefined;
    var lanes: [2]*MutationListener = undefined;
    for (&ls, 0..) |*l, i| {
        l.queue = .{ .io = testing.io, .index = i };
        lanes[i] = l;
    }
    try testing.expectEqual(LaneQueue.capacity, try ls[0].queue.tryPush(ptrs[0..LaneQueue.capacity])); // lane 0 is full
    var stop = std.atomic.Value(bool).init(false);
    const d = try Dispatcher.init(testing.allocator, undefined, undefined, testing.io, &stop, &lanes);
    defer d.deinit();
    for (ptrs[LaneQueue.capacity..]) |m| try d.pending[0].append(testing.allocator, .{ .msg = m, .since_ms = 0 });
    d.pending_total = held_n;

    // Lane 0 finishes a batch 30 ms in.
    const Pop = struct {
        fn run(q: *LaneQueue) void {
            utils.sleep(30 * std.time.ns_per_ms);
            var out: [config.Nats.mutation_pull_batch]*nats.JetStreamMessage = undefined;
            _ = q.popBatch(&out, .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } });
            q.endBatch();
        }
    };
    const th = try std.Thread.spawn(.{}, Pop.run, .{&ls[0].queue});
    var pull: Stalled = .{ .d = d };
    const t0 = std.Io.Clock.awake.now(testing.io).toMilliseconds();
    while (d.pending_total > 0 and std.Io.Clock.awake.now(testing.io).toMilliseconds() - t0 < 3000) {
        d.step(&pull);
        if (d.pending_total > 0) try testing.expect(pull.last_ms <= Dispatcher.held_fetch_ms); // short while held
    }
    th.join();
    try testing.expectEqual(@as(usize, 0), d.pending_total);
    // Pushed well before one normal fetch could have returned (the pop is at 30 ms).
    try testing.expect(pull.emptied_at.? - t0 < Dispatcher.fetch_ms / 2);
    // Nothing held: the turn that pushed them went on to the normal, long pull.
    try testing.expectEqual(@as(i64, Dispatcher.fetch_ms), pull.last_ms);
}

/// What a table's recorded incarnation says of a write stamped `stamp`.
const IncarnationCheck = enum { current, changed, unknown };

/// The decision, on one row of `lock_incarnations`: `live` false (the table is gone, or the
/// live relation is not the one recorded) or another number is a confirmed change; no row,
/// or no incarnation recorded, cannot be decided.
fn incarnationDecision(incarnation: ?i64, live: ?bool, stamp: i64) IncarnationCheck {
    const l = live orelse return .unknown;
    const n = incarnation orelse return .unknown;
    if (!l) return .changed;
    return if (n == stamp) .current else .changed;
}

/// One write's answer from `lock_incarnations`. A failed call (the function missing, a permission,
/// a table replaced while locked) is `.unknown`: retried, never let through.
fn checkIncarnation(res: ?*c.PGresult, table: []const u8, stamp: i64) IncarnationCheck {
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
        log.err("🔴 the incarnation of '{s}' could not be read or locked ({s}) — the write is retried", .{ table, c.PQresultErrorMessage(res) });
        return .unknown;
    }
    return incarnationRow(res, table, stamp);
}

fn incarnationRow(res: ?*c.PGresult, table: []const u8, stamp: i64) IncarnationCheck {
    const rows = c.PQntuples(res);
    var i: c_int = 0;
    while (i < rows) : (i += 1) {
        if (!std.mem.eql(u8, std.mem.span(c.PQgetvalue(res, i, 0)), table)) continue;
        const inc: ?i64 = if (c.PQgetisnull(res, i, 1) == 1) null else std.fmt.parseInt(i64, std.mem.span(c.PQgetvalue(res, i, 1)), 10) catch return .unknown;
        const live: ?bool = if (c.PQgetisnull(res, i, 2) == 1) null else c.PQgetvalue(res, i, 2)[0] == 't';
        return incarnationDecision(inc, live, stamp);
    }
    return .unknown;
}

/// The batch's gate, pipelined: one call naming every stamped table (the function sorts
/// them, so concurrent batches lock in one order).
fn sendIncarnationLocks(a: std.mem.Allocator, conn: ?*c.PGconn, tables: []const [:0]const u8) !bool {
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT tbl, incarnation, live FROM zebridge_private.lock_incarnations(ARRAY[");
    for (tables, 0..) |_, i| {
        if (i > 0) try sql.append(a, ',');
        try sql.print(a, "${d}::text", .{i + 1});
    }
    try sql.appendSlice(a, "])");
    const sql_z = try a.dupeSentinel(u8, sql.items, 0);
    const values = try a.alloc(?[*:0]const u8, tables.len);
    for (tables, 0..) |t, i| values[i] = t.ptr;
    return c.PQsendQueryParams(conn, sql_z.ptr, @intCast(tables.len), null, values.ptr, null, null, 0) == 1;
}

test "judge: a refused write goes alone, the others stay in batches, in order" {
    const Fake = struct {
        bad: []const u32 = &.{},
        at_commit: bool = false,
        broken: bool = false,
        batches: usize = 0,
        singles: usize = 0,
        replays: usize = 0,
        done: [64]u32 = undefined,
        n: usize = 0,
        last: union(enum) { none, write: u32, commit } = .none,

        fn put(f: *@This(), m: u32) void {
            f.done[f.n] = m;
            f.n += 1;
        }
        fn batch(f: *@This(), msgs: []const u32) !void {
            f.batches += 1;
            f.last = .none;
            if (f.broken) return error.PipelineLost;
            for (msgs) |m| if (std.mem.findScalar(u32, f.bad, m) != null) {
                f.last = if (f.at_commit) .commit else .{ .write = m };
                return error.MutationFailed;
            };
            for (msgs) |m| f.put(m);
        }
        fn one(f: *@This(), m: u32) void {
            f.singles += 1;
            f.put(m);
        }
        fn refusal(f: *@This()) @FieldType(@This(), "last") {
            return f.last;
        }
        fn replaying(f: *@This(), _: anyerror) void {
            f.replays += 1;
        }
    };
    var all: [64]u32 = undefined;
    for (&all, 0..) |*m, i| m.* = @intCast(i);
    const Case = struct { fake: Fake, batches: usize, singles: usize, replays: usize = 0 };
    for ([_]Case{
        .{ .fake = .{}, .batches = 1, .singles = 0 },
        // failed, what came before it, what came after it
        .{ .fake = .{ .bad = &.{20} }, .batches = 3, .singles = 1 },
        .{ .fake = .{ .bad = &.{0} }, .batches = 2, .singles = 1 },
        .{ .fake = .{ .bad = &.{63} }, .batches = 2, .singles = 1 },
        .{ .fake = .{ .bad = &.{ 10, 11, 40 } }, .batches = 6, .singles = 3 },
        // PostgreSQL does not say which: halves (64, 32, ..., 2), then what is left of each
        .{ .fake = .{ .bad = &.{20}, .at_commit = true }, .batches = 11, .singles = 2 },
        .{ .fake = .{ .broken = true }, .batches = 1, .singles = 64, .replays = 1 },
        // everything refused: 16 tries, then one by one
        .{ .fake = .{ .bad = &all }, .batches = 17, .singles = 64, .replays = 1 },
    }) |case| {
        var f = case.fake;
        var splits: usize = MutationListener.max_splits;
        MutationListener.judge(&f, u32, &all, &splits);
        try std.testing.expectEqualSlices(u32, &all, f.done[0..f.n]);
        try std.testing.expectEqual(case.batches, f.batches);
        try std.testing.expectEqual(case.singles, f.singles);
        try std.testing.expectEqual(case.replays, f.replays);
    }
}

test "incarnation gate: the decision on one recorded row" {
    try std.testing.expectEqual(IncarnationCheck.current, incarnationDecision(3, true, 3));
    // Replaced and observed: another number.
    try std.testing.expectEqual(IncarnationCheck.changed, incarnationDecision(4, true, 3));
    // Dropped (no live relation), or replaced unobserved (a restore): not live.
    try std.testing.expectEqual(IncarnationCheck.changed, incarnationDecision(3, false, 3));
    // Nothing recorded: undecidable, retried.
    try std.testing.expectEqual(IncarnationCheck.unknown, incarnationDecision(null, null, 3));
    try std.testing.expectEqual(IncarnationCheck.unknown, incarnationDecision(3, null, 3));
}
