//! The statements an ingress lane sends again and again, prepared once on its connection: PostgreSQL then skips their
//! parsing and, once it trusts a generic plan, their planning (the largest part of a write at 15,000 a second).
//!
//! A statement is noted the first time it is sent, as plain text, and prepared by `prepareSeen` before the next batch:
//! inside a pipeline it would add a result nobody expects. One connection per thread, the lane's own.
const std = @import("std");
const c = @import("c_imports.zig").c;
const log = std.log.scoped(.prepared);

/// A table's write has a form per set of columns a client sends. Past this many, the others go as text.
const max_statements = 128;
/// Round trips before one batch, at most.
const per_batch = 16;

const State = enum { noted, ready, refused };
const Entry = struct { id: usize, state: State };

threadlocal var statements: std.StringHashMapUnmanaged(Entry) = .empty;
threadlocal var backend: c_int = 0;
threadlocal var of: ?*c.PGconn = null;
threadlocal var stale = false;

const gpa = std.heap.c_allocator;

fn enabled() bool {
    const v = std.c.getenv("ZB_INGRESS_PREPARE") orelse return true;
    return !std.mem.eql(u8, std.mem.span(v), "0");
}

fn clear() void {
    var it = statements.keyIterator();
    while (it.next()) |k| gpa.free(k.*[0 .. k.len + 1]);
    statements.clearRetainingCapacity();
}

fn name(buf: *[24]u8, id: usize) [:0]const u8 {
    return std.fmt.bufPrintSentinel(buf, "zb_{d}", .{id}, 0) catch unreachable;
}

/// PQsendQueryParams, by name once the statement is prepared. Text results, as there.
pub fn send(conn: ?*c.PGconn, sql: [:0]const u8, values: []const ?[*]const u8, lengths: ?[*]const c_int, formats: ?[*]const c_int) bool {
    const n: c_int = @intCast(values.len);
    const vals: [*c]const [*c]const u8 = if (values.len > 0) @ptrCast(values.ptr) else null;
    // Another connection, or the same one after a reset, has none of them.
    if (conn == of and backend == c.PQbackendPID(conn)) {
        if (statements.get(sql)) |e| {
            if (e.state == .ready) {
                var buf: [24]u8 = undefined;
                return c.PQsendQueryPrepared(conn, name(&buf, e.id).ptr, n, vals, lengths, formats, 0) == 1;
            }
        } else if (statements.count() < max_statements) note: {
            const key = gpa.dupeSentinel(u8, sql, 0) catch break :note;
            statements.put(gpa, key, .{ .id = statements.count(), .state = .noted }) catch gpa.free(key);
        }
    }
    return c.PQsendQueryParams(conn, sql.ptr, n, null, vals, lengths, formats, 0) == 1;
}

/// Before a batch, outside any pipeline or transaction: a refusal here must not abort one.
pub fn prepareSeen(conn: ?*c.PGconn) void {
    if (!enabled() or c.PQpipelineStatus(conn) != c.PQ_PIPELINE_OFF or c.PQtransactionStatus(conn) != c.PQTRANS_IDLE) return;
    const pid = c.PQbackendPID(conn);
    if (conn != of or pid != backend) {
        clear();
        of, backend, stale = .{ conn, pid, false };
        return;
    }
    if (stale) {
        const r = c.PQexec(conn, "DEALLOCATE ALL");
        defer c.PQclear(r);
        if (c.PQresultStatus(r) != c.PGRES_COMMAND_OK) return;
        clear();
        stale = false;
        return;
    }
    var it = statements.iterator();
    var left: usize = per_batch;
    while (it.next()) |e| {
        if (e.value_ptr.state != .noted) continue;
        if (left == 0) return;
        left -= 1;
        var buf: [24]u8 = undefined;
        const r = c.PQprepare(conn, name(&buf, e.value_ptr.id).ptr, e.key_ptr.*.ptr, 0, null);
        defer c.PQclear(r);
        const ok = c.PQresultStatus(r) == c.PGRES_COMMAND_OK;
        // Sent as text from now on, which reports what is wrong with it where it belongs: on its write.
        if (!ok) log.debug("not prepared: {s}", .{c.PQresultErrorMessage(r)});
        e.value_ptr.state = if (ok) .ready else .refused;
    }
}

/// A failed statement's result. After a migration, or a pooler that changed the session, the prepared ones are of no
/// use: all are made again. The batch itself is replayed write by write, as after any failure.
pub fn failed(r: ?*c.PGresult) void {
    const state = c.PQresultErrorField(r, c.PG_DIAG_SQLSTATE) orelse return;
    const s = std.mem.span(state);
    // cached plan must not change result type; no such prepared statement; one of that name exists
    if (std.mem.eql(u8, s, "0A000") or std.mem.eql(u8, s, "26000") or std.mem.eql(u8, s, "42P05")) stale = true;
}

pub const Element = enum(u32) { boolean = 16, bytea = 17, text = 25 };

/// An array as one binary parameter: one form of the statement whatever the batch's size, and the bytes as they are.
pub fn array(a: std.mem.Allocator, of_type: Element, items: []const ?[]const u8) ![]const u8 {
    var size: usize = 20;
    var nulls = false;
    for (items) |it| {
        size += 4 + if (it) |v| v.len else 0;
        nulls = nulls or it == null;
    }
    const out = try a.alloc(u8, size);
    const head = [5]u32{ 1, @intFromBool(nulls), @backingInt(of_type), @intCast(items.len), 1 };
    for (head, 0..) |v, i| std.mem.writeInt(u32, out[4 * i ..][0..4], v, .big);
    var at: usize = 20;
    for (items) |it| {
        std.mem.writeInt(i32, out[at..][0..4], if (it) |v| @intCast(v.len) else -1, .big);
        at += 4;
        if (it) |v| {
            @memcpy(out[at..][0..v.len], v);
            at += v.len;
        }
    }
    return out;
}

/// `send` for arrays alone, each already in its binary form.
pub fn sendArrays(a: std.mem.Allocator, conn: ?*c.PGconn, sql: [:0]const u8, arrays: []const []const u8) !bool {
    const values = try a.alloc(?[*]const u8, arrays.len);
    const lengths = try a.alloc(c_int, arrays.len);
    const formats = try a.alloc(c_int, arrays.len);
    for (arrays, 0..) |x, i| values[i], lengths[i], formats[i] = .{ x.ptr, @intCast(x.len), 1 };
    return send(conn, sql, values, lengths.ptr, formats.ptr);
}

test "a binary array: header, lengths, a NULL" {
    const got = try array(std.testing.allocator, .text, &.{ "ab", null, "" });
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 25, 0, 0, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 'a', 'b', 255, 255, 255, 255, 0, 0, 0, 0 }, got);
}
