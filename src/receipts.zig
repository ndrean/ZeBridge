//! Mutation receipts on the writer connection (init.write.template.sql, zebridge_private).
//!
//! One durable outcome per (principal, original message ID). The listener locks a write's
//! receipt key (a transaction-scoped advisory lock), looks the receipt up, runs the write
//! and inserts its complete receipt in the same transaction, so a retry with a retained
//! receipt is answered from it instead of running again. An expired ID without a receipt
//! is refused as indeterminate; it never starts a new execution.
//!
//! The completion guard is enabled by default (-Dreceipt-guard=true). One guard per
//! transaction records the undecided (principal, ID, fingerprint) set; close_guard verifies
//! the completed receipts match it, and a deferred check refuses a COMMIT with an open guard.
//! With the guard disabled, a premature COMMIT can persist writes without their receipts.
//!
//! A receipt failure (a missing partition, a refused claim or finish) is never the
//! client's: the transaction is rolled back and the write retried. It is never answered
//! through the SQLSTATE machinery that turns class 23 into a permanent rejection.
const std = @import("std");
const c = @import("c_imports.zig").c;

const log = std.log.scoped(.receipts);

pub const Status = enum { claimed, duplicate, repeat, conflict, expired, future, invalid, waiting, predecessor_unknown, invalid_predecessor, exhausted };

pub const Claim = struct {
    status: Status,
    park_work: bool = false,
    /// This claim released the write's parked row into a credit that delivers its verdict
    /// (`deliverParkVerdicts`): once the transaction commits, the bridge sends none itself.
    released: bool = false,
    /// A duplicate's recorded outcome, as stored (JSON).
    outcome: ?[]const u8 = null,
    /// The write's fingerprint as PostgreSQL's bytea text (`\x…`), for its receipt.
    fingerprint: ?[:0]const u8 = null,
};

/// Whether the completion guard is on. The database decides (receipt_policy.
/// completion_guard); this build only knows whether to close it, and bootCheck refuses a
/// database that disagrees.
pub const guard = @import("build_options").receipt_guard;

/// A guard error (SQLSTATE ZBG01) is the bridge's, never the client's.
pub fn isGuardError(sqlstate: []const u8) bool {
    return std.mem.eql(u8, sqlstate, "ZBG01");
}

/// What a receipt stores and a duplicate gets back: the verdict's meaning without its
/// delivery fields. `seq` belongs to the message being answered and is rebuilt for it.
pub const Outcome = struct {
    status: []const u8,
    reason: []const u8 = "",
    sqlstate: []const u8 = "",
    detail: []const u8 = "",
    version: []const u8 = "",
};

pub fn outcomeJson(a: std.mem.Allocator, o: Outcome) ![:0]u8 {
    const text = try std.json.Stringify.valueAlloc(a, o, .{});
    return a.dupeSentinel(u8, text, 0);
}

pub fn parseOutcome(a: std.mem.Allocator, text: []const u8) !Outcome {
    return std.json.parseFromSliceLeaky(Outcome, a, text, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
}

const lock_sql = "SELECT zebridge_private.lock_receipts(ARRAY[$1::text], ARRAY[$2::text])";
const claim_sql = "SELECT status, outcome::text, fingerprint FROM zebridge_private.lookup_receipts(ARRAY[$1::text], ARRAY[$2::text], ARRAY[$3::bytea], ARRAY[$4::bytea])";
const finish_sql = "SELECT zebridge_private.record_receipts(ARRAY[$1::text], ARRAY[$2::text], ARRAY[$3::bytea], ARRAY[$4::jsonb])";
pub const close_sql = "SELECT zebridge_private.close_guard()";

/// `$first`, `$first+1`, … as `ARRAY[$i::cast, …]`: every element its own parameter, so
/// bytes travel as bytes (binary) and nothing hand-encodes an array literal.
pub fn placeholders(a: std.mem.Allocator, sql: *std.ArrayList(u8), first: usize, n: usize, cast: []const u8) !void {
    try sql.appendSlice(a, "ARRAY[");
    for (0..n) |i| {
        if (i > 0) try sql.append(a, ',');
        try sql.print(a, "${d}::{s}", .{ first + i, cast });
    }
    try sql.append(a, ']');
}

/// Every receipt key of a batch, all principals, in one call: lock_receipts takes the locks
/// in one global order (sorted keys), so no two transactions wait on each other's receipt
/// locks in a cycle. Row locks and triggers can still deadlock: that recovery stays.
pub fn sendLocks(a: std.mem.Allocator, conn: ?*c.PGconn, principals: []const [:0]const u8, ids: []const [:0]const u8) !bool {
    const n = ids.len;
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT zebridge_private.lock_receipts(");
    try placeholders(a, &sql, 1, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + n, n, "text");
    try sql.append(a, ')');
    const sql_z = try a.dupeSentinel(u8, sql.items, 0);
    const values = try a.alloc(?[*:0]const u8, 2 * n);
    for (0..n) |i| {
        values[i] = principals[i].ptr;
        values[n + i] = ids[i].ptr;
    }
    return c.PQsendQueryParams(conn, sql_z.ptr, @intCast(2 * n), null, values.ptr, null, null, 0) == 1;
}

/// A batch's lookups in one call, pipelined, a principal per row; the rows come back in
/// `ids` order. The routes and payloads go as binary parameters: the exact bytes received,
/// which is what the fingerprint is taken over. One call per batch, not per principal: a
/// function call costs about 60 µs over its rows, and a batch from 200 devices paid it
/// 200 times (measured: one lane at 2,035 writes/s against 4,120 from one principal).
pub fn sendClaims(a: std.mem.Allocator, conn: ?*c.PGconn, principals: []const [:0]const u8, ids: []const [:0]const u8, routes: []const []const u8, payloads: []const []const u8) !bool {
    const n = ids.len;
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT status, outcome::text, fingerprint FROM zebridge_private.lookup_receipts(");
    try placeholders(a, &sql, 1, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + n, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 2 * n, n, "bytea");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 3 * n, n, "bytea");
    try sql.appendSlice(a, ") ORDER BY ord");
    const sql_z = try a.dupeSentinel(u8, sql.items, 0);
    const values = try a.alloc(?[*]const u8, 4 * n);
    const lengths = try a.alloc(c_int, 4 * n);
    const formats = try a.alloc(c_int, 4 * n);
    for (0..n) |i| {
        values[i], lengths[i], formats[i] = .{ principals[i].ptr, 0, 0 };
        values[n + i], lengths[n + i], formats[n + i] = .{ ids[i].ptr, 0, 0 };
        values[2 * n + i], lengths[2 * n + i], formats[2 * n + i] = .{ routes[i].ptr, @intCast(routes[i].len), 1 };
        values[3 * n + i], lengths[3 * n + i], formats[3 * n + i] = .{ payloads[i].ptr, @intCast(payloads[i].len), 1 };
    }
    return c.PQsendQueryParams(conn, sql_z.ptr, @intCast(4 * n), null, values.ptr, lengths.ptr, formats.ptr, 0) == 1;
}

pub fn sendOrderedClaims(a: std.mem.Allocator, conn: ?*c.PGconn, principals: []const [:0]const u8, ids: []const [:0]const u8, routes: []const []const u8, payloads: []const []const u8, ordered: []const bool, predecessors: []const ?[:0]const u8, publication: [:0]const u8) !bool {
    const n = ids.len;
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT status, outcome::text, fingerprint, (SELECT zebridge_private.park_work()), released FROM zebridge_private.lookup_ordered_receipts(");
    try placeholders(a, &sql, 1, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + n, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 2 * n, n, "bytea");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 3 * n, n, "bytea");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 4 * n, n, "boolean");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 5 * n, n, "text");
    try sql.print(a, ", ${d}::text) ORDER BY ord", .{6 * n + 1});
    const sql_z = try a.dupeSentinel(u8, sql.items, 0);
    const values = try a.alloc(?[*]const u8, 6 * n + 1);
    const lengths = try a.alloc(c_int, 6 * n + 1);
    const formats = try a.alloc(c_int, 6 * n + 1);
    values[6 * n], lengths[6 * n], formats[6 * n] = .{ publication.ptr, 0, 0 };
    for (0..n) |i| {
        values[i], lengths[i], formats[i] = .{ principals[i].ptr, 0, 0 };
        values[n + i], lengths[n + i], formats[n + i] = .{ ids[i].ptr, 0, 0 };
        values[2 * n + i], lengths[2 * n + i], formats[2 * n + i] = .{ routes[i].ptr, @intCast(routes[i].len), 1 };
        values[3 * n + i], lengths[3 * n + i], formats[3 * n + i] = .{ payloads[i].ptr, @intCast(payloads[i].len), 1 };
        values[4 * n + i], lengths[4 * n + i], formats[4 * n + i] = .{ if (ordered[i]) "true" else "false", 0, 0 };
        values[5 * n + i], lengths[5 * n + i], formats[5 * n + i] = .{ if (predecessors[i]) |p| p.ptr else null, 0, 0 };
    }
    return c.PQsendQueryParams(conn, sql_z.ptr, @intCast(6 * n + 1), null, values.ptr, lengths.ptr, formats.ptr, 0) == 1;
}

/// A batch's complete receipts in one call, pipelined (one INSERT), a principal per row.
pub fn sendFinishes(a: std.mem.Allocator, conn: ?*c.PGconn, principals: []const [:0]const u8, ids: []const [:0]const u8, fps: []const [:0]const u8, outcomes: []const [:0]const u8) !bool {
    const n = ids.len;
    var sql: std.ArrayList(u8) = .empty;
    try sql.appendSlice(a, "SELECT zebridge_private.record_receipts(");
    try placeholders(a, &sql, 1, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + n, n, "text");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 2 * n, n, "bytea");
    try sql.appendSlice(a, ", ");
    try placeholders(a, &sql, 1 + 3 * n, n, "jsonb");
    try sql.append(a, ')');
    const sql_z = try a.dupeSentinel(u8, sql.items, 0);
    const values = try a.alloc(?[*:0]const u8, 4 * n);
    for (0..n) |i| {
        values[i] = principals[i].ptr;
        values[n + i] = ids[i].ptr;
        values[2 * n + i] = fps[i].ptr;
        values[3 * n + i] = outcomes[i].ptr;
    }
    return c.PQsendQueryParams(conn, sql_z.ptr, @intCast(4 * n), null, values.ptr, null, null, 0) == 1;
}

/// A grouped claim's rows, one per ID in send order.
pub fn readClaims(a: std.mem.Allocator, r: ?*c.PGresult, out: []Claim) !void {
    if (c.PQntuples(r) != @as(c_int, @intCast(out.len))) return error.ReceiptInfrastructure;
    for (out, 0..) |*claim, i| {
        const row: c_int = @intCast(i);
        const status = std.meta.stringToEnum(Status, std.mem.span(c.PQgetvalue(r, row, 0))) orelse return error.ReceiptInfrastructure;
        const outcome: ?[]const u8 = if (c.PQgetisnull(r, row, 1) == 0) try a.dupe(u8, std.mem.span(c.PQgetvalue(r, row, 1))) else null;
        const fp: ?[:0]const u8 = if (c.PQgetisnull(r, row, 2) == 0) try a.dupeSentinel(u8, std.mem.span(c.PQgetvalue(r, row, 2)), 0) else null;
        claim.* = .{
            .status = status,
            .outcome = outcome,
            .fingerprint = fp,
            .park_work = c.PQnfields(r) > 3 and std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, row, 3)), "t"),
            .released = c.PQnfields(r) > 4 and std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, row, 4)), "t"),
        };
    }
}

/// A lookup's row: (status, outcome, fingerprint).
pub fn readClaim(a: std.mem.Allocator, r: ?*c.PGresult) !Claim {
    var one: [1]Claim = undefined;
    try readClaims(a, r, &one);
    return one[0];
}

/// One pipeline sync's results, in send order: `n` statements, then the sync marker.
/// `failed_at` is the first statement that did not succeed (n when all did). The caller
/// clears the results it got with `clearAll`.
pub fn collect(a: std.mem.Allocator, conn: ?*c.PGconn, n: usize, failed_at: *usize) ![]?*c.PGresult {
    const out = try a.alloc(?*c.PGresult, n);
    @memset(out, null);
    failed_at.* = n;
    var at: usize = 0;
    var nulls: usize = 0;
    while (true) {
        const r = c.PQgetResult(conn);
        if (r == null) {
            nulls += 1;
            if (nulls > n + 3) {
                clearAll(out);
                return error.PipelineLost; // the connection died mid-drain
            }
            continue;
        }
        const st = c.PQresultStatus(r);
        if (st == c.PGRES_PIPELINE_SYNC) {
            c.PQclear(r);
            // libpq emits a trailing null after the sync; leaving any result unread makes
            // PQexitPipelineMode fail and wedges the connection.
            while (c.PQgetResult(conn)) |trailing| c.PQclear(trailing);
            break;
        }
        const ok = st == c.PGRES_COMMAND_OK or st == c.PGRES_TUPLES_OK;
        if (!ok and failed_at.* == n) {
            failed_at.* = at;
            if (st != c.PGRES_PIPELINE_ABORTED) {
                const m = c.PQresultErrorMessage(r);
                log.warn("receipt round: statement {d} of {d} failed: {s}", .{ at + 1, n, if (m != null) std.mem.span(m) else "" });
            }
        }
        if (at < n) out[at] = r else c.PQclear(r);
        at += 1;
    }
    return out;
}

pub fn clearAll(results: []?*c.PGresult) void {
    for (results) |*r| if (r.*) |x| {
        c.PQclear(x);
        r.* = null;
    };
}

/// A statement outside pipeline mode; its SQLSTATE and message are returned on failure.
pub const Failure = struct { sqlstate: [5]u8 = .{ 0, 0, 0, 0, 0 }, message: [256]u8 = undefined, message_len: usize = 0 };

pub fn exec(conn: ?*c.PGconn, sql: [:0]const u8, failure: ?*Failure) !void {
    const r = c.PQexec(conn, sql.ptr);
    defer c.PQclear(r);
    const st = c.PQresultStatus(r);
    if (st == c.PGRES_COMMAND_OK or st == c.PGRES_TUPLES_OK) return;
    if (failure) |f| note(f, r);
    return error.StatementFailed;
}

fn note(f: *Failure, r: ?*c.PGresult) void {
    const state = c.PQresultErrorField(r, c.PG_DIAG_SQLSTATE);
    if (state != null) {
        const s = std.mem.span(state);
        @memcpy(f.sqlstate[0..@min(5, s.len)], s[0..@min(5, s.len)]);
    }
    const m = c.PQresultErrorMessage(r);
    const text: []const u8 = if (m != null) std.mem.span(m) else "";
    const line = text[0 .. std.mem.findScalar(u8, text, '\n') orelse text.len];
    f.message_len = @min(line.len, f.message.len);
    @memcpy(f.message[0..f.message_len], line[0..f.message_len]);
}

/// Leave pipeline mode after a round; a connection that cannot is reset (which ends its
/// transaction): an error, never a quiet continuation.
fn leave(conn: ?*c.PGconn) !void {
    if (c.PQpipelineStatus(conn) == c.PQ_PIPELINE_OFF) return;
    while (c.PQgetResult(conn)) |r| c.PQclear(r);
    if (c.PQexitPipelineMode(conn) != 1) {
        c.PQreset(conn);
        return error.TransactionLost;
    }
}

/// On an error mid-round: a pipeline still open is ended by a reset.
fn resetIfPipelined(conn: ?*c.PGconn) void {
    if (c.PQpipelineStatus(conn) != c.PQ_PIPELINE_OFF) c.PQreset(conn);
}

/// The GC floor under the shared floor lock (see `MutationListener.readGcFloor`).
pub const gc_floor_sql = "SELECT public.zebridge_gc_floor_acquire()";
const incarnation_sql = "SELECT tbl, incarnation, live FROM zebridge_private.lock_incarnations(ARRAY[$1::text])";

/// What the first exchange answers. `floor` and `incarnation` are results, good or failed:
/// the caller reads them once the claim says the write is to run.
pub const Begun = struct {
    claim: Claim,
    results: []?*c.PGresult,
    floor: ?*c.PGresult,
    /// null when the write names no incarnation.
    incarnation: ?*c.PGresult,

    pub fn deinit(self: *Begun) void {
        clearAll(self.results);
    }
};

/// The single path's first exchange, in one pipeline round: BEGIN, the lock, the lookup (which
/// opens the guard when enabled), SAVEPOINT zb_write, the GC floor and, for a write that names an
/// incarnation (`stamped_table`), its lock. The receipt's lock and the guard come before the
/// savepoint, so rolling back to it keeps both. A floor or an incarnation that failed is rolled
/// back to it here: a write that already committed is answered from its receipt even then. On
/// success the transaction is open, out of pipeline mode. Any failure is the receipts' (the
/// caller rolls back and retries).
pub fn begin(
    a: std.mem.Allocator,
    conn: ?*c.PGconn,
    principal: [:0]const u8,
    id: [:0]const u8,
    route: []const u8,
    payload: []const u8,
    ordered: ?struct { predecessor: ?[:0]const u8, publication: [:0]const u8 },
    stamped_table: ?[:0]const u8,
) !Begun {
    if (c.PQenterPipelineMode(conn) != 1) return error.ReceiptInfrastructure;
    errdefer resetIfPipelined(conn);
    const lock_values = [_]?[*:0]const u8{ principal.ptr, id.ptr };
    var sent = c.PQsendQueryParams(conn, "BEGIN", 0, null, null, null, null, 0) == 1 and
        c.PQsendQueryParams(conn, lock_sql, 2, null, &lock_values, null, null, 0) == 1;
    if (ordered) |o| {
        sent = sent and try sendOrderedClaims(a, conn, &.{principal}, &.{id}, &.{route}, &.{payload}, &.{true}, &.{o.predecessor}, o.publication);
    } else {
        const values = [_]?[*]const u8{ principal.ptr, id.ptr, route.ptr, payload.ptr };
        const lengths = [_]c_int{ 0, 0, @intCast(route.len), @intCast(payload.len) };
        const formats = [_]c_int{ 0, 0, 1, 1 };
        sent = sent and c.PQsendQueryParams(conn, claim_sql, 4, null, @ptrCast(&values), &lengths, &formats, 0) == 1;
    }
    sent = sent and c.PQsendQueryParams(conn, "SAVEPOINT zb_write", 0, null, null, null, null, 0) == 1 and
        c.PQsendQueryParams(conn, gc_floor_sql, 0, null, null, null, null, 0) == 1;
    if (stamped_table) |t| {
        const values = [_]?[*:0]const u8{t.ptr};
        sent = sent and c.PQsendQueryParams(conn, incarnation_sql, 1, null, &values, null, null, 0) == 1;
    }
    if (!sent or c.PQpipelineSync(conn) != 1) return error.ReceiptInfrastructure;
    const n: usize = if (stamped_table != null) 6 else 5;
    var failed_at: usize = 0;
    const rs = try collect(a, conn, n, &failed_at);
    errdefer clearAll(rs);
    try leave(conn);
    if (failed_at < 4) return error.ReceiptInfrastructure;
    if (failed_at < n) exec(conn, "ROLLBACK TO SAVEPOINT zb_write", null) catch return error.ReceiptInfrastructure;
    return .{ .claim = try readClaim(a, rs[2]), .results = rs, .floor = rs[4], .incarnation = if (n == 6) rs[5] else null };
}

/// The single path's last exchange: the receipt (and close_guard when enabled), the
/// application's deferred constraints checked now (SET CONSTRAINTS ALL IMMEDIATE) and
/// COMMIT, in one pipeline round. `skip_receipt` is the commit_before_receipts test fault:
/// COMMIT with no receipt and no close; the guard refuses it at SET CONSTRAINTS (ZBG01).
///   error.ReceiptInfrastructure  the receipt or the guard was refused
///   error.DeferredRefused        a deferred constraint refused the write; `failure` holds
///                                why, and the transaction is aborted but open (the caller
///                                rolls back to the savepoint and records the rejection)
///   error.CommitFailed           refused or lost at COMMIT: ambiguous, retry
pub fn finishCommit(a: std.mem.Allocator, conn: ?*c.PGconn, principal: [:0]const u8, id: [:0]const u8, fp: [:0]const u8, outcome: [:0]const u8, skip_receipt: bool, failure: *Failure) !void {
    if (c.PQenterPipelineMode(conn) != 1) return error.ReceiptInfrastructure;
    errdefer resetIfPipelined(conn);
    const values = [_]?[*:0]const u8{ principal.ptr, id.ptr, fp.ptr, outcome.ptr };
    const receipt_stmts: usize = if (skip_receipt) 0 else if (guard) 2 else 1;
    var sent = true;
    if (!skip_receipt) {
        sent = c.PQsendQueryParams(conn, finish_sql, 4, null, &values, null, null, 0) == 1;
        if (guard) sent = sent and c.PQsendQueryParams(conn, close_sql, 0, null, null, null, null, 0) == 1;
    }
    sent = sent and c.PQsendQueryParams(conn, "SET CONSTRAINTS ALL IMMEDIATE", 0, null, null, null, null, 0) == 1 and
        c.PQsendQueryParams(conn, "COMMIT", 0, null, null, null, null, 0) == 1 and
        c.PQpipelineSync(conn) == 1;
    if (!sent) return error.CommitFailed;
    const n = receipt_stmts + 2;
    var failed_at: usize = 0;
    const rs = collect(a, conn, n, &failed_at) catch return error.CommitFailed; // lost mid-round: ambiguous
    defer clearAll(rs);
    try leave(conn);
    if (failed_at < receipt_stmts) return error.ReceiptInfrastructure;
    if (failed_at == receipt_stmts) {
        note(failure, rs[receipt_stmts]);
        if (isGuardError(std.mem.sliceTo(&failure.sqlstate, 0))) return error.ReceiptInfrastructure;
        return error.DeferredRefused;
    }
    if (failed_at == n - 1 or !committed(rs[n - 1])) return error.CommitFailed;
}

/// One receipt outside pipeline mode (and close_guard when enabled).
pub fn finishOne(conn: ?*c.PGconn, principal: [:0]const u8, id: [:0]const u8, fp: [:0]const u8, outcome: [:0]const u8) !void {
    const values = [_]?[*:0]const u8{ principal.ptr, id.ptr, fp.ptr, outcome.ptr };
    const r = c.PQexecParams(conn, finish_sql, 4, null, &values, null, null, 0);
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        const m = c.PQresultErrorMessage(r);
        log.err("🔴 receipt record failed: {s}", .{if (m != null) std.mem.span(m) else ""});
        return error.ReceiptInfrastructure;
    }
    if (guard) exec(conn, close_sql, null) catch {
        log.err("🔴 receipt guard refused to close", .{});
        return error.ReceiptInfrastructure;
    };
}

/// Set when PostgreSQL gave up waiting for its synchronous standby. The transaction is then
/// committed here and maybe nowhere else, yet COMMIT still answers success: a WARNING is the
/// only sign. It arrives on the thread that reads the results, hence threadlocal.
threadlocal var standby_wait_cut = false;
var default_receiver: c.PQnoticeReceiver = null;

/// Every connection that commits receipts calls this once; a PQreset keeps it.
pub fn watchStandbyWaits(conn: ?*c.PGconn) void {
    const previous = c.PQsetNoticeReceiver(conn, onNotice, null);
    if (previous != @as(c.PQnoticeReceiver, onNotice)) default_receiver = previous;
}

fn onNotice(arg: ?*anyopaque, r: ?*const c.PGresult) callconv(.c) void {
    // The message is translated (lc_messages) and a cancel has no SQLSTATE of its own; the
    // function that raised it is neither.
    const source = c.PQresultErrorField(r, c.PG_DIAG_SOURCE_FUNCTION);
    if (source != null and std.mem.eql(u8, std.mem.span(source), "SyncRepWaitForLSN")) {
        standby_wait_cut = true;
        log.warn("⚠️  PostgreSQL stopped waiting for its synchronous standby: the write is not answered until a retry proves it replicated", .{});
        return;
    }
    if (default_receiver) |f| f(arg, r);
}

/// COMMIT for an answer read from a receipt. The receipt may be visible and not yet on the
/// synchronous standby (its own wait was cut, or PostgreSQL restarted), and a transaction that
/// wrote nothing waits for nothing. This writes one small WAL record, so its COMMIT waits for
/// the standby to hold everything before it, that receipt included.
pub fn commitReplicated(conn: ?*c.PGconn) !void {
    try exec(conn, "SELECT pg_logical_emit_message(true, 'zebridge', '')", null);
    try commit(conn, null);
}

/// COMMIT, and the proof it committed: PostgreSQL answers a COMMIT of an aborted
/// transaction with the tag ROLLBACK and no error, so the tag is what is checked.
pub fn commit(conn: ?*c.PGconn, failure: ?*Failure) !void {
    const r = c.PQexec(conn, "COMMIT");
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_COMMAND_OK) {
        if (failure) |f| note(f, r);
        return error.CommitFailed;
    }
    if (!committed(r)) return error.CommitFailed;
}

/// The commit tag of a COMMIT's result, and that its wait for the standby was not cut.
pub fn committed(r: ?*c.PGresult) bool {
    defer standby_wait_cut = false;
    return !standby_wait_cut and c.PQresultStatus(r) == c.PGRES_COMMAND_OK and std.mem.eql(u8, std.mem.span(c.PQcmdStatus(r)), "COMMIT");
}

/// Best effort: a failed ROLLBACK means the connection is gone, and the caller's next
/// health check resets it.
pub fn rollback(conn: ?*c.PGconn) void {
    if (c.PQtransactionStatus(conn) == c.PQTRANS_IDLE) return;
    const r = c.PQexec(conn, "ROLLBACK");
    c.PQclear(r);
}

/// The month partitions every claim needs: run at startup and daily, outside any
/// transaction. A failure is the operator's: claims fail until it succeeds.
pub fn maintain(conn: ?*c.PGconn) !void {
    const r = c.PQexec(conn, "SELECT string_agg(p, ',') FROM zebridge_private.maintain_receipts() p");
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        const m = c.PQresultErrorMessage(r);
        log.err("🔴 receipt maintenance failed — writes will be retried until it succeeds: {s}", .{if (m != null) std.mem.span(m) else ""});
        return error.ReceiptInfrastructure;
    }
    if (c.PQgetisnull(r, 0, 0) == 0) log.info("🧾 receipt partitions created: {s}", .{std.mem.span(c.PQgetvalue(r, 0, 0))});
}

/// At boot, on the writer: the receipt schema is installed and this role may use it,
/// then one maintenance run, so the first write finds its month's partition. Without it
/// every write would wait and retry; refusing to start says why at once.
pub fn bootCheck(conn: ?*c.PGconn) !void {
    const sql =
        \\SELECT has_schema_privilege(current_user, 'zebridge_private', 'USAGE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.lock_receipts(text[], text[])', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.lookup_receipts(text[], text[], bytea[], bytea[])', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.record_receipts(text[], text[], bytea[], jsonb[])', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.close_guard()', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.maintain_receipts()', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.lookup_ordered_receipts(text[],text[],bytea[],bytea[],boolean[],text[],text)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.park_mutation(text,text,bytea,bytea,text,jsonb)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.park_mutations(text[],text[],bytea[],bytea[],text[],bigint[])', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.settle_park_credits(integer)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.parked_mutations_ready(text,integer,integer,integer)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.pending_park_verdicts(text,integer,integer)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.park_verdict_delivered(bigint)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.fail_parked_mutation(text,text)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.park_work()', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.try_park_sweeper(text)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.leave_park_sweeper(text)', 'EXECUTE')
        \\   AND has_function_privilege(current_user, 'zebridge_private.lock_incarnations(text[])', 'EXECUTE')
    ;
    const r = c.PQexec(conn, sql);
    defer c.PQclear(r);
    if (c.PQresultStatus(r) != c.PGRES_TUPLES_OK) {
        const m = c.PQresultErrorMessage(r);
        log.err("🔴 FATAL: the mutation receipts are not installed ({s}) — apply the current `bridge --init-sql` to this database before starting this bridge", .{if (m != null) std.mem.trimEnd(u8, std.mem.span(m), "\n") else "?"});
        return error.ReceiptsNotInstalled;
    }
    if (!std.mem.eql(u8, std.mem.span(c.PQgetvalue(r, 0, 0)), "t")) {
        log.err("🔴 FATAL: the writer role may not use the mutation receipts (zebridge_private) — apply the current `bridge --init-sql`, which grants them, before starting this bridge", .{});
        return error.ReceiptsNotInstalled;
    }
    const g = c.PQexec(conn, "SELECT zebridge_private.completion_guard_on()");
    defer c.PQclear(g);
    if (c.PQresultStatus(g) != c.PGRES_TUPLES_OK or c.PQntuples(g) != 1) {
        log.err("🔴 FATAL: the receipt policy has no completion_guard — apply the current `bridge --init-sql`", .{});
        return error.ReceiptsNotInstalled;
    }
    const on = std.mem.eql(u8, std.mem.span(c.PQgetvalue(g, 0, 0)), "t");
    if (on != guard) {
        log.err("🔴 FATAL: receipt_policy.completion_guard is {} but this bridge requires {}", .{ on, guard });
        if (guard and !on) log.err("After draining and stopping old workers, enable the completion guard as administrator: UPDATE zebridge_private.receipt_policy SET completion_guard = true WHERE singleton;", .{});
        return error.ReceiptsNotInstalled;
    }
    if (!guard) log.warn("Receipt completion guard disabled: a premature COMMIT can persist writes without receipts", .{});
    log.info("🧾 receipts: advisory locks, completion guard {s}", .{if (guard) "enabled" else "disabled"});
    // The incarnation gate is always on (a stamped write is checked); the switch only says
    // whether descriptors ask clients to stamp. Turned on after every worker runs the gate.
    const sw = c.PQexec(conn, "SELECT public.zebridge_incarnation_stamps()");
    defer c.PQclear(sw);
    const stamps = c.PQresultStatus(sw) == c.PGRES_TUPLES_OK and c.PQntuples(sw) == 1 and c.PQgetvalue(sw, 0, 0)[0] == 't';
    log.info("🧾 incarnation stamps: {s}", .{if (stamps) "advertised (clients stamp their writes; this bridge checks them)" else "not advertised (stamped writes are still checked; enable with UPDATE zebridge_private.write_policy SET incarnation_stamps = true WHERE singleton, only once every bridge consuming writes runs this build: running bridges pick it up at their next catalogue reload)"});
    try maintain(conn);
}

test "outcome JSON round-trips and escapes the detail" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const json = try outcomeJson(a, .{ .status = "rejected", .reason = "MutationFailed", .sqlstate = "23505", .detail = "duplicate key \"x\"\nline 2", .version = "" });
    const back = try parseOutcome(a, json);
    try std.testing.expectEqualStrings("rejected", back.status);
    try std.testing.expectEqualStrings("duplicate key \"x\"\nline 2", back.detail);
    try std.testing.expectEqualStrings("23505", back.sqlstate);
    const sparse = try parseOutcome(a, "{\"status\":\"accepted\",\"seq\":7}");
    try std.testing.expectEqualStrings("accepted", sparse.status);
    try std.testing.expectEqualStrings("", sparse.reason);
}
