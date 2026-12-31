//! The writer connections of `/enroll` and `/renew`, kept open between requests.
//!
//! Each request used to dial its own. Measured on PostgreSQL 18 with a 30 ms round trip:
//! the dial (TCP, TLS, SCRAM, a new backend) is about 220 ms of a 300 ms request, and the
//! backends' start-up alone caps it near 200 requests/s whatever the number of
//! connections. One kept open answers `/renew` in a single round trip.
//!
//! Opened on demand, the last used first, and closed after `enroll_pg_idle_seconds`: the
//! permits (`Config.Http.max_concurrent_enrolls`) are a ceiling for a burst, and a quiet
//! bridge holds no connection. The pool does not bound itself: the permit its caller holds
//! does, so `idle` never has to grow.
const std = @import("std");
const c = @import("c_imports.zig").c;
const Config = @import("config.zig");

pub const log = std.log.scoped(.writer_pool);

pub const Pool = struct {
    io: std.Io,
    lock: std.Io.Mutex = .init,
    /// Oldest first: `acquire` takes the newest, so the unused ones age at the front.
    idle: [Config.Http.max_concurrent_enrolls]Entry = undefined,
    len: usize = 0,

    const Entry = struct { conn: *c.PGconn, since_ms: i64 };

    pub const Lease = struct {
        conn: *c.PGconn,
        /// Came from the pool, so it may have died since its last use: a READ that fails
        /// with it may be tried once more on a fresh one.
        reused: bool,
    };

    /// An open connection, reused or dialed. Null: PostgreSQL could not be reached.
    pub fn acquire(self: *Pool, conninfo: [:0]const u8) ?Lease {
        while (self.pop()) |conn| {
            if (alive(conn)) return .{ .conn = conn, .reused = true };
            c.PQfinish(conn);
        }
        return .{ .conn = dial(conninfo) orelse return null, .reused = false };
    }

    pub fn dial(conninfo: [:0]const u8) ?*c.PGconn {
        const conn = c.PQconnectdb(conninfo.ptr) orelse return null;
        if (c.PQstatus(conn) == c.CONNECTION_OK) {
            // A query must give its permit back too, not only the dial. Set here rather than
            // in the URL's `options`, which connection poolers refuse.
            const sql = std.fmt.comptimePrint("SET statement_timeout = {d}", .{Config.Http.enroll_pg_statement_timeout_ms});
            const res = c.PQexec(conn, sql);
            defer c.PQclear(res);
            if (c.PQresultStatus(res) == c.PGRES_COMMAND_OK) return conn;
        }
        log.warn("⚠️  enrollment could not open a writer connection: {s}", .{std.mem.trim(u8, std.mem.span(c.PQerrorMessage(conn)), " \r\n")});
        c.PQfinish(conn);
        return null;
    }

    /// Give a connection back. One that failed, or that is not between transactions, is closed.
    pub fn release(self: *Pool, conn: *c.PGconn) void {
        if (c.PQstatus(conn) == c.CONNECTION_OK and c.PQtransactionStatus(conn) == c.PQTRANS_IDLE and c.PQpipelineStatus(conn) == c.PQ_PIPELINE_OFF) {
            self.lock.lockUncancelable(self.io);
            defer self.lock.unlock(self.io);
            if (self.len < self.idle.len) {
                self.idle[self.len] = .{ .conn = conn, .since_ms = self.nowMs() };
                self.len += 1;
                return;
            }
        }
        c.PQfinish(conn);
    }

    /// Close the connections nobody used for `enroll_pg_idle_seconds`, until canceled.
    pub fn reapIdle(self: *Pool) void {
        const every: std.Io.Duration = .fromMilliseconds(Config.Http.enroll_pg_idle_seconds * 1000 / 4);
        while (true) {
            std.Io.sleep(self.io, every, .awake) catch return;
            self.closeSince(self.nowMs() - Config.Http.enroll_pg_idle_seconds * 1000);
        }
    }

    pub fn closeAll(self: *Pool) void {
        self.closeSince(std.math.maxInt(i64));
    }

    /// Close every connection idle since `limit_ms` or before.
    fn closeSince(self: *Pool, limit_ms: i64) void {
        while (true) {
            const conn = blk: {
                self.lock.lockUncancelable(self.io);
                defer self.lock.unlock(self.io);
                if (self.len == 0 or self.idle[0].since_ms > limit_ms) return;
                const oldest = self.idle[0].conn;
                self.len -= 1;
                std.mem.copyForwards(Entry, self.idle[0..self.len], self.idle[1 .. self.len + 1]);
                break :blk oldest;
            };
            // Outside the lock: it writes to the socket.
            c.PQfinish(conn);
        }
    }

    fn pop(self: *Pool) ?*c.PGconn {
        self.lock.lockUncancelable(self.io);
        defer self.lock.unlock(self.io);
        if (self.len == 0) return null;
        self.len -= 1;
        return self.idle[self.len].conn;
    }

    fn nowMs(self: *Pool) i64 {
        return std.Io.Clock.awake.now(self.io).toMilliseconds();
    }

    /// Nobody speaks first on an idle connection: anything readable is the server closing it
    /// (a restart, `pg_terminate_backend`), so it is dropped without a round trip. A peer
    /// that vanished without a word is not seen here; `tcp_user_timeout` and the keepalives
    /// bound that one.
    fn alive(conn: *c.PGconn) bool {
        if (c.PQstatus(conn) != c.CONNECTION_OK) return false;
        var pfd = [_]std.posix.pollfd{.{ .fd = c.PQsocket(conn), .events = std.posix.POLL.IN, .revents = 0 }};
        return (std.posix.poll(&pfd, 0) catch return false) == 0;
    }
};

/// How many enrollments at once the writer role's CONNECTION LIMIT leaves room for, once
/// every ingress lane and the sweeper have theirs. A database whose init SQL is older than
/// this bridge still says 20: without this, a burst would take the connections a lane needs
/// to reconnect. `role_limit` < 0 is PostgreSQL's "no limit".
pub fn permitsFor(role_limit: i64, ingress_lanes: u32) u32 {
    const max = Config.Http.max_concurrent_enrolls;
    if (role_limit < 0) return max;
    const room = role_limit - ingress_lanes - Config.Http.pg_writer_reserved_connections;
    return @intCast(std.math.clamp(room, 1, max));
}

test "enrollment permits leave the lanes and the sweeper their connections" {
    const max = Config.Http.max_concurrent_enrolls;
    try std.testing.expectEqual(max, permitsFor(-1, 8));
    // The init template's limit fits the most lanes there can be.
    try std.testing.expectEqual(max, permitsFor(Config.Http.pg_writer_connection_limit, Config.Nats.max_ingress_lanes));
    // An older init SQL: 20.
    try std.testing.expectEqual(@as(u32, 18), permitsFor(20, 1));
    try std.testing.expectEqual(@as(u32, 11), permitsFor(20, 8));
    // Never zero: enrollment slows down, it does not disappear.
    try std.testing.expectEqual(@as(u32, 1), permitsFor(5, 8));
}
