const std = @import("std");
const http_respond = @import("http_respond.zig");
const metrics_mod = @import("metrics.zig");
const nats_publisher = @import("nats_publisher.zig");
const jwt_mint = @import("jwt_mint.zig");
const c = @import("c_imports.zig").c;
const nats = @import("nats");
const refused_tables = @import("refused_tables.zig");
const drops_mod = @import("drops.zig");
const limits = @import("limits.zig");
const rls_guard = @import("rls_guard.zig");
const rate_limit = @import("rate_limit.zig");
const writer_pool = @import("writer_pool.zig");
const pg_health = @import("pg_health.zig");
const verdict_stats = @import("verdict_stats.zig");
const wal_monitor = @import("wal_monitor.zig");
const fleet_monitor = @import("fleet_monitor.zig");
const utils = @import("utils.zig");
const Config = @import("config.zig");
const topology_mod = @import("topology.zig");

// std.net was removed in Zig 0.16 "Juicy Main". Use C POSIX sockets directly.
// No @cImport here any more.
//
// This file used to reach for `sys/socket.h` + `poll.h` and hand-roll socket/bind/accept/
// read. It bought exactly one thing — a *cancellable* accept, via a 100ms `poll` that let
// the loop check `should_stop` — and paid for it with everything else: `INADDR_ANY` as the
// accidental default (a zeroed `sockaddr_in` leaves `s_addr == 0`), a `sin_addr` byte
// order to get wrong by hand, and request parsing over a fixed 2048-byte buffer.
//
// `std.Io` gives the same cancellation for free: `AcceptError.SocketNotListening` is
// documented as the shutdown mechanism — `shutdown` on the listener wakes a blocked
// `accept`. ⚠️ Closing it does not, on Linux: a thread blocked in `accept(2)` stays blocked
// when another thread `close`s the descriptor (macOS wakes it, which is why this passed on
// the development machine). Measured 2026-10-26: an idle bridge told to stop exited only
// when the next HTTP request arrived.

pub const log = std.log.scoped(.http_server);

/// The timestamp is untrusted and may be any i64, including minInt. Widen both
/// operands before subtracting, including for the refusal log below.
fn renewalClockSkew(now: i64, timestamp: i64) i128 {
    return @as(i128, now) - @as(i128, timestamp);
}

test "renewal clock skew handles the entire signed timestamp range" {
    const min = std.math.minInt(i64);
    const max = std.math.maxInt(i64);
    const span: i128 = std.math.maxInt(u64);
    try std.testing.expectEqual(span, renewalClockSkew(max, min));
    try std.testing.expectEqual(-span, renewalClockSkew(min, max));
    try std.testing.expectEqual(@as(i128, 0), renewalClockSkew(min, min));
    try std.testing.expectEqual(@as(i128, 0), renewalClockSkew(max, max));

    const now: i64 = 1_792_400_000;
    for ([_]i64{ min, max }) |timestamp| {
        try std.testing.expect(@abs(renewalClockSkew(now, timestamp)) > Config.Http.renew_clock_skew_seconds);
    }
}

test "renewal clock window includes both boundaries and refuses the next second" {
    const now: i64 = 1_792_400_000;
    const window = Config.Http.renew_clock_skew_seconds;
    for ([_]i64{ -window, 0, window }) |offset| {
        try std.testing.expect(@abs(renewalClockSkew(now, now + offset)) <= window);
    }
    for ([_]i64{ -window - 1, window + 1 }) |offset| {
        try std.testing.expect(@abs(renewalClockSkew(now, now + offset)) > window);
    }
}

// `parseIp4` and its two tests lived here. `std.Io.net.IpAddress.parse` does it, and does
// not offer the byte-order mistake the hand-rolled version made: `readInt(u32, .big)`
// returns the numeric value, which lays down reversed on a little-endian host, so
// `127.0.0.1` bound as `1.0.0.127` and the server failed with `BindFailed`. The unit tests
// missed it because they asserted against the same wrong expression.

pub const Server = struct {
    allocator: std.mem.Allocator,
    port: u16,
    bind: []const u8 = "127.0.0.1",
    io: std.Io,
    /// The live listener, so `stop()` can shut it down and wake a blocked `accept`. Valid
    /// only while `run` is on the stack; `run` closes it, never `stop()`.
    server: ?*std.Io.net.Server = null,
    // An atomic pointer alone does not keep run's stack or socket alive after stop loads
    // it. Serialize stop's descriptor access with publication and close.
    listener_lock: std.Io.Mutex = .init,
    /// Connections currently being served. Bounded by `Config.Http.max_connections`.
    open_conns: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    should_stop: *std.atomic.Value(bool),
    metrics: ?*metrics_mod.Metrics,
    nats_publisher: ?*nats_publisher.Publisher,
    /// Set after construction, like nats_publisher. Only its atomic summaries are read
    /// here — the map belongs to the replication thread (see refused_tables.zig).
    refused: ?*const refused_tables.Registry = null,
    /// Rows dropped before publication, by table and reason (drops.zig).
    drops: ?*const drops_mod.Registry = null,
    /// The pairs whose chain the row-level-security guard is not publishing (rls_guard.zig).
    rls: ?*rls_guard.Registry = null,
    /// §10fk: the ingress rate limit, declared on /status so the operator tool can
    /// check the MUTATIONS stream's own policy against it (the bridge never edits
    /// that stream — NATS policy is the deployment's, not the bridge's).
    limiter: ?*const rate_limit.Limiter = null,
    /// §10db / §10dc: snapshot registries other threads swap whole; rendered as-is.
    slots: ?*wal_monitor.SlotRegistry = null,
    /// §10ji: PostgreSQL health and the bridge-owned data, for /metrics.
    health: ?*pg_health.HealthRegistry = null,
    fleet: ?*fleet_monitor.Registry = null,
    /// Enrollment/mint context (NOTES: the JWT mint flow). Set after construction
    /// like nats_publisher; null leaves /enroll answering 404 — the bridge is only
    /// a signer when the operator handed it the scoped seed.
    enroll: ?EnrollCtx = null,
    /// Public account JWT source for leaf trust refresh; no seed is served.
    account_jwt_path: ?[]const u8 = null,
    /// Concurrent enrollments and renewals in flight. Bounded separately from `open_conns`
    /// because each one holds a PG writer connection — the resource a flood
    /// actually starves (the bridge's own writer shares that Postgres). Refuse
    /// fast past the cap, same philosophy as the connection cap above.
    enroll_in_flight: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    /// How many at once: `Config.Http.max_concurrent_enrolls`, or fewer once preflight has
    /// read a writer role limit that leaves less room (`writer_pool.permitsFor`).
    enroll_permits: std.atomic.Value(u32) = std.atomic.Value(u32).init(Config.Http.max_concurrent_enrolls),
    /// Their writer connections, kept open between requests. `run` closes them.
    writers: writer_pool.Pool,
    thread: ?std.Thread = null,

    pub const EnrollCtx = struct {
        /// The WRITER connection string — redeeming an invite writes (used_at,
        /// user_tenants), and the reader must not be able to.
        writer_conninfo: [:0]const u8,
        /// The scoped CLIENT signing key's seed. Can only ever mint client-role
        /// users — the role template lives in the account JWT, not here.
        signing_seed: []const u8,
        account_pub: []const u8,
        /// The minted JWT's lifetime — from ENROLL_JWT_TTL_SECONDS at boot, falling
        /// back to the compiled default. ⚠️ Was NOT wired: handleEnroll passed the
        /// constant directly, so the documented env var (present in .env.bridge and
        /// --init-nats output) was read by nobody and every token got the 24h default
        /// (found by jwt_expiry.py, 2026-09-04 — the minted exp was 86400 s under a
        /// requested 5).
        ttl_seconds: i64,
        /// The JetStream domain the grants were minted for (NATS_JS_DOMAIN). Handed to
        /// the client in the payload as `js_domain`, so it addresses the same API the
        /// grants name; absent when the deployment has none.
        js_domain: ?[]const u8 = null,
        /// The NATS URL clients should dial (ENROLL_NATS_URL), handed out as `nats_url`
        /// so a client bootstraps from the bridge's URL and an invite alone (§10jq).
        /// Absent: the client must be told where NATS is.
        nats_url: ?[]const u8 = null,
        /// The WebSocket URL (ENROLL_NATS_WS_URL) for clients that cannot open TCP — a
        /// browser, React Native — handed out as `nats_ws_url`.
        nats_ws_url: ?[]const u8 = null,
        /// `$KV.<tenants bucket>.{[principal]s}`: /enroll puts the device's mapping
        /// there itself, acknowledged, before answering (§10kt).
        kv_tenants_subject_pattern: []const u8,
    };

    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        /// Address to bind. Defaults to loopback (see `Config.Http.default_bind`):
        /// telemetry discloses table names, lag and throughput, and every endpoint is
        /// unauthenticated, so reaching it should require being on the host — or a reverse
        /// proxy the operator put there deliberately.
        bind: []const u8,
        port: u16,
        should_stop: *std.atomic.Value(bool),
        metrics: ?*metrics_mod.Metrics,
        nats_pub: ?*nats_publisher.Publisher,
    ) !Server {
        return Server{
            .allocator = allocator,
            .io = io,
            .bind = bind,
            .port = port,
            .should_stop = should_stop,
            .metrics = metrics,
            .nats_publisher = nats_pub,
            .writers = .{ .io = io },
            .thread = null,
        };
    }

    /// Start the HTTP server thread
    pub fn start(self: *Server) !void {
        if (self.thread != null) return error.AlreadyStarted;
        self.thread = try std.Thread.spawn(.{}, run, .{self});
    }

    /// Wake a blocked `accept`, so `join` can return.
    ///
    /// ⚠️ Setting `should_stop` is not enough on its own. The loop checks it between
    /// accepts, and `accept` blocks indefinitely — the old C implementation only got away
    /// with a flag because it wrapped every accept in a 100ms `poll`. `shutdown` on the
    /// listener is the documented replacement: std says `SocketNotListening` is returned
    /// when "shutdown was called (possibly while this call was blocking). This allows
    /// shutdown to be used as a concurrent cancellation mechanism." It must be `shutdown`,
    /// not `close`: on Linux closing a descriptor leaves another thread's `accept` blocked,
    /// so a bridge told to stop (or one whose `main` returned an error) waited for the next
    /// HTTP request to exit. macOS instead reports SocketUnconnected for a listening
    /// socket: connect locally to wake accept there. `run` owns and closes the descriptor.
    ///
    /// Safe to call when `run` is not on the stack, and safe to call twice.
    pub fn stop(self: *Server) void {
        self.should_stop.store(true, .seq_cst);
        var wake: ?std.Io.net.IpAddress = null;
        {
            self.listener_lock.lockUncancelable(self.io);
            defer self.listener_lock.unlock(self.io);
            if (@atomicLoad(?*std.Io.net.Server, &self.server, .acquire)) |srv| {
                self.io.vtable.netShutdown(self.io.userdata, srv.socket.handle, .both) catch |err| {
                    if (err == error.SocketUnconnected) {
                        wake = srv.socket.address;
                    } else {
                        log.warn("could not shut the listener down ({s}); the accept loop exits at the next connection", .{@errorName(err)});
                    }
                };
            }
        }
        if (wake) |*address| {
            // Dial after releasing the lock: if accept has already returned, run
            // must remain free to close the listener (including a full backlog).
            // Only the bound address is copied, never a pointer into run's stack.
            switch (address.*) {
                .ip4 => |*ip| if (std.mem.allEqual(u8, &ip.bytes, 0)) {
                    ip.bytes = .{ 127, 0, 0, 1 };
                },
                .ip6 => |*ip| if (std.mem.allEqual(u8, &ip.bytes, 0)) {
                    ip.bytes[15] = 1;
                },
            }
            const stream = address.connect(self.io, .{ .mode = .stream }) catch |err| {
                // run may have finished before the dial; no wake-up is then owed.
                self.listener_lock.lockUncancelable(self.io);
                defer self.listener_lock.unlock(self.io);
                if (self.server != null) log.warn("could not wake the HTTP listener ({s}); the accept loop exits at the next connection", .{@errorName(err)});
                return;
            };
            stream.close(self.io);
        }
    }

    /// Join the HTTP server thread (waits for completion).
    ///
    /// Calls `stop` first: a `join` that does not wake the accept loop is a hang, and the
    /// one place that hurts most is `defer http_srv.join()` on the shutdown path.
    pub fn join(self: *Server) void {
        self.stop();
        if (self.thread) |thread| {
            thread.join();
            self.thread = null;
        }
    }

    /// Deinit - cleanup resources (call after join)
    pub fn deinit(self: *Server) void {
        _ = self;
    }

    /// Run the HTTP server (in a separate thread)
    pub fn run(self: *Server) !void {
        const addr = std.Io.net.IpAddress.parse(self.bind, self.port) catch {
            log.err("🔴 BRIDGE_BIND '{s}' is not an IP address (e.g. 127.0.0.1 or 0.0.0.0)", .{self.bind});
            return error.InvalidBindAddress;
        };

        var server = addr.listen(self.io, .{ .reuse_address = true }) catch |err| {
            log.err("🔴 Could not listen on {s}:{d}: {s}", .{ self.bind, self.port, @errorName(err) });
            return error.BindFailed;
        };
        self.listener_lock.lockUncancelable(self.io);
        @atomicStore(?*std.Io.net.Server, &self.server, &server, .release);
        self.listener_lock.unlock(self.io);
        // Cleared before the descriptor closes, so a late `stop()` never touches a closed one.
        defer {
            self.listener_lock.lockUncancelable(self.io);
            defer self.listener_lock.unlock(self.io);
            @atomicStore(?*std.Io.net.Server, &self.server, null, .release);
            server.deinit(self.io);
        }
        // `stop()` may have run before the pointer was published: the flag is then the only signal.
        if (self.should_stop.load(.seq_cst)) return;

        log.info("✅ HTTP server listening on http://{s}:{d}", .{ self.bind, self.port });
        if (std.mem.eql(u8, self.bind, "0.0.0.0")) {
            log.warn("⚠️  Telemetry is bound to every interface and every endpoint is unauthenticated — table names, lag and throughput are readable by anyone who can reach this port.", .{});
        }
        log.info("ℹ️ Available endpoints:", .{});
        log.info("  GET  /health         - Health check", .{});
        log.info("  GET  /status         - Bridge status (JSON)", .{});
        log.info("  GET  /metrics        - Prometheus metrics", .{});
        log.info("  GET  /grammar        - the embedded wire grammar (+ X-Grammar-Hash)", .{});

        // No poll timer. `accept` blocks until a client arrives *or* the listener is
        // shut down — std documents `SocketNotListening` as exactly that: "shutdown was
        // called (possibly while this call was blocking). This allows shutdown to be used
        // as a concurrent cancellation mechanism." macOS needs the wake-up dial in stop().
        // Tasks serving connections. Awaited on the way out, so a response in flight is
        // not cut off by shutdown — and only then are the writer connections they use closed.
        defer self.writers.closeAll();
        var conns: std.Io.Group = .init;
        defer conns.cancel(self.io);
        if (self.enroll != null) conns.concurrent(self.io, writer_pool.Pool.reapIdle, .{&self.writers}) catch |err| {
            log.warn("⚠️  idle enrollment connections will stay open: {s}", .{@errorName(err)});
        };

        while (!self.should_stop.load(.seq_cst)) {
            const stream = server.accept(self.io) catch |err| switch (err) {
                error.SocketNotListening, error.Canceled => break,
                // A peer that hung up between the SYN and the accept.
                error.ConnectionAborted, error.WouldBlock => continue,
                // Everything else: a descriptor shortage, a network error Linux hands to
                // `accept` for the pending connection. Losing the loop over one would take
                // telemetry and enrollment down for the life of the process. The pause: a
                // shortage outlasts the iteration, and the loop would spin on it.
                else => {
                    log.warn("⚠️  accept failed ({s}) — retrying", .{@errorName(err)});
                    std.Io.sleep(self.io, .fromMilliseconds(Config.Http.accept_retry_ms), .awake) catch break;
                    continue;
                },
            };

            if (self.should_stop.load(.seq_cst)) {
                stream.close(self.io);
                break;
            }

            // The cap. Checked before spawning, so a flood costs one accept and one close
            // rather than a thread — and the counter is decremented by `serviceStream`
            // itself, so a task that dies still releases its slot.
            //
            // Closing immediately, not queueing: a Prometheus scraper retries on its own
            // schedule, and a queue nobody drains is just a slower outage.
            if (self.open_conns.load(.monotonic) >= Config.Http.max_connections) {
                log.warn("⚠️  {d} connections already open — refusing another", .{Config.Http.max_connections});
                stream.close(self.io);
                continue;
            }
            _ = self.open_conns.fetchAdd(1, .monotonic);

            // ⚠️ `concurrent`, not `async`, and the difference is the whole point.
            //
            // `Io.async` is *allowed to run the task inline*: std says of the thread pool
            // limit, "after this limit, calls to `Io.async` when all threads are busy run
            // the task immediately". Measured — with `async` a single client that opened
            // a socket and sent **zero bytes** still wedged the server: three consecutive
            // `GET /metrics` returned `000`, exactly as with the old inline C loop.
            // `Io.concurrent` guarantees a separate thread, so a stalled connection can
            // never occupy the accept loop.
            //
            // A rate limiter would not have helped either version: one connection, zero
            // requests, nothing to count.
            //
            // Into a `Group` so shutdown can wait for in-flight responses instead of
            // abandoning them. `ConcurrencyUnavailable` (no thread, no memory) closes the
            // connection: served inline, one silent client would hold the accept loop, and
            // with it every later one. `serviceStream` never ran, so its slot is released here.
            conns.concurrent(self.io, serviceStream, .{ self, stream }) catch |err| {
                log.warn("⚠️  connection closed, no thread to serve it: {s}", .{@errorName(err)});
                _ = self.open_conns.fetchSub(1, .monotonic);
                stream.close(self.io);
            };
        }

        log.info("👋 HTTP server stopped", .{});
    }

    /// Serve one connection, then close it.
    ///
    /// A client that connects and never sends parks one task, not the accept loop —
    /// and the receive watchdog below reaps it: `done` is set the moment the head
    /// parses, so only a connection with no usable request in time gets shut down.
    fn serviceStream(self: *Server, stream: std.Io.net.Stream) void {
        defer stream.close(self.io);
        defer _ = self.open_conns.fetchSub(1, .monotonic);

        // A watchdog, because the reader has no per-read deadline: it sleeps, then shuts
        // down the receive side if the request has not been parsed yet. `shutdown` is what
        // unblocks a read that is waiting on a client saying nothing — the same mechanism
        // std documents for cancelling `accept`.
        //
        // `concurrent` for the same reason as above: an `async` watchdog is allowed to run
        // inline, which would mean sleeping *before* serving the request — turning every
        // scrape into a 3-second wait.
        var done = std.atomic.Value(bool).init(false);
        var watchdog: std.Io.Group = .init;
        defer watchdog.cancel(self.io);
        // Without it nothing bounds the read below, and a silent client would keep its slot
        // for good: close instead.
        watchdog.concurrent(self.io, receiveWatchdog, .{ self, stream, &done }) catch |err| {
            log.warn("⚠️  connection closed, no thread to time it out: {s}", .{@errorName(err)});
            return;
        };

        // Sized for what actually crosses this socket, because these are per-connection
        // and now multiplied by `max_connections`.
        //
        //   read  — a request head. `GET /metrics HTTP/1.1` plus Prometheus' headers is
        //           ~200 bytes; 1 KiB leaves room for a browser's, and a head that does
        //           not fit is refused rather than served, which is the right answer for
        //           an endpoint with no long URLs.
        //   write — the largest response. `/metrics` measured 2,296 bytes and grows with
        //           the table count, so 8 KiB is headroom rather than a limit. ⚠️ Unlike
        //           the old hand-built response buffer this is not a truncation point:
        //           `std.http` streams a body larger than the buffer.
        var read_buffer: [1024]u8 = undefined;
        var write_buffer: [8192]u8 = undefined;
        var reader = stream.reader(self.io, &read_buffer);
        var writer = stream.writer(self.io, &write_buffer);

        var http = std.http.Server.init(&reader.interface, &writer.interface);

        // One request per connection: every response says `Connection: close`, and
        // telemetry scrapes are not hot enough for keep-alive to matter.
        var req = http.receiveHead() catch |err| {
            done.store(true, .release);
            // Includes a client that connected and sent nothing, or sent garbage. Debug,
            // not error: it is neither the operator's problem nor unusual on an open port.
            log.debug("no usable request: {s}", .{@errorName(err)});
            return;
        };

        done.store(true, .release);

        self.dispatch(&req) catch |err| {
            log.debug("failed to respond: {s}", .{@errorName(err)});
        };
    }

    /// Shut down a connection that has not sent a parseable request in time.
    ///
    /// Runs alongside `serviceStream`; `done` is set the moment the head is parsed, so a
    /// normal request never sees this fire.
    fn receiveWatchdog(self: *Server, stream: std.Io.net.Stream, done: *std.atomic.Value(bool)) void {
        std.Io.Timeout.sleep(
            .{ .duration = .{ .raw = .fromNanoseconds(Config.Http.receive_timeout_ns), .clock = .awake } },
            self.io,
        ) catch return;
        if (done.load(.acquire)) return;
        log.debug("no request within {d}ms — closing", .{Config.Http.receive_timeout_ns / std.time.ns_per_ms});
        stream.shutdown(self.io, .recv) catch {};
    }

    /// Route one parsed request.
    ///
    /// Parsing is `std.http`'s job now — this used to split the raw bytes on '\n' and
    /// take the first two space-separated tokens, over a fixed 2048-byte buffer.
    fn dispatch(self: *Server, req: *std.http.Server.Request) !void {
        const target = req.head.target;
        const method = req.head.method;
        log.debug("{s} {s}", .{ @tagName(method), target });

        if (method == .GET and std.mem.eql(u8, target, "/health")) {
            try self.handleHealth(req);
        } else if (method == .GET and std.mem.eql(u8, target, "/status")) {
            try self.handleStatus(req);
        } else if (method == .GET and std.mem.eql(u8, target, "/dropped")) {
            try self.handleDropped(req);
        } else if (method == .GET and std.mem.eql(u8, target, "/metrics")) {
            try self.handleMetrics(req);
        } else if (method == .GET and (std.mem.eql(u8, target, "/nats-account") or std.mem.startsWith(u8, target, "/nats-account?"))) {
            try self.handleAccountJwt(req);
        } else if (method == .GET and std.mem.eql(u8, target, "/grammar")) {
            try handleGrammar(req);
        } else if (method == .GET and std.mem.startsWith(u8, target, "/renew?")) {
            try self.handleRenew(req);
        } else if (method == .GET and std.mem.startsWith(u8, target, "/enroll?")) {
            try self.handleEnroll(req);
        } else {
            try http_respond.respond(req, "Not Found\n", .{ .status = .not_found });
        }
    }

    /// One query-param value out of the target, percent-decoding skipped on
    /// purpose: both accepted values are machine-generated from alphabets that
    /// never need escaping (hex code, base32 nkey).
    fn queryParam(target: []const u8, key: []const u8) ?[]const u8 {
        const q = target[(std.mem.findScalar(u8, target, '?') orelse return null) + 1 ..];
        var it = std.mem.splitScalar(u8, q, '&');
        while (it.next()) |pair| {
            const eq = std.mem.findScalar(u8, pair, '=') orelse continue;
            if (std.mem.eql(u8, pair[0..eq], key)) return pair[eq + 1 ..];
        }
        return null;
    }

    const busy_body = "{\"error\":\"busy — retry shortly\"}\n";
    const unavailable_body = "{\"error\":\"backend unavailable\"}\n";

    fn takePermit(self: *Server) bool {
        if (self.enroll_in_flight.fetchAdd(1, .monotonic) < self.enroll_permits.load(.monotonic)) return true;
        self.givePermit();
        return false;
    }

    fn givePermit(self: *Server) void {
        _ = self.enroll_in_flight.fetchSub(1, .monotonic);
    }

    /// The statement got no answer, as opposed to a refusal: the connection broke, or the
    /// server ended it (SQLSTATE class 08 connection, 53 resources, 57 operator
    /// intervention, which `statement_timeout` belongs to, 40 serialization or deadlock).
    fn unanswered(conn: *c.PGconn, res: ?*c.PGresult) bool {
        if (c.PQstatus(conn) != c.CONNECTION_OK) return true;
        switch (c.PQresultStatus(res)) {
            c.PGRES_TUPLES_OK, c.PGRES_COMMAND_OK => return false,
            else => {},
        }
        const state = c.PQresultErrorField(res, c.PG_DIAG_SQLSTATE) orelse return true;
        for ([_][]const u8{ "08", "53", "57", "40" }) |class|
            if (std.mem.startsWith(u8, std.mem.span(state), class)) return true;
        return false;
    }

    /// GET /enroll?code=<invite>&user_pubkey=<U...> → {"jwt":"..."}
    ///
    /// The pump-starter, live: the code is a one-time bearer secret from
    /// `zebridge_invites` (the DBA's half of onboarding); the pubkey is the half
    /// of a pair the CLIENT generated — its seed never crosses the wire. Redeem
    /// and register in ONE transaction on the writer connection, then mint. The
    /// principal is never accepted from the caller; it comes out of the row.
    fn handleEnroll(self: *Server, req: *std.http.Server.Request) !void {
        // CORS: a browser on the dev origin calls this cross-port. Wide open is
        // fine — the endpoint's protection is the code, not the origin.
        const cors: []const std.http.Header = &.{
            .{ .name = "content-type", .value = "application/json" },
            .{ .name = "access-control-allow-origin", .value = "*" },
        };
        const ctx = self.enroll orelse {
            try http_respond.respond(req, "{\"error\":\"enrollment not configured\"}\n", .{ .status = .not_found, .extra_headers = cors });
            return;
        };
        const target = req.head.target;
        const code = queryParam(target, "code") orelse "";
        const user_pub = queryParam(target, "user_pubkey") orelse "";
        if (code.len < Config.Http.enroll_code_min_len or code.len > Config.Http.enroll_code_max_len or
            !jwt_mint.isUserKey(user_pub))
        {
            try http_respond.respond(req, "{\"error\":\"bad request\"}\n", .{ .status = .bad_request, .extra_headers = cors });
            return;
        }

        // The permit, before PostgreSQL. Released on every exit path via the defer.
        if (!self.takePermit()) return http_respond.respond(req, busy_body, .{ .status = .service_unavailable, .extra_headers = cors });
        defer self.givePermit();
        const lease = self.writers.acquire(ctx.writer_conninfo) orelse
            return http_respond.respond(req, unavailable_body, .{ .status = .service_unavailable, .extra_headers = cors });
        const conn = lease.conn;
        defer self.writers.release(conn);

        var code_buf: [Config.Http.enroll_code_max_len + 8]u8 = undefined;
        const code_z = std.fmt.bufPrintSentinel(&code_buf, "{s}", .{code}, 0) catch unreachable;
        var pub_buf: [nats.nkeys.public_key_text_len + 1]u8 = undefined;
        const pub_z = std.fmt.bufPrintSentinel(&pub_buf, "{s}", .{user_pub}, 0) catch unreachable;
        const params = [_]?[*:0]const u8{ code_z.ptr, pub_z.ptr };
        // Redeem + register, atomically: the row's used_at is the single-use latch
        // (the WHERE arm makes replays lose the race), and the user_tenants insert
        // is the same-event second projection — the bridge's own CDC then carries
        // it to $KV.tenants.<principal> live.
        const redeem_sql =
            "WITH redeemed AS (" ++
            "  UPDATE public.zebridge_invites SET used_at = now()" ++
            // §10dm: a revoked principal is dead for good — a name with a revoked key is
            // never re-issued; the operator creates a NEW principal. The retained ban on
            // its verdict channel would hang up a re-enrolled client anyway.
            "  WHERE code = $1 AND used_at IS NULL AND expires_at > now()" ++
            "    AND NOT EXISTS (SELECT 1 FROM public.zebridge_principal_keys k WHERE k.principal = zebridge_invites.principal AND k.revoked_at IS NOT NULL)" ++
            "  RETURNING principal, tenant_id" ++
            "), registered AS (" ++
            "  INSERT INTO public.zebridge_user_tenants (principal, tenant_id)" ++
            "  SELECT principal, tenant_id FROM redeemed" ++
            "  ON CONFLICT DO NOTHING" ++
            // The key this principal enrolled with, remembered in the SAME transaction
            // (§10cl): the future hard kill — the NATS account revocation list — is
            // keyed by user pubkey, and a key never recorded can never be revoked.
            // ON CONFLICT refreshes ownership: a pubkey can only belong to one
            // principal, and re-enrolling with the same key updates the trail.
            "), keyed AS (" ++
            "  INSERT INTO public.zebridge_principal_keys (user_pubkey, principal, tenant_id)" ++
            "  SELECT $2, principal, tenant_id FROM redeemed" ++
            "  ON CONFLICT (user_pubkey) DO UPDATE SET principal = EXCLUDED.principal," ++
            "    tenant_id = EXCLUDED.tenant_id, enrolled_at = now()" ++
            ") SELECT principal, tenant_id FROM redeemed";
        // §10fn: the JWT carries EVERY tenant the roster lists for the principal, not
        // only the invite's — a second invite for a known principal is a join, and the
        // read grants (one per tag) must match the write set (the roster) or the client
        // writes rows it can never read back. Read after the redeem committed: a
        // data-modifying CTE's rows are invisible to the statement that wrote them, and of
        // two invites redeemed at once the later one sees both.
        const roster_sql =
            "SELECT tenant_id::text FROM public.zebridge_user_tenants WHERE principal =" ++
            " (SELECT principal FROM public.zebridge_principal_keys WHERE user_pubkey = $1) ORDER BY tenant_id";
        const roster_params = [_]?[*:0]const u8{pub_z.ptr};
        const res, const roster = twoInOne(conn, redeem_sql, &params, roster_sql, &roster_params);
        defer c.PQclear(res);
        defer c.PQclear(roster);
        // PostgreSQL went away or ran out of time: not a verdict on the code. 503, which the
        // libraries retry, where a 403 is final. Not retried here: if the connection died
        // after the commit, the code is spent, and the retry is told so.
        if (unanswered(conn, res)) {
            log.warn("🎟️ enrollment not answered: {s}", .{std.mem.trim(u8, std.mem.span(c.PQerrorMessage(conn)), " \r\n")});
            return http_respond.respond(req, unavailable_body, .{ .status = .service_unavailable, .extra_headers = cors });
        }
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK or c.PQntuples(res) != 1) {
            log.warn("🎟️ enrollment refused (code invalid, used, or expired — or the principal was revoked, which is for good)", .{});
            try http_respond.respond(req, "{\"error\":\"invalid or used code\"}\n", .{ .status = .forbidden, .extra_headers = cors });
            return;
        }
        const principal = std.mem.span(c.PQgetvalue(res, 0, 0));
        const tenant = std.mem.span(c.PQgetvalue(res, 0, 1));

        var tenants_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer tenants_arena.deinit();
        const tenants = rosterTenants(tenants_arena.allocator(), roster) catch &.{tenant};

        const jwt = jwt_mint.mint(
            self.allocator,
            ctx.signing_seed,
            ctx.account_pub,
            principal,
            if (tenants.len > 0) tenants else &.{tenant},
            user_pub,
            ctx.ttl_seconds,
            @as(i64, @intCast(c.time(null))),
        ) catch {
            try http_respond.respond(req, "{\"error\":\"mint failed\"}\n", .{ .status = .internal_server_error, .extra_headers = cors });
            return;
        };
        defer self.allocator.free(jwt);

        // §10kt: the device reads `$KV.tenants.<principal>` as soon as it connects, and
        // the replication path publishes that key only once the roster row has come
        // back from PostgreSQL: a database 200 ms away (measured on Supabase) loses the
        // race, and the device skips its tenant's tables for the whole session. So put
        // the same value here and wait for JetStream's acknowledgement. The replication
        // path writes the same bytes a moment later (one encoder, sorted). A failed put
        // only brings back the race: answer anyway.
        self.putTenantMapping(tenants_arena.allocator(), ctx, principal, if (tenants.len > 0) tenants else &.{tenant});

        const body = try self.identityPayload(ctx, conn, jwt, principal);
        defer self.allocator.free(body);
        log.info("🎟️ enrolled '{s}' (tenant '{s}', {d} membership(s) tagged) — JWT minted, mapping registered", .{ principal, tenant, tenants.len });
        try http_respond.respond(req, body, .{ .status = .ok, .extra_headers = cors });
    }

    fn putTenantMapping(self: *Server, arena: std.mem.Allocator, ctx: EnrollCtx, principal: []const u8, tenants: []const []const u8) void {
        const publisher = self.nats_publisher orelse return;
        const value = topology_mod.tenantsValue(arena, tenants) catch return;
        const subject = topology_mod.render(arena, ctx.kv_tenants_subject_pattern, &.{.{ .name = "principal", .value = principal }}, null) catch return;
        publisher.publish(subject, null, value) catch |err| {
            log.warn("🎟️ '{s}': the tenant mapping was not put on enrollment ({s}) — it follows by replication, after the device's first read", .{ principal, @errorName(err) });
            return;
        };
        log.debug("🎟️ '{s}': {s} = {s}, acknowledged before the answer", .{ principal, subject, value });
    }

    /// What /enroll and /renew answer (§10ci, §10jq, §10jt): the JWT and every fact a
    /// client is configured with — the principal, the grammar's hash (and the grammar:
    /// identity and wire contract are one artifact — the grants inside the JWT were
    /// minted from these very names), and, when set, the JetStream domain and the NATS
    /// URLs. A renewal hands out the CURRENT values, so a moved NATS reaches devices.
    fn identityUrl(a: std.mem.Allocator, name: []const u8, url: []const u8) ![]u8 {
        const encoded = try std.json.Stringify.valueAlloc(a, url, .{});
        defer a.free(encoded);
        return std.fmt.allocPrint(a, ",\"{s}\":{s}", .{ name, encoded });
    }

    /// Preserve enrollment order, with the assigned leaf before the hub. Singular
    /// fields remain on the wire for deployed clients that do not read the lists.
    fn identityEndpoints(a: std.mem.Allocator, singular: []const u8, plural: []const u8, primary: ?[]const u8, hub: ?[]const u8) ![]u8 {
        var urls: std.ArrayList([]const u8) = .empty;
        defer urls.deinit(a);
        for ([_]?[]const u8{ primary, hub }) |value| {
            var parts = std.mem.splitScalar(u8, value orelse continue, ',');
            while (parts.next()) |part| {
                const url = std.mem.trim(u8, part, " \t");
                if (url.len == 0) continue;
                for (urls.items) |seen| {
                    if (std.mem.eql(u8, url, seen)) break;
                } else try urls.append(a, url);
            }
        }
        if (urls.items.len == 0) return a.dupe(u8, "");
        const legacy = try identityUrl(a, singular, urls.items[0]);
        defer a.free(legacy);
        const list = try std.json.Stringify.valueAlloc(a, urls.items, .{});
        defer a.free(list);
        return std.fmt.allocPrint(a, "{s},\"{s}\":{s}", .{ legacy, plural, list });
    }

    /// Diagnose the complete enrolled list, rather than discovering a mixed policy
    /// independently on every device. Native and WebSocket are separate lists.
    pub fn validateEndpointPair(primary: ?[]const u8, hub: ?[]const u8, websocket: bool) !void {
        var secure: ?bool = null;
        for ([_]?[]const u8{ primary, hub }) |value| {
            const text = std.mem.trim(u8, value orelse continue, " \t");
            if (text.len == 0) continue;
            var parts = std.mem.splitScalar(u8, text, ',');
            while (parts.next()) |part| {
                const url = std.mem.trim(u8, part, " \t");
                if (url.len == 0) return error.InvalidEnrollmentEndpoint;
                for (url) |ch| if (ch <= 0x20 or ch == 0x7f) return error.InvalidEnrollmentEndpoint;
                const uri = std.Uri.parse(url) catch return error.InvalidEnrollmentEndpoint;
                const host = uri.host orelse return error.InvalidEnrollmentEndpoint;
                if (host.isEmpty()) return error.InvalidEnrollmentEndpoint;
                const encrypted = if (std.ascii.eqlIgnoreCase(uri.scheme, if (websocket) "wss" else "tls")) true else if (std.ascii.eqlIgnoreCase(uri.scheme, if (websocket) "ws" else "nats")) false else return error.InvalidEnrollmentEndpoint;
                if (secure) |previous| if (previous != encrypted) return error.MixedEnrollmentEndpointSecurity;
                secure = encrypted;
            }
        }
    }

    fn identityPayload(self: *Server, base_ctx: EnrollCtx, conn: *c.PGconn, jwt: []const u8, principal: []const u8) ![]u8 {
        var ctx = base_ctx;
        var scoped_result: ?*c.PGresult = null;
        defer if (scoped_result) |r| c.PQclear(r);
        if (std.mem.findScalar(u8, principal, '.')) |dot| {
            var scope_buf: [129]u8 = undefined;
            const scope = try std.fmt.bufPrintSentinel(&scope_buf, "{s}", .{principal[0..dot]}, 0);
            const params = [_]?[*:0]const u8{scope.ptr};
            const result = c.PQexecParams(conn, "SELECT nats_url, nats_ws_url FROM public.zebridge_leaf_scopes WHERE leaf_id = $1", 1, null, &params, null, null, 0);
            scoped_result = result;
            if (c.PQresultStatus(result) != c.PGRES_TUPLES_OK or c.PQntuples(result) != 1) return error.MissingLeafScope;
            ctx.nats_url = if (c.PQgetisnull(result, 0, 0) == 0) std.mem.span(c.PQgetvalue(result, 0, 0)) else null;
            ctx.nats_ws_url = if (c.PQgetisnull(result, 0, 1) == 0) std.mem.span(c.PQgetvalue(result, 0, 1)) else null;
        }
        var ghash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(topology_mod.embedded_json, &ghash, .{});
        const dom_part = if (ctx.js_domain) |d| try std.fmt.allocPrint(self.allocator, ",\"js_domain\":\"{s}\"", .{d}) else "";
        defer if (ctx.js_domain != null) self.allocator.free(dom_part);
        const url_part = try identityEndpoints(self.allocator, "nats_url", "nats_urls", ctx.nats_url, base_ctx.nats_url);
        defer self.allocator.free(url_part);
        const ws_part = try identityEndpoints(self.allocator, "nats_ws_url", "nats_ws_urls", ctx.nats_ws_url, base_ctx.nats_ws_url);
        defer self.allocator.free(ws_part);
        return std.fmt.allocPrint(self.allocator, "{{\"jwt\":\"{s}\",\"principal\":\"{s}\",\"grammar_hash\":\"{x}\"{s}{s}{s},\"grammar\":{s}}}\n", .{ jwt, principal, &ghash, dom_part, url_part, ws_part, topology_mod.embedded_json });
    }

    /// GET /renew?user_pubkey=<U...>&ts=<unix seconds>&sig=<base64url> → the /enroll payload
    ///
    /// §10jt: a device keeps itself enrolled without an invite. `sig` is Ed25519 over
    /// `zebridge-renew:<user_pubkey>:<ts>`, made with the device's own seed — the key
    /// it enrolled with, which never leaves it. Accepted only when the signature
    /// verifies against that key, `ts` is within `renew_clock_skew_seconds`, the key is
    /// on record and not revoked, and its principal still holds a membership. The JWT
    /// is minted for the SAME key with the CURRENT memberships (a join or a leave
    /// reaches the device here). Nothing is written: a renewal changes no state.
    fn handleRenew(self: *Server, req: *std.http.Server.Request) !void {
        const cors: []const std.http.Header = &.{
            .{ .name = "content-type", .value = "application/json" },
            .{ .name = "access-control-allow-origin", .value = "*" },
        };
        const ctx = self.enroll orelse {
            try http_respond.respond(req, "{\"error\":\"enrollment not configured\"}\n", .{ .status = .not_found, .extra_headers = cors });
            return;
        };
        const target = req.head.target;
        const user_pub = queryParam(target, "user_pubkey") orelse "";
        const ts_s = queryParam(target, "ts") orelse "";
        const sig_s = queryParam(target, "sig") orelse "";
        const bad = struct {
            fn respond(r: *std.http.Server.Request, h: []const std.http.Header, status: std.http.Status, msg: []const u8) !void {
                try http_respond.respond(r, msg, .{ .status = status, .extra_headers = h });
            }
        };
        if (user_pub.len != nats.nkeys.public_key_text_len or user_pub[0] != 'U') return bad.respond(req, cors, .bad_request, "{\"error\":\"bad request\"}\n");
        const ts = std.fmt.parseInt(i64, ts_s, 10) catch return bad.respond(req, cors, .bad_request, "{\"error\":\"bad request\"}\n");
        var sig: [64]u8 = undefined;
        const dec = std.base64.url_safe_no_pad.Decoder;
        if ((dec.calcSizeForSlice(sig_s) catch 0) != 64) return bad.respond(req, cors, .bad_request, "{\"error\":\"bad request\"}\n");
        dec.decode(&sig, sig_s) catch return bad.respond(req, cors, .bad_request, "{\"error\":\"bad request\"}\n");

        const now = @as(i64, @intCast(c.time(null)));
        const skew = renewalClockSkew(now, ts);
        if (@abs(skew) > Config.Http.renew_clock_skew_seconds) {
            log.warn("🔁 renewal refused: timestamp {d} s off the bridge's clock — the answer carries the bridge's time", .{skew});
            // The bridge's time goes back with the refusal: the device re-stamps with it
            // and tries once more, so a wrong device clock never locks a device out.
            // The signature still binds the stamp, so a replay stays bounded by the window.
            var skew_buf: [128]u8 = undefined;
            const skew_body = std.fmt.bufPrint(&skew_buf, "{{\"error\":\"stale or future timestamp\",\"server_time\":{d}}}\n", .{now}) catch unreachable;
            return bad.respond(req, cors, .unauthorized, skew_body);
        }
        var msg_buf: [128]u8 = undefined;
        const msg = std.fmt.bufPrint(&msg_buf, "zebridge-renew:{s}:{d}", .{ user_pub, ts }) catch unreachable;
        const ok = nats.nkeys.verify(.user, user_pub, msg, sig) catch false;
        if (!ok) {
            log.warn("🔁 renewal refused: bad signature", .{});
            return bad.respond(req, cors, .unauthorized, "{\"error\":\"bad signature\"}\n");
        }

        // The permit only now: a request with no valid signature never costs a connection.
        if (!self.takePermit()) return bad.respond(req, cors, .service_unavailable, busy_body);
        defer self.givePermit();
        var lease = self.writers.acquire(ctx.writer_conninfo) orelse return bad.respond(req, cors, .service_unavailable, unavailable_body);
        defer self.writers.release(lease.conn);
        var pub_buf: [nats.nkeys.public_key_text_len + 1]u8 = undefined;
        const pub_z = std.fmt.bufPrintSentinel(&pub_buf, "{s}", .{user_pub}, 0) catch unreachable;
        const params = [_]?[*:0]const u8{pub_z.ptr};
        // One row per membership, read live on every renewal and never cached: NATS refuses
        // only the JWTs issued before a revocation, so one minted from a stale answer
        // would outlive it.
        const renew_sql =
            "SELECT k.principal, k.revoked_at IS NOT NULL, p.principal IS NOT NULL, t.tenant_id::text" ++
            " FROM public.zebridge_principal_keys k" ++
            " LEFT JOIN public.zebridge_purges p ON p.principal = k.principal" ++
            " LEFT JOIN public.zebridge_user_tenants t ON t.principal = k.principal" ++
            " WHERE k.user_pubkey = $1 ORDER BY t.tenant_id";
        var res = c.PQexecParams(lease.conn, renew_sql, 1, null, &params[0], null, null, 0);
        defer c.PQclear(res);
        if (lease.reused and c.PQstatus(lease.conn) != c.CONNECTION_OK) {
            // The pooled connection had died. Nothing is written, so once more on a new one.
            if (writer_pool.Pool.dial(ctx.writer_conninfo)) |fresh| {
                c.PQclear(res);
                c.PQfinish(lease.conn);
                lease = .{ .conn = fresh, .reused = false };
                res = c.PQexecParams(lease.conn, renew_sql, 1, null, &params[0], null, null, 0);
            }
        }
        // No answer is not a refusal: a 403 here would tell an enrolled device to ask for a
        // new invite because PostgreSQL restarted.
        if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) {
            log.warn("🔁 renewal not answered: {s}", .{std.mem.trim(u8, std.mem.span(c.PQerrorMessage(lease.conn)), " \r\n")});
            return bad.respond(req, cors, .service_unavailable, unavailable_body);
        }
        const rows: usize = @intCast(c.PQntuples(res));
        const revoked = rows > 0 and c.PQgetvalue(res, 0, 1)[0] == 't';
        // §10kn: a revoked key whose principal's latest revocation asked for a purge
        // is told so: the library deletes the device's replica and identity. This is
        // the channel that still reaches a device after a FULL revocation, when NATS
        // refuses its token and the ban on its verdict channel is out of reach.
        if (revoked and c.PQgetvalue(res, 0, 2)[0] == 't') {
            log.warn("🔁 renewal refused: key revoked — the device is told to purge its local data", .{});
            return bad.respond(req, cors, .forbidden, "{\"error\":\"key revoked\",\"revoked\":true,\"purge\":true}\n");
        }
        if (rows == 0 or revoked) {
            log.warn("🔁 renewal refused: key unknown or revoked", .{});
            return bad.respond(req, cors, .forbidden, "{\"error\":\"key unknown or revoked — a new invite is needed\"}\n");
        }
        const principal = std.mem.span(c.PQgetvalue(res, 0, 0));
        if (c.PQgetisnull(res, 0, 3) != 0) {
            log.warn("🔁 renewal refused for '{s}': no membership left", .{principal});
            return bad.respond(req, cors, .forbidden, "{\"error\":\"no tenant membership left — a new invite is needed\"}\n");
        }
        const tenants = try self.allocator.alloc([]const u8, rows);
        defer self.allocator.free(tenants);
        for (tenants, 0..) |*t, i| t.* = std.mem.span(c.PQgetvalue(res, @intCast(i), 3));
        const jwt = jwt_mint.mint(self.allocator, ctx.signing_seed, ctx.account_pub, principal, tenants, user_pub, ctx.ttl_seconds, now) catch
            return bad.respond(req, cors, .internal_server_error, "{\"error\":\"mint failed\"}\n");
        defer self.allocator.free(jwt);
        const body = try self.identityPayload(ctx, lease.conn, jwt, principal);
        defer self.allocator.free(body);
        log.info("🔁 renewed '{s}' ({d} membership(s)) — JWT minted for the same key", .{ principal, tenants.len });
        try http_respond.respond(req, body, .{ .status = .ok, .extra_headers = cors });
    }

    /// `std.http` writes the status line, headers and framing; this only picks the type.
    ///
    /// Replaces a hand-built response string over a 4096-byte buffer that silently
    /// truncated anything larger — `/metrics` was already close to it.
    fn respond(req: *std.http.Server.Request, status: std.http.Status, content_type: []const u8, body: []const u8) !void {
        try http_respond.respond(req, body, .{
            .status = status,
            .extra_headers = &.{.{ .name = "content-type", .value = content_type }},
        });
    }

    // -------------------------------------------------------------------------
    // Handlers
    // -------------------------------------------------------------------------

    fn handleAccountJwt(self: *Server, req: *std.http.Server.Request) !void {
        const path = self.account_jwt_path orelse return http_respond.respond(req, "Not Found\n", .{ .status = .not_found });
        const ctx = self.enroll orelse return http_respond.respond(req, "Not Found\n", .{ .status = .not_found });
        const conf = std.Io.Dir.cwd().readFileAlloc(self.io, path, self.allocator, .limited(1 << 20)) catch
            return http_respond.respond(req, "Account claims unavailable\n", .{ .status = .service_unavailable });
        defer self.allocator.free(conf);
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const jwt = @import("account_trust.zig").currentAccountJwt(arena.allocator(), self.io, conf, ctx.account_pub) catch
            return http_respond.respond(req, "Account claims unavailable\n", .{ .status = .service_unavailable });
        const body = try std.json.Stringify.valueAlloc(self.allocator, .{ .account = ctx.account_pub, .jwt = jwt }, .{});
        defer self.allocator.free(body);
        try http_respond.respond(req, body, .{ .status = .ok, .extra_headers = &.{
            .{ .name = "content-type", .value = "application/json" },
            .{ .name = "cache-control", .value = "no-store" },
        } });
    }

    /// GET /grammar — the wire grammar, served from the binary (§10ci). Clients never
    /// copy grammar.json: they receive it here (or in the /enroll payload) and pin the
    /// hash. Names only, no secrets; CORS-open like /enroll so the web client can
    /// bootstrap from nothing but a URL.
    fn handleGrammar(req: *std.http.Server.Request) !void {
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(topology_mod.embedded_json, &digest, .{});
        var hex_buf: [64]u8 = undefined;
        const hex = std.fmt.bufPrint(&hex_buf, "{x}", .{&digest}) catch unreachable;
        try http_respond.respond(req, topology_mod.embedded_json, .{
            .status = .ok,
            .extra_headers = &.{
                .{ .name = "content-type", .value = "application/json" },
                .{ .name = "access-control-allow-origin", .value = "*" },
                .{ .name = "x-grammar-hash", .value = hex },
            },
        });
    }

    /// §10fk: the ingress rate limit as the bridge runs it — the two knobs as gauges
    /// (0 when off) and the refusals as a counter. `increase()` on the counter for
    /// minutes is a principal living at its ceiling; the log names it.
    fn writeIngressPrometheus(w: *std.Io.Writer, l: *const rate_limit.Limiter) !void {
        try w.print(
            \\# HELP bridge_ingress_rate_per_principal Writes per second one principal (and one tenant) may send; 0 = the limit is off
            \\# TYPE bridge_ingress_rate_per_principal gauge
            \\bridge_ingress_rate_per_principal {d}
            \\# HELP bridge_ingress_rate_burst Writes a quiet principal may send at once
            \\# TYPE bridge_ingress_rate_burst gauge
            \\bridge_ingress_rate_burst {d}
            \\# HELP bridge_ingress_rate_limited_total Writes the rate limit sent back to the queue (NAK with delay) or, past the delivery limit, answered rate_limited
            \\# TYPE bridge_ingress_rate_limited_total counter
            \\bridge_ingress_rate_limited_total {d}
            \\
        , .{ @as(u64, @intFromFloat(l.rate_per_s)), @as(u64, @intFromFloat(l.burst)), l.limited_total.load(.monotonic) });
    }

    fn handleHealth(self: *Server, req: *std.http.Server.Request) !void {
        _ = self;
        try respond(req, .ok, "application/json", "{\"status\":\"ok\"}\n");
    }

    /// The rows dropped before publication, by table and reason (drops.zig): what `bridge --diagnose`
    /// reads. Separate from /status, whose body is a fixed-size buffer and which this list can outgrow.
    fn handleDropped(self: *Server, req: *std.http.Server.Request) !void {
        var aw: std.Io.Writer.Allocating = .init(self.allocator);
        defer aw.deinit();
        try aw.writer.print("{{\"limits\":{{\"tenant_bytes\":{d},\"table_bytes\":{d},\"subject_buffer_bytes\":{d},\"max_prefix_bytes\":{d}}},\"dropped\":", .{
            limits.max_tenant_bytes, limits.max_table_bytes, limits.subject_buffer_bytes, limits.max_prefix_bytes,
        });
        if (self.drops) |d| try d.writeJson(&aw.writer) else try aw.writer.print("[]", .{});
        try aw.writer.print("}}\n", .{});
        try respond(req, .ok, "application/json", aw.written());
    }

    fn handleStatus(self: *Server, req: *std.http.Server.Request) !void {
        const status_cpu_ns = utils.cpuTimeNanos();
        if (self.metrics) |m| {
            const snap = try m.snapshot(self.allocator);
            defer self.allocator.free(snap.last_ack_lsn_str);

            var buf: [4096]u8 = undefined;
            const body = try std.fmt.bufPrint(&buf,
                \\{{
                \\  "status": "{s}",
                \\  "uptime_seconds": {d},
                \\  "wal_messages_received": {d},
                \\  "cdc_events_published": {d},
                \\  "last_ack_lsn": "{s}",
                \\  "is_connected": {s},
                \\  "pg_reconnect_count": {d},
                \\  "nats_reconnect_count": {d},
                \\  "slot_active": {s},
                \\  "wal_lag_bytes": {d},
                \\  "wal_lag_mb": {d},
                \\  "wal_confirmed_lag_bytes": {d},
                \\  "cpu_seconds": {d}.{d:0>3},
                \\  "max_rss_mb": {d},
                \\  "queue_usage_percent": {d},
                \\  "refused_tables": {d},
                \\  "refused_events_dropped": {d},
                \\  "gc_total_reaped": {d},
                \\  "gc_last_sweep_time": {d},
                \\  "ingress_rate_per_principal": {d},
                \\  "ingress_rate_burst": {d},
                \\  "ingress_rate_limited_total": {d},
                \\  "dropped_events": {d},
                \\  "degraded_tables": {d},
                \\  "limits": {{"tenant_bytes": {d}, "table_bytes": {d}, "subject_buffer_bytes": {d}, "max_prefix_bytes": {d}}}
                \\}}
            , .{
                if (snap.is_connected) "connected" else "disconnected",
                snap.uptime_seconds,
                snap.wal_messages_received,
                snap.cdc_events_published,
                snap.last_ack_lsn_str,
                if (snap.is_connected) "true" else "false",
                snap.reconnect_count,
                snap.nats_reconnect_count,
                if (snap.slot_active) "true" else "false",
                snap.wal_lag_bytes,
                snap.wal_lag_bytes / (1024 * 1024),
                snap.wal_confirmed_lag_bytes,
                status_cpu_ns / std.time.ns_per_s,
                (status_cpu_ns % std.time.ns_per_s) / std.time.ns_per_ms,
                utils.maxRssBytes() / (1024 * 1024),
                snap.queue_usage_percent,
                if (self.refused) |r| r.refused_count.load(.acquire) else 0,
                if (self.refused) |r| r.dropped_total.load(.acquire) else 0,
                snap.gc_total_reaped,
                snap.gc_last_sweep_time,
                if (self.limiter) |l| @as(u64, @intFromFloat(l.rate_per_s)) else 0,
                if (self.limiter) |l| @as(u64, @intFromFloat(l.burst)) else 0,
                if (self.limiter) |l| l.limited_total.load(.monotonic) else 0,
                if (self.drops) |d| d.total() else 0,
                if (self.drops) |d| d.degradedTables() else 0,
                limits.max_tenant_bytes,
                limits.max_table_bytes,
                limits.subject_buffer_bytes,
                limits.max_prefix_bytes,
            });

            try respond(req, .ok, "application/json", body);
        } else {
            try respond(req, .ok, "application/json", "{\"status\":\"no_metrics\"}\n");
        }
    }

    /// ⚠️ Keep every value `{d}` on an unsigned integer. Never `{d:.2}` on a float.
    ///
    /// Prometheus drops the **entire scrape** on one unparseable line — the failure shows
    /// up as dashboards going quiet, not as an error anywhere. Integer formatting cannot
    /// produce `nan` or `inf`, so the document is well-formed by construction rather than
    /// by care.
    ///
    /// `bridge_cpu_seconds_total` looks like an exception and is not: it is written as
    /// `{d}.{d:0>3}` from two integer divisions of a nanosecond counter, so both halves
    /// are always digits. A float would reintroduce the risk for cosmetic gain.
    ///
    /// (Truncation was the other way to break the document — the pre-`std.http` version
    /// built responses in a 4096-byte buffer and cut mid-line above that, with /metrics
    /// already past 2 KB. The body streams now.)
    fn handleMetrics(self: *Server, req: *std.http.Server.Request) !void {
        if (self.metrics) |m| {
            // Grows as it is written: the fleet section is a line per client and one per stream
            // it follows. A fixed 1 MiB was full at 4,000 clients (2026-12-30): no answer, no
            // log line, and every bridge figure gone from the dashboards.
            var aw: std.Io.Writer.Allocating = .init(self.allocator);
            defer aw.deinit();
            self.writeMetrics(m, &aw.writer) catch |err| {
                log.warn("/metrics could not be written: {s}", .{@errorName(err)});
                return respond(req, .internal_server_error, "text/plain", "metrics unavailable\n");
            };
            try respond(req, .ok, "text/plain", aw.written());
        } else {
            try respond(req, .ok, "text/plain", "# No metrics available\n");
        }
    }

    fn writeMetrics(self: *Server, m: *metrics_mod.Metrics, w: *std.Io.Writer) !void {
        // Read once: two getrusage calls would report two different instants.
        const cpu_ns = utils.cpuTimeNanos();
        const snap = try m.snapshot(self.allocator);
        defer self.allocator.free(snap.last_ack_lsn_str);
        try w.print(
            \\# HELP bridge_uptime_seconds Time since bridge started
            \\# TYPE bridge_uptime_seconds gauge
            \\bridge_uptime_seconds {d}
            \\
            \\# HELP bridge_wal_messages_received_total Total WAL messages received from PostgreSQL
            \\# TYPE bridge_wal_messages_received_total counter
            \\bridge_wal_messages_received_total {d}
            \\
            \\# HELP bridge_cdc_events_published_total Total CDC events published to NATS
            \\# TYPE bridge_cdc_events_published_total counter
            \\bridge_cdc_events_published_total {d}
            \\
            \\# HELP bridge_schema_events_published_total SCHEMA/KV events published to NATS (DDL schemas, suspensions, drop tombstones) - kept out of the CDC counter so that one stays equal to row events
            \\# TYPE bridge_schema_events_published_total counter
            \\bridge_schema_events_published_total {d}
            \\
            \\# HELP bridge_gc_total_reaped_total Total soft-deleted rows reaped by the sweeper
            \\# TYPE bridge_gc_total_reaped_total counter
            \\bridge_gc_total_reaped_total {d}
            \\
            \\# HELP bridge_gc_last_sweep_timestamp_seconds Unix timestamp of the last sweep
            \\# TYPE bridge_gc_last_sweep_timestamp_seconds gauge
            \\bridge_gc_last_sweep_timestamp_seconds {d}
            \\
            \\# HELP bridge_last_ack_lsn Last acknowledged LSN position
            \\# TYPE bridge_last_ack_lsn gauge
            \\bridge_last_ack_lsn {d}
            \\
            \\# HELP bridge_connected Connection status (1=connected, 0=disconnected)
            \\# TYPE bridge_connected gauge
            \\bridge_connected {d}
            \\
            \\# HELP bridge_pg_reconnects_total Total number of PostgreSQL reconnections
            \\# TYPE bridge_pg_reconnects_total counter
            \\bridge_pg_reconnects_total {d}
            \\
            \\# HELP bridge_nats_reconnects_total Total number of NATS reconnections
            \\# TYPE bridge_nats_reconnects_total counter
            \\bridge_nats_reconnects_total {d}
            \\
            \\# HELP bridge_slot_active Replication slot active status (1=active, 0=inactive)
            \\# TYPE bridge_slot_active gauge
            \\bridge_slot_active {d}
            \\
            \\# HELP bridge_wal_lag_bytes Bytes of WAL PostgreSQL retains for the slot (from restart_lsn, moves at checkpoints)
            \\# TYPE bridge_wal_lag_bytes gauge
            \\bridge_wal_lag_bytes {d}
            \\
            \\# HELP bridge_wal_confirmed_lag_bytes Bytes of WAL the bridge has not yet confirmed (from confirmed_flush_lsn) - the real backlog
            \\# TYPE bridge_wal_confirmed_lag_bytes gauge
            \\bridge_wal_confirmed_lag_bytes {d}
            \\
            \\# HELP bridge_queue_usage_percent Event queue usage percentage (0-100)
            \\# TYPE bridge_queue_usage_percent gauge
            \\bridge_queue_usage_percent {d}
            \\
            \\# HELP bridge_nats_publish_ack_seconds_total Summed wall time between issuing a JetStream publish and its PubAck (divide by bridge_nats_publishes_total for the mean)
            \\# TYPE bridge_nats_publish_ack_seconds_total counter
            \\bridge_nats_publish_ack_seconds_total {d}.{d:0>6}
            \\
            \\# HELP bridge_nats_publishes_total JetStream publishes timed by the flush thread
            \\# TYPE bridge_nats_publishes_total counter
            \\bridge_nats_publishes_total {d}
            \\
            \\# HELP bridge_cpu_seconds_total CPU time consumed by the bridge process (user + system)
            \\# TYPE bridge_cpu_seconds_total counter
            \\bridge_cpu_seconds_total {d}.{d:0>3}
            \\
            \\# HELP bridge_max_rss_bytes Peak resident set size of the bridge process
            \\# TYPE bridge_max_rss_bytes gauge
            \\bridge_max_rss_bytes {d}
            \\
            \\# HELP process_resident_memory_bytes Resident set size of the bridge process now (falls as well as rises, unlike the peak)
            \\# TYPE process_resident_memory_bytes gauge
            \\process_resident_memory_bytes {d}
            \\
        , .{
            snap.uptime_seconds,
            snap.wal_messages_received,
            snap.cdc_events_published,
            snap.schema_events_published,
            snap.gc_total_reaped,
            snap.gc_last_sweep_time,
            snap.last_ack_lsn,
            if (snap.is_connected) @as(u8, 1) else @as(u8, 0),
            snap.reconnect_count,
            snap.nats_reconnect_count,
            if (snap.slot_active) @as(u8, 1) else @as(u8, 0),
            snap.wal_lag_bytes,
            snap.wal_confirmed_lag_bytes,
            snap.queue_usage_percent,
            snap.nats_publish_ack_ns / std.time.ns_per_s,
            (snap.nats_publish_ack_ns % std.time.ns_per_s) / std.time.ns_per_us,
            snap.nats_publishes,
            cpu_ns / std.time.ns_per_s,
            (cpu_ns % std.time.ns_per_s) / std.time.ns_per_ms,
            utils.maxRssBytes(),
            utils.residentBytes(),
        });

        // Appended rather than folded into the format string: the registry owns its
        // own exposition text so the metric names stay next to the thing counting.
        if (self.refused) |r| try r.writePrometheus(w);
        if (self.drops) |d| try d.writePrometheus(w);
        if (self.rls) |r| try r.writePrometheus(w);
        if (self.slots) |s| try s.writePrometheus(w);
        if (self.fleet) |f| try f.writePrometheus(w);
        if (self.limiter) |l| try writeIngressPrometheus(w, l);
        if (self.health) |h| try h.writePrometheus(w);
        try verdict_stats.writePrometheus(w);
        try @import("ingress_stats.zig").writePrometheus(w);
    }

    // `POST /shutdown` was removed.
    //
    // It stopped CDC in one unauthenticated request, from any interface, and it duplicated
    // a capability the process already has: SIGTERM reaches the same graceful path
    // (`bridge.zig` registers the handlers). The difference is who can use it — SIGTERM
    // needs ownership of the process, an HTTP route needs only a socket.
    //
    // ⚠️ Rate limiting would not have helped: the first request wins, and stopping the
    // bridge once is the whole attack. Removing the route is the fix; `kill -TERM <pid>`
    // or `docker stop` is the replacement.

    fn handleNotFound(self: *Server, req: *std.http.Server.Request) !void {
        _ = self;
        try respond(req, .not_found, "text/plain", "Not Found\n");
    }

    // -------------------------------------------------------------------------
    // NATS stream management endpoints  (?stream=NAME query param)
    // -------------------------------------------------------------------------

    fn parseQueryParam(path: []const u8, param_name: []const u8) ?[]const u8 {
        const query_start = std.mem.find(u8, path, "?") orelse return null;
        var it = std.mem.splitScalar(u8, path[query_start + 1 ..], '&');
        while (it.next()) |param| {
            if (std.mem.find(u8, param, "=")) |eq_pos| {
                if (std.mem.eql(u8, param[0..eq_pos], param_name)) {
                    return param[eq_pos + 1 ..];
                }
            }
        }
        return null;
    }

    // `GET /streams/info?stream=` was removed.
    //
    // It made a **NATS round trip per HTTP request** — an unauthenticated caller turning
    // a cheap request into broker work — and disclosed stream names and configuration.
    // It was also redundant: NATS publishes the same facts on its own monitoring port
    // (`/jsz`, `/varz` on 8222), which is what the nats exporter and Prometheus already
    // scrape. The bridge was proxying a service that answers for itself.
    //
    // This is the endpoint a rate limiter would genuinely have helped, which is the
    // argument for deleting it rather than limiting it: the cheapest request is the one
    // that is never served.

    // `POST /streams/purge` was removed along with its handler.
    //
    // It deleted stream data on an unauthenticated request. Its route had already gone
    // with `/streams/info`, leaving it reachable by nobody — but still wired to
    // `purgeStream`, one `else if` away from being live again. Dead code that deletes
    // data is worth removing rather than leaving for someone to rediscover.
};

/// Two statements in one round trip, each its own transaction: the second runs once the first has
/// committed, and even when it was refused. A result is null when the server did not say how its
/// statement ended, its commit included. The caller clears both.
fn twoInOne(conn: *c.PGconn, first: [:0]const u8, first_params: []const ?[*:0]const u8, second: [:0]const u8, second_params: []const ?[*:0]const u8) struct { ?*c.PGresult, ?*c.PGresult } {
    var out = [2]?*c.PGresult{ null, null };
    if (c.PQenterPipelineMode(conn) != 1) return .{ null, null };
    const sent = c.PQsendQueryParams(conn, first.ptr, @intCast(first_params.len), null, first_params.ptr, null, null, 0) == 1 and
        c.PQpipelineSync(conn) == 1 and
        c.PQsendQueryParams(conn, second.ptr, @intCast(second_params.len), null, second_params.ptr, null, null, 0) == 1 and
        c.PQpipelineSync(conn) == 1;
    var done: usize = 0; // statements whose transaction has ended
    var nulls: usize = 0;
    while (sent and done < 2 and nulls < 8 and c.PQstatus(conn) == c.CONNECTION_OK) {
        const r = c.PQgetResult(conn) orelse {
            nulls += 1;
            continue;
        };
        if (c.PQresultStatus(r) == c.PGRES_PIPELINE_SYNC) {
            c.PQclear(r);
            done += 1;
        } else {
            // A second result is the commit's refusal: it is the statement's end.
            c.PQclear(out[done]);
            out[done] = r;
        }
    }
    for (out[done..]) |*r| {
        c.PQclear(r.*);
        r.* = null;
    }
    // Still in pipeline mode: `Pool.release` closes the connection.
    _ = c.PQexitPipelineMode(conn);
    return .{ out[0], out[1] };
}

/// §10fn: the principal's memberships, sorted — what the JWT's tags and a client's
/// `$KV.tenants.<principal>` list both come from.
fn rosterTenants(a: std.mem.Allocator, res: ?*c.PGresult) ![]const []const u8 {
    if (c.PQresultStatus(res) != c.PGRES_TUPLES_OK) return error.RosterUnavailable;
    const n: usize = @intCast(c.PQntuples(res));
    const out = try a.alloc([]const u8, n);
    for (0..n) |i| out[i] = try a.dupe(u8, std.mem.span(c.PQgetvalue(res, @intCast(i), 0)));
    return out;
}

test "identity endpoints keep the assigned leaf before the hub and the legacy primary" {
    const a = std.testing.allocator;
    const fields = try Server.identityEndpoints(a, "nats_url", "nats_urls", "tls://leaf:4222", "tls://hub:4222,tls://leaf:4222");
    defer a.free(fields);
    const json = try std.fmt.allocPrint(a, "{{{s}}}", .{fields[1..]});
    defer a.free(json);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer parsed.deinit();
    const o = parsed.value.object;
    try std.testing.expectEqualStrings("tls://leaf:4222", o.get("nats_url").?.string);
    const urls = o.get("nats_urls").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), urls.len);
    try std.testing.expectEqualStrings("tls://leaf:4222", urls[0].string);
    try std.testing.expectEqualStrings("tls://hub:4222", urls[1].string);
    const hub = try Server.identityEndpoints(a, "nats_ws_url", "nats_ws_urls", "wss://hub", "wss://hub");
    defer a.free(hub);
    try std.testing.expectEqualStrings(",\"nats_ws_url\":\"wss://hub\",\"nats_ws_urls\":[\"wss://hub\"]", hub);
    const absent = try Server.identityEndpoints(a, "nats_url", "nats_urls", null, null);
    defer a.free(absent);
    try std.testing.expectEqualStrings("", absent);
}

test "enrollment policy diagnosis refuses mixed security and wrong transports" {
    try Server.validateEndpointPair("tls://leaf:4222", "tls://hub:4222", false);
    try Server.validateEndpointPair("ws://leaf", "ws://hub", true);
    try Server.validateEndpointPair(null, null, false);
    try std.testing.expectError(error.MixedEnrollmentEndpointSecurity, Server.validateEndpointPair("tls://leaf", "nats://hub", false));
    try std.testing.expectError(error.MixedEnrollmentEndpointSecurity, Server.validateEndpointPair("wss://leaf", "ws://hub", true));
    try std.testing.expectError(error.MixedEnrollmentEndpointSecurity, Server.validateEndpointPair(null, "tls://one,nats://two", false));
    try std.testing.expectError(error.InvalidEnrollmentEndpoint, Server.validateEndpointPair("wss://leaf", "tls://hub", false));
    try std.testing.expectError(error.InvalidEnrollmentEndpoint, Server.validateEndpointPair("tls://", null, false));
    try std.testing.expectError(error.InvalidEnrollmentEndpoint, Server.validateEndpointPair("tls://leaf,,tls://hub", null, false));
}

test "stop wakes an accept that is blocked, and run returns" {
    try expectStopWakes("127.0.0.1", false);
    try expectStopWakes("0.0.0.0", false);
}

test "stop wakes a listener when shutdown reports SocketUnconnected" {
    // Exercise macOS's path on Linux too, rather than only checking the fallback
    // on a developer's Mac. Every other operation still uses the real test runtime.
    try expectStopWakes("127.0.0.1", true);
    try expectStopWakes("0.0.0.0", true);
}

test "stop before run and repeated stop leave no listener" {
    var stop_flag = std.atomic.Value(bool).init(false);
    var srv = try Server.init(std.testing.allocator, std.testing.io, "127.0.0.1", 0, &stop_flag, null, null);
    srv.stop();
    srv.stop();
    try srv.run();
    try std.testing.expect(@atomicLoad(?*std.Io.net.Server, &srv.server, .acquire) == null);
    srv.stop();
}

fn expectStopWakes(bind: []const u8, force_unconnected: bool) !void {
    // Regression: `stop()` closed the listener, which on Linux leaves another thread's
    // `accept(2)` blocked, so a bridge told to stop waited for the next HTTP request.
    // The watchdog turns a hang into a failure instead of a stuck test run.
    var stop_flag = std.atomic.Value(bool).init(false);
    var vtable = std.testing.io.vtable.*;
    if (force_unconnected) vtable.netShutdown = struct {
        fn unconnected(_: ?*anyopaque, _: std.Io.net.Socket.Handle, _: std.Io.net.ShutdownHow) std.Io.net.ShutdownError!void {
            return error.SocketUnconnected;
        }
    }.unconnected;
    const io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
    var srv = try Server.init(std.testing.allocator, io, bind, 0, &stop_flag, null, null);
    const Runner = struct {
        fn go(s: *Server, done: *std.atomic.Value(bool)) void {
            s.run() catch {};
            done.store(true, .seq_cst);
        }
    };
    var done = std.atomic.Value(bool).init(false);
    const t = try std.Thread.spawn(.{}, Runner.go, .{ &srv, &done });

    var waited: usize = 0;
    while (@atomicLoad(?*std.Io.net.Server, &srv.server, .acquire) == null and waited < 200) : (waited += 1) {
        std.Io.sleep(std.testing.io, .fromMilliseconds(10), .awake) catch {};
    }
    try std.testing.expect(@atomicLoad(?*std.Io.net.Server, &srv.server, .acquire) != null);
    // Let the thread reach `accept`.
    std.Io.sleep(std.testing.io, .fromMilliseconds(200), .awake) catch {};

    srv.stop();
    waited = 0;
    while (!done.load(.seq_cst) and waited < 300) : (waited += 1) {
        std.Io.sleep(std.testing.io, .fromMilliseconds(10), .awake) catch {};
    }
    if (!done.load(.seq_cst)) {
        t.detach();
        return error.AcceptNotWoken;
    }
    t.join();
    srv.stop(); // after run returned: no stale stack pointer or closed descriptor
}

/// A server on its own runtime, which grants `tasks` concurrent tasks and no more.
const LimitedServer = struct {
    threaded: std.Io.Threaded,
    vtable: std.Io.VTable,
    stop_flag: std.atomic.Value(bool) = .init(false),
    srv: Server,
    thread: std.Thread,

    /// Accepts that fail before the first that does not.
    var failing_accepts: std.atomic.Value(u32) = .init(0);
    var real_accept: *const fn (?*anyopaque, std.Io.net.Socket.Handle, std.Io.net.Server.AcceptOptions) std.Io.net.Server.AcceptError!std.Io.net.Socket = undefined;
    fn accept(u: ?*anyopaque, h: std.Io.net.Socket.Handle, o: std.Io.net.Server.AcceptOptions) std.Io.net.Server.AcceptError!std.Io.net.Socket {
        if (failing_accepts.load(.seq_cst) > 0) {
            _ = failing_accepts.fetchSub(1, .seq_cst);
            return error.ProtocolFailure;
        }
        return real_accept(u, h, o);
    }

    fn start(self: *LimitedServer, tasks: usize, failures: u32) !void {
        self.* = .{ .threaded = .init(std.heap.smp_allocator, .{ .concurrent_limit = .limited(tasks) }), .vtable = undefined, .srv = undefined, .thread = undefined };
        self.vtable = self.threaded.io().vtable.*;
        real_accept = self.vtable.netAccept;
        self.vtable.netAccept = accept;
        failing_accepts.store(failures, .seq_cst);
        const io: std.Io = .{ .userdata = self.threaded.io().userdata, .vtable = &self.vtable };
        self.srv = try Server.init(std.testing.allocator, io, "127.0.0.1", 0, &self.stop_flag, null, null);
        self.thread = try std.Thread.spawn(.{}, go, .{&self.srv});
        var waited: usize = 0;
        while (@atomicLoad(?*std.Io.net.Server, &self.srv.server, .acquire) == null and waited < 200) : (waited += 1) pause(10);
    }

    fn go(s: *Server) void {
        s.run() catch {};
    }

    fn finish(self: *LimitedServer) void {
        self.srv.stop();
        self.thread.join();
        self.threaded.deinit();
    }

    fn pause(ms: i64) void {
        std.Io.sleep(std.testing.io, .fromMilliseconds(ms), .awake) catch {};
    }

    fn connect(self: *LimitedServer) !std.Io.net.Stream {
        const listener = @atomicLoad(?*std.Io.net.Server, &self.srv.server, .acquire) orelse return error.NotListening;
        var address = listener.socket.address;
        return address.connect(std.testing.io, .{ .mode = .stream });
    }

    /// Whether the peer closed `stream`, or answered it, within `ms`.
    fn readableWithin(stream: std.Io.net.Stream, ms: i32) !bool {
        var pfd = [_]std.posix.pollfd{.{ .fd = stream.socket.handle, .events = std.posix.POLL.IN, .revents = 0 }};
        return try std.posix.poll(&pfd, ms) > 0;
    }

    fn healthy(self: *LimitedServer) !bool {
        const stream = try self.connect();
        defer stream.close(std.testing.io);
        var buf: [256]u8 = undefined;
        var w = stream.writer(std.testing.io, &buf);
        try w.interface.writeAll("GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
        try w.interface.flush();
        if (!try readableWithin(stream, 2000)) return false;
        var head: [64]u8 = undefined;
        const n = try std.posix.read(stream.socket.handle, &head);
        return std.mem.startsWith(u8, head[0..n], "HTTP/1.1 200");
    }
};

test "no thread for a connection closes it, and the accept loop goes on" {
    // Regression: it was served inline on the accept loop, where one silent client held
    // every later one. Two tasks: one connection and its watchdog.
    var ls: LimitedServer = undefined;
    try ls.start(2, 0);
    defer ls.finish();
    const silent = try ls.connect();
    defer silent.close(std.testing.io);
    LimitedServer.pause(200);
    const refused = try ls.connect();
    defer refused.close(std.testing.io);
    // Well under receive_timeout_ns: closed for want of a thread, not timed out.
    try std.testing.expect(try LimitedServer.readableWithin(refused, 1000));
    try std.testing.expect(!try LimitedServer.readableWithin(silent, 0));
    // The watchdog then ends the silent one, and its slot and tasks serve the next.
    try std.testing.expect(try LimitedServer.readableWithin(silent, 5000));
    LimitedServer.pause(200);
    try std.testing.expectEqual(@as(u32, 0), ls.srv.open_conns.load(.monotonic));
    try std.testing.expect(try ls.healthy());
}

test "no thread for the watchdog closes the connection instead of keeping it for good" {
    var ls: LimitedServer = undefined;
    try ls.start(1, 0);
    defer ls.finish();
    const silent = try ls.connect();
    defer silent.close(std.testing.io);
    try std.testing.expect(try LimitedServer.readableWithin(silent, 1000));
    LimitedServer.pause(200);
    try std.testing.expectEqual(@as(u32, 0), ls.srv.open_conns.load(.monotonic));
}

test "an accept that fails does not end the server" {
    var ls: LimitedServer = undefined;
    try ls.start(8, 3);
    defer ls.finish();
    try std.testing.expect(try ls.healthy());
}

test "/metrics answers in full for 5,000 clients" {
    // Regression: the page was written in a fixed 1 MiB, full at 4,000 clients, and the
    // connection closed with no answer.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const clients = try arena.allocator().alloc(fleet_monitor.Client, 5000);
    for (clients, 0..) |*cl, i| cl.* = .{
        .tenant = "ramp",
        .principal = try std.fmt.allocPrint(arena.allocator(), "ramp-{d:0>4}", .{i}),
        .age_seconds = 5,
        .streams = &.{
            .{ .stream = "CDC_ramp", .applied = 1, .head = 1, .lag = 0 },
            .{ .stream = "CDC_PUBLIC", .applied = 1, .head = 1, .lag = 0 },
        },
    };
    var fleet = fleet_monitor.Registry.init(std.testing.allocator);
    fleet.clients = clients;
    var m = metrics_mod.Metrics.init();

    var ls: LimitedServer = undefined;
    try ls.start(8, 0);
    defer ls.finish();
    ls.srv.metrics = &m;
    ls.srv.fleet = &fleet;

    const stream = try ls.connect();
    defer stream.close(std.testing.io);
    var out: [256]u8 = undefined;
    var w = stream.writer(std.testing.io, &out);
    try w.interface.writeAll("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    try w.interface.flush();
    var in: [4096]u8 = undefined;
    var r = stream.reader(std.testing.io, &in);
    const answer = try r.interface.allocRemaining(arena.allocator(), .limited(8 << 20));
    try std.testing.expect(std.mem.startsWith(u8, answer, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.indexOf(u8, answer, "bridge_slot_active 0\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, answer, "principal=\"ramp-4999\",stream=\"CDC_PUBLIC\"} 0\n") != null);
}
