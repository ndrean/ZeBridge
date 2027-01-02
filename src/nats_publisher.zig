//! NATS/JetStream publishing, on lalinsky/nats.zig.
//!
//! Migrated off the vendored g41797 client, which carried its own `@cImport` of
//! `sys/socket.h` + `netdb.h` — reintroducing the C type-identity problem the project had
//! already eliminated for libpq (see src/c_includes.h), and working around it with a cast
//! its own comment apologised for. Two of its functions had also never compiled: Zig only
//! analyses what is called, and `getHeaders()` returned a value where a pointer was
//! declared.
//!
//! What the library brings that is load-bearing here:
//!
//! - `std.Io` transport, so no C sockets
//! - reconnection with a pending buffer that replays publishes, tested upstream
//! - `PubAck` carrying `seq` and `duplicate`
//! - headers readable on *received* messages, which the verdict path depends on

const std = @import("std");
const nats = @import("nats");
const nats_endpoint = @import("nats_endpoint.zig");
const Conf = @import("config.zig");
const Metrics = @import("metrics.zig").Metrics;
const utils = @import("utils.zig");

pub const log = std.log.scoped(.nats_pub);

/// Transport-level reconnect counting (§10cn). nats.zig reconnects on its own under
/// short broker bounces, so the publisher's manual reconnect path never runs and a
/// counter incremented only there answered "how flaky was my broker?" with 7 after
/// 50 restarts (churn.py). The connection's `reconnected_cb` fires on every
/// re-establishment; it carries no user-data pointer, so the process-singleton
/// publisher parks its metrics here for the hook to reach.
var g_metrics: ?*Metrics = null;

fn onTransportReconnected(_: *nats.Connection) void {
    // The log line is load-bearing: churn.py holds the counter to log ground truth
    // (metric == manual reconnects + these), so a silent count cannot drift.
    log.info("🟢 NATS transport reconnected (library self-heal)", .{});
    if (g_metrics) |m| m.recordNatsReconnect();
}

/// Times NATS may have lost what it acknowledged: the connection dropped (counted when it drops and when it
/// is back, so before any new acknowledgement), or a stream's sequence number went back (`Acked`). The main
/// loop then has the slot replay (bridge.zig). Global for the same reason as `g_metrics`.
var g_losses: std.atomic.Value(u32) = .init(0);

fn onTransportDisconnected(_: *nats.Connection) void {
    _ = g_losses.fetchAdd(1, .seq_cst);
}

pub fn losses() u32 {
    return g_losses.load(.seq_cst);
}

/// The last sequence number each stream acknowledged to one thread. A new message under a number already
/// given means the stream lost its end: the only sign of it in a cluster, where the server that failed need
/// not be the one the bridge is connected to.
pub const Acked = struct {
    allocator: std.mem.Allocator,
    last: std.AutoHashMapUnmanaged(u64, u64) = .empty,

    pub fn deinit(self: *Acked) void {
        self.last.deinit(self.allocator);
    }

    fn note(self: *Acked, stream: []const u8, seq: u64, duplicate: bool) void {
        if (duplicate) return; // the number of the first copy
        const e = self.last.getOrPut(self.allocator, std.hash.Wyhash.hash(0, stream)) catch return;
        if (e.found_existing and seq <= e.value_ptr.*) {
            log.warn("🔴 stream {s} gave the number {d} to a new message after {d}: it lost what it had acknowledged", .{ stream, seq, e.value_ptr.* });
            _ = g_losses.fetchAdd(1, .seq_cst);
        }
        e.value_ptr.* = seq;
    }
};

test "acked: a sequence number given twice counts as a loss, a duplicate or another stream does not" {
    var a: Acked = .{ .allocator = std.testing.allocator };
    defer a.deinit();
    const before = losses();
    a.note("CDC_a", 10, false);
    a.note("CDC_b", 3, false);
    a.note("CDC_a", 4, true);
    a.note("CDC_a", 11, false);
    try std.testing.expectEqual(before, losses());
    a.note("CDC_a", 11, false);
    try std.testing.expectEqual(before + 1, losses());
    a.note("CDC_a", 12, false);
    try std.testing.expectEqual(before + 1, losses());
}

/// NATS Publisher Configuration
pub const PublisherConfig = struct {
    /// Where NATS is. Resolved once by `Conf.Nats.Endpoint.resolve` and handed to every
    /// component, rather than each one re-deriving it: this field used to be a URL
    /// string with a hardcoded `nats://127.0.0.1:4222` default that the publisher then
    /// parsed itself, which is how the bridge ended up with two different opinions about
    /// where the server was.
    endpoint: Conf.Nats.Endpoint = .{},
    max_reconnect_attempts: i32 = Conf.Nats.max_reconnect_attempts, // -1 = infinite
    reconnect_wait_ms: i64 = Conf.Nats.reconnect_wait_ms,
    max_backoff_ms: i64 = Conf.Nats.max_backoff_ms,
};

/// Pure Zig NATS/JetStream Publisher
///
/// Provides reliable message publishing to NATS JetStream streams.
/// Uses synchronous publishing for CDC to ensure LSN watermarks are acknowledged.
///
/// Usage:
/// ```zig
/// var publisher = try Publisher.init(allocator, .{});
/// defer publisher.deinit();
/// try publisher.connect();
///
/// // Publish with headers
/// var headers = nats.pool.Headers{};
/// try headers.init(allocator, 256);
/// defer headers.deinit();
/// try headers.append("Nats-Msg-Id", "msg-123");
///
/// try publisher.publish("events.test", &headers, "Hello");
/// ```
pub const Publisher = struct {
    allocator: std.mem.Allocator,
    config: PublisherConfig,
    /// Heap-allocated: `nats.Connection` registers internal pointers to itself, so it
    /// cannot be copied after `init` — and `Publisher` is returned by value from `init`.
    conn: ?*nats.Connection = null,
    js: ?nats.JetStream = null,
    is_connected: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    reconnect_count: std.atomic.Value(u32) = std.atomic.Value(u32).init(0),
    reconnect_mutex: std.Io.Mutex = .{ .state = std.atomic.Value(std.Io.Mutex.State).init(.unlocked) },
    metrics: ?*Metrics = null, // Optional metrics tracking
    /// The bridge's stop flag. Reconnect gives up once it is set: an endless reconnect held
    /// the flush thread, and `main` hung in its join after a SIGTERM with NATS down.
    stop: ?*const std.atomic.Value(bool) = null,
    io: std.Io = undefined,
    /// When the newest request that NATS answered was sent (`utils.getMilliTimestamp`): it was up then.
    alive_ms: std.atomic.Value(i64) = .init(0),
    /// Guards `conn` and `js`, which three threads use: the flush thread, the HTTP threads
    /// (enrollment) and the main thread (housekeeping, catalogue reloads). Each use holds
    /// it shared (`borrow`), a publish window for its whole life; `teardown` holds it
    /// exclusive, so a reconnect on one thread never frees the connection under another's
    /// request, nor under a window's subscription (nats.zig panics on a connection
    /// destroyed with live subscriptions). Not re-entrant, and a waiting writer blocks new
    /// readers: a borrower never calls a method that borrows or reconnects.
    conn_lock: std.Io.RwLock = .init,

    /// `conn` and `js` for one use, under `conn_lock` held shared: they stay valid until
    /// `release`. Bound every use by a timeout, as JetStream requests are: a reconnect
    /// waits for it.
    pub const Borrowed = struct {
        publisher: *Publisher,
        js: *nats.JetStream,
        conn: *nats.Connection,

        pub fn release(self: Borrowed) void {
            self.publisher.conn_lock.unlockShared(self.publisher.io);
        }
    };

    /// Null when there is no connection (before `connect`, or a reconnect gave up).
    pub fn borrow(self: *Publisher) ?Borrowed {
        self.conn_lock.lockSharedUncancelable(self.io);
        if (self.js) |*js| return .{ .publisher = self, .js = js, .conn = self.conn.? };
        self.conn_lock.unlockShared(self.io);
        return null;
    }

    pub fn init(
        allocator: std.mem.Allocator,
        config: PublisherConfig,
        io: std.Io,
    ) !Publisher {
        return Publisher{
            .allocator = allocator,
            .config = config,
            .conn = null,
            .js = null,
            .io = io,
        };
    }

    pub fn aliveMs(self: *Publisher) i64 {
        return self.alive_ms.load(.seq_cst);
    }

    /// Ask NATS for a sign of life when no acknowledgement gave one lately.
    pub fn probe(self: *Publisher) void {
        const sent = utils.getMilliTimestamp();
        if (sent - self.aliveMs() < 1000) return;
        const borrowed = self.borrow() orelse return;
        defer borrowed.release();
        if (!borrowed.conn.isConnected()) return; // flush() would wait for it
        borrowed.conn.flush() catch return;
        _ = self.alive_ms.fetchMax(sent, .seq_cst);
    }

    /// The transport itself, now; `isConnected` does not see the library's own reconnects.
    pub fn transportUp(self: *Publisher) bool {
        const borrowed = self.borrow() orelse return false;
        defer borrowed.release();
        return borrowed.conn.isConnected();
    }

    /// Open an async publish window (NOTES.md §1.13): a per-window wildcard reply
    /// inbox on THIS connection. Everything written through the window lands on its
    /// stream in write order — socket order is storage order — while nobody waits per
    /// message. Caller must `drain()` to learn the outcome; `deinit()` alone abandons
    /// outstanding acks, which is only correct when the caller is about to fail the
    /// flush into the retry path anyway.
    pub fn beginWindow(self: *Publisher, allocator: std.mem.Allocator, acked: ?*Acked) !PublishWindow {
        const borrowed = self.borrow() orelse return error.NotConnected;
        errdefer borrowed.release();
        // Unique per window: monotonic time plus a process-wide counter. This only has
        // to never collide with another subscription of this process on this server —
        // no unguessability requirement, so no need for a CSPRNG.
        const prefix = try std.fmt.allocPrint(
            allocator,
            "_INBOX.zbw{x}.{d}.",
            .{ utils.nanoTimestamp(), window_counter.fetchAdd(1, .monotonic) },
        );
        errdefer allocator.free(prefix);
        const wildcard = try std.fmt.allocPrint(allocator, "{s}*", .{prefix});
        defer allocator.free(wildcard);
        const sub = try borrowed.conn.subscribeSync(wildcard);
        return .{ .publisher = self, .borrowed = borrowed, .sub = sub, .prefix = prefix, .allocator = allocator, .acked = acked };
    }

    /// The resolved address, for anything that needs to connect the same way.
    pub fn endpoint(self: *const Publisher) Conf.Nats.Endpoint {
        return self.config.endpoint;
    }

    pub fn connect(self: *Publisher) !void {
        const ep = self.config.endpoint;

        // Never log the URL — it embeds the password, and these logs ship to Loki.
        log.info("Connecting to NATS at {s}:{d} (auth={s})", .{
            ep.host,
            ep.port,
            if (ep.user != null or ep.seed != null) "yes" else "no",
        });

        const conn = try self.allocator.create(nats.Connection);
        errdefer self.allocator.destroy(conn);

        g_metrics = self.metrics;
        conn.* = nats.Connection.init(self.allocator, self.io, .{
            .user = ep.user,
            .password = ep.pass,
            .nkey_seed = ep.seed,
            .user_creds = ep.creds,
            .tls = nats_endpoint.tlsOptions(ep),
            .ping_interval = Conf.Nats.ping_interval,
            // Counted at the TRANSPORT (§10cn): the library's own reconnects are the
            // ones an operator asks about, and only the hook sees them all.
            .callbacks = .{ .reconnected_cb = onTransportReconnected, .disconnected_cb = onTransportDisconnected },
            // The library reconnects on its own and buffers publishes while it does. The
            // hand-rolled reconnect below stays as the outer guard for the case it gives
            // up on, but it is no longer the first line of defence.
            .reconnect = .{
                .allow_reconnect = true,
                .max_reconnect = if (self.config.max_reconnect_attempts < 0)
                    std.math.maxInt(u32)
                else
                    @intCast(self.config.max_reconnect_attempts),
            },
        });
        errdefer conn.deinit();

        const url = try ep.dialUrl(self.allocator);
        defer self.allocator.free(url);
        try conn.connect(url);
        _ = g_losses.fetchAdd(1, .seq_cst); // before anyone can publish on it

        self.conn_lock.lockUncancelable(self.io);
        self.conn = conn;
        self.js = nats.JetStream.init(conn, .{ .domain = self.config.endpoint.js_domain });
        self.conn_lock.unlock(self.io);

        log.info("🟢 Connected to NATS at {s}:{d}", .{ ep.host, ep.port });
        log.info("✅ JetStream context acquired", .{});
        self.is_connected.store(true, .seq_cst);
    }

    /// Attempt to reconnect to NATS server
    /// Returns true if reconnection succeeded, false otherwise
    fn reconnect(self: *Publisher) bool {
        self.reconnect_mutex.lockUncancelable(self.io);
        defer self.reconnect_mutex.unlock(self.io);

        // Double-check if already connected (another thread might have reconnected)
        if (self.is_connected.load(.seq_cst)) {
            return true;
        }

        var attempt: u32 = 0;
        const max_attempts: u32 = if (self.config.max_reconnect_attempts < 0)
            std.math.maxInt(u32)
        else
            @intCast(self.config.max_reconnect_attempts);

        log.warn("🔴 NATS connection lost - attempting reconnection...", .{});

        while (attempt < max_attempts) : (attempt += 1) {
            if (self.stop) |s| if (s.load(.seq_cst)) {
                log.warn("NATS still unavailable and the bridge is stopping — the replication slot replays what was not acknowledged", .{});
                return false;
            };
            // Calculate backoff with exponential increase, capped at max_backoff_ms
            const base_wait: i64 = self.config.reconnect_wait_ms;
            const backoff_multiplier: i64 = @as(i64, 1) << @intCast(@min(attempt, 5)); // Cap at 2^5 = 32x
            const wait_ms = @min(base_wait * backoff_multiplier, self.config.max_backoff_ms);

            if (attempt > 0) {
                log.info("Reconnect attempt {d}/{d} - waiting {d}ms...", .{
                    attempt + 1,
                    if (max_attempts == std.math.maxInt(u32)) @as(i32, -1) else @as(i32, @intCast(max_attempts)),
                    wait_ms,
                });
                utils.sleep(@intCast(wait_ms * std.time.ns_per_ms));
            }

            // Tear the old one down first. `Connection.deinit` stops the reader, flusher
            // and manager fibers; leaking it would leave them running against a socket
            // nobody reads.
            self.teardown();

            // The library reconnects internally, so reaching here means it gave up — a
            // fresh connection is the only thing left to try.
            self.connect() catch |err| {
                log.warn("Reconnect attempt {d} failed: {s}", .{ attempt + 1, @errorName(err) });
                continue;
            };
            self.is_connected.store(true, .seq_cst);
            const count = self.reconnect_count.fetchAdd(1, .monotonic) + 1;

            // Not a double count: the transport hook fires only on the library's
            // internal reconnects (`was_reconnect` in connection.zig), and this path
            // only runs after the library gave up and a FRESH connection was made —
            // whose first connect never fires the hook. Disjoint by construction.
            if (self.metrics) |metrics| {
                metrics.recordNatsReconnect();
            }

            log.info("🟢 NATS reconnected to {s}:{d} (reconnect #{d})", .{
                self.config.endpoint.host,
                self.config.endpoint.port,
                count,
            });

            return true;
        }

        log.err("🔴 NATS reconnection failed after {d} attempts", .{attempt});
        self.is_connected.store(false, .seq_cst);
        return false;
    }

    /// Get the number of times NATS has reconnected
    pub fn getReconnectCount(self: *Publisher) u32 {
        return self.reconnect_count.load(.monotonic);
    }

    pub fn deinit(self: *Publisher) void {
        // "Disconnected" is only true if we ever connected. Logging it unconditionally
        // made a failed *first* connection read as a lost one — the misleading
        // `🥁 Disconnected from NATS` that appeared when NATS_URL did not resolve.
        const was_connected = self.conn != null;
        self.is_connected.store(false, .seq_cst);
        self.teardown();
        if (was_connected) log.info("🥁 Disconnected from NATS", .{});
    }

    /// Close the connection and free it. Safe to call when there is none.
    ///
    /// Separate from `deinit` because `reconnect` needs exactly this and nothing else —
    /// no logging, no "was_connected" bookkeeping.
    fn teardown(self: *Publisher) void {
        // Waits for every borrower: a window's drain (publish_ack_timeout_ms), a request
        // (its own timeout). The flush thread never gets here with its window open
        // (publishCDCSubBatch closes it before falling back to `publish`).
        self.conn_lock.lockUncancelable(self.io);
        defer self.conn_lock.unlock(self.io);
        self.js = null; // borrows the connection; drop it first
        if (self.conn) |conn| {
            conn.deinit();
            self.allocator.destroy(conn);
            self.conn = null;
        }
    }

    /// Check if NATS connection is alive
    pub fn isConnected(self: *Publisher) bool {
        const borrowed = self.borrow() orelse return false;
        borrowed.release();
        return self.is_connected.load(.seq_cst);
    }

    /// Publish a message to JetStream with headers (synchronous)
    ///
    /// This is synchronous and waits for JetStream acknowledgment.
    /// Critical for CDC to ensure LSN watermarks are committed.
    /// Automatically attempts reconnection on connection failures.
    ///
    /// Parameters:
    /// - subject: Full subject name
    /// - headers: NATS message headers (includes Nats-Msg-Id for deduplication)
    /// - data: Message payload
    /// Publish to JetStream with a `Nats-Msg-Id`, and wait for the PubAck.
    ///
    /// The msg_id is passed as a value rather than a prepared header block: every caller
    /// wanted exactly one header, and each was allocating a 256-byte pool structure to
    /// carry it. `PublishOptions.msg_id` does the same thing with no allocation.
    ///
    /// ⚠️ Synchronous by design. The PubAck is what proves the message is *stored*, and
    /// the CDC path advances its LSN watermark on that proof — a fire-and-forget publish
    /// would let the bridge report progress past data the stream never accepted.
    ///
    /// `ack.duplicate` is not an error: it means JetStream recognised this msg_id inside
    /// the stream's dedup window and collapsed a retry into the original write, which is
    /// exactly what an idempotent republish should do.
    pub fn publish(
        self: *Publisher,
        subject: []const u8,
        msg_id: ?[]const u8,
        data: []const u8,
    ) !void {
        return self.publishRetrying(subject, msg_id, data, publish_retries, null);
    }

    /// `publish`, asking again `retries` times, 250 ms apart, when NATS says that no stream
    /// takes the subject: what a stream between two leaders answers.
    pub fn publishRetrying(self: *Publisher, subject: []const u8, msg_id: ?[]const u8, data: []const u8, retries: u32, acked: ?*Acked) !void {
        self.publishOnce(subject, msg_id, data, retries, acked) catch |err| {
            // NATS answered: no stream takes this subject. The connection is fine, and
            // a reconnect would only repeat the same answer.
            if (err == error.NoStreamResponse) return err;
            // The first copy of this very message is still being stored (a new leader): a live answer too. Taken
            // for a lost connection, it reopened replication, and the spare bridge took the slot meanwhile.
            if (err == error.StreamDuplicateMessageConflict) return err;
            if (err != error.NotConnected) log.warn("NATS publish failed: {s} - attempting reconnection", .{@errorName(err)});
            self.is_connected.store(false, .seq_cst);
            if (!self.reconnect()) return if (err == error.NotConnected) error.NotConnected else error.ReconnectionFailed;
            return self.publishOnce(subject, msg_id, data, retries, acked);
        };
    }

    /// One attempt. Releases the connection before returning: `reconnect` needs it.
    fn publishOnce(self: *Publisher, subject: []const u8, msg_id: ?[]const u8, data: []const u8, retries: u32, acked: ?*Acked) !void {
        const sent = utils.getMilliTimestamp();
        const borrowed = self.borrow() orelse return error.NotConnected;
        defer borrowed.release();
        var res = try borrowed.js.publish(subject, data, .{ .msg_id = msg_id, .retry_attempts = retries });
        defer res.deinit();
        _ = self.alive_ms.fetchMax(sent, .seq_cst);
        if (acked) |a| a.note(res.value.stream, res.value.seq, res.value.duplicate);
        log.debug("[INSTR] PubAck {s} msg_id={s} -> stream={s} seq={d} dup={}", .{ subject, msg_id orelse "-", res.value.stream, res.value.seq, res.value.duplicate });
    }

    /// Publish without headers (for simple messages)
    /// Automatically attempts reconnection on connection failures.
    pub fn publishSimple(
        self: *Publisher,
        subject: []const u8,
        data: []const u8,
    ) !void {
        try self.publish(subject, null, data);
    }

    /// Get stream information (for HTTP endpoints)
    ///
    /// Calls JetStream INFO API and returns JSON response.
    /// Returns detailed stream configuration and state information.
    /// Does a stream exist? Used by the boot preflight to fail loudly when a declared
    /// tenant has no `CDC_<TENANT>` stream, rather than FATAL'ing mid-publish under load.
    ///
    /// ⚠️ Replaces a `getStreamInfo` that returned a hand-built JSON blob and referenced
    /// `nats.JS.StreamInfoRequest`, a type that does not exist — it was dead code Zig never
    /// analysed because nothing called it. The library's own `js.getStreamInfo` is the
    /// real API; this wraps it for a bool.
    pub fn streamExists(self: *Publisher, stream_name: []const u8) bool {
        const borrowed = self.borrow() orelse return false;
        defer borrowed.release();
        var res = borrowed.js.getStreamInfo(stream_name) catch return false;
        res.deinit();
        return true;
    }

    /// True only when JetStream answers that the stream does not exist. Unlike
    /// `!streamExists`, a request that failed (no connection, a timeout) is not an
    /// answer and returns false: a caller that drops events on `true` must never do it
    /// on a guess.
    pub fn streamMissing(self: *Publisher, stream_name: []const u8) bool {
        const borrowed = self.borrow() orelse return false;
        defer borrowed.release();
        var res = borrowed.js.getStreamInfo(stream_name) catch |err| return err == error.StreamNotFound;
        res.deinit();
        return false;
    }
};

/// Ensure a JetStream stream exists (check-or-fail-fast)
///
/// `max_payload` as this connection's server advertised it, or null if unknown.
///
/// Load-bearing rather than informational: `BASE_BUF` must stay under it.
/// A message over the limit is not rejected with an
/// error — the server closes the connection, and every retry re-sends the same bytes.
pub fn serverMaxPayload(js: *nats.JetStream) ?u64 {
    const mp = js.nc.server_info.max_payload;
    return if (mp > 0) @intCast(mp) else null;
}

/// The library's own number of retries when NATS answers that no stream takes the subject.
pub const publish_retries = (nats.PublishOptions{}).retry_attempts;

/// A bounded in-flight JetStream publish window on one connection — see
/// `Publisher.beginWindow`. The recovery contract: any missing ack, error ack, or
/// status frame fails the WHOLE window, and the caller re-publishes the whole batch
/// through `flushBatch`'s existing retry — `Nats-Msg-Id` dedup absorbs the messages
/// the server already stored. The caller guarantees no two order-coupled messages
/// (same lane) share a window, so a partial failure can never reorder a lane.
var window_counter: std.atomic.Value(u64) = std.atomic.Value(u64).init(0);

pub const PublishWindow = struct {
    publisher: *Publisher,
    /// Held until `deinit`: the connection cannot be torn down under the subscription.
    borrowed: Publisher.Borrowed,
    sub: *nats.Subscription,
    prefix: []u8,
    allocator: std.mem.Allocator,
    inflight: std.ArrayList(InFlight) = .empty,
    next_token: u64 = 0,
    acked: ?*Acked = null,

    const InFlight = struct { token: u64, sent_ns: u64 };

    /// Write one message with a per-publish reply inbox and return without waiting.
    pub fn publish(self: *PublishWindow, subject: []const u8, msg_id: ?[]const u8, data: []const u8) !void {
        const conn = self.borrowed.conn;
        const msg = try conn.newMsg();
        defer msg.deinit();
        try msg.setSubject(subject, false);
        try msg.setPayload(data, false);
        if (msg_id) |id| try msg.headerSet("Nats-Msg-Id", id);
        var reply_buf: [128]u8 = undefined;
        const reply = try std.fmt.bufPrint(&reply_buf, "{s}{d}", .{ self.prefix, self.next_token });
        try conn.publishRequestMsg(msg, reply);
        try self.inflight.append(self.allocator, .{ .token = self.next_token, .sent_ns = utils.nanoTimestamp() });
        self.next_token += 1;
    }

    /// Collect every outstanding PubAck, failing on the first error, status frame, or
    /// timeout. Per-ack latency is recorded to the same metric the synchronous path
    /// feeds, so `bridge_nats_publish_ack_seconds_total` keeps meaning wall time per
    /// publish — now overlapped instead of serialized.
    pub fn drain(self: *PublishWindow, timeout_ms: i64) !void {
        const deadline = utils.getMilliTimestamp() + timeout_ms;
        while (self.inflight.items.len > 0) {
            const remaining = deadline - utils.getMilliTimestamp();
            if (remaining <= 0) {
                log.err("PubAck window timed out with {d} ack(s) outstanding", .{self.inflight.items.len});
                return error.AckTimeout;
            }
            const raw = self.sub.nextMsgTimeout(.{ .duration = .{ .raw = .fromMilliseconds(remaining), .clock = .awake } }) catch |err| switch (err) {
                error.Timeout => {
                    log.err("PubAck window timed out with {d} ack(s) outstanding", .{self.inflight.items.len});
                    return error.AckTimeout;
                },
                else => return err,
            };
            defer raw.deinit();
            if (!std.mem.startsWith(u8, raw.subject, self.prefix)) continue;
            const token = std.fmt.parseInt(u64, raw.subject[self.prefix.len..], 10) catch continue;
            const idx = blk: {
                for (self.inflight.items, 0..) |entry, i| {
                    if (entry.token == token) break :blk i;
                }
                continue;
            };
            const entry = self.inflight.swapRemove(idx);
            if (self.publisher.metrics) |m| m.recordPublishAck(utils.nanoTimestamp() - entry.sent_ns);
            log.debug("[INSTR] PubAck(async) token={d} status={d} raw={s}", .{ token, raw.status_code, raw.data });
            if (raw.status_code > 0) {
                log.err("async publish {d} answered with status {d} — no stream listening?", .{ token, raw.status_code });
                return error.NoStreamResponse;
            }
            if (std.mem.find(u8, raw.data, "\"error\"") != null) {
                log.err("async publish {d} refused: {s}", .{ token, raw.data });
                return error.PublishNack;
            }
            _ = self.publisher.alive_ms.fetchMax(@intCast(entry.sent_ns / std.time.ns_per_ms), .seq_cst);
            if (self.acked) |a| {
                const ack = std.json.parseFromSlice(struct { stream: []const u8, seq: u64, duplicate: bool = false }, self.allocator, raw.data, .{ .ignore_unknown_fields = true }) catch continue;
                defer ack.deinit();
                a.note(ack.value.stream, ack.value.seq, ack.value.duplicate);
            }
        }
    }

    pub fn deinit(self: *PublishWindow) void {
        self.sub.deinit();
        self.inflight.deinit(self.allocator);
        self.allocator.free(self.prefix);
        self.borrowed.release(); // last: the connection may go now
    }
};

test "a reconnect from another thread waits for the open publish window (needs ZB_TEST_NATS_PORT)" {
    // A plain nats-server on 127.0.0.1:<port>; skipped without one (CI has none).
    const port_s = std.c.getenv("ZB_TEST_NATS_PORT") orelse return error.SkipZigTest;
    const port = try std.fmt.parseInt(u16, std.mem.span(port_s), 10);
    const a = std.testing.allocator;
    var p = try Publisher.init(a, .{ .endpoint = .{ .host = "127.0.0.1", .port = port } }, std.testing.io);
    defer p.deinit();
    try p.connect();

    var win = try p.beginWindow(a, null);
    var win_open = true;
    defer if (win_open) win.deinit();
    const before = p.conn;

    // As the HTTP thread does when its publish fails: the flush thread's window is open.
    const Other = struct {
        fn go(pp: *Publisher, done: *std.atomic.Value(bool)) void {
            pp.is_connected.store(false, .seq_cst);
            _ = pp.reconnect();
            done.store(true, .release);
        }
    };
    var done: std.atomic.Value(bool) = .init(false);
    const t = try std.Thread.spawn(.{}, Other.go, .{ &p, &done });
    utils.sleep(300 * std.time.ns_per_ms);
    // Before the fix the reconnect tore the connection down here, under the window's
    // subscription (nats.zig 072c4a7 panics: "live subscriptions").
    try std.testing.expect(!done.load(.acquire));
    try std.testing.expect(p.conn == before);

    win.deinit();
    win_open = false;
    t.join();
    try std.testing.expect(done.load(.acquire));
    try std.testing.expect(p.isConnected());
}

test "a reconnect on one thread never frees the connection under another's request (needs ZB_TEST_NATS_PORT)" {
    // As in production: the flush or an HTTP thread reconnects while the main thread (or
    // another HTTP thread) has a request in flight on the same connection.
    const port_s = std.c.getenv("ZB_TEST_NATS_PORT") orelse return error.SkipZigTest;
    const port = try std.fmt.parseInt(u16, std.mem.span(port_s), 10);
    var p = try Publisher.init(std.testing.allocator, .{ .endpoint = .{ .host = "127.0.0.1", .port = port } }, std.testing.io);
    defer p.deinit();
    try p.connect();

    const Requests = struct {
        fn run(pp: *Publisher, stop: *std.atomic.Value(bool), calls: *std.atomic.Value(u32)) void {
            while (!stop.load(.acquire)) {
                _ = pp.streamMissing("ZB_PUBLISHER_LOCK_TEST");
                pp.publish("zb.publisher.lock.test", null, "x") catch {};
                _ = calls.fetchAdd(1, .monotonic);
            }
        }
    };
    var stop: std.atomic.Value(bool) = .init(false);
    var calls: std.atomic.Value(u32) = .init(0);
    const t = try std.Thread.spawn(.{}, Requests.run, .{ &p, &stop, &calls });
    for (0..50) |_| {
        p.is_connected.store(false, .seq_cst);
        try std.testing.expect(p.reconnect());
    }
    stop.store(true, .release);
    t.join();
    try std.testing.expect(calls.load(.monotonic) > 0);
    try std.testing.expect(p.isConnected());
}
