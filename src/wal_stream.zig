//! WAL streaming module for PostgreSQL logical replication
//!
//! Handles connecting to PostgreSQL in replication mode, starting replication from a slot,
//! receiving WAL messages ('k' and ''), and sending status updates.
const std = @import("std");
const c_imports = @import("c_imports.zig");
const c = c_imports.c;
const pg_conn = @import("pg_conn.zig");
const utils = @import("utils.zig");

pub const log = std.log.scoped(.wal_stream);

pub const StreamConfig = struct {
    pg_config: *const pg_conn.PgConf,
    // No field defaults: the one caller (bridge.zig) passes both, and a default
    // would let a future caller open a stream on a publication nobody named.
    slot_name: [:0]const u8,
    publication_name: [:0]const u8,
};

/// "One bridge per database": a session advisory lock, held by the replication connection itself, so it lasts
/// exactly as long as the streaming. Class 23106 is ZeBridge's (init.write.template.sql: 1 the sweeper, 2 the floor).
pub const bridge_lock_class = 23106;
pub const bridge_lock_id = 3;

pub const ReplicationStream = struct {
    allocator: std.mem.Allocator,
    config: StreamConfig,
    conn: ?*c.PGconn = null,
    /// Whether libpq's input buffer has been drained and needs a socket read.
    ///
    /// Starts true so the first call reads. See `receiveMessage` for why calling
    /// PQconsumeInput per message is quadratic.
    needs_input: bool = true,

    pub fn init(allocator: std.mem.Allocator, config: StreamConfig) ReplicationStream {
        return .{
            .allocator = allocator,
            .config = config,
            .conn = null,
        };
    }

    pub fn connect(self: *ReplicationStream) !void {
        // Build connection string with replication=database parameter
        const conninfo = try self.config.pg_config.connInfo(self.allocator, true);
        defer self.allocator.free(conninfo);

        log.info("Connecting to PostgreSQL for replication...", .{});
        self.conn = c.PQconnectdb(conninfo.ptr);

        if (c.PQstatus(self.conn) != c.CONNECTION_OK) {
            const err_msg = c.PQerrorMessage(self.conn);
            log.err("🔴 Connection failed: {s}", .{err_msg});
            c.PQfinish(self.conn);
            self.conn = null;
            return error.ConnectionFailed;
        }

        log.info("✅ Connected to PostgreSQL (replication mode)", .{});
    }

    pub fn deinit(self: *ReplicationStream) void {
        if (self.conn) |conn| {
            c.PQfinish(conn);
            self.conn = null;
        }
        log.info("🥁 Disconnected from PostgreSQL", .{});
    }

    /// Start streaming — always from the slot's own confirmed position.
    ///
    /// The `0/0` in the command below is PostgreSQL's sentinel for "resume where
    /// this slot left off" (its `confirmed_flush_lsn`); it does NOT mean "from the
    /// beginning of the WAL". It is written literally here because it is part of
    /// the replication protocol, not a setting: there is no other correct value,
    /// so there is no parameter to pass.
    ///
    /// This function used to take a `start_lsn`. That parameter was the bug: both
    /// callers passed `pg_current_wal_lsn()` — the WAL *head* — which told
    /// PostgreSQL to skip everything committed while the bridge was away. Deletes
    /// made during a restart never reached CDC, so replicas diverged permanently
    /// and silently. Removing the parameter is the fix that cannot regress: the
    /// wrong position is no longer expressible at a call site.
    pub fn startStreaming(self: *ReplicationStream) !void {
        if (self.conn == null) {
            return error.NotConnected;
        }

        // Build START_REPLICATION command
        const query = try utils.allocPrintZ(
            self.allocator,
            "START_REPLICATION SLOT {s} LOGICAL 0/0 (proto_version '1', publication_names '{s}', binary 'true')",
            .{ self.config.slot_name, self.config.publication_name },
        );
        defer self.allocator.free(query);

        // Taken before the slot: the boot check (`refuseSecondBridge`) only looked, and two bridges started together
        // both saw nobody.
        const lock = c.PQexec(self.conn, std.fmt.comptimePrint("SELECT pg_try_advisory_lock({d}, {d})", .{ bridge_lock_class, bridge_lock_id }));
        defer c.PQclear(lock);
        if (c.PQresultStatus(lock) != c.PGRES_TUPLES_OK) {
            log.err("🔴 Cannot ask for the database's bridge lock: {s}", .{c.PQerrorMessage(self.conn)});
            return error.StartReplicationFailed;
        }
        if (c.PQgetvalue(lock, 0, 0)[0] != 't') {
            log.err("🔴 FATAL: another bridge already serves this database — one bridge per database. Stop it first. For a spare that waits, use the same publication and the same slot.", .{});
            return error.DatabaseHeldByAnother;
        }

        log.info("Starting replication...", .{});

        const result = c.PQexec(self.conn, query.ptr);
        defer c.PQclear(result);

        const status = c.PQresultStatus(result);
        if (status != c.PGRES_COPY_BOTH) {
            const err_msg = std.mem.span(c.PQerrorMessage(self.conn));
            // The boot pre-check (refuseHeldSlot) catches a held slot before anything
            // starts; this covers the RACE — a peer that claimed the slot between that
            // check and here, or during a mid-run reconnect. Distinguished because the
            // answer differs: a held slot is not a transient, and retrying it means two
            // bridges fighting at reconnect cadence forever.
            if (std.mem.find(u8, err_msg, "is active for PID") != null) {
                log.err("🔴 FATAL: replication slot is HELD by another bridge — {s}", .{err_msg});
                log.err("   One bridge per slot: stop the other instance, or give this one its own slot (--slot).", .{});
                return error.SlotHeldByAnother;
            }
            log.err("🔴 START_REPLICATION failed: {s}", .{err_msg});
            log.err("🔴 Expected COPY_BOTH mode, got status: {d}", .{status});
            return error.StartReplicationFailed;
        }

        log.info("✅ Replication started successfully", .{});
    }

    /// Receive one WAL message from the stream.
    ///
    /// ⚠️ `PQconsumeInput` is called **only when libpq's buffer is empty**, not on every
    /// message. This is the difference between linear and quadratic.
    ///
    /// `PQconsumeInput` → `pqReadData` slides the unread remainder of `conn->inBuffer`
    /// back to the front of the buffer. During a burst that buffer holds megabytes of
    /// WAL, so calling it once per message memmoves the whole backlog per message:
    /// O(backlog) each, O(n²) overall. Measured on a 400k-row burst, the loop spent
    /// **99.2% of its time here** (`recv_ms=14884` of 15000, `proc_ms=112`) and pinned a
    /// core at 100% while decoding barely registered.
    ///
    /// The libpq idiom is: consume once, then call `PQgetCopyData` repeatedly until it
    /// returns 0. `needs_input` implements exactly that across calls.
    /// The replication socket, so callers can *block* on readability rather than poll.
    ///
    /// `PQgetCopyData` in async mode returns 0 the moment libpq's buffer is drained, so a
    /// caller that sleeps between calls wakes only to find nothing. Returns -1 when there
    /// is no connection; the caller should fall back to sleeping then.
    pub fn socketFd(self: *ReplicationStream) i32 {
        if (self.conn == null) return -1;
        return c.PQsocket(self.conn);
    }

    /// Deliberately drop the replication connection (the step-aside on a PostgreSQL
    /// shutdown, §10cd): the walsender exits the moment its client is gone, the COPY
    /// state dies with the connection, and the next receiveMessage returns
    /// NotConnected — which the main loop's reconnect path already handles.
    pub fn disconnect(self: *ReplicationStream) void {
        if (self.conn) |cn| {
            c.PQfinish(cn);
            self.conn = null;
        }
    }

    pub fn receiveMessage(self: *ReplicationStream) !?WalMessage {
        if (self.conn == null) {
            return error.NotConnected;
        }

        if (self.needs_input) {
            if (c.PQconsumeInput(self.conn) == 0) {
                const err_msg = c.PQerrorMessage(self.conn);
                log.err("🔴 PQconsumeInput error: {s}", .{err_msg});
                return error.ConsumeInputFailed;
            }
            self.needs_input = false;
        }

        var buffer: [*c]u8 = undefined;

        // Try to receive data (non-blocking mode with async = 1) and returns the length
        const result = c.PQgetCopyData(self.conn, &buffer, 1);

        if (result > 0) {
            // Got data with length 'result'
            defer c.PQfreemem(buffer);
            const len: usize = @intCast(result);
            log.debug("len---------:{d}", .{len});
            const data = buffer[0..len];

            // Parse the message
            return try self.parseWalData(data);
        } else if (result == 0) {
            // Buffer exhausted: the next call must read from the socket again.
            self.needs_input = true;
            return null;
        } else if (result == -1) {
            // The walsender sent CopyDone — this is PostgreSQL SHUTTING DOWN (a fast
            // shutdown asks every walsender to finish, and the walsender then WAITS for
            // the client's own CopyDone before it exits). Not answering held the entire
            // cluster's shutdown hostage for wal_sender_timeout (300 s here): pg_ctl
            // reported "server does not shut down", and killing the bridge released it
            // instantly (measured 2026-09-03, found by pg_restart.py). Answer, drain the
            // command results, and let the reconnect loop wait out the restart.
            log.info("⚠️ Replication stream ended by the server (CopyDone) — PostgreSQL is shutting down; acknowledging so it can", .{});
            _ = c.PQputCopyEnd(self.conn, null);
            while (true) {
                const res = c.PQgetResult(self.conn);
                if (res == null) break;
                c.PQclear(res);
            }
            return error.StreamEnded;
        } else {
            // Error (-2)
            const err_msg = c.PQerrorMessage(self.conn);
            log.err("🔴 PQgetCopyData error: {s}", .{err_msg});
            return error.CopyDataFailed;
        }
    }

    fn parseWalData(self: *ReplicationStream, data: []const u8) !WalMessage {
        if (data.len == 0) {
            return error.EmptyMessage;
        }

        const msg_type = data[0];

        switch (msg_type) {
            'w' => {
                // XLogData message
                if (data.len < 25) {
                    return error.InvalidMessageLength;
                }

                // Parse header:
                // byte 0: 'w' (message type)
                // bytes 1-8: WAL start LSN (int64)
                // bytes 9-16: WAL end LSN (int64)
                // bytes 17-24: Server timestamp (int64)
                // bytes 25+: Actual pgoutput data

                const wal_start = std.mem.readInt(u64, data[1..9], .big);
                const wal_end = std.mem.readInt(u64, data[9..17], .big);
                const timestamp = std.mem.readInt(i64, data[17..25], .big);

                const payload = data[25..];

                return WalMessage{
                    .type = .xlogdata,
                    .wal_start = wal_start,
                    .wal_end = wal_end,
                    .timestamp = timestamp,
                    .payload = try self.allocator.dupe(u8, payload),
                    .reply_requested = false,
                };
            },
            'k' => {
                // Primary keepalive message
                // Format:
                // byte 0: 'k' (message type)
                // bytes 1-8: Server's current WAL end position (int64)
                // byte 9: Reply requested flag (1 = reply required, 0 = optional)
                // bytes 10-17: Server timestamp (int64)
                if (data.len < 18) {
                    return error.InvalidMessageLength;
                }

                const wal_end = std.mem.readInt(u64, data[1..9], .big);
                const reply_requested = data[9] != 0; // Non-zero means reply is required
                const timestamp = std.mem.readInt(i64, data[10..18], .big);

                log.debug("Received keepalive from primary: wal_end={x} reply_requested={}", .{ wal_end, reply_requested });

                return WalMessage{
                    .type = .keepalive,
                    .wal_start = 0,
                    .wal_end = wal_end,
                    .timestamp = timestamp,
                    .payload = &.{},
                    .reply_requested = reply_requested,
                };
            },
            else => {
                log.warn("Unknown WAL message type: {c} (0x{x})", .{ msg_type, msg_type });
                return error.UnknownMessageType;
            },
        }
    }

    /// Send a status update to PostgreSQL acknowledging receipt up to a certain LSN
    pub fn sendStatusUpdate(self: *ReplicationStream, lsn: u64) !void {
        if (self.conn == null) {
            return error.NotConnected;
        }

        // Build standby status update message
        var buffer: [34]u8 = undefined;
        buffer[0] = 'r'; // Message type: receiver status update

        // Write LSN (received/flushed/applied - all set to same value)
        std.mem.writeInt(u64, buffer[1..9], lsn, .big); // Last WAL byte + 1 received
        std.mem.writeInt(u64, buffer[9..17], lsn, .big); // Last WAL byte + 1 flushed to disk
        std.mem.writeInt(u64, buffer[17..25], lsn, .big); // Last WAL byte + 1 applied

        // Timestamp (microseconds since 2000-01-01)
        var ts: std.c.timespec = undefined;
        _ = std.c.clock_gettime(.REALTIME, &ts);
        const now_us: i64 = @as(i64, ts.sec) * 1_000_000 + @divTrunc(@as(i64, ts.nsec), 1_000);
        const pg_epoch_offset: i64 = 946684800000000; // 2000-01-01 in microseconds since Unix epoch
        const pg_timestamp = now_us - pg_epoch_offset;
        std.mem.writeInt(i64, buffer[25..33], pg_timestamp, .big);

        // Reply requested flag (0 = no immediate reply needed)
        buffer[33] = 0;

        const result = c.PQputCopyData(self.conn, @ptrCast(&buffer), buffer.len);
        if (result != 1) {
            const err_msg = c.PQerrorMessage(self.conn);
            log.err("⚠️ Failed to send status update: {s}", .{err_msg});
            return error.StatusUpdateFailed;
        }

        // Flush the buffer to ensure the message is sent immediately
        const flush_result = c.PQflush(self.conn);
        if (flush_result == -1) {
            const err_msg = c.PQerrorMessage(self.conn);
            log.err("⚠️ Failed to flush status update: {s}", .{err_msg});
            return error.FlushFailed;
        }

        log.debug("Sent status update: LSN={x}", .{lsn});
    }
};

pub const WalMessage = struct {
    type: MessageType,
    wal_start: u64,
    wal_end: u64,
    timestamp: i64,
    payload: []const u8,
    reply_requested: bool, // For keepalive messages: does PostgreSQL want a reply?

    pub const MessageType = enum {
        xlogdata,
        keepalive,
    };

    pub fn deinit(self: *WalMessage, allocator: std.mem.Allocator) void {
        if (self.payload.len > 0) {
            allocator.free(self.payload);
        }
    }
};
