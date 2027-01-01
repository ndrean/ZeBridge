//! The position the bridge may confirm to PostgreSQL: one that became safe at least `hold_ms` ago.
//!
//! nats-server acknowledges a publish before it fsyncs (`sync_interval`, 2 min by default; the generated
//! conf sets 5 s). A power loss or kernel crash on its machine loses what was acknowledged since the last
//! fsync, while PostgreSQL, on its own machine, keeps every position it was told. Confirmed at once, the
//! slot is past those changes and nothing replays them; worse, the restarted stream hands the lost
//! sequence numbers to new changes, which a client that had applied the lost ones skips as already seen
//! (nats_power_loss.py). Confirmed only once older than the sync interval, a position is on NATS's disk,
//! and the slot replays whatever NATS lost, in order.
//!
//! The hold counts only while NATS answers: `release` is given the last moment NATS is known to have been up
//! on an unbroken connection, not the time. After an outage the time alone would confirm what NATS lost.
//!
//! Hold 0 confirms at once (the behaviour before this gate). The cost of a hold is that much more WAL
//! retained, and that much more replayed after a restart; the replay is stored again, whole (`EventProcessor.newSession`).

pub const ConfirmGate = struct {
    hold_ms: i64,
    samples: [capacity]Sample = undefined,
    head: usize = 0, // the oldest sample
    len: usize = 0,
    released: u64 = 0,
    opened_ms: i64 = 0, // when the newest sample was made: it takes later offers for one slice of time only

    const capacity = 1024;
    /// Offers within one such slice share a sample: 50 ms, more for a hold that 1024 of them would not cover.
    fn sliceMs(self: *const ConfirmGate) i64 {
        return @max(50, @divTrunc(self.hold_ms, capacity / 2));
    }
    const Sample = struct { at_ms: i64, lsn: u64 };

    pub fn init(hold_ms: u64) ConfirmGate {
        return .{ .hold_ms = @intCast(hold_ms) };
    }

    /// `lsn` became safe to confirm at `now_ms` (monotonic): NATS acknowledged everything up to it, or
    /// the pipeline is drained up to it.
    pub fn offer(self: *ConfirmGate, lsn: u64, now_ms: i64) void {
        if (lsn <= self.newest()) return;
        if (self.len > 0) {
            const last = &self.samples[(self.head + self.len - 1) % capacity];
            // Close to the newest sample, or no room: move the newest forward. Its time becomes later, so
            // the position it replaces is held a little longer, never less.
            // Measured from when the sample was made, not from its last move: under a steady load, offers a few
            // ms apart moved one sample forward for ever, nothing was confirmed, and the slot passed
            // max_slot_wal_keep_size and was lost (8,000 writes/s for two minutes, 2027-01-01).
            if (now_ms - self.opened_ms < self.sliceMs() or self.len == capacity) {
                last.* = .{ .at_ms = now_ms, .lsn = lsn };
                return;
            }
        }
        self.samples[(self.head + self.len) % capacity] = .{ .at_ms = now_ms, .lsn = lsn };
        self.len += 1;
        self.opened_ms = now_ms;
    }

    /// Nothing offered so far counts any more: a new replication session starts from the slot.
    pub fn reset(self: *ConfirmGate) void {
        self.* = .{ .hold_ms = self.hold_ms };
    }

    /// The newest offered position at least `hold_ms` old; it never goes down.
    pub fn release(self: *ConfirmGate, now_ms: i64) u64 {
        while (self.len > 0 and now_ms - self.samples[self.head].at_ms >= self.hold_ms) {
            self.released = @max(self.released, self.samples[self.head].lsn);
            self.head = (self.head + 1) % capacity;
            self.len -= 1;
        }
        return self.released;
    }

    fn newest(self: *const ConfirmGate) u64 {
        return if (self.len > 0) self.samples[(self.head + self.len - 1) % capacity].lsn else self.released;
    }
};

const testing = @import("std").testing;

test "confirm gate: a position is released only once it is hold_ms old" {
    var g = ConfirmGate.init(6000);
    g.offer(100, 1000);
    g.offer(200, 3000);
    try testing.expectEqual(@as(u64, 0), g.release(6999));
    try testing.expectEqual(@as(u64, 100), g.release(7000));
    try testing.expectEqual(@as(u64, 100), g.release(8999));
    try testing.expectEqual(@as(u64, 200), g.release(9000));
    g.offer(150, 9000); // behind what was offered: ignored, released never goes down
    try testing.expectEqual(@as(u64, 200), g.release(20000));
}

test "confirm gate: after a reset nothing offered before is released, and a lower position is" {
    var g = ConfirmGate.init(1000);
    g.offer(500, 0);
    try testing.expectEqual(@as(u64, 500), g.release(1000));
    g.offer(600, 1000);
    g.reset(); // PostgreSQL may have moved to a server that is behind
    try testing.expectEqual(@as(u64, 0), g.release(9000));
    g.offer(400, 9000);
    try testing.expectEqual(@as(u64, 400), g.release(10000));
}

test "confirm gate: hold 0 releases at once" {
    var g = ConfirmGate.init(0);
    g.offer(42, 5);
    try testing.expectEqual(@as(u64, 42), g.release(5));
}

test "confirm gate: coalesced and overflowing offers are held from the later time, never less" {
    var g = ConfirmGate.init(1000);
    g.offer(10, 0);
    g.offer(20, 30); // within the same slice: replaces the sample, now dated 30
    try testing.expectEqual(@as(u64, 0), g.release(999));
    try testing.expectEqual(@as(u64, 20), g.release(1030));

    var full = ConfirmGate.init(1000);
    var t: i64 = 0;
    var lsn: u64 = 1;
    while (lsn <= ConfirmGate.capacity + 10) : ({
        lsn += 1;
        t += 100;
    }) full.offer(lsn, t);
    // Every sample is at least 100 ms apart; past capacity the newest one moved forward. Nothing offered
    // after `t - 1000` may be released at `t`.
    const at = t - 100;
    try testing.expect(full.release(at) <= @as(u64, @intCast(@divTrunc(at - 1000, 100) + 1)));
}

test "confirm gate: a steady load is confirmed all along, a hold behind" {
    for ([_]u64{ 1000, 15_000, 600_000 }) |hold| {
        var g = ConfirmGate.init(hold);
        const h: i64 = @intCast(hold);
        var t: i64 = 1;
        while (t <= 4 * h) : (t += 7) { // an offer every 7 ms, without a pause; the position is the time
            g.offer(@intCast(t), t);
            const released: i64 = @intCast(g.release(t));
            try testing.expect(released <= @max(0, t - h)); // never early
            if (t > h + 2 * g.sliceMs()) try testing.expect(released >= t - h - 2 * g.sliceMs()); // never far behind
        }
    }
}
