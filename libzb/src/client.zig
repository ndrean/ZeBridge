//! The orchestration loop — the third piece after core and the two shells.
//!
//! Wires core.zig (decisions) to storage.zig (SQLite) and transport.zig
//! (nats.zig) into a working read-path client: schemas from KV, seeding from
//! generation chains (with the §10n destruction guard), the per-stream gap
//! rule, the finding-7/10 seed gate, FK hold/retry, and durable positions.
//! This is INCREMENT 1: read path + catch-up-to-tail semantics. The write
//! path (outbox, verdicts, HLC stamping via core) and live tailing are next.
//!
//! Composition, not invention: every rule here is a call into core.zig, the
//! same functions the 91 fixtures pin.

const std = @import("std");
/// The fence's fault hooks: compiled in only with -Dtest-faults=true (libzb/build.zig).
const test_faults = @import("libzb_options").test_faults;
const log = std.log.scoped(.libzb);
const core = @import("core.zig");
pub const storage = @import("storage.zig");
const transport = @import("transport.zig");
const msgpack = @import("msgpack");
const C = @import("c");

const Value = std.json.Value;

/// §10dq: the wire grammar, compiled in — the same `src/grammar.json` the bridge
/// embeds (§10ci). A rename is a protocol fork whose cost is a rebuild, on both
/// sides; nothing reads a file, nothing fetches, and a client opens with the bridge
/// down (NATS holds everything a provisioned client needs).
pub const grammar_json: []const u8 = @embedFile("grammar");

/// sha256 of the embedded grammar, lowercase hex — what the bridge's `X-Grammar-Hash`
/// header and the /enroll payload's `grammar_hash` carry for the same bytes.
pub fn grammarHashHex(buf: *[64]u8) []const u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(grammar_json, &digest, .{});
    return std.fmt.bufPrint(buf, "{x}", .{&digest}) catch unreachable;
}

pub const Options = struct {
    url: []const u8,
    creds_path: []const u8,
    /// The credentials as text — the option both clients call `creds`. Empty: none.
    creds: []const u8 = "",
    /// The grammar hash the host RECEIVED — from the /enroll payload beside the JWT, or
    /// GET /grammar's header. When set, a mismatch refuses to open: this library is
    /// built for another protocol than the bridge it is pointed at. Unset skips the
    /// check (a bridge that could not be reached is not a mismatch).
    grammar_hash: ?[]const u8 = null,
    /// The JetStream domain the deployment's grants name — from the /enroll payload's
    /// `js_domain` beside the JWT. Null speaks to the server's own JetStream; a name
    /// addresses `$JS.<name>.API.`, which is how a client on a leaf node reaches the
    /// hub's. The wrong value is not a mismatch the library can detect: every API call
    /// simply gets no responder, so it fails at the first request, not at connect.
    js_domain: ?[]const u8 = null,
    /// A seeding leaf's JetStream domain (`seedDomain`): the leaf this client dials holds
    /// mirrors of the hub's manifests and chain objects, and a seed reads them there
    /// first, falling back to the hub's (`js_domain`) when the leaf cannot serve it.
    /// Everything else — CDC, schemas, writes — stays on `js_domain`. Null: no such leaf.
    seed_domain: ?[]const u8 = null,
    /// A PEM bundle of trusted roots for a `tls://` URL (`caFile`), in place of the
    /// system's — which Zig cannot read on iOS.
    ca_file: ?[]const u8 = null,
    db_path: [*:0]const u8,
    /// §10fd: a PostgreSQL replica instead of the SQLite file — a libpq URL. The
    /// replica is then a database any PostgreSQL tool reads (the micro-VM case).
    db_url: ?[*:0]const u8 = null,
    /// §10fl: the storage engine. `sqlite` (the default) and `duckdb` take
    /// `db_path`; `postgres` is implied by `db_url`. DuckDB is the analytical
    /// replica of the micro-VM worker; libduckdb opens at run time (engines.zig).
    engine: storage.Engine = .sqlite,
    principal: []const u8,
    /// Parents FIRST is still the recommended order — but since §10cp the seed
    /// runs with foreign_keys OFF (chains are per-table snapshots cut at different
    /// moments, so no order can fully protect a child chain), re-enables them
    /// after, and reports surviving violations loudly.
    tables: []const []const u8,
    /// §10hn: follow EVERY published table — the schemas bucket's keys, re-read on each
    /// sync, new keys joining live. `tables` is then ignored except as the on-demand
    /// list's complement. Convenient and dangerous in equal measure: a DBA enabling a
    /// table changes what this replica downloads, with no deploy on this side.
    follow_all: bool = false,
    /// §10hj: tables held ON DEMAND — the schema arrives like any table's and the local
    /// table is created from it, but nothing seeds it and no stream is tailed for it.
    /// Rows come only as answers to the host's own `request`s, applied through `ingest`
    /// (the chain's version-guarded upsert), and a `mutate` on it goes the normal way.
    /// The phone's "what is around me" table: it holds what it asked for.
    ondemand: []const []const u8 = &.{},
    /// This replica's identity, and it must be STABLE across restarts: it is the
    /// tiebreak value the bridge stores and the prefix of every msg_id, so a client
    /// that changes it loses idempotency on anything still unconfirmed.
    client_id: []const u8 = "zig-client",
    /// Fleet heartbeat cadence (NOTES §10dc); 0 disables. The bridge's bucket TTL
    /// defaults to three of these.
    heartbeat_ms: u64 = 30_000,
    /// §10fa: rows per transaction when a chain step is applied; 0 = one transaction
    /// for the whole step. Bounds what a seed holds in memory at once (a chunk's
    /// bindings, not the document) and how long the replica's lock is held.
    seed_chunk_rows: usize = 50_000,
    /// §10fh: the streaming seed, for a host that cannot hold a chain object
    /// inflated (a phone). Off, a step is fetched and inflated whole, its rows
    /// indexed and sorted by key, then applied in chunks: the fastest apply, at the
    /// cost of the inflated document in memory (1.16 GB for 3 M rows). On, the
    /// object is read from the store chunk by chunk, inflated through a window, and
    /// rows are cut from the window into chunks of `seed_chunk_rows`, each sorted by
    /// key on its own and applied: what a step holds is one object-store chunk, the
    /// window, one chunk of rows and its index. The sort is per chunk, so the b-tree
    /// sees `seed_chunk_rows` runs of ordered keys instead of one — slower, bounded.
    seed_streaming: bool = false,
    /// §10fh: with `seed_streaming` on, a step whose COMPRESSED object is smaller than
    /// this takes the whole-object path anyway — its inflated size is small, and the
    /// whole-object apply is twice as fast. The pull reader knows the size from the
    /// object's meta before reading a chunk. 8 MiB compressed is roughly 90 MB
    /// inflated (test_types: 98 MiB → 1.1 GB); a delta is a few hundred bytes.
    seed_streaming_above: usize = 8 * 1024 * 1024,
};

const SeedAnchor = struct { stream: []const u8, seq: u64, lsn: i64 };

/// The applied frontier of one table on one route (the recovery model's §1): the highest
/// sequence of `stream` the table had applied, or had covered, when a fence rewound the
/// route for ANOTHER table. The route's position certifies every table on it, so a rewind
/// would replay events a table already holds; replay skips its events at or below the
/// frontier. Version guards alone cannot do that: an insert at 11 and a tombstone at 12
/// applied, a rewind to 10 — the insert at 11 recreates a row no surviving version rejects.
/// Kept in `_zbz_frontier` with the identity of the stream it was taken on (R4), and dropped
/// as soon as the route's position passes it.
const Frontier = struct { stream: []const u8, seq: u64 };

/// §10jc: what this client applies from one stream stays IN STREAM ORDER. A pull
/// consumer can lose a delivery in transit (a reset link, a phone killed mid-fetch) and
/// hand it over again only after `ack_wait`, out of order; the position (highest seq
/// applied) had moved past it, the consumer was gone by then (a drain's end, a kill), the
/// new one started at position + 1, and the message was never read — measured on an
/// iPhone at 40k events/s: 25,914 rows missing; and a redelivered older row image applied
/// after a newer one lost 76,132 updates in another run.
///
/// Every delivery's CONSUMER sequence (+1 per delivery, by the server) is checked: a jump
/// is a lost delivery. What precedes it is applied; nothing after it is — not applied, not
/// acked — and the consumer is recreated from the position, so the server re-sends from
/// the lost message on, in order. Applying past a gap and filling it later is NOT
/// equivalent: the lost message is older than what followed it (an INSERT lost, its
/// UPDATE a second later applied, the INSERT re-sent on top: the row went back to the
/// insert's image — measured in zb-client-ts, 5 batches). Anything at or below the
/// position is a redelivery: acked, never re-applied.
const Flow = struct {
    /// The consumer the sequence belongs to; another name resets `cseq`.
    consumer: []const u8 = "",
    /// The highest consumer sequence seen from `consumer` (0: none yet).
    cseq: u64 = 0,
    /// A delivery was lost: this consumer is recreated from the position.
    gap: bool = false,
};

const BulkStats = struct {
    bulked: usize = 0,
    statements: usize = 0,
    singles: usize = 0,
    fn add(self: *BulkStats, b: usize, s: usize, one: usize) void {
        self.bulked += b;
        self.statements += s;
        self.singles += one;
        if ((self.statements % 50) == 0 and s > 0) log.debug("bulk cdc: {d} events in {d} statements, {d} per event", .{ self.bulked, self.statements, self.singles });
    }
};

const TableState = struct {
    pk: []const []const u8,
    cols: []const []const u8,
    version_col: ?[]const u8,
    tenant_col: ?[]const u8,
    /// Configured server-stamped writer identity; absent means no echo shortcut.
    tiebreak_col: ?[]const u8 = null,
    /// The ordered-envelope version the bridge advertises for this table (`ordering` in the
    /// write contract); 0: unordered. A client never sends an envelope the bridge did not offer.
    ordering: u32 = 0,
    /// The descriptor's `writable` (null: not reported yet, which refuses nothing) and its
    /// `incarnation`: `advertised` when the key is present, `incarnation` null when the bridge
    /// withholds writes. Read by `core.decideStamp` at each new edit (twin: zb-client-ts).
    writable: ?bool = null,
    advertised: bool = false,
    incarnation: ?i64 = null,
    /// PROTOCOL §7.5: a soft delete arrives as an update setting this column, and the
    /// physical reap is never forwarded — so a row with it set is REMOVED here, on
    /// seed, on CDC and on the local optimistic apply alike. See `tombstoned`.
    tombstone_col: ?[]const u8,
    /// §10fd: the columns whose PostgreSQL type is an array (the descriptor's `pg`
    /// block). The wire carries them as JSON text (§10ey); a PostgreSQL replica binds
    /// the array literal instead, on every apply path.
    array_cols: []const []const u8 = &.{},
    /// §10fe: the PostGIS columns (`pg` block, type geometry/geography): bytes into
    /// them are bare EWKB hex in COPY text, where a bytea takes `\\x` hex.
    geom_cols: []const []const u8 = &.{},
    /// §10jn: the DuckDB table's own column order, asked once (information_schema), for
    /// the insert-only fast path that appends straight into the table. A schema change
    /// builds a fresh TableState, so a moved column is asked again.
    dk_order: ?[]const []const u8 = null,
    /// §10fg: the pgvector and bit(n) columns (`pg` block): a PostgreSQL replica
    /// binds pgvector's text form of the wire BLOB (core.vecLiteral); SQLite keeps
    /// the BLOB.
    vec_cols: []const VecCol = &.{},
    /// §10fn: the CDC streams this table's events ride — one `CDC_<tenant>` per
    /// tenant the client belongs to for a tenant-scoped table, `CDC_PUBLIC` alone
    /// for a public one. Empty for a tenant-scoped table while the client has no
    /// tenant (its shared rows still ride `shared_route`).
    routes: []const []const u8,
    /// For a tenant-scoped table: the stream its OPEN-TENANT rows ride (CDC_PUBLIC).
    /// Those are the shared rows every tenant may read — `zb_reader_all` admits
    /// `tenant_col = <open tenant>`, and the chain carries them because the producer
    /// reads under that policy — so the table depends on TWO streams, and a gap on
    /// either leaves half of it stale (NOTES §10bq). Null for a public table, whose
    /// only route already IS that stream.
    shared_route: ?[]const u8 = null,
    /// The seed gate's anchors (findings 7 + 10), one per stream a chain of this
    /// table was cut on: events at or below `seq` on that stream are inside the chain
    /// already applied. §10fn: a tenant-scoped table has one chain per tenant, each
    /// on its own stream, so the gate is per stream.
    anchors: std.ArrayList(SeedAnchor) = .empty,
    /// The applied frontiers (`_zbz_frontier`): see `Frontier`. Written by a fence for the
    /// tables it leaves untouched, gone once the route's position passes them.
    frontiers: std.ArrayList(Frontier) = .empty,
    /// The catalogue's seed_epoch the descriptor carried (§10df).
    seed_epoch: i64 = 0,
};

var trace_enabled: bool = false;
/// ZB_APPLY_STATS=1: where live apply time goes, summed and printed every 5 s (§10jn).
var apply_stats_enabled: bool = false;

/// ZB_MEASURE=1: one `measure {json}` info line per chain step, per chain applied and per
/// stream reaching its catch-up target — gen_follow.py's seeding report. The targets come
/// from ZB_CATCHUP_TARGETS=CDC_acme=812,CDC_PUBLIC=0: per stream, the seq of the last
/// message this client's filter matched when the connection began, read by the harness
/// before connecting. Without a fixed target, "what CDC replayed afterwards" never ends
/// under live traffic. Per process and re-read at each connect, like the probes above.
var measure_enabled: bool = false;
const MeasureCounts = struct {
    /// Messages at or below the target delivered to this client, and their events.
    messages: u64 = 0,
    /// Their payload bytes as delivered (msgpack, before any decoding).
    bytes: u64 = 0,
    events: u64 = 0,
    applied: u64 = 0,
    /// Dropped by the seed gate: the chain already carries them.
    gated: u64 = 0,
    /// Into the inbox (missing parent, unknown column).
    held: u64 = 0,
    failed: u64 = 0,
    fn add(t: *MeasureCounts, o: MeasureCounts) void {
        inline for (@typeInfo(MeasureCounts).@"struct".field_names) |n| @field(t, n) += @field(o, n);
    }
};
const MeasureTarget = struct {
    name: [64]u8 = undefined,
    len: usize = 0,
    target: u64 = 0,
    reached: bool = false,
    counts: MeasureCounts = .{},
    fn stream(t: *const MeasureTarget) []const u8 {
        return t.name[0..t.len];
    }
};
var measure_targets: [8]MeasureTarget = @splat(.{});
var measure_n: usize = 0;

fn measureInit() void {
    measure_enabled = std.c.getenv("ZB_MEASURE") != null;
    measure_n = 0;
    if (!measure_enabled) return;
    const v = std.c.getenv("ZB_CATCHUP_TARGETS") orelse return;
    var it = std.mem.tokenizeScalar(u8, std.mem.span(v), ',');
    while (it.next()) |pair| {
        if (measure_n == measure_targets.len) break;
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        if (eq > 64) continue;
        var t: MeasureTarget = .{ .len = eq, .target = std.fmt.parseInt(u64, pair[eq + 1 ..], 10) catch continue };
        @memcpy(t.name[0..eq], pair[0..eq]);
        // Nothing this client follows was on the stream: no catch-up to wait for.
        t.reached = t.target == 0;
        measure_targets[measure_n] = t;
        measure_n += 1;
    }
}

/// The target still open on `stream`, if any.
fn measureOpen(stream: []const u8) ?*MeasureTarget {
    if (!measure_enabled) return null;
    for (measure_targets[0..measure_n]) |*t| if (!t.reached and std.mem.eql(u8, t.stream(), stream)) return t;
    return null;
}

/// `stream` is at or past its target: one line, once. `via` says how it was seen —
/// `position` (the stored position passed it) or `pending` (the server had nothing left
/// for this consumer after a message, so nothing at or below the target is still owed).
fn measureReached(t: *MeasureTarget, via: []const u8, position: u64) void {
    t.reached = true;
    const c = t.counts;
    log.info("measure {{\"m\":\"catchup\",\"stream\":\"{s}\",\"target\":{d},\"position\":{d},\"via\":\"{s}\",\"at_ms\":{d},\"messages\":{d},\"bytes\":{d},\"events\":{d},\"applied\":{d},\"gated\":{d},\"held\":{d},\"failed\":{d}}}", .{ t.stream(), t.target, position, via, nowMillis(), c.messages, c.bytes, c.events, c.applied, c.gated, c.held, c.failed });
}

/// Microseconds on the monotonic clock: phase timings, never compared with wall time.
fn usMono() i64 {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.MONOTONIC, &ts);
    return @as(i64, ts.sec) * 1_000_000 + @divTrunc(@as(i64, ts.nsec), 1000);
}

/// §10jn: live-apply phases, summed over a 5 s window. `decode` is msgpack to events,
/// `plan` core.planCdcBulk, `shape` the rows cut and de-duplicated, `append` the temp
/// table and the appender, `upsert` the set-based upsert and the drop, `single` the
/// per-event path; `batch` is applyBatch end to end, so batch minus the rest is the
/// transaction's begin/commit and the position write. `ack` follows the commit.
const ApplyStats = struct {
    window_us: i64 = 0,
    batches: u64 = 0,
    msgs: u64 = 0,
    events: u64 = 0,
    max_events: u64 = 0,
    decode: i64 = 0,
    plan: i64 = 0,
    shape: i64 = 0,
    append: i64 = 0,
    upsert: i64 = 0,
    direct: u64 = 0,
    split: u64 = 0,
    fallbacks: u64 = 0,
    single: i64 = 0,
    batch: i64 = 0,
    ack: i64 = 0,

    fn endBatch(self: *ApplyStats, msgs: usize, events: usize, batch_us: i64, ack_us: i64) void {
        const now = usMono();
        if (self.window_us == 0) self.window_us = now;
        self.batches += 1;
        self.msgs += msgs;
        self.events += events;
        self.max_events = @max(self.max_events, events);
        self.batch += batch_us;
        self.ack += ack_us;
        if (now - self.window_us < 5_000_000) return;
        const b: i64 = @intCast(@max(self.batches, 1));
        const inside = self.decode + self.plan + self.shape + self.append + self.upsert + self.single;
        log.info("apply stats: {d} batches, {d} msgs, {d} events ({d}/s), {d} avg / {d} max events per batch — per batch, ms: total {d:.2} = decode {d:.2} + plan {d:.2} + shape {d:.2} + append {d:.2} + upsert {d:.2} + single {d:.2} + commit/rest {d:.2}; acks {d:.2}; {d} segment(s) appended direct ({d} split with an upsert), {d} batch(es) fell back", .{
            self.batches,       self.msgs,                  self.events,      @divTrunc(self.events * 1_000_000, @as(u64, @intCast(now - self.window_us))), self.events / @as(u64, @intCast(b)), self.max_events,
            ms(self.batch, b),  ms(self.decode, b),         ms(self.plan, b), ms(self.shape, b),                                                            ms(self.append, b),                  ms(self.upsert, b),
            ms(self.single, b), ms(self.batch - inside, b), ms(self.ack, b),  self.direct,                                                                  self.split,                          self.fallbacks,
        });
        self.* = .{ .window_us = now };
    }

    fn ms(total_us: i64, n: i64) f64 {
        return @as(f64, @floatFromInt(total_us)) / @as(f64, @floatFromInt(n)) / 1000.0;
    }
};
/// §10jc test hook: every Nth delivery is discarded on arrival — not applied, not acked,
/// its consumer sequence never seen — exactly what a delivery lost in transit looks like
/// from here. The server re-sends it after ack_wait, out of order. 0: off.
var test_drop_every: u64 = 0;
var test_drop_count: u64 = 0;
fn tr(comptime fmt: []const u8, args: anytype) void {
    if (trace_enabled) log.info("trace: " ++ fmt, args);
}

/// The first connection's steps, timed, and said in one line at the end of the first
/// sync: `connected in 1980 ms: db 12 · grammar 1 · dial 420 · …`. A phone took ~2 s to
/// connect with nothing to load (2026-10-06); this says where those seconds go. Not
/// thread-safe and not meant to be: one client, its own thread, once.
const Startup = struct {
    const Mark = struct { name: []const u8 = "", ms: i64 = 0 };
    t0: i64 = 0,
    last: i64 = 0,
    marks: [16]Mark = @splat(.{}),
    n: usize = 0,
    done: bool = false,

    fn start(s: *Startup) void {
        s.t0 = @divTrunc(usMono(), 1000);
        s.last = s.t0;
    }

    fn mark(s: *Startup, name: []const u8) void {
        if (s.done or s.t0 == 0 or s.n >= s.marks.len) return;
        const now = @divTrunc(usMono(), 1000);
        s.marks[s.n] = .{ .name = name, .ms = now - s.last };
        s.n += 1;
        s.last = now;
    }

    fn report(s: *Startup, principal: []const u8) void {
        if (s.done or s.t0 == 0) return;
        s.done = true;
        var buf: [512]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        for (s.marks[0..s.n], 0..) |m, i| w.print("{s}{s} {d}", .{ if (i > 0) " · " else "", m.name, m.ms }) catch break;
        log.info("{s}: connected in {d} ms: {s}", .{ principal, s.last - s.t0, w.buffered() });
    }
};

pub const outbox_window: usize = 128;
const outbox_window_text = std.fmt.comptimePrint("{d}", .{outbox_window});

pub const SyncClient = struct {
    a: std.mem.Allocator,
    arena: std.heap.ArenaAllocator, // client-lifetime allocations (states, grammar)
    t: *transport.Transport,
    /// The replica's single synchronization owner (storage.ReplicaLock); null on PostgreSQL storage.
    /// Taken before the first open and dropped after the last close.
    replica_lock: ?storage.ReplicaLock = null,
    st: storage.Storage,
    /// The app's connection: the same file, opened read-only (NOTES §10). `query` runs
    /// here and nowhere else, so the replica cannot be written around `mutate`.
    ro: storage.Storage,
    opts: Options,
    /// `syncOnce` runs the one-time steps once; the per-pass steps every call.
    schemas_synced: bool = false,
    /// A whole `syncOnce` has succeeded: tenant, schemas, positions table, seeds, drain.
    /// Until then `poll` runs it first, so a first sync that failed (the hub out of reach
    /// behind a cut leaf) is finished when the hub returns instead of leaving tails to run
    /// over a replica with no tenant and no positions table.
    synced_once: bool = false,
    /// The pass may take a chain's deltas by choice (core.streamDeltaChoice): the first sync
    /// of this handle — a reopen behind a CDC backlog — not every timer sync.
    offer_deltas: bool = false,
    /// The stream whose fetched batch the drain loop holds while it calls gapAndSeed: its
    /// tail must outlive the call (the batch's messages belong to it), so a heal leaves it
    /// to the loop, which drops it once the batch is acked.
    in_hand: ?[]const u8 = null,
    /// The chain being applied was chosen by the delta path: whatever manifest
    /// applyChainFrom reads (the leaf's, the hub's on fallback) is checked again with
    /// core.deltaEligible before any row changes — the one approved may have been
    /// replaced in between, by a newer base among others.
    applying_by_choice: bool = false,
    /// The connection's reconnect epoch the delta path last saw (null: not yet read). A
    /// change is an automatic reconnect with this handle alive: the delta path is offered
    /// then too, as on a reopen — zb-client-ts does it on every reconnect pass.
    delta_epoch: ?u64 = null,
    startup: Startup = .{},

    // ── grammar.json, and ONLY grammar.json (PROTOCOL §1) ─────────────────────
    // No defaults: every name below is REQUIRED by `loadGrammar`, which fails naming
    // the missing key. A hardcoded fallback would let a renamed stream or bucket
    // leave this client publishing into, or watching, a subject nobody else uses —
    // with no error on either side. `undefined` until `loadGrammar` has run; `init`
    // does not return without it.
    cdc_prefix: []const u8 = undefined, // cdc_streams.tenant_prefix — the CDC_<tenant> STREAM prefix
    /// subjects.cdc_prefix — the SUBJECT token (`cdc`), for the consumer's filters.
    subject_cdc_prefix: []const u8 = undefined,
    /// subjects.query_prefix — `query`, the family a responder answers on (§10hp).
    subject_query_prefix: []const u8 = "query",
    /// §10hq: answers too large for one message. The bucket is `<prefix><tenant>`, an
    /// answer above `inline_max` becomes an object there, and it lives `max_age`.
    results_bucket_prefix: []const u8 = "res-",
    results_inline_max: usize = 262_144,
    results_max_age_ns: u64 = 600 * std.time.ns_per_s,
    cdc_public: []const u8 = undefined, // cdc_streams.public
    kv_schemas: []const u8 = undefined, // kv.schemas
    kv_tenants: []const u8 = undefined, // kv.tenants
    kv_live: []const u8 = "live", // kv.live — optional in the grammar (a bridge older than §10dc has no key)
    last_heartbeat_ms: i64 = 0,
    /// §10kj: per CDC stream, `num_pending` of the last message applied — what JetStream
    /// says is still behind it. Memory only: a restart reports none until a delivery.
    last_pending: std.StringHashMapUnmanaged(u64) = .empty,
    kv_generations: []const u8 = undefined, // generations.kv
    gen_bucket_prefix: []const u8 = undefined, // generations.bucket_prefix
    open_tenant: []const u8 = undefined, // open_tenant
    /// §10dl: no `$KV.tenants.<principal>` key — the principal was never mapped, or was
    /// revoked. Tenant-scoped tables are then unreadable (no stream to grant) and are
    /// SKIPPED, audibly, the TS client's rule; public tables still follow.
    membership_dirty: bool = false,
    tenant_missing: bool = false,
    /// `open_tenant` as a one-element list (what `tenantsFor` hands out for a public table).
    open_tenants: []const []const u8 = &.{},
    /// §10dm: the ban was seen (`mutation_ack.<principal>.revoked`): the connection is
    /// closed and every later call answers `error.Revoked`. The rows stay; the wipe is
    /// the application's explicit act (`zb_client_wipe`).
    revoked: bool = false,
    /// §10kn: the ban (or `/renew`) said `"purge": true` — `bridge --revoke --purge`. The
    /// C layer then deletes the replica and the identity file (`purgeIfAsked`).
    purge_requested: bool = false,
    hung_up: bool = false,
    stream_verdicts: []const u8 = undefined, // streams.verdicts: stored verdicts and the ban
    subject_mutations_prefix: []const u8 = undefined, // subjects.mutations_prefix
    subject_mutation_ack_prefix: []const u8 = undefined, // subjects.mutation_ack_prefix

    /// The FIRST tenant (sorted), or the open tenant when the principal has none:
    /// the sync report's `tenant`, and the shape every single-tenant host knows.
    tenant: []const u8 = "",
    /// §10fn: every tenant this client follows — the roster's set from
    /// `$KV.tenants.<principal>` (a JSON array; a bare string is one tenant), then
    /// `join`/`leave` at runtime. Tenant-scoped tables seed one chain per entry and
    /// read one `CDC_<tenant>` stream per entry. Client arena.
    tenants: []const []const u8 = &.{},
    /// §10fk: a `rate_limited` verdict names `retry_after_ms`; the outbox is not
    /// flushed before then. The write stays queued, exactly as after `failed`.
    hold_until_ms: i64 = 0,
    /// `floorMargin`'s last reading and when it was taken (it reads every waiting write), and
    /// when its warning last went out.
    floor_margin_ms: ?i64 = null,
    floor_margin_at_ms: i64 = 0,
    floor_warned_at_ms: i64 = 0,
    /// Reconnect jitter only. Steady-state refill is verdict-clocked; positive
    /// outbox retry_at reservations survive restart and back off per entry.
    next_outbox_retry_ms: i64 = 0,
    outbox_reconnect_epoch: u32 = 0,
    /// `reconnectHold`: the reconnect epoch it last saw (null: none yet), and the monotonic
    /// time before which no consumer is re-created.
    reopen_epoch: ?u32 = null,
    reopen_after_ms: i64 = 0,
    outbox_retry_on_reconnect: bool = false,
    outbox_next_check_ms: i64 = 0,
    outbox_clock_ms: i64 = 0,
    outbox_first_pump: bool = true,
    /// Streams the gap rule found RESTARTED (position beyond last_seq, NOTES §10bm's
    /// third shape) and no manifest has re-anchored on since. While a stream is here, a
    /// manifest whose `cutoff_seq` is beyond the stream's last_seq was cut on the previous
    /// numbering and must not gate: its seq means nothing on this stream. Measured
    /// (stream_wipe.py, 2026-09-17): the position was reset but the seed gate kept the
    /// old anchor (163), and every event of the recreated stream (seq 3–14) was dropped
    /// as "in the chain" — replica 1 row, PostgreSQL 13.
    restarted: std.StringHashMapUnmanaged(void) = .empty,
    /// The streams' first/last sequence and incarnation, asked once per pass (a sync or a
    /// poll) and shared by every check of that pass: the open asked STREAM.INFO up to six
    /// times per stream (measured on the hub, 2026-10-19). Reset at each pass's start, so
    /// a pass sees the server as of that pass — as when each check asked. Errors are not
    /// kept: a failing stream is asked again, and handled where it is asked.
    pass_streams: std.StringHashMapUnmanaged(StreamFacts) = .empty,
    pass_arena: ?std.heap.ArenaAllocator = null,
    states: std.array_hash_map.String(TableState) = .empty,
    /// §10hp: this client SERVES — the queue subscriptions it drains in `poll`, and the
    /// requests it has handed the host but not yet answered. A responder is a client
    /// that answers questions about its own replica; nothing else changes.
    serve_subs: []*@import("nats").Subscription = &.{},
    serve_queue: []const u8 = "",
    pending: std.ArrayList(Pending) = .empty,
    next_request_id: u64 = 1,

    /// §10hn: the tables this replica holds — `opts.tables` (the declared union) or,
    /// with `follow_all`, the schemas bucket's keys as last listed; arena-owned, grows
    /// only when a new key appears.
    followed: []const []const u8 = &.{},
    /// §10do: UPDATEs judged `stale` whose columns may still be rebased onto the
    /// winning row, keyed by msg_id; strings live in the client arena (rare, small).
    rebase: std.array_hash_map.String(Rebase) = .empty,
    /// The confirmed row beneath my pending overlays on a key, kept after the edit that found it
    /// settles while others on the key still depend on it; forgotten when the last one settles
    /// or an authoritative row for the key arrives (`ConfirmedBases`).
    confirmed: ConfirmedBases = .{},
    baseline_active: bool = false,
    /// This client may have writes in its ledger (outbox or undo): only then can an arriving
    /// row be a base a rebuild needs. Set by `mutate` and at boot; recomputed once per poll.
    ledger_active: bool = true,
    ledger_keys: LedgerKeys = .{},
    rebase_due: bool = false,
    /// Cumulative verdict counts by status, for the host (the flush report carries
    /// them): a single-writer run with anything but `accepted` here has a finding.
    verdict_counts: VerdictCounts = .{},
    /// What became of each of THIS client's writes since the last poll report, one JSON
    /// object each — {msgId, version, table, columns, outcome, lostColumns?, rebasedAs?,
    /// reason?}, zb-client-ts's onVerdict, keyed by the msg id `mutate` returns. Owned by
    /// `a`; handed over and freed by `takeOutcomes`.
    outcomes: std.ArrayList([]u8) = .empty,
    /// FK-held events (§10h) outlive the `drainStream` call that decoded them — they
    /// wait for `drainCdc`'s retry pass — but not the pass itself. So they get their
    /// own arena, reset after every pass: a third lifetime, between "this call" and
    /// "this client", and the only one that needs a deep copy (see `cloneValue`).
    /// The HLC's two inputs (§7.2). `seen_floor` is the newest version this replica
    /// has OBSERVED (from CDC), `last_version` its own last stamp. A version is
    /// strictly after both, so a lagging clock cannot stamp under a row it has seen —
    /// and arrival time never becomes the comparator, which would punish offline edits.
    ///
    /// ⚠️ `last_version` is a slice into `last_version_buf`, not an arena string: it is
    /// rewritten on every `mutate`, and a per-write dupe into the client arena would
    /// grow that arena for the life of the client (the pattern §1 of the review found
    /// in every loop entry point — the arena is a LIFETIME, not a convenience).
    seen_floor: []const u8 = "",
    seen_floor_buf: [64]u8 = undefined,
    /// §10hg: what the planned batch path did — events bulked, statements, events through applyEvent.
    bulk_stats: BulkStats = .{},
    apply_stats: ApplyStats = .{},
    /// Live schema (CLIENTS.md divergence 2, ported from the TS `watchSchemas`): a KV
    /// watch on the schemas bucket, drained at the top of every poll, so a host that
    /// only polls still follows a migration. Opened lazily on the first poll.
    schema_kv: ?@import("nats").KV = null,
    /// §10df: a descriptor arrived with a higher seed_epoch — seed on the next poll.
    reseed_pending: bool = false,
    /// `messageIdAt` was refused or unanswered: not asked again before the next pass.
    msg_check_off: bool = false,
    /// Reconciliation of `indeterminate` writes (PROTOCOL §7.4c): the CDC routes rewound
    /// for an authoritative reseed from the hub. Not tailed until a gap heal resumes them.
    /// Rebuilt from `_zbz_reconcile` on the first pass. Keys live in the client arena.
    reconciling: std.array_hash_map.String(void) = .empty,
    /// The `reconciling` routes the last `gapAndSeed` healed (resumed, not blocked).
    healed_routes: std.array_hash_map.String(void) = .empty,
    reconcile_loaded: bool = false,
    /// Set when `applyChainFrom` applied a chain (its watermark written), for `gapAndSeed`
    /// to know which (table, tenant) now holds a chain's state as of its cut.
    chain_applied: bool = false,
    outbox_ready: bool = false,
    /// Some undo is owed (`_zbz_undo`): a poll pass that applied CDC or seeded tries again,
    /// since the row that blocked it may be gone.
    undo_owed: bool = true,
    /// The last `created_at` given (`nextCreated`): 0 until read from the queues.
    last_created: i64 = 0,
    /// Events the seed gate dropped, for the trace.
    gated: usize = 0,
    /// Events skipped because a fence's applied frontier already covers them (`Frontier`).
    frontier_gated: usize = 0,
    /// Routes a fence prepared whose untouched tables' frontiers could not be read back: no tail
    /// opens on them until `restoreParked` (or the fence's retry) reads them.
    frontier_parked: std.array_hash_map.String(void) = .empty,
    /// The routes of a joint fence in flight (several pairs replaced together, `Joiner`): no tail opens on them until every
    /// participant has committed. The group itself is durable: `_zbz_fence.joint` marks the owed participants and
    /// `_zbz_joint_done` keeps the proofs of the ones that already committed; `ensureJointRestored` parks the routes again
    /// from them after a restart, before any consumer opens.
    joint_parked: std.array_hash_map.String(void) = .empty,
    /// The unfinished joint fences of a previous run were parked again.
    joint_restored: bool = false,
    /// §10iz: what kept each table unseeded — the error name of its last failed seed,
    /// by table; an entry leaves when the table seeds. `zb_client_sync` and
    /// `zb_client_poll` report it as `unseeded`, so a host never calls a replica
    /// "usable" over a stderr line it cannot see (the iPhone said "usable in 15.8 s"
    /// with 0 rows). Keys in the client arena, one per table at most.
    unseeded: std.array_hash_map.String([]const u8) = .empty,
    schema_watch: ?@import("nats").KVWatcher = null,
    /// The connection the watch was opened on, and when to ask next whether it still exists (`schemaWatchLost`).
    schema_watch_epoch: u32 = 0,
    schema_watch_ask_ms: i64 = 0,
    last_version: []const u8 = "",
    last_version_buf: [64]u8 = undefined,
    /// The bridge's clock minus this device's, in milliseconds, as the C layer estimates it
    /// (§10ks: anchored on a steady clock, refreshed at every poll). Versions and stamps
    /// start from `now + clock_offset_ms`, so a device whose clock is off stamps near the
    /// bridge's time instead of its own error. 0 for a host that never sets it.
    clock_offset_ms: i64 = 0,
    /// Held open across mutate/flush: a CORE subscription only delivers what arrives
    /// while it exists, so subscribing after publishing misses the verdict every time
    /// (measured — the demo settled 0 of 1 until this was split out of drainVerdicts).
    verdicts: ?*@import("nats").Subscription = null,
    /// Live tailing (§10bh): one persistent pull consumer per CDC stream, created by
    /// the first `poll` and kept across calls. `stream` points into `states`' routes
    /// (client-lifetime memory).
    tails: std.ArrayList(Tail) = .empty,
    /// §10fq: streams set aside because they cannot be read right now — deleted under
    /// a live tail, denied after an account update, not created yet. A dark stream is
    /// left out of the shared fetch and the seed pass, so the others keep being
    /// served; it is retried after `retry_at_ms` with a doubling backoff, and the poll
    /// report names its tenant (`unreadable`). Keys in the client arena.
    dark: std.array_hash_map.String(Dark) = .empty,
    /// The (table, tenant) pairs whose seed NATS refused for want of room for one more consumer
    /// (`MaximumConsumersLimit`), key `<table>/<tenant>`: asked again with the same doubling wait.
    /// Asked again at every poll, a fence made the shortage worse: each attempt drops the route's
    /// tails, a client cannot delete a consumer, and the next poll opened new ones (one client:
    /// 1,220 left behind in 40 s, consumer_limit.py). Per pair, not per stream: the other tables
    /// on the route are still followed. Keys in the client arena.
    seed_refused: std.array_hash_map.String(Dark) = .empty,
    /// The ONE inbox every tail answers into (nats.zig `PullInbox`): `poll` is a single
    /// wait over all streams, ended by the first message from any of them.
    tail_inbox: ?*@import("nats").PullInbox = null,
    /// §10jc: per stream, the contiguity of what was applied (`Flow`). Keys in the arena.
    flows: std.array_hash_map.String(Flow) = .empty,

    const Tail = struct {
        stream: []const u8,
        sub: *@import("nats").PullSubscription,
        /// When the idle watch last asked the server about this tail (§10ja).
        watch_ms: i64 = 0,
        /// When this consumer last handed a message over — or was opened.
        delivered_ms: i64 = 0,
        /// The stream's end at the previous idle check: as far as this one may move the
        /// position (core.caughtUpPosition). 0: none yet.
        end_seen: u64 = 0,
        /// Idle checks in a row that NATS did not answer.
        silent: u8 = 0,
        /// The subject filters it was opened with (`filterHash`): a consumer's are fixed at its creation.
        filters: u64 = 0,
    };
    /// An idle tail asks the server at most this often: is it caught up (the position
    /// moves to the stream's end), gone (reaped: reopen), or DEAF — messages pending on
    /// the server and nothing delivered for this long (reopen, and say so). The same
    /// guard zb-client-ts has had since §10cq; libzb fetched from a deaf consumer for
    /// 416 polls under the firehose (§10ja).
    const tail_watch_ms: i64 = 25_000;
    /// A check NATS did not answer: asked again after this, and up to as much again at random; at the last
    /// one in a row the consumer counts as gone (zb-client-ts `SILENT_RECHECK_MS`, `SILENT_CHECKS_MAX`).
    const silent_recheck_ms: u32 = 5_000;
    const silent_checks_max: u8 = 3;
    const Dark = struct { retry_at_ms: i64, backoff_ms: i64 };
    const dark_backoff_first_ms: i64 = 5_000;
    const dark_backoff_max_ms: i64 = 60_000;
    /// The window over which a fleet's devices re-create their consumers after a reconnect
    /// (`reconnectHold`; zb-client-ts `RECONNECT_SPREAD_MS`).
    const reconnect_spread_ms: u32 = 10_000;
    /// The server reaps a tail consumer idle this long (`inactive_threshold`). A host
    /// that stops polling for longer gets a fresh consumer at the stored position —
    /// the reaped one answers the next fetch with `NoResponders` (nats.zig patch).
    const tail_inactive_ns: u64 = 120 * std.time.ns_per_s;
    /// §10jc: the byte cap on every pull request (tail and drain), see `tailInbox`. Two
    /// requests may be outstanding (`pull_depth`), so up to twice this is in flight, and
    /// nats-server must write it to the client within its write deadline (10 s): at 8 MB a
    /// moto e20 on Wi-Fi (under ~1.6 MB/s read) was cut as a slow consumer six times in a
    /// run ("WriteDeadline of 10s exceeded with 16 MB"). 2 MB keeps a slow link under the
    /// deadline down to ~0.4 MB/s, and costs a fast one nothing: at a 75 ms round trip a
    /// few MB/s need well under 1 MB in flight.
    const pull_max_bytes: u64 = 2 * 1024 * 1024;

    /// Acquire in order, and register the matching release BEFORE the next acquire.
    ///
    /// ⚠️ This used to leak on every failure path, and the shape is worth naming
    /// because it reads as correct: `Storage.open` sat INSIDE the struct literal while
    /// `errdefer a.destroy(self)` came AFTER it, so a database that would not open
    /// leaked the struct — and a failure in `loadGrammar` or `connect` destroyed the
    /// struct while leaving the SQLite handle open and the arena unfreed. A leaked DB
    /// handle is precisely what bites a host that retries `open` after a failure.
    ///
    /// The rule that prevents all three: one acquire per statement, its `errdefer` on
    /// the next line, in the same order `deinit` releases them in reverse.
    pub fn init(a: std.mem.Allocator, opts: Options) !*SyncClient {
        const self = try a.create(SyncClient);
        errdefer a.destroy(self);
        // ZB_TAIL_TRACE=1: the tail path narrated on stderr — what each fetch returned
        // per stream, what applying did to the position, how many events the seed gate
        // dropped, what the server said in the idle check (§10ja, the deaf tail hunt).
        trace_enabled = std.c.getenv("ZB_TAIL_TRACE") != null;
        apply_stats_enabled = std.c.getenv("ZB_APPLY_STATS") != null;
        measureInit();
        test_drop_every = if (std.c.getenv("ZB_TEST_DROP_DELIVERY")) |v| (std.fmt.parseInt(u64, std.mem.span(v), 10) catch 0) else 0;

        self.* = .{
            .a = a,
            .arena = std.heap.ArenaAllocator.init(a),
            .t = undefined,
            .st = undefined,
            .ro = undefined,
            .opts = opts,
            .followed = opts.tables,
        };
        self.startup.start();
        errdefer self.arena.deinit();

        // Before anything touches the file (migrations included): a second owner is refused here,
        // while the first one's cursors and seeds are untouched.
        if (opts.db_url == null) self.replica_lock = try storage.ReplicaLock.acquire(std.mem.span(opts.db_path));
        errdefer if (self.replica_lock) |*l| l.release();
        self.st = if (opts.db_url) |url|
            try storage.Storage.openPostgres(url, false)
        else if (opts.engine == .duckdb)
            try storage.Storage.openDuckdb(opts.db_path)
        else
            try storage.Storage.open(opts.db_path);
        errdefer self.st.close();
        // After the read-write open: that is what creates the file. DuckDB allows one
        // open of a file per process, so the card's handle is a second connection on
        // the same database (the read-only rule is the SQL guard, core.isReadOnlySql).
        self.ro = if (opts.db_url) |url|
            try storage.Storage.openPostgres(url, true)
        else if (opts.engine == .duckdb)
            try storage.Storage.openDuckdbShared(&self.st)
        else
            try storage.Storage.openReadOnly(opts.db_path);
        errdefer self.ro.close();
        self.startup.mark("db");

        // Before the transport: the grammar is compiled in (§10dq), and a hash
        // mismatch must refuse before a socket is opened with the wrong names.
        try self.loadGrammar();
        self.startup.mark("grammar");

        // An empty credsPath is "no creds" (an anonymous server), not a file named "": the
        // C ABI defaults the field to "" and nats.zig opened it — FileNotFound at open.
        // §10hm: this principal's own inbox space. A deployment granting
        // `_INBOX.<principal>.>` isolates replies with it; under the wider
        // `_INBOX.>` grant it costs nothing and changes nothing.
        const inbox_prefix = if (opts.principal.len > 0)
            try std.fmt.allocPrint(self.aa(), "_INBOX.{s}", .{opts.principal})
        else
            "_INBOX";
        self.t = try transport.Transport.connect(a, .{ .url = opts.url, .creds_path = if (opts.creds_path.len > 0) opts.creds_path else null, .creds = if (opts.creds.len > 0) opts.creds else null, .inbox_prefix = inbox_prefix, .js_domain = opts.js_domain, .seed_domain = opts.seed_domain, .ca_file = opts.ca_file });
        errdefer self.t.deinit();
        self.startup.mark("dial");

        return self;
    }

    /// Release EVERY handle, in the exact reverse of `init`'s acquisition order.
    ///
    /// ⚠️ The subscription must go before the transport: nats.zig panics if a
    /// connection is destroyed with a live subscription, and it is right to — a
    /// subscription is owned by its creator, so cascading the destroy would leave the
    /// caller holding a pointer into freed state, which is a use-after-free later and
    /// somewhere unrelated. The panic reports the mistake where it is made.
    ///
    /// That panic found a real hole here: `verdicts` is the only handle this client
    /// holds ACROSS calls, and it was added as a field without being added to this
    /// function. `releasables()` below exists so the next such field cannot be
    /// forgotten the same way — it is the one list, and both this and the test read it.
    pub fn deinit(self: *SyncClient) void {
        self.releaseHandles();
        if (self.pass_arena) |*ar| ar.deinit();
        var pit = self.last_pending.iterator();
        while (pit.next()) |e| self.a.free(e.key_ptr.*);
        self.last_pending.deinit(self.a);
        self.flows.deinit(self.a);
        self.confirmed.deinit(self.a);
        self.ledger_keys.keys.deinit(self.a);
        for (self.outcomes.items) |o| self.a.free(o);
        self.outcomes.deinit(self.a);
        self.ro.close();
        self.st.close();
        if (self.replica_lock) |*l| l.release();
        self.arena.deinit();
        self.a.destroy(self);
    }

    /// Everything acquired after the transport, released before it — in ONE place, so
    /// that adding a handle has an obvious home and cannot be forgotten the way
    /// `verdicts` was. (Only `deinit` calls it today; a reconnect that had to release
    /// and re-acquire this set would call the same function.)
    fn releaseHandles(self: *SyncClient) void {
        self.releaseSchemaWatch();
        if (self.verdicts) |sub| {
            sub.deinit();
            self.verdicts = null;
        }
        // §10hp: the serve subscriptions, and the inboxes of questions never answered.
        // nats.zig panics on a connection destroyed with a live subscription, which is
        // how this was found the first time it was written.
        for (self.serve_subs) |sub| sub.deinit();
        self.serve_subs = &.{};
        for (self.pending.items) |p| {
            self.a.free(p.reply_subject);
            self.a.free(p.tenant);
        }
        self.pending.deinit(self.a);
        self.dropTails();
        self.t.deinit();
    }

    fn dropTails(self: *SyncClient) void {
        for (self.tails.items) |t| t.sub.deinit();
        self.tails.clearRetainingCapacity();
        // After the subscriptions that borrow it.
        if (self.tail_inbox) |ib| {
            ib.deinit();
            self.tail_inbox = null;
        }
    }

    /// §10iz: one entry per table; the reason is an error name (static), the key is
    /// duplicated once into the client arena and reused after that.
    fn rememberUnseeded(self: *SyncClient, table: []const u8, reason: []const u8) void {
        const gop = self.unseeded.getOrPut(self.aa(), table) catch return;
        if (!gop.found_existing) {
            gop.key_ptr.* = self.aa().dupe(u8, table) catch {
                _ = self.unseeded.swapRemove(table);
                return;
            };
        }
        gop.value_ptr.* = reason;
    }

    fn aa(self: *SyncClient) std.mem.Allocator {
        return self.arena.allocator();
    }

    fn loadGrammar(self: *SyncClient) !void {
        // Client-lifetime arena, deliberately: the grammar strings below are read for
        // the life of the client, and this runs once.
        const a = self.aa();
        if (self.opts.grammar_hash) |want| {
            var buf: [64]u8 = undefined;
            const have = grammarHashHex(&buf);
            if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, want, " \t\r\n"), have)) {
                log.warn("grammar mismatch: this library embeds {s}, the bridge serves {s} — built for another protocol; rebuild the client", .{ have, want });
                return error.GrammarMismatch;
            }
        }
        const g = try std.json.parseFromSlice(Value, a, grammar_json, .{});
        const root = g.value;
        self.cdc_prefix = try grammarString(root, &.{ "cdc_streams", "tenant_prefix" });
        self.cdc_public = try grammarString(root, &.{ "cdc_streams", "public" });
        self.subject_cdc_prefix = grammarString(root, &.{ "subjects", "cdc_prefix" }) catch "cdc";
        self.subject_query_prefix = grammarString(root, &.{ "subjects", "query_prefix" }) catch "query";
        self.results_bucket_prefix = grammarString(root, &.{ "results", "bucket_prefix" }) catch "res-";
        if (root.object.get("results")) |rv| if (rv == .object) {
            if (rv.object.get("inline_max_bytes")) |v| if (v == .integer and v.integer > 0) {
                self.results_inline_max = @intCast(v.integer);
            };
            if (rv.object.get("max_age_seconds")) |v| if (v == .integer and v.integer >= 0) {
                self.results_max_age_ns = @as(u64, @intCast(v.integer)) * std.time.ns_per_s;
            };
        };
        self.kv_schemas = try grammarString(root, &.{ "kv", "schemas" });
        self.kv_tenants = try grammarString(root, &.{ "kv", "tenants" });
        self.kv_live = grammarString(root, &.{ "kv", "live" }) catch "live";
        self.kv_generations = try grammarString(root, &.{ "generations", "kv" });
        self.gen_bucket_prefix = try grammarString(root, &.{ "generations", "bucket_prefix" });
        self.open_tenant = try grammarString(root, &.{"open_tenant"});
        self.open_tenants = try self.aa().dupe([]const u8, &.{self.open_tenant});
        self.stream_verdicts = try grammarString(root, &.{ "streams", "verdicts" });
        self.subject_mutations_prefix = try grammarString(root, &.{ "subjects", "mutations_prefix" });
        self.subject_mutation_ack_prefix = try grammarString(root, &.{ "subjects", "mutation_ack_prefix" });
    }

    // ─── step 0: tenant (PROTOCOL §6 Step 0 — resolved, never guessed) ──────

    pub fn readMembership(self: *SyncClient, a: std.mem.Allocator) ![]const []const u8 {
        const bytes = (try self.t.kvGet(a, self.kv_tenants, self.opts.principal)) orelse return &.{};
        return try parseTenantList(a, decodeMaybeMsgpackString(a, bytes) catch bytes);
    }

    pub fn resolveTenant(self: *SyncClient) !void {
        self.tenants = try self.readMembership(self.aa());
        // The mapping can change between enrollment and the first connection.
        // Keep open access until the current session can read its private stream.
        if (self.tenants.len == 2 and (std.mem.eql(u8, self.tenants[0], self.open_tenant) or std.mem.eql(u8, self.tenants[1], self.open_tenant))) {
            for (self.tenants) |tenant| {
                if (std.mem.eql(u8, tenant, self.open_tenant)) continue;
                const route = try self.routeFor(self.aa(), tenant);
                var info = self.t.js.getStreamInfo(route) catch |err| {
                    log.warn("Tenant resolution deferred: {s}", .{@errorName(err)});
                    self.tenants = self.open_tenants;
                    self.membership_dirty = true;
                    break;
                };
                info.deinit();
            }
        }
        self.tenant_missing = self.tenants.len == 0;
        self.tenant = if (self.tenants.len > 0) self.tenants[0] else self.open_tenant;
        if (self.tenant_missing) {
            if (self.opts.tables.len == 0 and !self.opts.follow_all)
                log.info("tenant: {s} has no mapping ($KV.tenants.{s}) — it follows no table, so none is needed", .{ self.opts.principal, self.opts.principal })
            else
                log.warn("tenant: {s} has no mapping ($KV.tenants.{s}) — revoked, or never enrolled: tenant-scoped tables are skipped, public tables follow", .{ self.opts.principal, self.opts.principal });
        } else if (self.tenants.len == 1) {
            log.info("tenant: {s} -> {s}", .{ self.opts.principal, self.tenant });
        } else {
            var buf: [512]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            for (self.tenants) |t| w.print(" {s}", .{t}) catch break;
            log.info("tenant: {s} -> {d} membership(s):{s}", .{ self.opts.principal, self.tenants.len, w.buffered() });
        }
    }

    /// §10fn: the roster set as the bridge writes it — `["acme","globex"]`. Anything
    /// else is malformed. Sorted, deduplicated.
    fn parseTenantList(a: std.mem.Allocator, text: []const u8) ![]const []const u8 {
        var list: std.ArrayList([]const u8) = .empty;
        const trimmed = std.mem.trim(u8, text, " \t\r\n");
        if (trimmed.len > 0 and trimmed[0] == '[') {
            const v = std.json.parseFromSliceLeaky(Value, a, trimmed, .{}) catch return error.TenantListMalformed;
            if (v != .array) return error.TenantListMalformed;
            for (v.array.items) |it| if (it == .string and it.string.len > 0) try appendUnique(a, &list, it.string);
        } else if (trimmed.len > 0) {
            return error.TenantListMalformed;
        }
        std.mem.sort([]const u8, list.items, {}, lessStr);
        return list.items;
    }

    fn appendUnique(a: std.mem.Allocator, list: *std.ArrayList([]const u8), t: []const u8) !void {
        for (list.items) |x| if (std.mem.eql(u8, x, t)) return;
        try list.append(a, try a.dupe(u8, t));
    }

    fn lessStr(_: void, x: []const u8, y: []const u8) bool {
        return std.mem.lessThan(u8, x, y);
    }

    /// The tenants a table's chains are keyed on: every membership for a
    /// tenant-scoped table, the open tenant alone for a public one.
    fn tenantsFor(self: *SyncClient, st: TableState) []const []const u8 {
        if (st.tenant_col == null) return self.open_tenants[0..1];
        // A private full already includes the open rows. During first assignment
        // the two memberships therefore require only the private chain.
        return self.firstPrivateScope() orelse self.tenants;
    }

    fn firstPrivateScope(self: *SyncClient) ?[]const []const u8 {
        if (self.tenants.len != 2) return null;
        if (std.mem.eql(u8, self.tenants[0], self.open_tenant)) return self.tenants[1..];
        if (std.mem.eql(u8, self.tenants[1], self.open_tenant)) return self.tenants[0..1];
        return null;
    }

    /// The stream a tenant's rows of a table ride: `CDC_<tenant>`, or CDC_PUBLIC for
    /// the open tenant (its rows ride the public stream; there is no `CDC_<open>`).
    fn routeFor(self: *SyncClient, a: std.mem.Allocator, tenant: []const u8) ![]const u8 {
        if (std.mem.eql(u8, tenant, self.open_tenant)) return self.cdc_public;
        return try std.fmt.allocPrint(a, "{s}{s}", .{ self.cdc_prefix, tenant });
    }

    /// ZB_TEST_FENCE_ABORT=<point>: a test crash at a fence boundary (after_chunk,
    /// before_commit): an immediate exit, nothing after it runs — what a crash leaves
    /// durable, without the OS's crash report for the host process. Never set outside a test.
    fn testFenceAbort(point: []const u8) bool {
        if (comptime !test_faults) return false;
        const v = std.c.getenv("ZB_TEST_FENCE_ABORT") orelse return false;
        return std.mem.eql(u8, std.mem.span(v), point);
    }

    /// ZB_TEST_SCHEMA_PAUSE_FILE: see pollInner. Never set outside a test.
    fn schemaPaused() bool {
        if (comptime !test_faults) return false;
        const v = std.c.getenv("ZB_TEST_SCHEMA_PAUSE_FILE") orelse return false;
        return std.c.access(v, 0) == 0;
    }

    /// A UTC timestamp as the producer renders it (`2026-10-26 07:00:10.123456+00`, or with a `T`
    /// and a `Z`) in epoch milliseconds; null when it is not one. The age of a chain is read from it.
    fn isoMs(text: []const u8) ?i64 {
        if (text.len < 19) return null;
        const num = struct {
            fn at(t: []const u8, from: usize, len: usize) ?i64 {
                return std.fmt.parseInt(i64, t[from .. from + len], 10) catch null;
            }
        };
        const y = num.at(text, 0, 4) orelse return null;
        const mo = num.at(text, 5, 2) orelse return null;
        const d = num.at(text, 8, 2) orelse return null;
        const h = num.at(text, 11, 2) orelse return null;
        const mi = num.at(text, 14, 2) orelse return null;
        const sec = num.at(text, 17, 2) orelse return null;
        // days from civil (Howard Hinnant's algorithm)
        const yy = if (mo <= 2) y - 1 else y;
        const era = @divFloor(yy, 400);
        const yoe = yy - era * 400;
        const doy = @divFloor(153 * (if (mo > 2) mo - 3 else mo + 9) + 2, 5) + d - 1;
        const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
        const days = era * 146097 + doe - 719468;
        var ms: i64 = 0;
        if (text.len > 20 and text[19] == '.') {
            var i: usize = 20;
            var scale: i64 = 100;
            while (i < text.len and text[i] >= '0' and text[i] <= '9' and scale > 0) : (i += 1) {
                ms += @as(i64, text[i] - '0') * scale;
                scale = @divFloor(scale, 10);
            }
        }
        return ((days * 24 + h) * 60 + mi) * 60_000 + sec * 1000 + ms;
    }

    /// A full is DESTRUCTIVE: its first chunk deletes the baseline, and what a later chunk loses is not
    /// in the CDC suffix (a stable row created before the cut). A replacement that is not a fence
    /// therefore leaves a durable incomplete state BEFORE its first full chunk — the anchor cleared,
    /// the owed record written, in one transaction. A failure then reads as what it is (unseeded,
    /// owed): the next poll seeds again, and the retry is a fence's retry, with every proof. Called
    /// once the full's object is in hand, so a chain pruned under us changes nothing. Deltas are not
    /// destructive (version-guarded upserts, idempotent under a retry) and write nothing.
    fn oweReplacement(self: *SyncClient, a: std.mem.Allocator, st: *TableState, table: []const u8, tenant: []const u8, own_stream: []const u8, shared_stream: []const u8, owed: *bool) !void {
        if (owed.*) return;
        const Owe = struct {
            a: std.mem.Allocator,
            table: []const u8,
            tenant: []const u8,
            fn apply(cx: @This(), s_: *storage.Storage) !void {
                _ = try s_.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = cx.table }, .{ .text = cx.tenant } });
                _ = try s_.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant) VALUES (?, ?) ON CONFLICT (tbl, tenant) DO NOTHING", &.{ .{ .text = cx.table }, .{ .text = cx.tenant } });
                _ = try s_.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = cx.table }}); // it is replaced: no frontier of its own
            }
        };
        try self.st.transaction(Owe{ .a = a, .table = table, .tenant = tenant }, Owe.apply);
        st.frontiers.clearRetainingCapacity();
        var k: usize = 0;
        while (k < st.anchors.items.len) {
            const s_ = st.anchors.items[k].stream;
            if (std.mem.eql(u8, s_, own_stream) or (shared_stream.len > 0 and std.mem.eql(u8, s_, shared_stream))) _ = st.anchors.orderedRemove(k) else k += 1;
        }
        owed.* = true;
    }

    /// A table left untouched by a fence, with the route whose events it already holds.
    const Untouched = struct { table: []const u8, stream: []const u8 };
    /// A (table, tenant) pair of a fence.
    const PairKey = struct { table: []const u8, tenant: []const u8 };
    /// A route, the cut a chain was taken at on it and the incarnation the cut was taken on.
    const FenceRoute = struct { stream: []const u8, cut: i64, created: []const u8 };
    /// A participant whose completion proof failed when the last one committed.
    const Lapsed = struct { table: []const u8, tenant: []const u8, stream: []const u8, cut: i64 };
    const JointMode = enum { none, more, clean, lapsed };
    /// A pair the joint fence replaces together with the fenced one: not seeded, with a chain the hub's streams still
    /// prove. `shared_cut` is null when its chain has no shared route.
    const Joiner = struct { table: []const u8, tenant: []const u8, own_stream: []const u8, own_cut: i64, shared_stream: []const u8, shared_cut: ?i64 };
    const FenceScope = struct { untouched: []const Untouched = &.{}, unseeded: []const PairKey = &.{}, refused: ?[]const u8 = null };

    /// The fence's scope rule (the recovery model's §3, R3): which OTHER pairs ride any of
    /// `streams`, and can they stay untouched? A rewind replays a stream's events to every
    /// pair on it; each table other than the fenced one keeps its rows and gets an applied
    /// frontier (`Frontier`) at the route's current position, so replay skips what it holds.
    /// That needs its coverage to be KNOWN, and its rows to be its own:
    ///   * a table with no anchor has no certified coverage: refused;
    ///   * another tenant of the SAME table shares the fenced pair's open-tenant rows,
    ///     which the fence replaces: refused.
    /// An empty name matches nothing; on-demand tables ride no tail.
    fn fenceScope(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8, streams: []const []const u8) !FenceScope {
        var out: std.ArrayList(Untouched) = .empty;
        var open: std.ArrayList(PairKey) = .empty;
        for (self.followed) |t| {
            if (self.isOnDemand(t)) continue;
            const st = self.states.get(t) orelse continue;
            for (self.tenantsFor(st)) |tn| {
                if (std.mem.eql(u8, t, table) and std.mem.eql(u8, tn, tenant)) continue;
                const own = try self.routeFor(a, tn);
                for (streams) |s_| {
                    if (s_.len == 0) continue;
                    const rides = std.mem.eql(u8, own, s_) or (if (st.shared_route) |sr| std.mem.eql(u8, sr, s_) else false);
                    if (!rides) continue;
                    if (std.mem.eql(u8, t, table)) {
                        return .{ .refused = try std.fmt.allocPrint(a, "another tenant of {s} rides {s}, and its open-tenant rows are the fenced pair's too", .{ t, s_ }) };
                    }
                    const seeded = try self.st.query(a, "SELECT 1 FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = t }, .{ .text = tn } });
                    if (seeded.len == 0) {
                        // Its coverage is unknown, so it cannot stay untouched: it is replaced WITH the fenced pair if its
                        // own chain can be (`resolveJoiners`), and the fence is refused, as it always was, if not.
                        var seen = false;
                        for (open.items) |u| if (std.mem.eql(u8, u.table, t) and std.mem.eql(u8, u.tenant, tn)) {
                            seen = true;
                        };
                        if (!seen) try open.append(a, .{ .table = t, .tenant = tn });
                        continue;
                    }
                    var dup = false;
                    for (out.items) |u| if (std.mem.eql(u8, u.table, t) and std.mem.eql(u8, u.stream, s_)) {
                        dup = true;
                    };
                    if (!dup) try out.append(a, .{ .table = t, .stream = s_ });
                }
            }
        }
        return .{ .untouched = out.items, .unseeded = open.items };
    }

    /// Can `pair`, which is not seeded, be replaced together with a fenced one? Its chain is read from the HUB and proven
    /// as any chain is (same incarnation, the event after its cut still retained, on its own route and on the shared one),
    /// and every object of its plan is there now: a joint fence moves the cursors for it and parks the routes until it
    /// is done, so it is never promised on a chain that cannot be applied. A promise of a replacement is not coverage.
    /// Strings from `a`.
    const JoinResult = union(enum) { ok: Joiner, no: []const u8 };

    fn jointCandidate(self: *SyncClient, a: std.mem.Allocator, pair: PairKey) !JoinResult {
        const st = self.states.get(pair.table) orelse return .{ .no = "it is not followed" };
        const key = try std.fmt.allocPrint(a, "{s}.{s}", .{ pair.tenant, pair.table });
        const man_bytes = (transport.Transport.kvGetIn(self.t.js, a, self.kv_generations, key) catch return .{ .no = "the hub's chain manifest is unreadable" }) orelse return .{ .no = "the hub holds no chain for it" };
        const man = (std.json.parseFromSlice(Value, a, man_bytes, .{}) catch return .{ .no = "its manifest is unreadable" }).value;
        if (man != .object) return .{ .no = "its manifest is unreadable" };
        const man_epoch: i64 = if (man.object.get("seed_epoch")) |v| (if (v == .integer) v.integer else 0) else 0;
        if (man_epoch < st.seed_epoch) return .{ .no = try std.fmt.allocPrint(a, "its chain predates its re-seed (epoch {d} < {d})", .{ man_epoch, st.seed_epoch }) };
        const own_stream = if (man.object.get("cdc_stream")) |v| (if (v == .string) v.string else "") else "";
        const created = if (man.object.get("cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
        const own_cut: i64 = if (man.object.get("cutoff_seq")) |v| (if (v == .integer) v.integer else -1) else -1;
        if (own_stream.len == 0 or own_cut < 0) return .{ .no = "its chain names no cut on a route" };
        const own = self.streamFacts(own_stream) catch return .{ .no = try std.fmt.allocPrint(a, "{s} cannot be read", .{own_stream}) };
        if (created.len == 0 or own.created.len == 0 or !std.mem.eql(u8, created, own.created)) return .{ .no = try std.fmt.allocPrint(a, "its cut on {s} was taken on another incarnation of the stream, or one that cannot be told", .{own_stream}) };
        if (own_cut + 1 < @as(i64, @intCast(own.first_seq))) return .{ .no = try std.fmt.allocPrint(a, "{s} no longer holds the events after its cut {d}", .{ own_stream, own_cut }) };
        if (self.cutRewritten(a, own_stream, own_cut, @intCast(own.first_seq), manText(man, "cutoff_id"))) return .{ .no = try std.fmt.allocPrint(a, "{s} holds another message at its cut {d}", .{ own_stream, own_cut }) };
        var shared_stream: []const u8 = "";
        var shared_cut: ?i64 = null;
        if (man.object.get("shared_cutoff_seq")) |sv| if (sv == .integer and sv.integer >= 0) {
            shared_stream = if (man.object.get("shared_cdc_stream")) |v| (if (v == .string) v.string else "") else "";
            const screated = if (man.object.get("shared_cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
            const sf = self.streamFacts(shared_stream) catch return .{ .no = try std.fmt.allocPrint(a, "{s} cannot be read", .{shared_stream}) };
            if (shared_stream.len == 0 or screated.len == 0 or sf.created.len == 0 or !std.mem.eql(u8, screated, sf.created)) return .{ .no = try std.fmt.allocPrint(a, "its shared cut on {s} cannot be proven replayable", .{shared_stream}) };
            if (sv.integer + 1 < @as(i64, @intCast(sf.first_seq))) return .{ .no = try std.fmt.allocPrint(a, "{s} no longer holds the events after its shared cut {d}", .{ shared_stream, sv.integer }) };
            if (self.cutRewritten(a, shared_stream, sv.integer, @intCast(sf.first_seq), manText(man, "shared_cutoff_id"))) return .{ .no = try std.fmt.allocPrint(a, "{s} holds another message at its shared cut {d}", .{ shared_stream, sv.integer }) };
            shared_cut = sv.integer;
        };
        const plan = core.planFromManifest(a, man, null) catch return .{ .no = "its plan cannot be read" };
        const bucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.gen_bucket_prefix, pair.tenant });
        for (plan.array.items) |step| {
            const name = if (step == .object) (if (step.object.get("name")) |v| (if (v == .string) v.string else "") else "") else "";
            _ = transport.ObjectPull.sizeIn(self.t.js, a, bucket, name) catch return .{ .no = try std.fmt.allocPrint(a, "its chain object {s} is not in {s}", .{ name, bucket }) };
        }
        return .{ .ok = .{ .table = pair.table, .tenant = pair.tenant, .own_stream = own_stream, .own_cut = own_cut, .shared_stream = shared_stream, .shared_cut = shared_cut } };
    }

    /// The unseeded pairs a scope found, as participants of the fence: appended to `joiners`, or the reason one of them
    /// cannot take part (the fence is then refused, in the old words).
    fn resolveJoiners(self: *SyncClient, a: std.mem.Allocator, unseeded: []const PairKey, stream: []const u8, joiners: *std.ArrayList(Joiner)) !?[]const u8 {
        for (unseeded) |u| {
            var have = false;
            for (joiners.items) |j| if (std.mem.eql(u8, j.table, u.table) and std.mem.eql(u8, j.tenant, u.tenant)) {
                have = true;
            };
            if (have) continue;
            switch (try self.jointCandidate(a, u)) {
                .ok => |j| try joiners.append(a, j),
                .no => |why| return try std.fmt.allocPrint(a, "{s} is not seeded, so its coverage on {s} is unknown, and it cannot be replaced with this table: {s}", .{ u.table, stream, why }),
            }
        }
        return null;
    }

    /// The owed record of the pair says it belongs to a joint fence.
    fn jointFlag(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8) !bool {
        const rows = try self.st.query(a, "SELECT joint FROM _zbz_fence WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } });
        return rows.len > 0 and rows[0][0] == .integer and rows[0][0].integer == 1;
    }

    /// The other participants of a joint fence still owed.
    fn jointOwedOthers(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8) !usize {
        const rows = try self.st.query(a, "SELECT count(*) FROM _zbz_fence WHERE joint = 1 AND NOT (tbl = ? AND tenant = ?)", &.{ .{ .text = table }, .{ .text = tenant } });
        return if (rows.len > 0 and rows[0][0] == .integer) @intCast(rows[0][0].integer) else 0;
    }

    /// The participants that committed earlier (rows of `_zbz_joint_done`, so they survive a restart), proven again on fresh
    /// facts: the same incarnation, and the event after each cut still retained. Those that fail, once each.
    fn jointLapsed(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8) ![]const Lapsed {
        const rows = try self.st.query(a, "SELECT tbl, tenant, stream, cut, created FROM _zbz_joint_done WHERE NOT (tbl = ? AND tenant = ?)", &.{ .{ .text = table }, .{ .text = tenant } });
        var out: std.ArrayList(Lapsed) = .empty;
        for (rows) |r| {
            if (r[0] != .text or r[1] != .text or r[2] != .text or r[3] != .integer or r[4] != .text) continue;
            var seen = false;
            for (out.items) |l| if (std.mem.eql(u8, l.table, r[0].text) and std.mem.eql(u8, l.tenant, r[1].text)) {
                seen = true;
            };
            if (seen) continue;
            _ = self.pass_streams.remove(r[2].text);
            const ok_route = if (self.streamFacts(r[2].text)) |f|
                std.mem.eql(u8, f.created, r[4].text) and @as(i64, @intCast(f.first_seq)) <= r[3].integer + 1
            else |_|
                false;
            if (!ok_route) try out.append(a, .{ .table = r[0].text, .tenant = r[1].text, .stream = r[2].text, .cut = r[3].integer });
        }
        return out.items;
    }

    /// The commit's transaction has run: memory says what it made durable. A clean end of the group opens its routes; a
    /// lapsed participant (already owed again in that transaction) loses its in-memory gates and the routes stay parked.
    fn jointAfterCommit(self: *SyncClient, mode: JointMode, lapsed: []const Lapsed) void {
        switch (mode) {
            .none, .more => {},
            .clean => {
                self.joint_parked.clearRetainingCapacity();
                log.info("joint fence complete — its routes are open again", .{});
            },
            .lapsed => for (lapsed) |l| {
                if (self.states.getPtr(l.table)) |ds| {
                    ds.frontiers.clearRetainingCapacity();
                    ds.anchors.clearRetainingCapacity();
                }
                self.reseed_pending = true;
                log.warn("{s}: joint fence not released — {s} no longer holds the events after its cut {d} on the incarnation the chain was cut on; it is owed again and the routes stay parked until it is replaced (recovery incomplete)", .{ l.table, l.stream, l.cut });
            },
        }
    }

    /// A private full also replaces the open rows. If the old open-only scope
    /// owes a replacement, carry that obligation into the scope that can now
    /// discharge it. An earlier joint completion must be proven on the new chain.
    fn moveOpenFence(self: *SyncClient, a: std.mem.Allocator, tenant: []const u8) !void {
        const rows = try self.st.query(a,
            "SELECT tbl, MAX(joint) FROM (SELECT tbl, joint FROM _zbz_fence WHERE tenant = ? UNION ALL SELECT tbl, 1 FROM _zbz_joint_done WHERE tenant = ?) AS debts GROUP BY tbl",
            &.{ .{ .text = self.open_tenant }, .{ .text = self.open_tenant } });
        const Move = struct {
            a: std.mem.Allocator,
            tbl: storage.Value,
            old: storage.Value,
            new: storage.Value,
            joint: storage.Value,
            fn apply(cx: @This(), st: *storage.Storage) !void {
                _ = try st.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant, joint) VALUES (?, ?, ?) ON CONFLICT (tbl, tenant) DO UPDATE SET joint = CASE WHEN excluded.joint = 1 THEN 1 ELSE _zbz_fence.joint END", &.{ cx.tbl, cx.new, cx.joint });
                _ = try st.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant IN (?, ?)", &.{ cx.tbl, cx.old, cx.new });
                _ = try st.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{cx.tbl});
                _ = try st.query(cx.a, "DELETE FROM _zbz_joint_done WHERE tbl = ? AND tenant = ?", &.{ cx.tbl, cx.old });
                _ = try st.query(cx.a, "DELETE FROM _zbz_fence WHERE tbl = ? AND tenant = ?", &.{ cx.tbl, cx.old });
            }
        };
        for (rows) |row| {
            const st = self.states.getPtr(row[0].text) orelse continue;
            if (st.tenant_col == null) continue;
            try self.st.transaction(Move{ .a = a, .tbl = row[0], .joint = row[1], .old = .{ .text = self.open_tenant }, .new = .{ .text = tenant } }, Move.apply);
            st.frontiers.clearRetainingCapacity();
            st.anchors.clearRetainingCapacity();
        }
    }

    /// Once per process, before any consumer opens or any chain is applied: the joint fences a previous run left unfinished
    /// park their routes again, from the durable owed records (`joint`). Without this a restart would open the tails under
    /// participants still to be replaced. A read that fails is an error (nothing opens), never "no group".
    fn ensureJointRestored(self: *SyncClient) !void {
        if (self.joint_restored) return;
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const a = qa.allocator();
        if (self.firstPrivateScope()) |scope| try self.moveOpenFence(a, scope[0]);
        const rows = try self.st.query(a, "SELECT tbl, tenant FROM _zbz_fence WHERE joint = 1", &.{});
        var n: usize = 0;
        for (rows) |r| {
            if (r[0] != .text or r[1] != .text) continue;
            const st = self.states.get(r[0].text) orelse continue;
            const own = try self.routeFor(a, r[1].text);
            try self.joint_parked.put(self.aa(), try self.aa().dupe(u8, own), {});
            if (st.shared_route) |sr| try self.joint_parked.put(self.aa(), try self.aa().dupe(u8, sr), {});
            n += 1;
        }
        self.joint_restored = true;
        if (n > 0) log.warn("joint fence unfinished: {d} participant(s) still owed — their routes stay parked until all have been replaced", .{n});
    }

    /// §10fn: the routes of a table under the current membership. Client arena.
    /// §10hj: an on-demand table — schema yes, seed and tail no.
    fn isOnDemand(self: *SyncClient, table: []const u8) bool {
        for (self.opts.ondemand) |t| if (std.mem.eql(u8, t, table)) return true;
        return false;
    }

    fn routesFor(self: *SyncClient, tenant_col: ?[]const u8) ![]const []const u8 {
        const ca = self.aa();
        if (tenant_col == null) return try ca.dupe([]const u8, &.{self.cdc_public});
        var routes: std.ArrayList([]const u8) = .empty;
        for (self.tenants) |t| try routes.append(ca, try self.routeFor(ca, t));
        return routes.items;
    }

    /// The table is tenant-scoped and the client follows several tenants: a full
    /// chain of one tenant may only clear THAT tenant's rows, and its rows go in as
    /// upserts (the open rows it carries are already there from a sibling's chain).
    fn multiTenant(self: *SyncClient, st: TableState) bool {
        return st.tenant_col != null and self.tenantsFor(st).len > 1;
    }

    // ─── step 1: schemas → local DDL, existence from the DATABASE (finding 9) ─

    /// The outcome of one table's migration — what `syncSchemas` logs and what the
    /// unit test asserts.
    pub const Migration = enum { created, unchanged, altered, rebuilt, rekeyed, emptied };

    /// Bring one replica table in line with its published descriptor, deciding from
    /// the DATABASE (finding 9: `PRAGMA table_info`, `sqlite_master`), never from
    /// memory. The port of the TS shell's `applySchema` decision path, with the
    /// planner already in `core` (fixture-pinned): first sight → create; column
    /// diff (rename-aware) → ALTER; an FK change, or an ALTER SQLite refuses →
    /// rebuild copying the common columns; the `_view` dropped before and recreated
    /// after; indexes synced on EVERY path, because an index added upstream changes
    /// no column and lands on the "unchanged" path (the TS shell's ⚠️).
    ///
    /// Touches only `st`, so it is testable against a scratch SQLite with no NATS.
    /// (§10bi — the "increment 2" this file promised in §10v.)
    pub fn migrateTable(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, val: Value) !Migration {
        // Schema surgery ahead (possibly): cached statements referencing this
        // table would fail forever after a rebuild — clear first, cheap certainty.
        st.clearStmtCache();
        // ⚠️ Never `.?` into a descriptor. A suspension (`{"table":…,"suspended":…}`,
        // §5) has no columns, and a host behind the C ABI cannot catch a Zig panic —
        // measured 2026-08-29: a refused table's 97-byte suspension reached this
        // function and took a Python process down. Unusable → an error the caller
        // logs and skips; the replica keeps what it has.
        const cols_v = (try descriptorColumns(a, val, st.engine)) orelse return error.SchemaUnusable;
        const pk = try jsonStrList(a, val.object.get("pk_columns"));
        var names: std.ArrayList([]const u8) = .empty;
        for (cols_v.array.items) |c| try names.append(a, c.object.get("name").?.string);
        const empty_arr = Value{ .array = std.json.Array.init(a) };
        // §10hh: a DuckDB replica carries NO foreign keys. DuckDB can neither defer a check
        // to COMMIT (PROTOCOL §4's rule for a batch) nor switch it off for a seed, and a
        // seed's chains are cut per table at different times — measured: a prices chain
        // still holding rows of a station the newer stations chain had tombstoned, the
        // whole seed refused, the tail then landing a day's rows on an empty table. The
        // rows converge to PostgreSQL's, which holds the constraint for everyone.
        const fks = if (st.engine == .duckdb) empty_arr else (val.object.get("foreign_keys") orelse empty_arr);
        const idx = val.object.get("indexes") orelse empty_arr;
        const renamed = val.object.get("renamed") orelse Value{ .object = .empty };

        // §10dj: a host killed between a rebuild's DROP and its RENAME leaves the rows
        // in `<table>__migrating` and no `<table>`: finish the rename, the rows are there.
        {
            const tmp = try std.fmt.allocPrint(a, "{s}__migrating", .{table});
            const tmp_info = try st.tableColumns(a, tmp);
            const real_info = try st.tableColumns(a, table);
            if (tmp_info.len > 0 and real_info.len == 0) {
                try execSql(st, a, try std.fmt.allocPrint(a, "ALTER TABLE \"{s}\" RENAME TO \"{s}\";", .{ tmp, table }));
                log.warn("{s}: a rebuild was interrupted before its rename — adopted {s}", .{ table, tmp });
            }
        }
        // FINDING 9: existence — and the existing columns — are the DATABASE's to answer.
        const info = try st.tableColumns(a, table);
        const existing: ?[]const []const u8 = if (info.len > 0) info else null;

        // §10dg: the shape this replica BUILT — its own record, not an introspection
        // (whose type text differs per engine). Key shape moved → re-key: the table
        // is rebuilt EMPTY (rows keyed the old way cannot be re-keyed in place, and
        // SQLite's INTEGER PRIMARY KEY refuses a uuid) and the caller re-seeds it.
        // A non-key type moved → a rebuild that keeps the rows (below).
        const key_now = try core.keyShape(a, pk, cols_v.array);
        const type_now = try core.typeShape(a, cols_v.array);
        try ensureShape(st);
        const shape_rows = try st.query(a, "SELECT key_shape, type_shape FROM _zbz_shape WHERE tbl = ?", &.{.{ .text = table }});
        const key_before: ?[]const u8 = if (shape_rows.len > 0 and shape_rows[0][0] == .text) shape_rows[0][0].text else null;
        const type_before: ?[]const u8 = if (shape_rows.len > 0 and shape_rows[0][1] == .text) shape_rows[0][1].text else null;
        // With no record (one lost to a kill) the
        // PHYSICAL pk column names decide — names only, never the engine's type text.
        const rekey = blk: {
            if (existing == null) break :blk false;
            if (key_before) |kb| break :blk !std.mem.eql(u8, kb, key_now);
            const phys = try st.tablePkColumns(a, table);
            if (phys.len == 0 or phys.len != pk.len) break :blk phys.len > 0;
            for (phys, 0..) |name, k| if (!std.mem.eql(u8, name, pk[k])) break :blk true;
            break :blk false;
        };
        const retyped = (try core.retypedColumns(a, if (rekey) null else type_before, cols_v.array)).array.items;

        var outcome: Migration = .unchanged;
        if (existing == null or rekey) {
            if (rekey) {
                // ⚠️ `key_before` is null on the very path this branch exists for: a
                // replica with no recorded shape — one from before the record, or one a
                // kill interrupted — where the PHYSICAL pk columns decided the re-key.
                // Unwrapping it aborted the whole client process (measured: rebuild_kill).
                log.warn("{s}: key shape changed ({s} -> {s}) — rebuilding EMPTY", .{ table, key_before orelse "no recorded shape; the physical key decided", key_now });
                try execSql(st, a, try std.fmt.allocPrint(a, "DROP VIEW IF EXISTS {s}_view;", .{table}));
                try execSql(st, a, "PRAGMA foreign_keys = OFF;");
            }
            const steps = try core.createTableSteps(a, table, cols_v.array, pk, fks.array, st.engine == .sqlite);
            for (steps.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
            if (rekey) {
                try execSql(st, a, "PRAGMA foreign_keys = ON;");
                const vsteps = try core.viewSteps(a, table, names.items);
                for (vsteps.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
            }
            outcome = if (rekey) .rekeyed else .created;
        } else {
            const diff = try core.diffColumns(a, existing, names.items, renamed);
            const renames = diff.object.get("renames").?.array.items;
            const added = diff.object.get("added").?.array.items;
            const removed = diff.object.get("removed").?.array.items;
            const fk_clauses = try core.fkClausesFor(a, fks.array);
            // §10fd: PostgreSQL keeps no CREATE TABLE text; an FK change is not detected there.
            const ddl: []const u8 = (try st.tableDdl(a, table)) orelse "";
            const fk_differs = if (st.engine == .postgres) false else try core.fkTextDiffers(a, ddl, fk_clauses);
            // §10fi: a table from before STRICT is rebuilt once, rows carried.
            const strict_missing = st.engine == .sqlite and core.strictMissing(ddl);
            if (strict_missing) log.warn("{s}: not a STRICT table — rebuilding, rows kept", .{table});
            const shape_changed = renames.len > 0 or added.len > 0 or removed.len > 0 or retyped.len > 0;

            if (shape_changed or fk_differs or strict_missing) {
                // The view goes FIRST (§1.17): DROP COLUMN re-validates every schema
                // object referencing the table, and a stale view kills the ALTER.
                try execSql(st, a, try std.fmt.allocPrint(a, "DROP VIEW IF EXISTS {s}_view;", .{table}));
                // And so do the indexes no longer published — SQLite refuses DROP
                // COLUMN on an indexed column, which sent a plain remove down the
                // rebuild path in the unit test before this line existed. Drops here,
                // creates after the shape settled (the plan below).
                const pre = try indexPlan(st, a, table, idx.array);
                for (pre.object.get("drops").?.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
                for (renames) |pair| {
                    try execSql(st, a, try std.fmt.allocPrint(a, "ALTER TABLE {s} RENAME COLUMN \"{s}\" TO \"{s}\";", .{ table, pair.array.items[0].string, pair.array.items[1].string }));
                }
                outcome = .altered;
                const altered = blk: {
                    for (removed) |n| execSql(st, a, try std.fmt.allocPrint(a, "ALTER TABLE {s} DROP COLUMN \"{s}\";", .{ table, n.string })) catch break :blk false;
                    for (added) |n| {
                        const ty = columnType(cols_v.array, n.string) orelse "TEXT";
                        // A constant default rides along (§10df): SQLite fills the existing
                        // rows with it, so PostgreSQL's old rows and ours converge.
                        const dflt: []const u8 = if (columnDefault(cols_v.array, n.string)) |d| try std.fmt.allocPrint(a, " DEFAULT {s}", .{d}) else "";
                        execSql(st, a, try std.fmt.allocPrint(a, "ALTER TABLE {s} ADD COLUMN \"{s}\" {s}{s};", .{ table, n.string, ty, dflt })) catch break :blk false;
                    }
                    // SQLite has no ALTER TABLE ADD/DROP CONSTRAINT: an FK change is a rebuild.
                    if (fk_differs or strict_missing) break :blk false;
                    // Nor ALTER COLUMN TYPE (§10dg): a re-typed column is a rebuild that
                    // copies the rows — affinity converts what converts.
                    if (retyped.len > 0) {
                        log.warn("{s}: {d} column(s) re-typed — rebuilding, rows kept", .{ table, retyped.len });
                        break :blk false;
                    }
                    break :blk true;
                };
                if (!altered) {
                    // Schema surgery on a consistent copy: with foreign_keys ON the DROP
                    // of a referenced parent is refused (measured: users, blocked by
                    // salaries' FK). Off for the surgery, on after — data is copied.
                    try execSql(st, a, "PRAGMA foreign_keys = OFF;");
                    const steps = try core.rebuildSteps(a, table, cols_v.array, pk, fks.array, existing.?, st.engine == .sqlite);
                    const carried = blk: {
                        for (steps.array.items) |stp| {
                            const sql = stp.object.get("sql").?.string;
                            execSql(st, a, sql) catch {
                                log.err("{s}: rows could not be carried through the rebuild ({s}) at: {s}", .{ table, st.errMsg(), sql });
                                break :blk false;
                            };
                        }
                        break :blk true;
                    };
                    if (!carried) {
                        // §10dg: a migration that cannot carry the rows degrades to a
                        // re-seed, never to a table stuck in its old shape — measured on
                        // a re-key: the parent stood empty (waiting for its full) while
                        // the child's copy hit its FOREIGN KEY. Empty now; the caller
                        // drops the watermark and the next full brings the rows back.
                        try execSql(st, a, try std.fmt.allocPrint(a, "DROP TABLE IF EXISTS \"{s}__migrating\";", .{table}));
                        const fresh = try core.createTableSteps(a, table, cols_v.array, pk, fks.array, st.engine == .sqlite);
                        for (fresh.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
                    }
                    try execSql(st, a, "PRAGMA foreign_keys = ON;");
                    outcome = if (carried) .rebuilt else .emptied;
                }
                const vsteps = try core.viewSteps(a, table, names.items);
                for (vsteps.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
            }
        }

        // Indexes on every path — after a rebuild, because the DROP took them along.
        const plan = try indexPlan(st, a, table, idx.array);
        for (plan.object.get("drops").?.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
        for (plan.object.get("creates").?.array.items) |stp| try execSql(st, a, stp.object.get("sql").?.string);
        // The shape record, on every path (§10dg) — including the first sight, so the
        // NEXT descriptor has something to be compared with.
        _ = try st.query(a, "INSERT INTO _zbz_shape (tbl, key_shape, type_shape) VALUES (?, ?, ?) ON CONFLICT(tbl) DO UPDATE SET key_shape = excluded.key_shape, type_shape = excluded.type_shape", &.{ .{ .text = table }, .{ .text = key_now }, .{ .text = type_now } });
        return outcome;
    }

    /// `core.indexSyncPlan` over what the database actually holds (finding 9 again).
    fn indexPlan(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, want: std.json.Array) !Value {
        const have = try st.indexNames(a, table);
        return core.indexSyncPlan(a, table, have, want);
    }

    /// The `sqlite.columns` array of a descriptor, or null for anything that is not a
    /// usable descriptor (a suspension, a non-object, a missing key).
    /// The descriptor's column block for this engine: `sqlite` (its types are SQLite's)
    /// or `pg` (PostgreSQL's own `format_type` spellings — usable in CREATE TABLE as
    /// they are, PostGIS and arrays included).
    fn descriptorColumns(a: std.mem.Allocator, val: Value, engine: storage.Engine) !?Value {
        if (val != .object) return null;
        const sq = val.object.get(if (engine == .sqlite) "sqlite" else "pg") orelse return null;
        if (sq != .object) return null;
        const cols = sq.object.get("columns") orelse return null;
        if (cols != .array) return null;
        if (engine != .duckdb) return cols;
        // §10fl: DuckDB reads PostgreSQL's type names for most types; the few it
        // does not are mapped here on a copy of the column list.
        var out = std.json.Array.init(a);
        for (cols.array.items) |c| {
            if (c != .object) {
                try out.append(c);
                continue;
            }
            var copy = try c.object.clone(a);
            if (c.object.get("type")) |t| if (t == .string) try copy.put(a, "type", .{ .string = try duckdbType(a, t.string) });
            try out.append(.{ .object = copy });
        }
        return .{ .array = out };
    }

    /// §10fl: a PostgreSQL type (format_type's spelling) as DuckDB's. Most names
    /// are DuckDB's too (integer, bigint, boolean, text, uuid, timestamp with time
    /// zone, double precision, text[]); the rest: bytes and PostGIS as BLOB, pgvector
    /// as a fixed FLOAT array (sparsevec as the wire's BLOB), json as JSON, a
    /// numeric with a modifier as the same DECIMAL, one without as DECIMAL(38,10)
    /// (DuckDB has no unbounded decimal), bit as BIT.
    pub fn duckdbType(a: std.mem.Allocator, pg: []const u8) ![]const u8 {
        const bare = if (std.mem.findScalar(u8, pg, '(')) |i| pg[0..i] else pg;
        const mod: ?[]const u8 = if (std.mem.findScalar(u8, pg, '(')) |i| pg[i + 1 .. (std.mem.findScalarLast(u8, pg, ')') orelse pg.len)] else null;
        if (std.mem.eql(u8, bare, "bytea") or std.mem.eql(u8, bare, "geometry") or std.mem.eql(u8, bare, "geography") or std.mem.eql(u8, bare, "sparsevec")) return "BLOB";
        if (std.mem.eql(u8, bare, "vector") or std.mem.eql(u8, bare, "halfvec")) return if (mod) |m| try std.fmt.allocPrint(a, "FLOAT[{s}]", .{m}) else "FLOAT[]";
        if (std.mem.eql(u8, bare, "json") or std.mem.eql(u8, bare, "jsonb")) return "JSON";
        if (std.mem.eql(u8, bare, "numeric") or std.mem.eql(u8, bare, "decimal")) return if (mod) |m| try std.fmt.allocPrint(a, "DECIMAL({s})", .{m}) else "DECIMAL(38,10)";
        if (std.mem.eql(u8, bare, "bit") or std.mem.eql(u8, bare, "bit varying")) return "BIT";
        if (std.mem.eql(u8, bare, "tsvector") or std.mem.eql(u8, bare, "xml")) return "TEXT";
        return pg;
    }

    /// §10fe: the PostGIS columns named by the descriptor's `pg` block.
    fn geomColsOf(a: std.mem.Allocator, val: Value) ![]const []const u8 {
        var out: std.ArrayList([]const u8) = .empty;
        const pg = if (val == .object) (val.object.get("pg") orelse Value.null) else Value.null;
        if (pg != .object) return out.items;
        const cols = pg.object.get("columns") orelse return out.items;
        if (cols != .array) return out.items;
        for (cols.array.items) |c| {
            if (c != .object) continue;
            const n = c.object.get("name") orelse continue;
            const t = c.object.get("type") orelse continue;
            if (n == .string and t == .string and (std.mem.startsWith(u8, t.string, "geometry") or std.mem.startsWith(u8, t.string, "geography"))) try out.append(a, n.string);
        }
        return out.items;
    }

    /// §10fg: the pgvector and bit(n) columns named by the descriptor's `pg` block,
    /// with a bit(n)'s declared length. `bit varying` is not one: it travels as text.
    fn vecColsOf(a: std.mem.Allocator, val: Value) ![]const VecCol {
        var out: std.ArrayList(VecCol) = .empty;
        const pg = if (val == .object) (val.object.get("pg") orelse Value.null) else Value.null;
        if (pg != .object) return out.items;
        const cols = pg.object.get("columns") orelse return out.items;
        if (cols != .array) return out.items;
        for (cols.array.items) |c| {
            if (c != .object) continue;
            const n = c.object.get("name") orelse continue;
            const t = c.object.get("type") orelse continue;
            if (n != .string or t != .string) continue;
            const ty = t.string;
            const bare = if (std.mem.findScalar(u8, ty, '(')) |i| ty[0..i] else ty;
            const kind: core.VecKind = if (std.mem.eql(u8, bare, "vector")) .vector else if (std.mem.eql(u8, bare, "halfvec")) .halfvec else if (std.mem.eql(u8, bare, "sparsevec")) .sparsevec else if (std.mem.eql(u8, bare, "bit")) .bit else continue;
            var bits: u32 = 0;
            if (kind == .bit) if (std.mem.findScalar(u8, ty, '(')) |i| {
                const close = std.mem.findScalar(u8, ty, ')') orelse ty.len;
                bits = std.fmt.parseInt(u32, ty[i + 1 .. close], 10) catch 0;
            };
            try out.append(a, .{ .name = n.string, .kind = kind, .bits = bits });
        }
        return out.items;
    }

    fn dupeVecCols(a: std.mem.Allocator, src: []const VecCol) ![]const VecCol {
        const out = try a.alloc(VecCol, src.len);
        for (src, 0..) |v, i| out[i] = .{ .name = try a.dupe(u8, v.name), .kind = v.kind, .bits = v.bits };
        return out;
    }

    /// §10fd: the array columns named by the descriptor's `pg` block (`type` ending in `[]`).
    fn arrayColsOf(a: std.mem.Allocator, val: Value) ![]const []const u8 {
        var out: std.ArrayList([]const u8) = .empty;
        const pg = if (val == .object) (val.object.get("pg") orelse Value.null) else Value.null;
        if (pg != .object) return out.items;
        const cols = pg.object.get("columns") orelse return out.items;
        if (cols != .array) return out.items;
        for (cols.array.items) |c| {
            if (c != .object) continue;
            const n = c.object.get("name") orelse continue;
            const t = c.object.get("type") orelse continue;
            if (n == .string and t == .string and std.mem.endsWith(u8, t.string, "[]")) try out.append(a, n.string);
        }
        return out.items;
    }

    /// §10fd: on a PostgreSQL replica, the array columns of a row object become the
    /// literal — in place, on the copy the caller holds. §10fg: and the pgvector
    /// columns' bytes (the `$bin` marker) become pgvector's text form.
    fn pgArrayFixup(self: *SyncClient, a: std.mem.Allocator, st: TableState, data: *Value) !void {
        if ((self.st.engine != .postgres and self.st.engine != .duckdb) or data.* != .object) return;
        if (self.st.engine == .postgres) for (st.array_cols) |col| {
            const v = data.object.get(col) orelse continue;
            const lit: []const u8 = switch (v) {
                .string => |txt| try jsonArrayToLiteral(a, txt),
                .array => |arr| try core.pgArrayLiteral(a, arr),
                else => continue,
            };
            try data.object.put(a, col, .{ .string = lit });
        };
        for (st.vec_cols) |vc| {
            if (self.st.engine == .duckdb and vc.kind == .sparsevec) continue;
            const v = data.object.get(vc.name) orelse continue;
            const bytes = try binOf(a, v) orelse continue;
            try data.object.put(a, vc.name, .{ .string = try core.vecLiteral(a, vc.kind, bytes, vc.bits) });
        }
    }

    fn columnDefault(cols: std.json.Array, name: []const u8) ?[]const u8 {
        for (cols.items) |c| {
            if (c != .object) continue;
            const n = c.object.get("name") orelse continue;
            if (n != .string or !std.mem.eql(u8, n.string, name)) continue;
            const d = c.object.get("default") orelse return null;
            return if (d == .string and d.string.len > 0) d.string else null;
        }
        return null;
    }

    fn columnType(cols: std.json.Array, name: []const u8) ?[]const u8 {
        for (cols.items) |c| {
            if (std.mem.eql(u8, c.object.get("name").?.string, name)) {
                return if (c.object.get("type")) |t| (if (t == .string) t.string else null) else null;
            }
        }
        return null;
    }

    fn execSql(st: *storage.Storage, a: std.mem.Allocator, sql: []const u8) !void {
        // §10fd: a rebuild drops a table other tables may reference; PostgreSQL wants
        // that said (SQLite has the FK pragma off for the duration instead).
        if ((st.engine == .postgres or st.engine == .duckdb) and std.mem.startsWith(u8, sql, "DROP TABLE IF EXISTS ") and std.mem.find(u8, sql, "CASCADE") == null) {
            const body = std.mem.trimEnd(u8, sql, "; ");
            _ = try st.query(a, try std.fmt.allocPrint(a, "{s} CASCADE;", .{body}), &.{});
            return;
        }
        _ = try st.query(a, sql, &.{});
    }

    /// Every table's descriptor from KV through `migrateTable`, then the in-memory
    /// state (pk, columns, route…) refreshed only when it changed — this runs on
    /// every `syncOnce`, and the client-lifetime arena must not grow on a no-op.
    pub fn syncSchemas(self: *SyncClient) !void {
        var sa = std.heap.ArenaAllocator.init(self.a);
        defer sa.deinit();
        const a = sa.allocator();
        if (self.opts.follow_all) try self.refreshFollowed(a);
        // The stream's identity beside its position (§10bm's third shape, made exact): a
        // position is only meaningful on the stream it was taken on, and `stored >
        // last_seq` can only notice a restart while the new stream is still shorter
        // than the old position.
        //
        // Created BEFORE the first descriptor: `applyDescriptor` loads the table's anchors and
        // frontiers from these on its first sight of the table, and the frontier load fails
        // closed — on a fresh replica it read `_zbz_frontier` before it existed and the very
        // first sync answered PrepareFailed ("no such table: _zbz_frontier").
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_stream_seq (stream TEXT PRIMARY KEY, last_seq INTEGER NOT NULL, created TEXT, born_empty INTEGER)");
        // A replica made before `born_empty` (core.streamHasGap): the column is added; refused, harmlessly, on one that has it.
        execDdl(&self.st, "ALTER TABLE _zbz_stream_seq ADD COLUMN born_empty INTEGER") catch {};
        // The `Nats-Msg-Id` of the message at the position, when the position came from applying it (null
        // when it came from a cut or a delta). The gap rule fetches the message at the position and
        // compares: NATS that lost its last writes (a power loss before its fsync) hands their sequence
        // numbers to new messages, and a client trusting the number skips them (nats_power_loss.py).
        execDdl(&self.st, "ALTER TABLE _zbz_stream_seq ADD COLUMN last_id TEXT") catch {};
        try self.ensureGenerations();
        for (self.followed) |table| {
            const bytes = (try self.t.kvGet(a, self.kv_schemas, table)) orelse {
                log.info("schema missing for {s}", .{table});
                continue;
            };
            const val = (try std.json.parseFromSlice(Value, a, bytes, .{})).value;
            try self.applyDescriptor(a, table, val);
        }
        try ensureInbox(&self.st);
        try ensureShape(&self.st);
        // A schema that just moved may be what a held event was waiting for.
        self.retryHeld(null, null);
    }

    /// §10fn: the watermark table, keyed by (table, tenant) — one chain per tenant of
    /// a tenant-scoped table, the open tenant for a public one. A replica in another
    /// layout is not carried over: it is recreated.
    fn ensureGenerations(self: *SyncClient) !void {
        // §10jc: the seed gate's anchor (`anchor_stream`, `anchor_seq`), persisted with the
        // watermark it belongs to. Kept in memory only, it died with the process: a client
        // killed after a re-seed and before its tail passed the chain's cutoff re-applied,
        // on relaunch, events the chain already carried in newer versions. §10lw:
        // `shared_seq`, the chain's cut on CDC_PUBLIC for a tenant table — what the seed
        // proved on the shared route its open-tenant rows ride; NULL: nothing proved there.
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_generations (tbl TEXT NOT NULL, tenant TEXT NOT NULL DEFAULT '', watermark TEXT, cutoff_lsn INTEGER, seed_epoch INTEGER NOT NULL DEFAULT 0, anchor_stream TEXT, anchor_seq INTEGER, shared_seq INTEGER, PRIMARY KEY (tbl, tenant))");
        // The ids of the messages at the two cuts (the manifest's `cutoff_id`, `shared_cutoff_id`): a position
        // taken from a cut has applied no message, and is checked against these (`storedId`).
        execDdl(&self.st, "ALTER TABLE _zbz_generations ADD COLUMN anchor_id TEXT") catch {};
        execDdl(&self.st, "ALTER TABLE _zbz_generations ADD COLUMN shared_id TEXT") catch {};
        // A fence between its PREPARE and its anchor's commit (the recovery model's §3):
        // a row here makes the next attempt a fence too, VERIFY and every route's proof
        // included — after PREPARE the cursor sits AT the cut, so "the full predates the
        // cursor" no longer says so. Written in PREPARE, deleted with the anchor.
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_fence (tbl TEXT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (tbl, tenant))");
        // `joint`: the owed record belongs to a joint fence (several pairs replaced together). With `_zbz_joint_done`, the
        // proofs of the participants that already committed, it is the group, durably (NOTES "The joint fence").
        execDdl(&self.st, "ALTER TABLE _zbz_fence ADD COLUMN joint INTEGER") catch {};
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_joint_done (tbl TEXT NOT NULL, tenant TEXT NOT NULL, stream TEXT NOT NULL, cut INTEGER NOT NULL, created TEXT NOT NULL, PRIMARY KEY (tbl, tenant, stream))");
        // The applied frontiers (see `Frontier`): one row per table and route, with the
        // identity (`created`) of the stream the sequence was taken on. Written in a fence's
        // PREPARE for every table it leaves untouched, deleted when the route's position
        // passes it, when the stream restarts, or when the table is replaced by a full.
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_frontier (tbl TEXT NOT NULL, stream TEXT NOT NULL, created TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (tbl, stream))");
    }

    /// The descriptor with only the foreign keys towards tables this replica holds: with a parent it does not follow,
    /// SQLite refuses every row that names one ("no such table"), and an app from before the migration stopped following
    /// its own table. PostgreSQL holds the constraint for everyone. zb-client-ts: `applySchema`.
    fn withHeldParents(self: *SyncClient, a: std.mem.Allocator, val: Value) !Value {
        if (val != .object) return val;
        const fks = val.object.get("foreign_keys") orelse return val;
        if (fks != .array) return val;
        var kept = std.json.Array.init(a);
        for (fks.array.items) |fk| {
            const parent = if (fk == .object) fk.object.get("references") orelse continue else continue;
            if (parent == .string and self.follows(parent.string)) try kept.append(fk);
        }
        if (kept.items.len == fks.array.items.len) return val;
        var out = try val.object.clone(a);
        try out.put(a, "foreign_keys", .{ .array = kept });
        return .{ .object = out };
    }

    /// One descriptor onto one table: migrate the physical table and refresh the
    /// TableState — or, on a tombstone, drop the local table (the TS `dropLocalTable`).
    /// Shared by `syncSchemas` (every table, on sync) and `drainSchemaWatch` (whatever
    /// moved, on poll).
    fn applyDescriptor(self: *SyncClient, a: std.mem.Allocator, table: []const u8, published: Value) !void {
        const val = try self.withHeldParents(a, published);
        const outcome = migrateTable(&self.st, a, table, val) catch |err| switch (err) {
            error.SchemaUnusable => {
                // Suspended (no primary key, or unrouted — §5) or malformed: the
                // table stays as it is locally, and stays out of `states` if it was
                // never usable, so no CDC event is applied against a missing table.
                const why = if (val == .object) (val.object.get("suspended") orelse Value{ .null = {} }) else Value{ .null = {} };
                log.warn("{s}: schema unusable ({s}) — skipped", .{ table, if (why == .string) why.string else "no columns" });
                // Dropped upstream: whatever was held for it will never find a parent.
                const dropped = if (val == .object) (val.object.get("dropped") orelse Value{ .null = {} }) else Value{ .null = {} };
                if (dropped == .bool and dropped.bool) try self.dropLocalTable(a, table);
                return;
            },
            else => return err,
        };
        // One line per event, not two: the branch below says everything the short
        // form says and then what follows from it, so the short form is for the
        // outcomes that branch does not cover (an ALTER that kept the rows).
        const watermark_dropped = outcome == .rekeyed or outcome == .emptied or outcome == .created;
        if (outcome != .unchanged and !watermark_dropped) log.info("{s}: {s}", .{ table, @tagName(outcome) });
        if (watermark_dropped) {
            // §10dg: the rows are gone (with the old key, or because the rebuild could
            // not carry them); so is everything that referred to them — the watermark
            // (the next gap check seeds a fresh full) and the events held for the
            // table (keyed the old way, they can never apply). `.created` too (§10dj):
            // a table that did not exist cannot be seeded, whatever a watermark left
            // behind by a kill says.
            // `catch`: on the very first sync the bookkeeping tables are created AFTER
            // this loop, and a table with no bookkeeping has no watermark to drop.
            _ = self.st.query(a, "DELETE FROM _zbz_generations WHERE tbl = ?", &.{.{ .text = table }}) catch {};
            pruneInboxDropped(&self.st, a, table) catch {};
            if (outcome != .created) discardOutbox(&self.st, a, table, @tagName(outcome)) catch {};
            // §10hj: an ON-DEMAND table is never seeded from a chain — both loops in
            // `gapAndSeed` skip it — so promising a fresh full here describes work that
            // will never happen, and it was read as a fault. Say what is true instead,
            // and leave `reseed_pending` alone: a pass raised for a table that cannot
            // seed is a wasted pass, and every table that DOES need one raises it.
            if (self.isOnDemand(table)) {
                log.info("{s}: {s} — on demand, so no chain seed; rows arrive as query answers", .{ table, @tagName(outcome) });
            } else {
                self.reseed_pending = true;
                log.warn("{s}: {s} — watermark dropped, re-seeding from a fresh full", .{ table, @tagName(outcome) });
            }
        }

        const pk = try jsonStrList(a, val.object.get("pk_columns"));
        const cols_v = (try descriptorColumns(a, val, self.st.engine)).?; // checked by migrateTable above
        var names: std.ArrayList([]const u8) = .empty;
        for (cols_v.array.items) |c| try names.append(a, c.object.get("name").?.string);
        const tenant_col: ?[]const u8 = if (val.object.get("tenant_column")) |v| (if (v == .string) v.string else null) else null;
        const version_col: ?[]const u8 = if (val.object.get("version_column")) |v| (if (v == .string) v.string else null) else null;
        const tombstone_col: ?[]const u8 = if (val.object.get("tombstone_column")) |v| (if (v == .string) v.string else null) else null;
        const tiebreak_col: ?[]const u8 = if (val.object.get("tiebreak_column")) |v| (if (v == .string) v.string else null) else null;
        const seed_epoch: i64 = if (val.object.get("seed_epoch")) |v| (if (v == .integer) v.integer else 0) else 0;
        // Version 1 is the only one this client speaks: any advertised version >= 1 includes it.
        const ordering: u32 = if (val.object.get("ordering")) |v| @intFromBool(v == .integer and v.integer >= 1) else 0;
        const writable: ?bool = if (val.object.get("writable")) |v| (if (v == .bool) v.bool else null) else null;
        const advertised = val.object.get("incarnation") != null;
        const incarnation: ?i64 = if (val.object.get("incarnation")) |v| (if (v == .integer and v.integer >= 1) v.integer else null) else null;

        if (self.states.getPtr(table)) |st| {
            // §10df first: a republished descriptor is usually UNCHANGED in shape — the
            // epoch is the whole message, and it must not be lost to the shortcut below.
            st.seed_epoch = seed_epoch;
            // Contract-only changes also land when the physical shape is unchanged.
            if (tiebreak_col) |col| {
                if (st.tiebreak_col == null or !std.mem.eql(u8, st.tiebreak_col.?, col)) st.tiebreak_col = try self.aa().dupe(u8, col);
            } else st.tiebreak_col = null;
            st.ordering = ordering;
            st.writable = writable;
            st.advertised = advertised;
            st.incarnation = incarnation;
            try self.reseedIfEpochMoved(a, table, seed_epoch);
            if (outcome == .unchanged and sameStrings(st.cols, names.items) and sameStrings(st.pk, pk)) return;
        }
        if (tenant_col != null and self.tenant_missing) {
            log.info("{s}: tenant-scoped and '{s}' has no tenant — not followed (the local rows stay as they are)", .{ table, self.opts.principal });
            return;
        }
        // Changed, or first time: into the client-lifetime arena.
        const ca = self.aa();
        // The OPEN tenant's rows ride the public stream (`cdc.<open>.>` is one of its
        // subjects); a principal mapped to it must not look for a `CDC_<open>` stream.
        const routes: []const []const u8 = if (self.isOnDemand(table)) &.{} else try self.routesFor(tenant_col);
        const shared_route: ?[]const u8 = if (tenant_col != null) self.cdc_public else null;
        const fresh: TableState = .{
            .pk = try dupeStrings(ca, pk),
            .cols = try dupeStrings(ca, names.items),
            .version_col = if (version_col) |v| try ca.dupe(u8, v) else null,
            .tenant_col = if (tenant_col) |v| try ca.dupe(u8, v) else null,
            .tombstone_col = if (tombstone_col) |v| try ca.dupe(u8, v) else null,
            .tiebreak_col = if (tiebreak_col) |v| try ca.dupe(u8, v) else null,
            .ordering = ordering,
            .writable = writable,
            .advertised = advertised,
            .incarnation = incarnation,
            .array_cols = try dupeStrings(ca, try arrayColsOf(a, val)),
            .geom_cols = try dupeStrings(ca, try geomColsOf(a, val)),
            .vec_cols = try dupeVecCols(ca, try vecColsOf(a, val)),
            .routes = routes,
            .shared_route = shared_route,
            .seed_epoch = seed_epoch,
        };
        if (self.states.getPtr(table)) |st| {
            // In place: the seed gate (`anchors`) belongs to the replica's history,
            // not to the descriptor, and survives a migration.
            st.pk = fresh.pk;
            st.cols = fresh.cols;
            st.version_col = fresh.version_col;
            st.tenant_col = fresh.tenant_col;
            st.tombstone_col = fresh.tombstone_col;
            st.array_cols = fresh.array_cols;
            st.geom_cols = fresh.geom_cols;
            st.vec_cols = fresh.vec_cols;
            st.routes = fresh.routes;
            st.shared_route = fresh.shared_route;
            st.seed_epoch = fresh.seed_epoch;
        } else {
            try self.states.put(ca, try ca.dupe(u8, table), fresh);
            // §10df on a relaunch too: the epoch moved while this replica was closed (a
            // replacement it never saw, a zebridge_reseed). Compared before the anchors
            // load, so a dropped watermark takes its anchors with it. Only a republish
            // compared it before — a relaunch relied on the chain's plan to notice.
            try self.reseedIfEpochMoved(a, table, seed_epoch);
            // §10jc: the anchors of the chains this replica already applied, back from the
            // replica — a relaunch after a re-seed keeps its seed gate.
            try self.loadAnchors(a, table);
            try self.loadFrontiers(a, table);
            // Born under the live watch (enabled after this client connected): it has
            // no watermark and nothing asked for its seed — the next poll does.
            self.reseed_pending = true;
        }
    }

    fn loadAnchors(self: *SyncClient, a: std.mem.Allocator, table: []const u8) !void {
        const st = self.states.getPtr(table) orelse return;
        const rows = self.st.query(a, "SELECT anchor_stream, anchor_seq, cutoff_lsn FROM _zbz_generations WHERE tbl = ? AND anchor_seq IS NOT NULL AND anchor_seq > 0", &.{.{ .text = table }}) catch return;
        for (rows) |r| {
            if (r.len < 3 or r[0] != .text or r[1] != .integer) continue;
            const lsn: i64 = if (r[2] == .integer) r[2].integer else 0;
            var replaced = false;
            for (st.anchors.items) |*an| if (std.mem.eql(u8, an.stream, r[0].text)) {
                if (@as(i64, @intCast(an.seq)) < r[1].integer) an.* = .{ .stream = an.stream, .seq = @intCast(r[1].integer), .lsn = lsn };
                replaced = true;
            };
            if (!replaced) try st.anchors.append(self.aa(), .{ .stream = try self.aa().dupe(u8, r[0].text), .seq = @intCast(r[1].integer), .lsn = lsn });
        }
    }

    /// The applied frontiers of `table`, back from the replica: only those taken on the
    /// stream identity the stored position carries now (R4). A row on another identity —
    /// the stream was recreated since — is dead and deleted. FAILS CLOSED: a read that fails
    /// is an error and leaves memory as it was; it is never "no frontier" (replay would then
    /// apply events a table already holds).
    fn loadFrontiers(self: *SyncClient, a: std.mem.Allocator, table: []const u8) !void {
        const st = self.states.getPtr(table) orelse return;
        const rows = try self.st.query(a, "SELECT f.stream, f.seq FROM _zbz_frontier f JOIN _zbz_stream_seq s ON s.stream = f.stream AND s.created = f.created WHERE f.tbl = ?", &.{.{ .text = table }});
        var next: std.ArrayList(Frontier) = .empty;
        for (rows) |r| {
            if (r.len < 2 or r[0] != .text or r[1] != .integer or r[1].integer <= 0) continue;
            try next.append(self.aa(), .{ .stream = try self.aa().dupe(u8, r[0].text), .seq = @intCast(r[1].integer) });
        }
        st.frontiers = next;
        // Dead rows are already left out by the join; deleting them is housekeeping.
        _ = self.st.query(a, "DELETE FROM _zbz_frontier WHERE tbl = ? AND NOT EXISTS (SELECT 1 FROM _zbz_stream_seq s WHERE s.stream = _zbz_frontier.stream AND s.created = _zbz_frontier.created)", &.{.{ .text = table }}) catch {};
    }

    /// Every followed table's frontiers, back from the replica. Parked routes (a committed
    /// PREPARE whose frontiers could not be read back) are released only when this succeeds.
    fn reloadFrontiers(self: *SyncClient, a: std.mem.Allocator) !void {
        var it = self.states.iterator();
        while (it.next()) |e| try self.loadFrontiers(a, e.key_ptr.*);
    }

    /// A route a fence prepared is not tailed until the frontiers of the tables left untouched
    /// are in memory: a tail would replay their events onto rows that already hold them.
    fn restoreParked(self: *SyncClient) void {
        if (self.frontier_parked.count() == 0) return;
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        self.reloadFrontiers(qa.allocator()) catch |err| {
            log.warn("applied frontiers still unreadable ({s}) — {d} route(s) stay parked", .{ @errorName(err), self.frontier_parked.count() });
            return;
        };
        log.info("applied frontiers read back — {d} parked route(s) released", .{self.frontier_parked.count()});
        self.frontier_parked.clearRetainingCapacity();
    }

    /// The position of `stream` moved to `seq`: every frontier on it at or below `seq` is
    /// spent — replay has passed what those tables already held. Dropped in memory and, in
    /// the caller's transaction, from the replica.
    fn frontiersPassed(self: *SyncClient, stream: []const u8, seq: u64) !void {
        var spent = false;
        var it = self.states.iterator();
        while (it.next()) |e| {
            const fr = &e.value_ptr.frontiers;
            var k: usize = 0;
            while (k < fr.items.len) {
                if (std.mem.eql(u8, fr.items[k].stream, stream) and fr.items[k].seq <= seq) {
                    _ = fr.orderedRemove(k);
                    spent = true;
                } else k += 1;
            }
        }
        if (!spent) return;
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), "DELETE FROM _zbz_frontier WHERE stream = ? AND seq <= ?", &.{ .{ .text = stream }, .{ .integer = @intCast(seq) } });
        log.info("{s}: replay passed the applied frontiers at {d} — {d} event(s) skipped so far for the tables that already held them", .{ stream, seq, self.frontier_gated });
    }

    /// Memory only: the frontiers on `stream` forgotten (the caller deleted the rows, in its own
    /// transaction where it has one).
    fn forgetFrontiers(self: *SyncClient, stream: []const u8) void {
        var it = self.states.iterator();
        while (it.next()) |e| {
            const fr = &e.value_ptr.frontiers;
            var k: usize = 0;
            while (k < fr.items.len) {
                if (std.mem.eql(u8, fr.items[k].stream, stream)) _ = fr.orderedRemove(k) else k += 1;
            }
        }
    }

    /// The stream was recreated or its numbering restarted (or a reconciliation replays it
    /// from 0): no frontier taken on it means anything now. The replica first and an error
    /// out: a row left behind would come back at the next load over a numbering it does not
    /// belong to.
    fn dropFrontiers(self: *SyncClient, stream: []const u8) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), "DELETE FROM _zbz_frontier WHERE stream = ?", &.{.{ .text = stream }});
        self.forgetFrontiers(stream);
    }

    /// §10df: the descriptor's seed_epoch is above the one this replica seeded at —
    /// zebridge_reseed() ran upstream. Forget the watermark; `gapAndSeed` (next sync,
    /// or the end of this poll's schema drain) seeds a fresh full.
    fn reseedIfEpochMoved(self: *SyncClient, a: std.mem.Allocator, table: []const u8, epoch: i64) !void {
        const rows = self.st.query(a, "SELECT seed_epoch FROM _zbz_generations WHERE tbl = ? ORDER BY seed_epoch LIMIT 1", &.{.{ .text = table }}) catch return;
        if (rows.len == 0) {
            // Never seeded (no chain at connect, or one the replica could not use):
            // nothing to drop, but the next poll must ask again — measured: a table
            // following CDC unseeded stayed that way through an epoch move.
            self.reseed_pending = true;
            return;
        }
        const stored: i64 = if (rows[0][0] == .integer) rows[0][0].integer else 0;
        if (stored >= epoch) {
            if (stored > epoch) log.info("{s}: descriptor carries seed epoch {d}, the replica was seeded under {d} — nothing to do", .{ table, epoch, stored });
            return;
        }
        _ = try self.st.query(a, "DELETE FROM _zbz_generations WHERE tbl = ?", &.{.{ .text = table }});
        log.warn("{s}: seed epoch {d} -> {d} (zebridge_reseed) — watermark dropped, re-seeding from a fresh full", .{ table, stored, epoch });
        self.reseed_pending = true;
    }

    /// The table is gone upstream: drop it here, forget its state, discard what was
    /// held for it (the TS `dropLocalTable`). Stale rows must not stay readable as
    /// if they were live.
    fn dropLocalTable(self: *SyncClient, a: std.mem.Allocator, table: []const u8) !void {
        pruneInboxDropped(&self.st, a, table) catch {};
        discardOutbox(&self.st, a, table, "dropped") catch {};
        try execSql(&self.st, a, try std.fmt.allocPrint(a, "DROP VIEW IF EXISTS \"{s}_view\";", .{table}));
        try execSql(&self.st, a, try std.fmt.allocPrint(a, "DROP TABLE IF EXISTS \"{s}\";", .{table}));
        _ = self.states.orderedRemove(table);
        _ = self.st.query(a, "DELETE FROM _zbz_fence WHERE tbl = ?", &.{.{ .text = table }}) catch {};
        _ = try self.st.query(a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = table }});
        log.warn("{s}: dropped locally — the table was dropped upstream", .{table});
    }

    /// §10hn: `tables: "*"` — the followed set is the schemas bucket's key list, plus
    /// the on-demand names. Only NEW keys are added, into the client-lifetime arena, so a
    /// sync with nothing new allocates nothing that outlives it.
    fn refreshFollowed(self: *SyncClient, a: std.mem.Allocator) !void {
        const keys = self.t.kvKeys(a, self.kv_schemas) catch |err| {
            log.info("schemas: keys not listed ({s}) — following what is known", .{@errorName(err)});
            return;
        };
        for (keys) |k| try self.follow(k);
    }

    fn follows(self: *SyncClient, table: []const u8) bool {
        for (self.followed) |t| if (std.mem.eql(u8, t, table)) return true;
        return false;
    }

    /// Add one table to the followed set (no-op when present), arena-owned.
    fn follow(self: *SyncClient, table: []const u8) !void {
        if (table.len == 0 or self.follows(table)) return;
        const ca = self.aa();
        const grown = try ca.alloc([]const u8, self.followed.len + 1);
        @memcpy(grown[0..self.followed.len], self.followed);
        grown[self.followed.len] = try ca.dupe(u8, table);
        self.followed = grown;
    }

    const schema_watch_ask_ms_min: u32 = 60_000;

    /// NATS pushes the definitions, and forgets the watch with its server or a few seconds after the client is gone:
    /// then no more come, and nothing says so. Opened again after each reconnection, and when NATS no longer knows it.
    fn schemaWatchLost(self: *SyncClient) bool {
        const w = if (self.schema_watch) |*x| x else return false;
        if (self.schema_watch_epoch != self.t.conn.reconnect_epoch.load(.acquire)) return true;
        const now = @divTrunc(usMono(), 1000);
        if (now < self.schema_watch_ask_ms) return false;
        self.schema_watch_ask_ms = now + schema_watch_ask_ms_min + self.randomBelow(schema_watch_ask_ms_min);
        const of = w.sub.consumer_info.value;
        var ci = self.t.js.getConsumerInfo(of.stream_name, of.name) catch |e| return saysGone(e);
        ci.deinit();
        return false;
    }

    fn releaseSchemaWatch(self: *SyncClient) void {
        if (self.schema_watch) |*w| w.deinit();
        self.schema_watch = null;
        if (self.schema_kv) |*kv| kv.deinit();
        self.schema_kv = null;
    }

    /// Drain the schemas watch: every descriptor that changed since the last poll,
    /// applied through the same path `sync()` uses. Non-blocking (1 ms). Opens the
    /// watch on first use — after the grammar named the bucket.
    fn drainSchemaWatch(self: *SyncClient, report_a: std.mem.Allocator, changed_map: *std.array_hash_map.String(void), seeded_map: *std.array_hash_map.String(void)) !void {
        if (self.schemaWatchLost()) {
            log.info("the watch on table definitions is opened again", .{});
            self.releaseSchemaWatch();
        }
        if (self.schema_watch == null) {
            if (self.reconnectHold()) return;
            // It starts with every table's current definition: what changed meanwhile is caught up.
            const epoch = self.t.conn.reconnect_epoch.load(.acquire);
            self.schema_kv = try self.t.js.kvBucket(self.kv_schemas);
            self.schema_watch = try self.schema_kv.?.watchAll(.{ .updates_only = true });
            self.schema_watch_epoch = epoch;
            self.schema_watch_ask_ms = @divTrunc(usMono(), 1000) + schema_watch_ask_ms_min + self.randomBelow(schema_watch_ask_ms_min);
        }
        var sa = std.heap.ArenaAllocator.init(self.a);
        defer sa.deinit();
        const a = sa.allocator();
        var moved: usize = 0;
        const t: std.Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } };
        while (true) {
            var entry = (self.schema_watch.?.next(t) catch |err| switch (err) {
                error.Timeout => break,
                else => return err,
            }) orelse break;
            defer entry.deinit();
            // §10hn: with `follow_all` a key never seen before joins the set right here.
            if (self.opts.follow_all and !entry.isDeleted()) try self.follow(entry.key);
            if (!self.follows(entry.key) or entry.isDeleted()) continue;
            const val = std.json.parseFromSliceLeaky(Value, a, entry.value, .{}) catch continue;
            const key = try a.dupe(u8, entry.key);
            self.applyDescriptor(a, key, val) catch |err| {
                log.warn("{s}: live schema not applied: {s}", .{ key, @errorName(err) });
                continue;
            };
            moved += 1;
        }
        if (moved > 0) self.retryHeld(report_a, changed_map);
        if (self.reseed_pending) {
            self.reseed_pending = false;
            self.gapAndSeed(report_a, seeded_map) catch |err| log.info("re-seed after epoch move: {s} — {s}", .{ @errorName(err), self.st.errMsg() });
        }
        if (moved > 0) try self.dropNarrowTails();
    }

    fn filterHash(self: *SyncClient, stream: []const u8) !u64 {
        var fa = std.heap.ArenaAllocator.init(self.a);
        defer fa.deinit();
        var sum: u64 = 0; // whatever the order of the tables
        for (try self.cdcFilters(fa.allocator(), stream)) |f| sum +%= std.hash.Wyhash.hash(0, f);
        return sum;
    }

    /// A table joined while the client was live: a consumer opened before it never delivers its rows. The next poll
    /// opens one that does, from the stored position (zb-client-ts `tailFilters`).
    fn dropNarrowTails(self: *SyncClient) !void {
        var k: usize = 0;
        while (k < self.tails.items.len) {
            const t = self.tails.items[k];
            if (t.filters == try self.filterHash(t.stream)) k += 1 else self.dropTail(t.stream);
        }
    }

    /// DDL steps from core carry no params (unlike the DML plans `stepExec` runs).
    fn execStep(self: *SyncClient, stp: Value) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), stp.object.get("sql").?.string, &.{});
    }

    // ─── positions ──────────────────────────────────────────────────────────

    /// ⚠️ A read failure is an ERROR, not 0. Answering 0 to "where was I" tells the
    /// gap rule the replica has never been here, which is a full re-seed — the most
    /// expensive thing this client can do, triggered by a locked database file.
    fn storedSeq(self: *SyncClient, stream: []const u8) !u64 {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const rows = try self.st.query(qa.allocator(), "SELECT last_seq FROM _zbz_stream_seq WHERE stream = ?", &.{.{ .text = stream }});
        if (rows.len == 0) return 0;
        return @intCast(rows[0][0].integer);
    }

    /// The `created` timestamp of the stream this position was taken on, or null for a
    /// stream never seen.
    fn storedCreated(self: *SyncClient, a: std.mem.Allocator, stream: []const u8) !?[]const u8 {
        const rows = try self.st.query(a, "SELECT created FROM _zbz_stream_seq WHERE stream = ?", &.{.{ .text = stream }});
        if (rows.len == 0 or rows[0][0] != .text) return null;
        return rows[0][0].text;
    }

    /// Whether this client recorded the stream's identity while the stream had never held a message
    /// (core.streamHasGap's `born_empty`). NULL — a row from before the column, or a position row that never
    /// had an identity written — is false: the strict rule.
    fn storedBornEmpty(self: *SyncClient, stream: []const u8) !bool {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const rows = try self.st.query(qa.allocator(), "SELECT born_empty FROM _zbz_stream_seq WHERE stream = ?", &.{.{ .text = stream }});
        return rows.len > 0 and rows[0][0] == .integer and rows[0][0].integer == 1;
    }

    fn persistCreated(self: *SyncClient, stream: []const u8, created: []const u8, born_empty: bool) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), "INSERT INTO _zbz_stream_seq (stream, last_seq, created, born_empty) VALUES (?, 0, ?, ?) ON CONFLICT(stream) DO UPDATE SET created = excluded.created, born_empty = excluded.born_empty", &.{ .{ .text = stream }, .{ .text = created }, .{ .integer = @intFromBool(born_empty) } });
    }

    fn persistSeq(self: *SyncClient, stream: []const u8, seq: u64) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), "INSERT INTO _zbz_stream_seq (stream, last_seq, last_id) VALUES (?, ?, NULL) ON CONFLICT(stream) DO UPDATE SET last_seq = excluded.last_seq, last_id = NULL", &.{ .{ .text = stream }, .{ .integer = @intCast(seq) } });
        try self.frontiersPassed(stream, seq);
    }

    /// The position taken from an applied message, with that message's id (see `last_id`).
    fn persistSeqId(self: *SyncClient, stream: []const u8, seq: u64, id: []const u8) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        _ = try self.st.query(qa.allocator(), "INSERT INTO _zbz_stream_seq (stream, last_seq, last_id) VALUES (?, ?, ?) ON CONFLICT(stream) DO UPDATE SET last_seq = excluded.last_seq, last_id = excluded.last_id", &.{ .{ .text = stream }, .{ .integer = @intCast(seq) }, .{ .text = id } });
        try self.frontiersPassed(stream, seq);
    }

    /// The id of the message at the position `seq`: the one applied there, else the one a seeded chain
    /// was cut at (a fresh seed applied no message). Null when the position came from neither.
    fn storedId(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, seq: u64) !?[]const u8 {
        const rows = try self.st.query(a, "SELECT last_id FROM _zbz_stream_seq WHERE stream = ?", &.{.{ .text = stream }});
        if (rows.len > 0 and rows[0][0] == .text) return rows[0][0].text;
        const at: storage.Value = .{ .integer = @intCast(seq) };
        const own = try self.st.query(a, "SELECT anchor_id FROM _zbz_generations WHERE anchor_stream = ? AND anchor_seq = ? AND anchor_id IS NOT NULL LIMIT 1", &.{ .{ .text = stream }, at });
        if (own.len > 0) return own[0][0].text;
        if (!std.mem.eql(u8, stream, self.cdc_public)) return null;
        const shared = try self.st.query(a, "SELECT shared_id FROM _zbz_generations WHERE shared_seq = ? AND shared_id IS NOT NULL LIMIT 1", &.{at});
        return if (shared.len > 0) shared[0][0].text else null;
    }

    fn manText(man: Value, key: []const u8) storage.Value {
        const v = man.object.get(key) orelse return .null;
        return if (v == .string) .{ .text = v.string } else .null;
    }

    /// The `Nats-Msg-Id` at `seq`: "" when the stream holds no message there, null when it cannot be told
    /// (the read refused or unanswered). A failed read costs a whole request timeout, so the first one
    /// turns the check off until the next pass, and says why (`Transport.msgAtTold`): a read that fails
    /// without a refusal is a leader election or an outage, expected, and only noted; a read the server refuses
    /// is a hub without the grant, which must not look healthy.
    fn messageIdAt(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, seq: u64) ?[]const u8 {
        if (self.msg_check_off) return null;
        const m = self.t.msgAtTold(stream, seq) catch |err| {
            self.msg_check_off = true;
            switch (err) {
                error.Failed => log.info("{s}: the message at {d} cannot be read, and the hub did not refuse it — a NATS leader election or an outage; the power-loss check is skipped this pass", .{ stream, seq }),
                error.Refused => log.warn("{s}: the message at {d} cannot be read: the hub refuses it — the client grants lack direct reads (bridge --init-nats --check, then --update); the power-loss check is skipped this pass", .{ stream, seq }),
            }
            return null;
        } orelse return "";
        defer m.deinit();
        return a.dupe(u8, m.headerGet("Nats-Msg-Id") orelse return null) catch null;
    }

    /// Is the message at the position still the one this client applied, or was seeded at? Null when it
    /// cannot tell: the check is then skipped, never failed. No message there, below the stream's oldest:
    /// it expired (a quiet stream empties), which says nothing of a rewrite; the gap rule judges the rest.
    fn sameMessageAt(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, seq: u64) ?bool {
        const want = (self.storedId(a, stream, seq) catch return null) orelse return null;
        const got = self.messageIdAt(a, stream, seq) orelse return null;
        if (got.len == 0) {
            // Asked now, not `streamFacts`: the message may have expired since this pass read them.
            var info = self.t.js.getStreamInfo(stream) catch return null;
            defer info.deinit();
            if (seq < info.value.state.first_seq) return null;
        }
        return std.mem.eql(u8, got, want);
    }

    /// Does the stream hold another message, or none, where a chain was cut? Such a chain must not be
    /// seeded: its cut is a number of the stream as it was before NATS lost its end, and the events
    /// written since under the numbers up to it would be skipped. False when it cannot be told.
    fn cutRewritten(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, cut: i64, first: i64, id: storage.Value) bool {
        if (id != .text or cut < 1 or cut < first) return false; // pruned: the splice test's case
        const got = self.messageIdAt(a, stream, @intCast(cut)) orelse return false;
        return !std.mem.eql(u8, got, id.text);
    }

    /// The position moves to `to` with no message applied: an idle tail at the stream's end, over other
    /// tables' messages. It takes the id of the message there, or it could not be checked later; with no
    /// message there any more, it stays.
    fn advanceIdle(self: *SyncClient, stream: []const u8, to: u64) !void {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const id = self.messageIdAt(qa.allocator(), stream, to) orelse return self.persistSeq(stream, to);
        if (id.len > 0) try self.persistSeqId(stream, to, id);
    }

    /// §10jc: the stream's `Flow`.
    fn flowFor(self: *SyncClient, stream: []const u8) !*Flow {
        if (self.flows.getPtr(stream)) |f| return f;
        try self.flows.put(self.a, try self.aa().dupe(u8, stream), .{});
        return self.flows.getPtr(stream).?;
    }

    /// §10jc: before any apply — redeliveries acked and dropped; at a lost delivery the
    /// batch stops (the rest neither applied nor acked). `consumer` is the one just fetched
    /// from: a message carrying another name is a straggler of a consumer dropped after a
    /// gap (the shared inbox still held it) — left unacked too; the new consumer re-sends
    /// it in order.
    fn admit(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, consumer: []const u8, msgs: []const *@import("nats").JetStreamMessage) ![]const *@import("nats").JetStreamMessage {
        const f = try self.flowFor(stream);
        if (!std.mem.eql(u8, f.consumer, consumer)) {
            f.consumer = try self.aa().dupe(u8, consumer);
            f.cseq = 0; // a new consumer numbers its deliveries from 1
            f.gap = false;
        }
        const pos = try self.storedSeq(stream);
        var keep: std.ArrayList(*@import("nats").JetStreamMessage) = .empty;
        var dups: usize = 0;
        var stragglers: usize = 0;
        for (msgs) |m| {
            if (f.gap) break;
            if (test_drop_every > 0) {
                test_drop_count += 1;
                if (test_drop_count % test_drop_every == 0) {
                    log.warn("test: delivery of seq {d} (consumer seq {d}) discarded as lost in transit", .{ m.metadata.sequence.stream, m.metadata.sequence.consumer });
                    continue;
                }
            }
            if (!std.mem.eql(u8, m.metadata.consumer, consumer)) {
                stragglers += 1;
                continue;
            }
            const c = m.metadata.sequence.consumer;
            if (c > f.cseq + 1) {
                f.gap = true;
                log.warn("{s}: delivery lost in transit on {s} (consumer seq {d} after {d}) — applying up to the gap, then recreating the consumer from the position", .{ stream, consumer, c, f.cseq });
                break;
            }
            if (c > f.cseq) f.cseq = c;
            if (m.metadata.sequence.stream <= pos) {
                m.ack() catch {};
                dups += 1;
                continue;
            }
            try keep.append(a, m);
        }
        if (dups > 0 or stragglers > 0) tr("{s}: {d} redelivery(ies) acked, not applied; {d} straggler(s) of a dropped consumer left (position {d})", .{ stream, dups, stragglers, pos });
        return keep.items;
    }

    /// Inside an apply's transaction: the position follows the batch (in order, §10jc).
    fn positionAfter(self: *SyncClient, stream: []const u8, last: u64, max_seq: u64, messages: []const *@import("nats").JetStreamMessage) !void {
        if (max_seq <= last) return;
        for (messages) |m| if (m.metadata.sequence.stream == max_seq) if (m.msg.headerGet("Nats-Msg-Id")) |id|
            return self.persistSeqId(stream, max_seq, id);
        try self.persistSeq(stream, max_seq);
    }

    /// §10jc: a gap closes by recreating the consumer from the position: forget the old
    /// consumer's numbering. The caller opens the new one.
    fn resetFlow(self: *SyncClient, stream: []const u8) void {
        if (self.flows.getPtr(stream)) |f| {
            f.gap = false;
            f.cseq = 0;
            f.consumer = "";
        }
    }

    // ─── step 2: the gap rule (per stream) + scoped seeding (§10n) ──────────

    pub fn gapAndSeed(self: *SyncClient, report_a: ?std.mem.Allocator, seeded_map: ?*std.array_hash_map.String(void)) !void {
        try self.ensureJointRestored();
        self.msg_check_off = false;
        self.healed_routes.clearRetainingCapacity();
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        // Gapped stream → its `first_seq`: the resume point once the gap is healed.
        var gapped: std.array_hash_map.String(i64) = .empty;
        // Every stream any table depends on — a tenant-scoped table names two (§10bq),
        // and a client with no public table would otherwise never inspect CDC_PUBLIC at
        // all, so its shared rows could fall off the back unnoticed.
        var streams: std.array_hash_map.String(void) = .empty;
        var sit = self.states.iterator();
        while (sit.next()) |e| {
            for (e.value_ptr.routes) |r| try streams.put(a, r, {});
            if (e.value_ptr.shared_route) |sr| try streams.put(a, sr, {});
        }
        var it = streams.iterator();
        while (it.next()) |e| {
            const stream = e.key_ptr.*;
            if (gapped.contains(stream)) continue;
            if (self.isDark(stream)) continue;
            // §10fq: an unreadable stream costs a request timeout on every pass; set
            // it aside instead, so an unseeded tenant behind it does not slow each poll.
            const info = self.streamFacts(stream) catch |err| {
                self.markDark(stream, err);
                continue;
            };
            const first: i64 = @intCast(info.first_seq);
            const last: i64 = @intCast(info.last_seq);
            const stored: i64 = @intCast(try self.storedSeq(stream));
            // The stream's identity: a different `created` under the same name is a
            // stream recreated (a wipe, a lost slot) — a restart whatever the numbers say.
            // Measured (stream_wipe.py, 2026-09-17): position 1, the recreated stream
            // already at last_seq 2, `stored > last_seq` never fired, and the client read
            // on from 2 — one row of the new numbering skipped for ever.
            const created: []const u8 = info.created;
            const known_created = try self.storedCreated(a, stream);
            const recreated = if (known_created) |kc| (created.len > 0 and !std.mem.eql(u8, kc, created)) else false;
            // The identity was recorded on a stream that had never held a message, and it is that stream still.
            const born_empty = known_created != null and !recreated and try self.storedBornEmpty(stream);
            // Rewritten: same stream, but the message at the position is not the one applied. NATS lost
            // acknowledged writes (a power loss before its fsync) and the stream grew back over them;
            // `stored > last_seq` misses it once the new messages pass the position.
            const rewritten = !recreated and stored > 0 and stored >= first and stored <= last and
                (self.sameMessageAt(a, stream, @intCast(stored)) orelse true) == false;
            if (core.streamHasGap(first, stored, last, born_empty) or recreated or rewritten) {
                try gapped.put(a, stream, first);
                // The feed restarted under us (position beyond last_seq): the position is
                // meaningless in the new numbering. Reset it, or `fullPredates` reads the
                // fresh chain's small cutoff_seq as "older than where I am" and skips the
                // very full this gap needs (measured: slot_loss.py, 2026-08-29).
                if (recreated or rewritten or (last >= 0 and stored > last)) {
                    if (recreated) {
                        log.warn("{s}: stream recreated (created {s}, was {s}) — position {d} reset", .{ stream, created, known_created.?, stored });
                    } else if (rewritten) {
                        log.warn("{s}: stream rewritten (the message at position {d} is not the one applied) — position reset", .{ stream, stored });
                    } else {
                        log.warn("{s}: stream restarted (position {d} beyond last_seq {d}) — position reset", .{ stream, stored, last });
                    }
                    // One transaction: the position reset and the frontiers taken on the old numbering go together.
                    const Reset = struct {
                        a: std.mem.Allocator,
                        stream: []const u8,
                        fn apply(cx: @This(), s_: *storage.Storage) !void {
                            _ = try s_.query(cx.a, "INSERT INTO _zbz_stream_seq (stream, last_seq) VALUES (?, 0) ON CONFLICT(stream) DO UPDATE SET last_seq = 0, born_empty = 0", &.{.{ .text = cx.stream }});
                            _ = try s_.query(cx.a, "DELETE FROM _zbz_frontier WHERE stream = ?", &.{.{ .text = cx.stream }});
                        }
                    };
                    try self.st.transaction(Reset{ .a = a, .stream = stream }, Reset.apply);
                    self.forgetFrontiers(stream);
                    if (!self.restarted.contains(stream)) try self.restarted.put(self.aa(), try self.aa().dupe(u8, stream), {});
                    // The tail's consumer died with the old stream; `tailFor` would keep
                    // handing back the cached, dead one and every fetch would answer
                    // nothing. Drop it — the next poll opens one from the reset position.
                    self.dropTail(stream);
                }
            }
            // Born empty: the FIRST sight of a stream that has never held a message, with no position of its own.
            // A recreated stream never is (its tables must be re-seeded before it counts as quiet), whatever it
            // looks like now.
            if (created.len > 0 and (known_created == null or recreated))
                try self.persistCreated(stream, created, known_created == null and !recreated and stored == 0 and first == 0 and last == 0);
        }
        // Seed with foreign_keys OFF — the standard bulk-load shape, and the same
        // one the TS client uses (dialect.deferForeignKeys + foreignKeyViolations).
        // Order alone cannot save this: chains are per-table snapshots built at
        // DIFFERENT cutoffs, so a child's chain can reference a parent born after
        // the parent's chain was cut — a fresh client seeding an orders chain died
        // at row 1 on the FK, rolling back the whole step (§10cp finding 2). A seed
        // is a bulk load of almost-consistent snapshots; the tail reconciles the
        // difference, and the post-load check makes any residue LOUD instead of
        // fatal. The pragma sits OUTSIDE the per-step transactions because SQLite
        // silently ignores it inside one.
        try execSql(&self.st, a, "PRAGMA foreign_keys = OFF;");
        defer execSql(&self.st, a, "PRAGMA foreign_keys = ON;") catch {};
        // Still the CONFIGURED order (parents first — cheapest path to zero
        // residue), scoped to gapped routes plus never-seeded tables (§10n).
        // §10fq: a stream whose seeding failed this pass is not healed by it (`blocked`);
        // the others are judged by core.streamResume below, from what each chain PROVED
        // on them (§10lw).
        var blocked: std.array_hash_map.String(void) = .empty;
        // The (table, tenant) pairs a chain was applied to in this pass.
        const Applied = struct { table: []const u8, tenant: []const u8 };
        var applied_now: std.ArrayList(Applied) = .empty;
        // The delta path (core.streamDeltaChoice), on a reopen only: the (table, tenant)
        // pairs whose chains stand in for their streams' CDC backlog, decided per stream
        // before any object is fetched.
        const delta_pairs: []const DeltaPair = if (self.offer_deltas) try self.chooseDeltas(a, &gapped) else &.{};
        // ZB_TEST_DELTA_PAUSE=<subject> (delta_revalidate.py): after a selection, ask the
        // test and wait for its reply — it replaces the approved manifest in between, so
        // the recheck at application is exercised deterministically.
        if (delta_pairs.len > 0) if (std.c.getenv("ZB_TEST_DELTA_PAUSE")) |subj| {
            log.info("test: paused between the delta path's selection and its application", .{});
            if (self.t.js.nc.request(std.mem.span(subj), "", .{ .duration = .{ .raw = .fromMilliseconds(30_000), .clock = .awake } })) |m| m.deinit() else |err| log.warn("test: pause request failed ({s})", .{@errorName(err)});
        };
        for (self.followed) |table| {
            if (self.isOnDemand(table)) continue; // §10hj: never seeded from a chain
            const st = self.states.get(table) orelse continue;
            const shared_gapped = if (st.shared_route) |sr| gapped.contains(sr) else false;
            // §10fn: one chain per tenant of the table, each judged on its own stream.
            for (self.tenantsFor(st)) |tenant| {
                const route = try self.routeFor(a, tenant);
                if (self.dark.contains(route)) continue; // back when readable (clearDark re-asks)
                // ⚠️ `try`, not "treat a failed read as never seeded": that would answer a
                // locked database with a full re-seed (the same trap as `storedSeq`).
                const seeded = (try self.st.query(a, "SELECT tbl FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } })).len > 0;
                // The delta path: chosen per stream before this loop (chooseDeltas).
                const by_choice = for (delta_pairs) |dp| {
                    if (std.mem.eql(u8, dp.table, table) and std.mem.eql(u8, dp.tenant, tenant)) break true;
                } else false;
                if (!(gapped.contains(route) or shared_gapped or !seeded or by_choice)) continue;
                // One table's failure is one table's failure (the TS rule): the rest
                // still seed, and the next poll's gap check retries this one. A chain
                // that is not there yet, or cannot splice, leaves `reseed_pending` set.
                const pending_before = self.reseed_pending;
                const pair = try std.fmt.allocPrint(a, "{s}/{s}", .{ table, tenant });
                if (self.seed_refused.get(pair)) |w| if (nowMillis() < w.retry_at_ms) {
                    if (by_choice) continue; // the CDC backlog carries it
                    self.reseed_pending = true;
                    try blocked.put(a, route, {});
                    continue;
                };
                self.reseed_pending = false;
                self.chain_applied = false;
                self.applying_by_choice = by_choice;
                const applied_result = self.applyChain(table, tenant);
                self.applying_by_choice = false;
                if (applied_result) |_| {
                    _ = self.seed_refused.swapRemove(pair);
                } else |_| {}
                const ok = if (applied_result) |_| !self.reseed_pending else |err| blk: {
                    if (err == error.MaximumConsumersLimit) {
                        const wait_ms = try self.refuseSeed(pair);
                        log.err("{s}: seeding failed: {s} — NATS has no room for another consumer; retried in {d} s", .{ table, @errorName(err), @divTrunc(wait_ms, 1000) });
                    } else log.err("{s}: seeding failed: {s} — retried at the next poll", .{ table, @errorName(err) });
                    self.rememberUnseeded(table, @errorName(err));
                    break :blk false;
                };
                if (by_choice and !ok) {
                    // Nothing was owed: the CDC backlog still carries all of it, and the
                    // position has not moved. Steps already applied are version-guarded.
                    log.info("{s}: the delta path did not complete — replaying the CDC backlog instead", .{table});
                    self.reseed_pending = pending_before;
                    continue;
                }
                self.reseed_pending = pending_before or self.reseed_pending or !ok;
                if (self.chain_applied) try applied_now.append(a, .{ .table = table, .tenant = tenant });
                const has_chain = (try self.st.query(a, "SELECT tbl FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } })).len > 0;
                if (ok and has_chain) {
                    _ = self.unseeded.swapRemove(table);
                    if (report_a) |ra_| if (seeded_map) |sm| {
                        if (!sm.contains(table)) sm.put(ra_, ra_.dupe(u8, table) catch table, {}) catch {};
                    };
                } else {
                    try blocked.put(a, route, {});
                }
            }
        }
        // §10dg: whatever kept a table unseeded — no chain yet, a chain that predates
        // the replica or the re-seed, a shape the replica lacks, a failed step — the
        // next poll asks again. Unseeded is not synced (the TS rule), and a poll loop
        // that never re-asks would follow CDC on an empty table forever.
        outer: for (self.followed) |table| {
            if (self.isOnDemand(table)) continue; // §10hj: unseeded by design, not a gap
            const st = self.states.get(table) orelse continue;
            for (self.tenantsFor(st)) |tenant| {
                if (self.dark.contains(try self.routeFor(a, tenant))) continue;
                const seeded_now = (self.st.query(a, "SELECT tbl FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } }) catch continue).len > 0;
                if (!seeded_now) {
                    self.reseed_pending = true;
                    break :outer;
                }
            }
        }
        // A table a chain was applied to holds the chain's state as of its cut, on each
        // stream it rides. A stream with no gap of its own keeps its position — but when a
        // gap on the table's OTHER route (the shared stream) reseeded it, the events between
        // the cut and that position were applied and then overwritten by the chain, deletes
        // included: the stream rewinds to the cut, and they replay. Found on zb-client-ts
        // (gen_follow with deletes: 4,000 rows PostgreSQL had deleted survived a reseed).
        for (applied_now.items) |ap| {
            const st = self.states.get(ap.table) orelse continue;
            const rows = try self.st.query(a, "SELECT anchor_stream, anchor_seq, shared_seq FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = ap.table }, .{ .text = ap.tenant } });
            if (rows.len == 0) continue;
            const own_route = try self.routeFor(a, ap.tenant);
            const Pair = struct { stream: []const u8, cut: ?i64 };
            const pairs = [_]Pair{
                .{ .stream = own_route, .cut = if (rows[0][0].eqlText(own_route) and rows[0][1] == .integer and rows[0][1].integer > 0) rows[0][1].integer else null },
                .{ .stream = st.shared_route orelse "", .cut = if (st.shared_route != null and rows[0][2] == .integer) rows[0][2].integer else null },
            };
            for (pairs) |pr| {
                const cut = pr.cut orelse continue;
                if (pr.stream.len == 0 or gapped.contains(pr.stream)) continue; // the gap path decides those
                const stored: i64 = @intCast(try self.storedSeq(pr.stream));
                if (cut >= stored) continue;
                const first: i64 = if (self.streamFacts(pr.stream)) |f| @intCast(f.first_seq) else |_| continue;
                if (first > 1 and cut < first - 1) {
                    log.err("{s}: {s}'s chain was cut at {d}, before the stream's oldest message ({d}) — the events after it cannot replay", .{ pr.stream, ap.table, cut, first });
                    continue;
                }
                log.warn("{s}: rewound to {d} (was {d}) — {s} was reseeded here and replays the events after its chain's cut", .{ pr.stream, cut, stored, ap.table });
                try self.persistSeq(pr.stream, @intCast(cut));
                self.dropTail(pr.stream);
            }
        }
        // The delta path's other half (core.streamForward): a stream with no gap moves to
        // the lowest cut of the chains applied this pass, when every (table, tenant)
        // depending on it took one — the events up to there are in the chains. One that
        // took none still needs them: the stream stays, the seed gate drops what the
        // chains carried.
        if (applied_now.items.len > 0) {
            var moved: std.array_hash_map.String(void) = .empty;
            for (applied_now.items) |ap| {
                const st = self.states.get(ap.table) orelse continue;
                for ([_][]const u8{ try self.routeFor(a, ap.tenant), st.shared_route orelse "" }) |stream| {
                    if (stream.len == 0 or gapped.contains(stream) or moved.contains(stream)) continue;
                    try moved.put(a, stream, {});
                    var cuts: std.ArrayList(?i64) = .empty;
                    for (self.followed) |table| {
                        if (self.isOnDemand(table)) continue;
                        const dst = self.states.get(table) orelse continue;
                        for (self.tenantsFor(dst)) |tenant| {
                            const own = std.mem.eql(u8, try self.routeFor(a, tenant), stream);
                            const shared = !own and if (dst.shared_route) |sr| std.mem.eql(u8, sr, stream) else false;
                            if (!own and !shared) continue;
                            const took = for (applied_now.items) |x| {
                                if (std.mem.eql(u8, x.table, table) and std.mem.eql(u8, x.tenant, tenant)) break true;
                            } else false;
                            var cut: ?i64 = null;
                            if (took) {
                                const rows = try self.st.query(a, "SELECT anchor_stream, anchor_seq, shared_seq FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } });
                                if (rows.len > 0) {
                                    if (own) {
                                        if (rows[0][0].eqlText(stream) and rows[0][1] == .integer and rows[0][1].integer > 0) cut = rows[0][1].integer;
                                    } else if (rows[0][2] == .integer) cut = rows[0][2].integer;
                                }
                            }
                            try cuts.append(a, cut);
                        }
                    }
                    const stored: i64 = @intCast(try self.storedSeq(stream));
                    const to = core.streamForward(stored, cuts.items);
                    if (to > stored) {
                        log.info("{s}: forwarded to {d} (was {d}) — every table on it took its chain's deltas; the CDC between is in them", .{ stream, to, stored });
                        try self.persistSeq(stream, @intCast(to));
                        self.dropTail(stream);
                    }
                }
            }
        }
        // §10ei, §10lw: where a gapped stream resumes is core.streamResume — the rule
        // zb-client-ts runs too — from the cut each dependent (table, tenant) chain proved
        // on it: its own cut (`anchor_seq`) when the stream is its route, its shared cut
        // when the stream is CDC_PUBLIC and the table is tenant-scoped. A cut below the
        // oldest message proves nothing about what the stream dropped: blocked, the next
        // poll asks again. Before §10lw the shared stream healed when ANY chain of the
        // table applied — a tenant chain says nothing about CDC_PUBLIC's own numbers.
        {
            var git = gapped.iterator();
            while (git.next()) |ge| {
                const stream = ge.key_ptr.*;
                if (blocked.contains(stream)) continue;
                const first = ge.value_ptr.*;
                const stored: i64 = @intCast(try self.storedSeq(stream));
                var cuts: std.ArrayList(?i64) = .empty;
                for (self.followed) |table| {
                    if (self.isOnDemand(table)) continue;
                    const st = self.states.get(table) orelse continue;
                    for (self.tenantsFor(st)) |tenant| {
                        const route = try self.routeFor(a, tenant);
                        const own = std.mem.eql(u8, route, stream);
                        const shared = !own and if (st.shared_route) |sr| std.mem.eql(u8, sr, stream) else false;
                        if (!own and !shared) continue;
                        const rows = try self.st.query(a, "SELECT anchor_stream, anchor_seq, shared_seq FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } });
                        var cut: ?i64 = null;
                        if (rows.len > 0) {
                            const r = rows[0];
                            if (own) {
                                if (r[0].eqlText(stream) and r[1] == .integer and r[1].integer > 0) cut = r[1].integer;
                            } else if (r[2] == .integer) cut = r[2].integer;
                        }
                        try cuts.append(a, cut);
                    }
                }
                const res = core.streamResume(stored, first, cuts.items);
                if (res.blocked) {
                    log.warn("{s}: the gap stays open — no chain past the stream's oldest message ({d}) yet; waiting for the producer's next generation", .{ stream, first });
                    self.reseed_pending = true;
                    continue;
                }
                if (self.reconciling.getKey(stream)) |k| try self.healed_routes.put(self.aa(), k, {});
                if (res.to > stored) {
                    // A first run (stored 0) resumes there too, silently: it is not a healed gap.
                    if (stored > 0) log.info("{s}: gap healed — resuming at {d} (was {d}, the stream holds from {d})", .{ stream, res.to, stored, first });
                    try self.persistSeq(stream, @intCast(res.to));
                    // Every healed stream reopens at its new position, not only the one whose
                    // hole was seen: while its own hole stayed open its consumer was handed the
                    // messages after it and left them unacked, so its delivery is past them;
                    // reading on with it skipped them, and their redeliveries then read as
                    // duplicates (a 90 s leaf cut, 2026-10-22: shared deletes lost on
                    // CDC_PUBLIC, healed in the same pass as CDC_acme's hole).
                    const holding = if (self.in_hand) |h| std.mem.eql(u8, h, stream) else false;
                    if (!holding) {
                        self.dropTail(stream);
                        self.resetFlow(stream);
                    }
                }
            }
        }
        const orphans = try self.st.query(a, "PRAGMA foreign_key_check;", &.{});
        if (orphans.len > 0) {
            log.warn(
                "{d} foreign key violation(s) survive seeding — cross-chain skew; the tail reconciles or holds them",
                .{orphans.len},
            );
        }
    }

    /// One chain step's rows, applied inside `Storage.transaction` — the DELETE of a
    /// full shares the transaction so a crash mid-apply cannot leave an empty table
    /// (§10n). A struct because `transaction` takes `(ctx, fn)`, and the fn needs
    /// everything the step decoded.
    /// §10fa: one chain step applied from the msgpack document itself — no value
    /// tree. `offsets[order[i]]` is where row i starts in `bytes`; a chunk decodes
    /// its rows one at a time into a scratch arena, binds straight from the payload,
    /// and commits. The first chunk of a full runs the DELETE FROM.
    const ChainStep = struct {
        client: *SyncClient,
        a: std.mem.Allocator,
        table: []const u8,
        sql: []const u8,
        bytes: []const u8,
        offsets: []const usize,
        order: []const usize,
        from: usize,
        to: usize,
        is_full: bool,
        first_chunk: bool,
        cols: []const []const u8,
        pk: []const []const u8,
        tomb_idx: ?usize,
        /// §10fd: the array columns' indices, for a PostgreSQL replica's literal.
        array_idx: []const usize,
        /// §10fe: the PostGIS columns' indices (bare EWKB hex in COPY text).
        geom_idx: []const usize,
        /// §10fg: the pgvector/bit columns' indices and shapes (text form on PostgreSQL).
        vec_idx: []const VecIdx,
        /// §10fe: on PostgreSQL, a chunk goes in through COPY FROM STDIN — straight into
        /// the emptied table for a full, through a temporary table and the upsert for
        /// a delta, so the version guard holds. Tombstones keep their per-row DELETE.
        copy: bool,
        /// §10fe: the delta's upsert from the COPY's temporary table (core.pgUpsertFromCopySql).
        copy_upsert_sql: []const u8,
        /// §10fe: the step's COPY text buffer, reused across its chunks.
        copy_buf: *std.ArrayList(u8),
        /// §10fn: what a full clears before its first chunk — the whole table, or,
        /// for a tenant-scoped table under several memberships, only this tenant's
        /// rows (`wipe_arg`), the rest going in as upserts (`wipe_whole` false).
        wipe_sql: []const u8,
        wipe_arg: ?[]const u8,
        wipe_whole: bool,

        fn applyCopy(cs: ChainStep, st: *storage.Storage, row_arena: *std.heap.ArenaAllocator) !void {
            return applyCopyStep(cs, st, row_arena);
        }

        fn apply(cs: ChainStep, st: *storage.Storage) !void {
            if (cs.is_full and cs.first_chunk) {
                if (cs.wipe_arg) |arg| {
                    _ = try st.query(cs.a, cs.wipe_sql, &.{.{ .text = arg }});
                } else {
                    _ = try st.query(cs.a, cs.wipe_sql, &.{});
                }
            }
            var row_arena = std.heap.ArenaAllocator.init(cs.client.a);
            defer row_arena.deinit();
            if (cs.copy) return cs.applyCopy(st, &row_arena);
            for (cs.order[cs.from..cs.to]) |ri| {
                _ = row_arena.reset(.retain_capacity);
                const ra = row_arena.allocator();
                var cur = MpCursor{ .bytes = cs.bytes, .off = cs.offsets[ri] };
                const row = try cur.readValue(ra);
                if (row != .arr) return error.ChainObjectMalformed;
                const cells = row.arr;
                // §7.5: a tombstoned row in a chain is a row this replica must NOT hold.
                // A chain is built from the table as it stands, so it carries every
                // tombstone not yet reaped; the reap itself never reaches a client.
                if (cs.tomb_idx) |ti| if (ti < cells.len and cells[ti] != .nil) {
                    var keyed: std.json.ObjectMap = .empty;
                    for (cs.pk) |pc| {
                        for (cs.cols, 0..) |c, i| if (std.mem.eql(u8, c, pc) and i < cells.len) {
                            try keyed.put(ra, pc, try mpToJson(ra, cells[i]));
                        };
                    }
                    if (try core.planDelete(ra, cs.table, cs.pk, .{ .object = keyed })) |stp| {
                        _ = try cs.client.stepExec(ra, stp);
                    }
                    continue;
                };
                const params = try ra.alloc(storage.Value, cells.len);
                for (cells, 0..) |cell, i| params[i] = try payloadToStorage(ra, cell);
                for (cs.array_idx) |i| if (i < params.len and params[i] == .text) {
                    params[i] = .{ .text = try jsonArrayToLiteral(ra, params[i].text) };
                };
                for (cs.vec_idx) |vi| if (vi.i < params.len and params[vi.i] == .blob) {
                    params[vi.i] = .{ .text = try core.vecLiteral(ra, vi.kind, params[vi.i].blob, vi.bits) };
                };
                _ = st.query(ra, cs.sql, params) catch |err| {
                    // Read the SQLite text HERE, before the rollback clears it: it is
                    // what tells an FK refusal from a bad column apart.
                    log.warn("{s}: row {d} of {d} refused: {any} — sqlite: {s}", .{
                        cs.table, ri + 1, cs.offsets.len, err, st.errMsg(),
                    });
                    return err;
                };
            }
        }
    };

    /// §10fe: the chunk as COPY text — one line per live row, tab-separated, `\\N` for
    /// null, backslash, tab, newline and return escaped — into the table itself for
    /// a full, into a temporary table then the upsert for a delta.
    /// §10fl: DuckDB's bulk path — the appender, through a temp table of the chain's
    /// column order, then one INSERT … SELECT (a full) or the upsert (a delta). The
    /// appender wants rows in the target's column order, and `_zbz_copy` is created
    /// in the chain's, so no mapping; it casts text into lists, arrays, timestamps
    /// and decimals itself (measured). Tombstones keep their per-row DELETE.
    fn applyAppendStep(cs: ChainStep, st: *storage.Storage, row_arena: *std.heap.ArenaAllocator) !void {
        var chunk_arena = std.heap.ArenaAllocator.init(cs.client.a);
        defer chunk_arena.deinit();
        const ca = chunk_arena.allocator();
        var rows: std.ArrayList([]const storage.Value) = .empty;
        for (cs.order[cs.from..cs.to]) |ri| {
            _ = row_arena.reset(.retain_capacity);
            const ra = row_arena.allocator();
            var cur = MpCursor{ .bytes = cs.bytes, .off = cs.offsets[ri] };
            const row = try cur.readValue(ra);
            if (row != .arr) return error.ChainObjectMalformed;
            const cells = row.arr;
            if (cs.tomb_idx) |ti| if (ti < cells.len and cells[ti] != .nil) {
                var keyed: std.json.ObjectMap = .empty;
                for (cs.pk) |pc| {
                    for (cs.cols, 0..) |c, i| if (std.mem.eql(u8, c, pc) and i < cells.len) {
                        try keyed.put(ra, pc, try mpToJson(ra, cells[i]));
                    };
                }
                if (try core.planDelete(ra, cs.table, cs.pk, .{ .object = keyed })) |stp| {
                    _ = try cs.client.stepExec(ra, stp);
                }
                continue;
            };
            // ⚠️ Copied into the chunk arena: a text or blob value from the payload is a
            // slice into the row arena, which the next row resets (measured: a chain
            // row's JSON array reached the appender truncated).
            const params = try ca.alloc(storage.Value, cs.cols.len);
            for (params, 0..) |*p, i| {
                const v: storage.Value = if (i < cells.len) try payloadToStorage(ra, cells[i]) else .null;
                p.* = switch (v) {
                    .text => |t| .{ .text = try ca.dupe(u8, t) },
                    .blob => |b| .{ .blob = try ca.dupe(u8, b) },
                    else => v,
                };
            }
            for (cs.vec_idx) |vi| if (vi.i < params.len and params[vi.i] == .blob) {
                params[vi.i] = .{ .text = try core.vecLiteral(ca, vi.kind, params[vi.i].blob, vi.bits) };
            };
            try rows.append(ca, params);
        }
        if (rows.items.len == 0) return;
        const col_list = try core.quotedJoin(cs.a, cs.cols);
        try st.execSimple(try std.fmt.allocPrint(ca, "CREATE OR REPLACE TEMP TABLE _zbz_copy AS SELECT {s} FROM {s} LIMIT 0", .{ col_list, cs.table }));
        try st.dkAppend("_zbz_copy", rows.items);
        if (cs.is_full and cs.wipe_whole) {
            try st.execSimple(try std.fmt.allocPrint(ca, "INSERT INTO {s} ({s}) SELECT {s} FROM _zbz_copy", .{ cs.table, col_list, col_list }));
        } else {
            try st.execSimple(cs.copy_upsert_sql);
        }
        try st.execSimple("DROP TABLE _zbz_copy");
    }

    fn applyCopyStep(cs: ChainStep, st: *storage.Storage, row_arena: *std.heap.ArenaAllocator) !void {
        if (st.engine == .duckdb) return applyAppendStep(cs, st, row_arena);
        // One text buffer for the whole step, reused chunk after chunk: a buffer built
        // fresh per chunk by doubling left every freed size behind in the allocator's
        // cache — measured 590 MB over the document at 50,000 rows a chunk, 43 MB at
        // 10,000 — until the step ended. Retained capacity, one block.
        const buf = cs.copy_buf;
        buf.clearRetainingCapacity();
        var n_live: usize = 0;
        for (cs.order[cs.from..cs.to]) |ri| {
            _ = row_arena.reset(.retain_capacity);
            const ra = row_arena.allocator();
            var cur = MpCursor{ .bytes = cs.bytes, .off = cs.offsets[ri] };
            const row = try cur.readValue(ra);
            if (row != .arr) return error.ChainObjectMalformed;
            const cells = row.arr;
            if (cs.tomb_idx) |ti| if (ti < cells.len and cells[ti] != .nil) {
                var keyed: std.json.ObjectMap = .empty;
                for (cs.pk) |pc| {
                    for (cs.cols, 0..) |c, i| if (std.mem.eql(u8, c, pc) and i < cells.len) {
                        try keyed.put(ra, pc, try mpToJson(ra, cells[i]));
                    };
                }
                if (try core.planDelete(ra, cs.table, cs.pk, .{ .object = keyed })) |stp| {
                    _ = try cs.client.stepExec(ra, stp);
                }
                continue;
            };
            for (cells, 0..) |cell, i| {
                if (i > 0) try buf.append(cs.client.a, '\t');
                const is_array = for (cs.array_idx) |ai| {
                    if (ai == i) break true;
                } else false;
                const is_geom = for (cs.geom_idx) |gi| {
                    if (gi == i) break true;
                } else false;
                const vec: ?VecIdx = for (cs.vec_idx) |vi| {
                    if (vi.i == i) break vi;
                } else null;
                try writeCopyCell(buf, cs.client.a, ra, cell, is_array, is_geom, vec);
            }
            try buf.append(cs.client.a, '\n');
            n_live += 1;
        }
        if (n_live == 0) return;
        const col_list = try core.quotedJoin(cs.a, cs.cols);
        if (cs.is_full and cs.wipe_whole) {
            const copy_sql = try std.fmt.allocPrintSentinel(cs.a, "COPY {s} ({s}) FROM STDIN", .{ cs.table, col_list }, 0);
            try st.pgCopy(copy_sql, buf.items);
            return;
        }
        // A delta: through a temporary table, then the upsert's own conflict clause.
        try st.execSimple(try std.fmt.allocPrint(cs.a, "CREATE TEMP TABLE _zbz_copy (LIKE {s}) ON COMMIT DROP", .{cs.table}));
        const copy_sql = try std.fmt.allocPrintSentinel(cs.a, "COPY _zbz_copy ({s}) FROM STDIN", .{col_list}, 0);
        try st.pgCopy(copy_sql, buf.items);
        try st.execSimple(cs.copy_upsert_sql);
    }

    /// One cell in COPY text. Bytes are bytea's `\\x` hex, or bare EWKB hex into a
    /// PostGIS column; a JSON array text becomes the literal for an array column.
    fn writeCopyCell(out: *std.ArrayList(u8), a: std.mem.Allocator, ra: std.mem.Allocator, p: msgpack.Payload, is_array: bool, is_geom: bool, vec: ?VecIdx) !void {
        switch (p) {
            .nil => try out.appendSlice(a, "\\N"),
            .bool => |b| try out.append(a, if (b) 't' else 'f'),
            .int => |i| try out.print(a, "{d}", .{i}),
            .uint => |u| try out.print(a, "{d}", .{u}),
            .float => |f| try out.print(a, "{d}", .{f}),
            .str => |v| {
                var txt: []const u8 = try core.pgTsToWire(ra, v.value());
                if (is_array) txt = try jsonArrayToLiteral(ra, txt);
                try copyEscape(out, a, txt);
            },
            .bin => |b| {
                // §10fg: a pgvector/bit cell goes in as its text form.
                if (vec) |vi| {
                    try copyEscape(out, a, try core.vecLiteral(ra, vi.kind, b.value(), vi.bits));
                    return;
                }
                if (!is_geom) try out.appendSlice(a, "\\\\x");
                for (b.value()) |byte| try out.print(a, "{x:0>2}", .{byte});
            },
            else => try copyEscape(out, a, try core.valueToString(ra, try mpToJson(ra, p))),
        }
    }

    fn copyEscape(out: *std.ArrayList(u8), a: std.mem.Allocator, s: []const u8) !void {
        for (s) |ch| switch (ch) {
            '\\' => try out.appendSlice(a, "\\\\"),
            '\t' => try out.appendSlice(a, "\\t"),
            '\n' => try out.appendSlice(a, "\\n"),
            '\r' => try out.appendSlice(a, "\\r"),
            else => try out.append(a, ch),
        };
    }

    /// A chain cell, straight from its msgpack payload to a bind: the shapes
    /// `chainCellToStorage` gives a JSON value, without the JSON value.
    fn payloadToStorage(a: std.mem.Allocator, p: msgpack.Payload) !storage.Value {
        return switch (p) {
            .nil => .null,
            .bool => |b| .{ .boolean = b },
            .int => |i| .{ .integer = i },
            .uint => |u| if (u <= std.math.maxInt(i64)) storage.Value{ .integer = @intCast(u) } else storage.Value{ .real = @floatFromInt(u) },
            .float => |f| .{ .real = f },
            .str => |v| .{ .text = try core.pgTsToWire(a, v.value()) },
            .bin => |b| .{ .blob = b.value() },
            else => .{ .text = try core.valueToString(a, try mpToJson(a, p)) },
        };
    }

    /// The walk over a step's `rows` (§10fa): every row's offset, and the first
    /// primary-key cell as text (a str's bytes sliced from the document, an integer
    /// rendered), for the sort. Each row is decoded once into a scratch arena.
    const RowIndex = struct { offsets: []usize, keys: []const []const u8 };

    fn indexRows(self: *SyncClient, a: std.mem.Allocator, cur: *MpCursor, nrows: usize, cols: []const []const u8, pk: []const []const u8) !RowIndex {
        const offsets = try a.alloc(usize, nrows);
        const keys = try a.alloc([]const u8, nrows);
        const ki: ?usize = if (pk.len > 0) indexOf(cols, pk[0]) else null;
        var scratch = std.heap.ArenaAllocator.init(self.a);
        defer scratch.deinit();
        for (0..nrows) |i| {
            offsets[i] = cur.off;
            keys[i] = "";
            _ = scratch.reset(.retain_capacity);
            const sa = scratch.allocator();
            // The key cell without decoding the row: array header, then the cells
            // before it skipped, then its bytes; the lib decodes what the peek cannot.
            var peek = cur.*;
            const ncells = peek.readArrayLen() catch null;
            if (ki) |k| if (ncells != null and k < ncells.?) {
                var ok = true;
                for (0..k) |_| peek.skipValue(sa) catch {
                    ok = false;
                    break;
                };
                if (ok) {
                    if (peek.peekStr()) |sl| {
                        keys[i] = sl;
                    } else {
                        const v = peek.readValue(sa) catch msgpack.Payload{ .nil = {} };
                        if (v == .int) keys[i] = try std.fmt.allocPrint(a, "{d:0>20}", .{v.int}) else if (v == .uint) keys[i] = try std.fmt.allocPrint(a, "{d:0>20}", .{v.uint});
                    }
                }
            };
            try cur.skipValue(sa);
        }
        return .{ .offsets = offsets, .keys = keys };
    }

    /// Row indices ordered by key (the sort of §10ez), on the index above.
    fn sortedByKeys(a: std.mem.Allocator, keys: []const []const u8) ![]usize {
        const order = try a.alloc(usize, keys.len);
        for (order, 0..) |*o, i| o.* = i;
        const Ctx = struct {
            keys: []const []const u8,
            fn lessThan(self: @This(), x: usize, y: usize) bool {
                return std.mem.order(u8, self.keys[x], self.keys[y]) == .lt;
            }
        };
        std.sort.pdq(usize, order, Ctx{ .keys = keys }, Ctx.lessThan);
        return order;
    }

    /// A seed from the seeding leaf's mirrors when there is one, else (or when the leaf
    /// cannot serve it) from the hub. The leaf "cannot serve it" when anything about its
    /// copy would make the client wait or fail: no manifest yet, a manifest older than the
    /// stream or the replica, an object not mirrored yet, the leaf unreachable. Retrying
    /// from the hub replays the chain from the stored watermark, as any failed seed does
    /// on its next turn; a failure of the replica itself fails again there and is returned.
    const DeltaPair = struct { table: []const u8, tenant: []const u8 };

    /// The delta path on a reopen (core.streamDeltaChoice): for each stream with no gap,
    /// whether every (table, tenant) depending on it may take its chain instead of the
    /// CDC to the chain's cut — decided before any object is fetched, the same on the
    /// hub or a seeding leaf. Returns the pairs to seed by choice. Any failure answers
    /// "replay the CDC", which is never wrong.
    fn chooseDeltas(self: *SyncClient, a: std.mem.Allocator, gapped: *const std.array_hash_map.String(i64)) ![]const DeltaPair {
        var out: std.ArrayList(DeltaPair) = .empty;
        var streams: std.array_hash_map.String(void) = .empty;
        for (self.followed) |table| {
            if (self.isOnDemand(table)) continue;
            const st = self.states.get(table) orelse continue;
            for (self.tenantsFor(st)) |tenant| try streams.put(a, try self.routeFor(a, tenant), {});
        }
        var sit = streams.iterator();
        while (sit.next()) |se| {
            const stream = se.key_ptr.*;
            if (gapped.contains(stream) or self.dark.contains(stream)) continue;
            const pick = self.streamDeltas(a, stream, gapped) catch |err| {
                log.info("{s}: delta path not weighed ({s}) — replaying its CDC backlog", .{ stream, @errorName(err) });
                continue;
            };
            try out.appendSlice(a, pick);
        }
        return out.items;
    }

    fn streamDeltas(self: *SyncClient, a: std.mem.Allocator, stream: []const u8, gapped: *const std.array_hash_map.String(i64)) ![]const DeltaPair {
        const stored: i64 = @intCast(try self.storedSeq(stream));
        const facts = try self.streamFacts(stream);
        const Dep = struct { pair: DeltaPair, man: Value, watermark: ?[]const u8, src: @import("nats").JetStream };
        var deps: std.ArrayList(Dep) = .empty;
        var whys: std.ArrayList([]const u8) = .empty;
        var low_cut: ?i64 = null;
        for (self.followed) |table| {
            if (self.isOnDemand(table)) continue;
            const st = self.states.get(table) orelse continue;
            for (self.tenantsFor(st)) |tenant| {
                const route = try self.routeFor(a, tenant);
                const own = std.mem.eql(u8, route, stream);
                const shared = !own and if (st.shared_route) |sr| std.mem.eql(u8, sr, stream) else false;
                if (!own and !shared) continue;
                // Seeded this pass anyway (never seeded, or its other route gapped): the
                // gap path owns it; keep the stream on its CDC.
                const seeded = (try self.st.query(a, "SELECT tbl FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } })).len > 0;
                const other_gapped = gapped.contains(route) or (if (st.shared_route) |sr| gapped.contains(sr) else false);
                if (!seeded or other_gapped) {
                    try whys.append(a, "seeding-owed");
                    continue;
                }
                const hub_only = self.reconciling.contains(route);
                var src = if (hub_only) self.t.js else (self.t.seed_js orelse self.t.js);
                const key = try std.fmt.allocPrint(a, "{s}.{s}", .{ tenant, table });
                const man_bytes = (try transport.Transport.kvGetIn(src, a, self.kv_generations, key)) orelse blk: {
                    src = self.t.js;
                    break :blk (try transport.Transport.kvGetIn(src, a, self.kv_generations, key)) orelse {
                        try whys.append(a, "no-cut");
                        continue;
                    };
                };
                const man = (try std.json.parseFromSlice(Value, a, man_bytes, .{})).value;
                const wm_rows = try self.st.query(a, "SELECT watermark FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } });
                const watermark: ?[]const u8 = if (wm_rows.len > 0 and wm_rows[0][0] == .text) wm_rows[0][0].text else null;
                // The cut on THIS stream, on the incarnation it was taken on.
                const k_stream = if (own) "cdc_stream" else "shared_cdc_stream";
                const k_created = if (own) "cdc_stream_created" else "shared_cdc_stream_created";
                const k_cut = if (own) "cutoff_seq" else "shared_cutoff_seq";
                const m_stream = if (man.object.get(k_stream)) |v| (if (v == .string) v.string else "") else "";
                const m_created = if (man.object.get(k_created)) |v| (if (v == .string) v.string else "") else "";
                const same = std.mem.eql(u8, m_stream, stream) and (m_created.len == 0 or facts.created.len == 0 or std.mem.eql(u8, m_created, facts.created));
                const cut: ?i64 = if (!same) null else if (man.object.get(k_cut)) |v| (if (v == .integer) v.integer else null) else null;
                const e = try core.deltaEligible(a, man, watermark, stored, cut);
                try whys.append(a, e.why);
                if (cut) |c| low_cut = if (low_cut) |l| @min(l, c) else c;
                try deps.append(a, .{ .pair = .{ .table = table, .tenant = tenant }, .man = man, .watermark = watermark, .src = src });
            }
        }
        // Every dependent must be eligible before any object is fetched.
        var choice = core.streamDeltaChoice(whys.items, 0, 1);
        var backlog: i64 = -1;
        var delta_bytes: i64 = -1;
        var matched: i64 = -1;
        if (choice.take) {
            matched = self.filterMessages(a, stream) catch -1;
            backlog = core.cdcBacklogBytes(stored, low_cut orelse stored, @intCast(facts.messages), @intCast(facts.bytes), matched);
            delta_bytes = 0;
            for (deps.items) |d| {
                const plan = try core.planFromManifest(a, d.man, d.watermark);
                const bucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.gen_bucket_prefix, d.pair.tenant });
                for (plan.array.items) |step| {
                    const name = if (step.object.get("name")) |v| (if (v == .string) v.string else "") else "";
                    const size = transport.ObjectPull.sizeIn(d.src, a, bucket, name) catch transport.ObjectPull.sizeIn(self.t.js, a, bucket, name) catch {
                        delta_bytes = -1;
                        break;
                    };
                    delta_bytes += @intCast(size);
                }
                if (delta_bytes < 0) break;
            }
            choice = core.streamDeltaChoice(whys.items, delta_bytes, backlog);
        }
        if (measure_enabled) log.info("measure {{\"m\":\"delta_choice\",\"stream\":\"{s}\",\"take\":{},\"why\":\"{s}\",\"dependents\":{d},\"stored\":{d},\"cut\":{d},\"matched_messages\":{d},\"backlog_bytes\":{d},\"delta_bytes\":{d},\"t0_ms\":{d}}}", .{ stream, choice.take, choice.why, whys.items.len, stored, low_cut orelse -1, matched, backlog, delta_bytes, nowMillis() });
        if (!choice.take) return &.{};
        log.info("{s}: {d} message(s) behind — taking the chains' deltas ({d} KiB) over the CDC backlog (~{d} KiB) for {d} table(s)", .{ stream, (low_cut orelse stored) - stored, @divTrunc(delta_bytes, 1024), @divTrunc(backlog, 1024), deps.items.len });
        const out = try a.alloc(DeltaPair, deps.items.len);
        for (deps.items, 0..) |d, i| out[i] = d.pair;
        return out;
    }

    /// The messages on `stream` this client's filters match, from the stream's per-subject
    /// counts (STREAM.INFO with `subjects_filter`): the share of the stream a backlog is
    /// made of, for core.cdcBacklogBytes.
    fn filterMessages(self: *SyncClient, a: std.mem.Allocator, stream: []const u8) !i64 {
        var total: i64 = 0;
        const subject = try self.t.js.apiSubject(a, "STREAM.INFO.{s}", .{stream});
        for (try self.cdcFilters(a, stream)) |f| {
            const body = try std.fmt.allocPrint(a, "{{\"subjects_filter\":\"{s}\"}}", .{f});
            const msg = try self.t.js.nc.request(subject, body, self.t.js.opts.request_timeout);
            defer msg.deinit();
            const v = try std.json.parseFromSliceLeaky(Value, a, msg.data, .{});
            if (v != .object or v.object.get("error") != null) return error.StreamInfoRefused;
            const state = v.object.get("state") orelse return error.StreamInfoRefused;
            const subjects = if (state == .object) state.object.get("subjects") else null;
            if (subjects) |sv| if (sv == .object) {
                var it = sv.object.iterator();
                while (it.next()) |e| if (e.value_ptr.* == .integer) {
                    total += e.value_ptr.integer;
                };
            };
        }
        return total;
    }

    fn applyChain(self: *SyncClient, table: []const u8, tenant: []const u8) !void {
        // A route under reconciliation seeds from the hub only: a leaf's copy may be
        // behind the very commit the reconciliation is about.
        const hub_only = blk: {
            var qa = std.heap.ArenaAllocator.init(self.a);
            defer qa.deinit();
            break :blk self.reconciling.contains(try self.routeFor(qa.allocator(), tenant));
        };
        if (!hub_only) if (self.t.seed_js) |seed| {
            if (self.applyChainFrom(table, tenant, seed, true)) |_| return else |err| {
                if (err == error.SeedStale)
                    log.info("{s}: the seeding leaf's copy is behind ({s}) — seeding from the hub", .{ table, tenant })
                else
                    log.warn("{s}: seeding from the leaf failed ({s}) — seeding from the hub", .{ table, @errorName(err) });
            }
        };
        return self.applyChainFrom(table, tenant, self.t.js, false);
    }

    /// ZB_MEASURE: one chain step. A streamed step overlaps fetch, inflate and apply, so
    /// its phases are the reader's split, and only `ms` (the step's wall time) is whole.
    fn measureStep(table: []const u8, tenant: []const u8, step: Value, is_full: bool, bytes: u64, rows: usize, t0: i64, ph0: [4]i64, ph: [4]i64, streamed: bool) void {
        log.info("measure {{\"m\":\"step\",\"table\":\"{s}\",\"tenant\":\"{s}\",\"object\":\"{s}\",\"kind\":\"{s}\",\"bytes\":{d},\"rows\":{d},\"t0_ms\":{d},\"ms\":{d},\"fetch_ms\":{d},\"inflate_ms\":{d},\"decode_ms\":{d},\"apply_ms\":{d},\"streamed\":{}}}", .{
            table, tenant, step.object.get("name").?.string, if (is_full) "full" else "delta", bytes, rows, t0, msNow() - t0, ph[0] - ph0[0], ph[1] - ph0[1], ph[2] - ph0[2], ph[3] - ph0[3], streamed,
        });
    }

    fn applyChainFrom(self: *SyncClient, table: []const u8, tenant: []const u8, src: @import("nats").JetStream, from_seed: bool) !void {
        // Per-call: a seed can be megabytes, and it is dead the moment it is applied.
        // Only `seed_stream` leaves this arena, duped into the client arena explicitly
        // below.
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        const chain_t0 = nowMillis();
        const key = try std.fmt.allocPrint(a, "{s}.{s}", .{ tenant, table });
        const man_bytes = (try transport.Transport.kvGetIn(src, a, self.kv_generations, key)) orelse {
            if (from_seed) return error.SeedStale;
            log.info("{s}: no chain yet ({s})", .{ table, tenant });
            return;
        };
        const man = (try std.json.parseFromSlice(Value, a, man_bytes, .{})).value;

        // §10df: a manifest built BEFORE the re-seed was asked for cannot serve it —
        // seeding from it would record the new epoch over the old data. The descriptor
        // (the epoch we hold) and the producer's full arrive on independent clocks;
        // wait for the manifest to catch up, retried on the next poll or sync.
        const man_epoch: i64 = if (man.object.get("seed_epoch")) |v| (if (v == .integer) v.integer else 0) else 0;
        const want_epoch: i64 = if (self.states.get(table)) |s0| s0.seed_epoch else 0;
        if (man_epoch < want_epoch) {
            if (from_seed) return error.SeedStale;
            log.warn("{s}: chain g{d} predates the re-seed (epoch {d} < {d}) — waiting for the producer's full", .{ table, if (man.object.get("gen")) |v| v.integer else 0, man_epoch, want_epoch });
            self.reseed_pending = true;
            return;
        }

        const wm_rows = try self.st.query(a, "SELECT watermark FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } });
        const watermark: ?[]const u8 = if (wm_rows.len > 0 and wm_rows[0][0] == .text) wm_rows[0][0].text else null;

        const plan = try core.planFromManifest(a, man, watermark);
        // A seeding leaf's manifest can arrive before its objects do (two mirrors). Every object
        // of the plan must be there BEFORE anything changes — a fence's PREPARE included — or
        // the hub's chain is the one used.
        if (from_seed) {
            const leaf_bucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.gen_bucket_prefix, tenant });
            for (plan.array.items) |step| {
                const name = if (step == .object) (if (step.object.get("name")) |v| (if (v == .string) v.string else "") else "") else "";
                _ = transport.ObjectPull.sizeIn(src, a, leaf_bucket, name) catch {
                    log.info("{s}: the seeding leaf's manifest names {s}, which its cache does not hold yet — seeding from the hub", .{ table, name });
                    return error.SeedStale;
                };
            }
        }
        // D2's destruction guard: a full from a chain older than this replica's
        // position would destroy rows CDC will never re-deliver.
        const cdc_stream = if (man.object.get("cdc_stream")) |v| (if (v == .string) v.string else "") else "";
        // The delta path approved a manifest; this is the one read now. Checked again
        // before any row changes: a newer base published in between (or the hub's copy
        // read on fallback) may carry an absence its deltas cannot.
        if (self.applying_by_choice) {
            const route = try self.routeFor(a, tenant);
            const stored_r: i64 = @intCast(try self.storedSeq(route));
            const created_now: []const u8 = if (self.streamFacts(route)) |f| f.created else |_| "";
            const m_created = if (man.object.get("cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
            const same = std.mem.eql(u8, cdc_stream, route) and (m_created.len == 0 or created_now.len == 0 or std.mem.eql(u8, m_created, created_now));
            const cut_r: ?i64 = if (!same) null else if (man.object.get("cutoff_seq")) |v| (if (v == .integer) v.integer else null) else null;
            const e = try core.deltaEligible(a, man, watermark, stored_r, cut_r);
            if (!e.take) {
                log.info("{s}: the chain read for the delta path is no longer eligible ({s}, g{d}) — nothing applied; the CDC replays", .{ table, e.why, if (man.object.get("gen")) |v| v.integer else 0 });
                return error.DeltaPathRefused;
            }
        }
        // Final for this whole call: a client handle is single-threaded and nothing below applies a CDC
        // event (the tails are read by `poll`), so the position cannot move while a full downloads and
        // a plain full cannot be overtaken the way the TS client's can (libzb.ts `settleBeforeFull`).
        const pos: i64 = if (cdc_stream.len > 0) @intCast(try self.storedSeq(cdc_stream)) else 0;
        const shared_stream_m = if (man.object.get("shared_cdc_stream")) |v| (if (v == .string) v.string else "") else "";
        // The fence (the recovery model's §3): a chain cut behind this replica's position
        // replaces the pair's rows, and its routes move back to the chain's cuts in the
        // anchor's own transaction; the events after the cuts replay. A follower stays
        // ahead of every new cut, so refusing (D2) left it without an anchor for as long
        // as writes went on (recreate_recovery.py checks 1 and 3). Only when this pair is
        // the sole one on those routes: a rewind would replay other tables' applied
        // events onto them, and their applied frontiers are not kept yet — there D2's
        // refusal stands. Decided after the splice tests below: the stream must still
        // hold every event after the cut, on the incarnation the chain was cut on.
        // A fence interrupted before its anchor's commit (`_zbz_fence`) is still owed: the
        // retry is a fence too, with every proof, though its cursor now sits at the cut.
        var fence = false;
        // The tables the fence leaves untouched, each with the route it rewinds: they get
        // an applied frontier in PREPARE.
        var untouched: std.ArrayList(Untouched) = .empty;
        // The unseeded pairs of the routes this fence rewinds: replaced WITH it, never left untouched (the joint fence).
        var joiners: std.ArrayList(Joiner) = .empty;
        const predates = core.fullPredatesReplica(man, plan.array, pos);
        const pending = (try self.st.query(a, "SELECT 1 FROM _zbz_fence WHERE tbl = ? AND tenant = ?", &.{ .{ .text = table }, .{ .text = tenant } })).len > 0;
        if (predates or pending) {
            // A fence is taken from a seeding leaf's chain too (the recovery model's §6): its
            // cut and identities have their hub meaning, and every proof below reads the HUB's
            // stream — the incarnation it was cut on, the event after the cut still retained.
            // A leaf chain whose suffix the hub no longer holds is `SeedStale` below, as before.
            // A rewind of the own route (the chain behind the cursor) replays its events to
            // every table on it: the others are left untouched (each keeps an applied
            // frontier) when their coverage is known; a pending retry already at or before
            // this cut rewinds nothing there.
            if (predates) {
                const sc = try self.fenceScope(a, table, tenant, &.{cdc_stream});
                if (sc.refused) |why| {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): {s}", .{ table, why });
                    if (pending) self.reseed_pending = true;
                    return;
                }
                try untouched.appendSlice(a, sc.untouched);
                if (try self.resolveJoiners(a, sc.unseeded, cdc_stream, &joiners)) |why| {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): {s}", .{ table, why });
                    if (pending) self.reseed_pending = true;
                    return;
                }
            }
            fence = true;
        }
        // §10ei: a chain older than the STREAM cannot splice — the events between its
        // cutoff and the oldest message the stream still holds are gone, and a client
        // that seeded from it and read on would carry the hole for ever. The contract
        // (§10eg) keeps the age above two cadences so this never happens in a healthy
        // deployment; a size valve, a purge or a too-short age breaks it, and then the
        // honest move is to wait for the producer's next generation, polled each turn.
        const cutoff_seq: i64 = if (man.object.get("cutoff_seq")) |v| (if (v == .integer) v.integer else 0) else 0;
        // The incarnation of the stream this manifest was cut on (its `created`); absent
        // in manifests from before the field.
        const man_created = if (man.object.get("cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
        // What the seed gate may anchor on: the manifest's cutoff_seq — but only on the
        // stream incarnation it was cut on. A manifest naming another incarnation was
        // cut before a recreate: its seq means nothing here and gates nothing. Without
        // the field, the `restarted` heuristic (cutoff beyond last_seq) stands in.
        var gate_seq: i64 = cutoff_seq;
        // §10ja (core.ts's shell): checked whenever the field is PRESENT, 0 included — a
        // chain cut on an empty stream predates a stream that now starts past 1.
        const has_cutoff_seq = man.object.get("cutoff_seq") != null;
        // The fence's own-route condition, proven below: the stream read, on the
        // incarnation the chain was cut on, still holding the event after the cut.
        var own_replayable = false;
        // The hub's newest event on the route, for the cost of the replay (a leaf's chain is
        // accepted however old while its suffix is replayable; its age and the CDC left to take
        // from the hub are reported, so a cost-based fallback can be decided on evidence).
        var own_last: i64 = -1;
        if (cdc_stream.len > 0 and has_cutoff_seq) {
            if (self.streamFacts(cdc_stream)) |info| {
                const first: i64 = @intCast(info.first_seq);
                const last: i64 = @intCast(info.last_seq);
                if (man_created.len > 0 and info.created.len > 0) {
                    if (!std.mem.eql(u8, man_created, info.created)) {
                        log.info("{s}: chain g{d} was cut on a previous incarnation of {s} (created {s}, now {s}) — seeding it, gating nothing until a newer generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cdc_stream, man_created, info.created });
                        gate_seq = 0;
                    } else {
                        _ = self.restarted.remove(cdc_stream);
                    }
                } else if (self.restarted.contains(cdc_stream)) {
                    if (cutoff_seq > last) {
                        log.info("{s}: chain g{d} was cut before {s} restarted (cutoff seq {d} beyond last_seq {d}) — seeding it, gating nothing until a newer generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cdc_stream, cutoff_seq, last });
                        gate_seq = 0;
                    } else {
                        _ = self.restarted.remove(cdc_stream);
                    }
                }
                if (cutoff_seq + 1 < first) {
                    if (from_seed) return error.SeedStale;
                    log.warn("{s}: chain g{d} predates the stream (cutoff seq {d} < first {d} on {s}) — the events between are gone; waiting for the producer's next generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cutoff_seq, first, cdc_stream });
                    self.reseed_pending = true;
                    return;
                }
                if (gate_seq == cutoff_seq and self.cutRewritten(a, cdc_stream, cutoff_seq, first, manText(man, "cutoff_id"))) {
                    if (from_seed) return error.SeedStale; // a leaf keeps the manifest its hub lost
                    log.warn("{s}: chain g{d} was cut at {d} on {s}, where NATS now holds another message — waiting for the producer's next generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cutoff_seq, cdc_stream });
                    self.reseed_pending = true;
                    return;
                }
                own_replayable = gate_seq == cutoff_seq and man_created.len > 0 and info.created.len > 0;
                own_last = last;
            } else |_| {}
        }
        if (fence and !own_replayable) {
            if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
            log.warn("{s}: chain predates replica — refusing the full (D2): its cut on {s} cannot be proven replayable (stream unread, or another incarnation)", .{ table, cdc_stream });
            self.reseed_pending = true;
            return;
        }
        // §10lw: the same splice test on the SHARED route — a tenant table's open-tenant
        // rows ride CDC_PUBLIC. A shared cut below its oldest message: the rows between are
        // gone from the stream and not in the chain; wait for the next generation. A cut on
        // a previous incarnation of the stream proves nothing there.
        var shared_seq: ?i64 = null;
        var shared_proven = false;
        if (man.object.get("shared_cutoff_seq")) |sv| if (sv == .integer and sv.integer >= 0) {
            const sstream = if (man.object.get("shared_cdc_stream")) |v| (if (v == .string) v.string else "") else "";
            const screated = if (man.object.get("shared_cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
            // ZB_TEST_SHARED_UNREADABLE (recreate_recovery.py check 4): the shared route's
            // lookup fails while the own route reads — the fence must refuse, not skip it.
            const sfacts: anyerror!StreamFacts = if (test_faults and std.c.getenv("ZB_TEST_SHARED_UNREADABLE") != null) error.TestUnreadable else self.streamFacts(sstream);
            if (sstream.len > 0) if (sfacts) |info| {
                const same = screated.len == 0 or info.created.len == 0 or std.mem.eql(u8, screated, info.created);
                if (same) {
                    const first: i64 = @intCast(info.first_seq);
                    if (sv.integer + 1 < first) {
                        if (from_seed) return error.SeedStale;
                        log.warn("{s}: chain g{d} predates {s} (shared cut {d} < first {d}) — its open-tenant rows between are gone; waiting for the producer's next generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, sstream, sv.integer, first });
                        self.reseed_pending = true;
                        return;
                    }
                    if (self.cutRewritten(a, sstream, sv.integer, first, manText(man, "shared_cutoff_id"))) {
                        if (from_seed) return error.SeedStale;
                        log.warn("{s}: chain g{d} was cut at {d} on {s}, where NATS now holds another message — waiting for the producer's next generation", .{ table, if (man.object.get("gen")) |v| v.integer else 0, sv.integer, sstream });
                        self.reseed_pending = true;
                        return;
                    }
                    shared_seq = sv.integer;
                    shared_proven = screated.len > 0 and info.created.len > 0;
                }
            } else |_| {};
        };
        // A pair that rides a shared route (a tenant table's open-tenant rows on CDC_PUBLIC)
        // depends on it: under the fence its coverage there must be PROVEN — a certificate
        // present, its stream read, on the same incarnation. Unknown coverage refuses the
        // fence; it is never a route left out. Past the shared cut, the route rewinds too.
        const pair_shared: ?[]const u8 = if (self.states.get(table)) |s0| s0.shared_route else null;
        // The shared route is judged on its own position and cut: the two streams are read independently,
        // so it can be past its cut while the own route is behind theirs (`predates` is the own route's).
        // A full deletes the open-tenant rows back to that cut, behind a cursor that never replays them.
        // Only the shared route rewinds then: the own scope is not consulted, its cursor stays.
        if (!fence) if (pair_shared) |sr| {
            if (core.fullPredatesSharedReplica(plan.array, shared_seq, @intCast(try self.storedSeq(sr)))) {
                fence = true;
                if (!own_replayable) {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): its cut on {s} cannot be proven replayable (stream unread, or another incarnation)", .{ table, cdc_stream });
                    self.reseed_pending = true;
                    return;
                }
            }
        };
        var shared_rewind: ?i64 = null;
        if (fence) if (pair_shared) |sr| {
            const q = shared_seq orelse {
                if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                log.warn("{s}: chain predates replica — refusing the full (D2): its coverage on {s} is unknown (no certificate, the stream unread, or another incarnation)", .{ table, sr });
                self.reseed_pending = true;
                return;
            };
            if (!shared_proven or !std.mem.eql(u8, sr, shared_stream_m)) {
                if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                log.warn("{s}: chain predates replica — refusing the full (D2): its shared cut on {s} cannot be proven replayable", .{ table, sr });
                self.reseed_pending = true;
                return;
            }
            if (@as(i64, @intCast(try self.storedSeq(sr))) > q) {
                const sc = try self.fenceScope(a, table, tenant, &.{sr});
                if (sc.refused) |why| {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): {s}", .{ table, why });
                    self.reseed_pending = true;
                    return;
                }
                try untouched.appendSlice(a, sc.untouched);
                if (try self.resolveJoiners(a, sc.unseeded, sr, &joiners)) |why| {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): {s}", .{ table, why });
                    self.reseed_pending = true;
                    return;
                }
                shared_rewind = q;
            }
        };

        const st = self.states.getPtr(table).?;
        // The fence's PREPARE, before any row changes: the pair durably unseeded and its
        // routes' cursors at the cuts, in one transaction. A failure or a crash from here
        // to the anchor's commit leaves "unseeded, cursor at the cut" — the next pass seeds
        // again, and the tail replays from the cut meanwhile (a rewind never skips) — never
        // replaced rows under the old cursor. The in-memory anchors on those routes go with
        // it: an old gate above the cut would drop the very events that must replay.
        if (fence) {
            // The applied frontiers of the tables left untouched: at each rewound route's
            // CURRENT position, which certifies them (R2). Their stream identity is the one
            // the chain's cut was proven on (R4): the stored identity must be that same one.
            const FrontierWrite = struct { table: []const u8, stream: []const u8, created: []const u8, seq: i64 };
            var writes: std.ArrayList(FrontierWrite) = .empty;
            const shared_pos: i64 = if (shared_rewind != null) @intCast(try self.storedSeq(shared_stream_m)) else 0;
            const shared_created_p: []const u8 = if (man.object.get("shared_cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
            for (untouched.items) |u| {
                const is_own = std.mem.eql(u8, u.stream, cdc_stream);
                const created: []const u8 = if (is_own) man_created else shared_created_p;
                const at: i64 = if (is_own) pos else shared_pos;
                const stored_created = try self.storedCreated(a, u.stream);
                if (created.len == 0 or stored_created == null or !std.mem.eql(u8, stored_created.?, created)) {
                    if (from_seed) return error.SeedStale; // the hub's chain is asked, and judged by the same proofs
                    log.warn("{s}: chain predates replica — refusing the full (D2): {s} stays untouched on {s} only if its position and the chain's cut were taken on the same stream incarnation, and that is not settled", .{ table, u.table, u.stream });
                    self.reseed_pending = true;
                    return;
                }
                try writes.append(a, .{ .table = u.table, .stream = u.stream, .created = created, .seq = at });
            }
            const Prep = struct {
                client: *SyncClient,
                a: std.mem.Allocator,
                table: []const u8,
                tenant: []const u8,
                own: []const u8,
                own_seq: i64,
                shared: ?[]const u8,
                shared_seq: i64,
                frontiers: []const FrontierWrite,
                joiners: []const Joiner,
                fn apply(cx: @This(), s: *storage.Storage) !void {
                    _ = try s.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = cx.table }, .{ .text = cx.tenant } });
                    if (cx.joiners.len > 0)
                        _ = try s.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant, joint) VALUES (?, ?, 1) ON CONFLICT (tbl, tenant) DO UPDATE SET joint = 1", &.{ .{ .text = cx.table }, .{ .text = cx.tenant } })
                    else
                        _ = try s.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant) VALUES (?, ?) ON CONFLICT (tbl, tenant) DO NOTHING", &.{ .{ .text = cx.table }, .{ .text = cx.tenant } });
                    // The fenced table is replaced: what it held before is no frontier of its own.
                    _ = try s.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = cx.table }});
                    // The participants: owed like this pair, no anchor, no frontier of their own (they are replaced).
                    for (cx.joiners) |j| {
                        _ = try s.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = j.table }, .{ .text = j.tenant } });
                        _ = try s.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant, joint) VALUES (?, ?, 1) ON CONFLICT (tbl, tenant) DO UPDATE SET joint = 1", &.{ .{ .text = j.table }, .{ .text = j.tenant } });
                        _ = try s.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = j.table }});
                    }
                    try cx.client.persistSeq(cx.own, @intCast(cx.own_seq));
                    if (cx.shared) |sh| try cx.client.persistSeq(sh, @intCast(cx.shared_seq));
                    // After the cursors: a frontier is only ever above the position it guards.
                    // Monotone on the same stream identity (an earlier, interrupted fence may
                    // have written a higher one), replaced on another.
                    for (cx.frontiers) |w| {
                        _ = try s.query(cx.a, "INSERT INTO _zbz_frontier (tbl, stream, created, seq) VALUES (?, ?, ?, ?) ON CONFLICT (tbl, stream) DO UPDATE SET seq = CASE WHEN _zbz_frontier.created = excluded.created AND _zbz_frontier.seq > excluded.seq THEN _zbz_frontier.seq ELSE excluded.seq END, created = excluded.created", &.{ .{ .text = w.table }, .{ .text = w.stream }, .{ .text = w.created }, .{ .integer = w.seq } });
                    }
                }
            };
            // The cursors go to the smallest cut among the participants, on the routes this fence rewinds (the ones whose
            // other tables were looked at: a participant that rides another route too rewinds it in its own turn).
            var own_to: i64 = @min(pos, cutoff_seq);
            var shared_to: i64 = shared_rewind orelse 0;
            for (joiners.items) |j| {
                if (predates) {
                    if (std.mem.eql(u8, j.own_stream, cdc_stream)) own_to = @min(own_to, j.own_cut);
                    if (j.shared_cut != null and std.mem.eql(u8, j.shared_stream, cdc_stream)) own_to = @min(own_to, j.shared_cut.?);
                }
                if (shared_rewind != null) {
                    if (std.mem.eql(u8, j.own_stream, shared_stream_m)) shared_to = @min(shared_to, j.own_cut);
                    if (j.shared_cut != null and std.mem.eql(u8, j.shared_stream, shared_stream_m)) shared_to = @min(shared_to, j.shared_cut.?);
                }
            }
            // Every object of THIS pair's plan too, before anything changes: a joint fence over a chain that cannot be
            // applied would park the routes for nothing.
            if (joiners.items.len > 0) {
                const prebucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.gen_bucket_prefix, tenant });
                for (plan.array.items) |step| {
                    const name = if (step == .object) (if (step.object.get("name")) |v| (if (v == .string) v.string else "") else "") else "";
                    _ = transport.ObjectPull.sizeIn(src, a, prebucket, name) catch {
                        if (from_seed) return error.SeedStale;
                        log.warn("{s}: the joint fence needs {s}, which the object store does not hold: nothing prepared", .{ table, name });
                        self.reseed_pending = true;
                        return;
                    };
                }
            }
            try self.st.transaction(Prep{ .client = self, .a = a, .table = table, .tenant = tenant, .own = cdc_stream, .own_seq = own_to, .shared = if (shared_rewind != null) shared_stream_m else null, .shared_seq = shared_to, .frontiers = writes.items, .joiners = joiners.items }, Prep.apply);
            // Committed: the cursors, the unseeded pair and the owed record are durable, so memory says the same.
            var k: usize = 0;
            while (k < st.anchors.items.len) {
                const s_ = st.anchors.items[k].stream;
                if (std.mem.eql(u8, s_, cdc_stream) or (shared_rewind != null and std.mem.eql(u8, s_, shared_stream_m))) _ = st.anchors.orderedRemove(k) else k += 1;
            }
            self.dropTail(cdc_stream);
            self.resetFlow(cdc_stream);
            if (shared_rewind != null) {
                self.dropTail(shared_stream_m);
                self.resetFlow(shared_stream_m);
            }
            if (joiners.items.len > 0) {
                // The participants are unseeded and owed from here: their in-memory gates and frontiers go (an old gate above
                // the cut would drop the very events that must replay), and the routes open no tail until all of them
                // have committed.
                for (joiners.items) |j| {
                    if (self.states.getPtr(j.table)) |js| {
                        js.frontiers.clearRetainingCapacity();
                        var kk: usize = 0;
                        while (kk < js.anchors.items.len) {
                            const sj = js.anchors.items[kk].stream;
                            if (std.mem.eql(u8, sj, cdc_stream) or (shared_rewind != null and std.mem.eql(u8, sj, shared_stream_m))) _ = js.anchors.orderedRemove(kk) else kk += 1;
                        }
                    }
                }
                try self.joint_parked.put(self.aa(), try self.aa().dupe(u8, cdc_stream), {});
                if (shared_rewind != null) try self.joint_parked.put(self.aa(), try self.aa().dupe(u8, shared_stream_m), {});
            }
            // The durable state is the truth: every table's frontiers back from it. If they cannot
            // be read, the routes STAY parked (no tail opens on them) until they can: the fence is
            // still owed, its retry reads them again.
            self.reloadFrontiers(a) catch |err| {
                log.err("{s}: fence prepared but the applied frontiers could not be read back ({s}) — {s} stays parked until they can; the fence is still owed", .{ table, @errorName(err), cdc_stream });
                try self.frontier_parked.put(self.aa(), try self.aa().dupe(u8, cdc_stream), {});
                if (shared_rewind != null) try self.frontier_parked.put(self.aa(), try self.aa().dupe(u8, shared_stream_m), {});
                return err;
            };
            _ = self.frontier_parked.swapRemove(cdc_stream);
            if (shared_rewind != null) _ = self.frontier_parked.swapRemove(shared_stream_m);
            const age_ms: i64 = if (isoMs(if (man.object.get("cutoff_version")) |v| (if (v == .string) v.string else "") else "")) |t| nowMillis() - t else -1;
            // Greppable by the scenarios: "fence prepared — chain g<gen> cut at <cut> on <stream>". A fence only the
            // SHARED route needs leaves the own cursor where it is, and says so.
            var where_buf: [320]u8 = undefined;
            const where: []const u8 = if (predates)
                std.fmt.bufPrint(&where_buf, "behind position {d}: anchor cleared, cursor at the cut{s}", .{ pos, if (shared_rewind != null) " (the shared route too)" else "" }) catch "behind position"
            else
                std.fmt.bufPrint(&where_buf, "(position {d}, not behind it): anchor cleared; only the shared route {s} is past its cut and goes back to it", .{ pos, shared_stream_m }) catch "(not behind it)";
            log.warn("{s}: fence prepared — chain g{d} cut at {d} on {s} {s}; replacing the rows{s}{s} (chain {d} s old, {d} CDC message(s) after its cut on the hub)", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cutoff_seq, cdc_stream, where, if (writes.items.len > 0) " — the other tables on the route keep their applied frontier" else "", if (from_seed) " [from the seeding leaf]" else "", @divFloor(age_ms, 1000), if (own_last >= 0) own_last - cutoff_seq else -1 });
            if (joiners.items.len > 0) {
                var names: std.ArrayList(u8) = .empty;
                for (joiners.items, 0..) |j, ji| try names.print(a, "{s}{s}", .{ if (ji > 0) ", " else "", j.table });
                log.warn("{s}: fence prepared jointly with {s} (unseeded: owed too, the routes stay parked until all have committed)", .{ table, names.items });
            }
        }
        const bucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.gen_bucket_prefix, tenant });
        var applied: usize = 0;
        var streamed: usize = 0;
        // Phase timers (§10ez): where a seed's time goes — fetch, inflate, decode, apply.
        var ph = [_]i64{ 0, 0, 0, 0 };
        var bytes_total: u64 = 0;
        // §10ez: a seed inserts millions of random keys into a b-tree; SQLite's default
        // page cache is 2 MB, so nearly every insert touched a cold page. 128 MB for the
        // seed, the default back after — the replica's steady state is small.
        self.st.execSimple("PRAGMA cache_size = -131072") catch {};
        defer self.st.execSimple("PRAGMA cache_size = -2000") catch {};
        // The chain's steps put rows back as of ITS cut: a delta's upsert re-inserts a row this
        // table has since deleted (no version rejects an insert onto nothing). Whatever applied
        // frontier the table held (a fence on another table left it) no longer describes its
        // rows, so the events up to it must replay for this table too. Dropped BEFORE the
        // first step: a crash between a step and the commit must not leave rows from the
        // cut under a frontier that skips the events that correct them.
        if (plan.array.items.len > 0 and st.frontiers.items.len > 0) {
            _ = try self.st.query(a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = table }});
            st.frontiers.clearRetainingCapacity();
        }
        // A fence's PREPARE already wrote it; a plain full writes it before its first full chunk.
        var owed = fence;
        for (plan.array.items) |step| {
            // Per-step: `raw`, `blob` and `doc` are three copies of the same seed at
            // their largest; freeing them per step bounds the peak at one step's worth.
            var sa = std.heap.ArenaAllocator.init(self.a);
            defer sa.deinit();
            const step_a = sa.allocator();
            var t_ph = msNow();
            const is_full = std.mem.eql(u8, step.object.get("kind").?.string, "full");
            const step_t0 = t_ph;
            const ph0 = ph;
            const applied0 = applied;
            const raw: []const u8 = if (self.opts.seed_streaming) blk: {
                // The object's size is in its meta, read before any chunk: a small
                // step takes the whole-object path through the same pull reader.
                var pull = try transport.ObjectPull.openIn(self.t, src, step_a, bucket, step.object.get("name").?.string);
                if (pull.size >= self.opts.seed_streaming_above) {
                    defer pull.deinit();
                    if (is_full) try self.oweReplacement(a, st, table, tenant, cdc_stream, shared_stream_m, &owed);
                    applied += try self.applyStepStreaming(step_a, table, tenant, st, man, step, &pull, is_full, &ph);
                    streamed += 1;
                    bytes_total += pull.size;
                    if (measure_enabled) measureStep(table, tenant, step, is_full, pull.size, applied - applied0, step_t0, ph0, ph, true);
                    continue;
                }
                defer pull.deinit();
                break :blk try pull.readAll(step_a);
            } else try self.t.objectGetBytesIn(src, step_a, bucket, step.object.get("name").?.string);
            ph[0] += msNow() - t_ph;
            t_ph = msNow();
            const blob = try maybeZstd(step_a, raw); // §10w: magic-sniffed, mixed chains fine
            ph[1] += msNow() - t_ph;
            t_ph = msNow();
            // §10fa: the document is walked, not decoded. Its keys in the producer's
            // order — columns, rows, then the small ones; `rows` is indexed (offset and
            // key per row) in one pass, everything else read as a value. A document
            // that is not the shape the producer writes (a corrupt or foreign object
            // under the name) is an ERROR the host sees — never a union access that
            // kills the host process.
            var cur = MpCursor{ .bytes = blob };
            const nkeys = cur.readMapLen() catch return error.ChainObjectMalformed;
            var cols: []const []const u8 = &.{};
            var index: ?RowIndex = null;
            var vcol_doc: ?[]const u8 = null;
            for (0..nkeys) |_| {
                const mkey = cur.readStr() catch return error.ChainObjectMalformed;
                if (std.mem.eql(u8, mkey, "columns")) {
                    const v = cur.readValue(step_a) catch return error.ChainObjectMalformed;
                    cols = try jsonStrList(step_a, try mpToJson(step_a, v));
                    for (cols) |col| if (!contains(st.cols, col)) {
                        if (from_seed) return error.SeedStale;
                        log.warn("{s}: chain object {s} names column {s}, which the replica lacks — predates the schema, waiting for the producer's full", .{ table, step.object.get("name").?.string, col });
                        return;
                    };
                } else if (std.mem.eql(u8, mkey, "rows")) {
                    if (cols.len == 0) return error.ChainObjectMalformed;
                    const nrows = cur.readArrayLen() catch return error.ChainObjectMalformed;
                    index = try self.indexRows(step_a, &cur, nrows, cols, st.pk);
                } else {
                    const v = cur.readValue(step_a) catch return error.ChainObjectMalformed;
                    if (std.mem.eql(u8, mkey, "version_column") and v == .str) vcol_doc = v.str.value();
                }
            }
            const idx = index orelse return error.ChainObjectMalformed;
            const vcol_v: ?[]const u8 = vcol_doc orelse (if (man.object.get("version_column")) |v| (if (v == .string) v.string else null) else null);
            const vcol: ?[]const u8 = if (vcol_v != null and contains(cols, vcol_v.?)) vcol_v else null;
            const order = try sortedByKeys(step_a, idx.keys);
            const shape = try self.stepShape(step_a, table, tenant, st.*, cols, vcol, is_full);
            var copy_buf: std.ArrayList(u8) = .empty;
            defer copy_buf.deinit(self.a);
            ph[2] += msNow() - t_ph;
            t_ph = msNow();
            const chunk: usize = if (self.opts.seed_chunk_rows == 0) @max(idx.offsets.len, 1) else self.opts.seed_chunk_rows;
            // Columns checked, rows indexed: the baseline is about to go.
            if (is_full) try self.oweReplacement(a, st, table, tenant, cdc_stream, shared_stream_m, &owed);
            var from: usize = 0;
            while (from < idx.offsets.len or (from == 0 and is_full)) {
                const to = @min(from + chunk, idx.offsets.len);
                const cs = shape.step(self, step_a, blob, idx.offsets, order, from, to, from == 0, &copy_buf);
                self.st.transaction(cs, ChainStep.apply) catch |err| {
                    log.info("{s}: chain step {s} ({s}, rows {d}..{d} of {d}) rolled back: {any} — {s}", .{
                        table, step.object.get("name").?.string, if (is_full) "full" else "delta", from, to, idx.offsets.len, err, self.st.errMsg(),
                    });
                    return err;
                };
                // ZB_TEST_FENCE_ABORT=after_chunk (recreate_recovery.py check 4): a crash with
                // part of the replacement committed and no anchor.
                if (owed and testFenceAbort("after_chunk")) std.process.exit(70);
                if (to == from) break;
                from = to;
            }
            applied += idx.offsets.len;
            ph[3] += msNow() - t_ph;
            bytes_total += raw.len;
            if (measure_enabled) measureStep(table, tenant, step, is_full, raw.len, applied - applied0, step_t0, ph0, ph, false);
        }

        var verified: std.ArrayList(FenceRoute) = .empty;
        // The fence's VERIFY, after staging and before the anchor: the proof taken before
        // the download may be stale — the stream can prune or restart while the rows are
        // replaced. Fresh facts (not this pass's cache) for every route the pair depends
        // on: the same incarnation, and the event after each cut still held. Otherwise no
        // anchor: the pair stays unseeded with its cursor at the cut, which the gap rule
        // then reads as the gap it is — recovery incomplete, a newer chain next.
        if (fence) {
            // ZB_TEST_FENCE_SLEEP_MS=<ms> (recreate_recovery.py check 4): hold before the
            // verify while the test prunes the stream past the cut. A sleep, not a request:
            // a scoped client may publish to no test subject.
            if (test_faults) if (std.c.getenv("ZB_TEST_FENCE_SLEEP_MS")) |v| {
                const ms = std.fmt.parseInt(i64, std.mem.span(v), 10) catch 0;
                log.info("test: fence holding {d} ms before its verify", .{ms});
                if (ms > 0) std.Io.sleep(self.t.conn.io, .fromMilliseconds(ms), .awake) catch {};
            };
            const Route = FenceRoute;
            const shared_created_m = if (man.object.get("shared_cdc_stream_created")) |v| (if (v == .string) v.string else "") else "";
            const routes = [_]?Route{
                .{ .stream = cdc_stream, .cut = cutoff_seq, .created = man_created },
                if (pair_shared != null) Route{ .stream = shared_stream_m, .cut = shared_seq.?, .created = shared_created_m } else null,
            };
            for (routes) |ro| if (ro) |r| {
                _ = self.pass_streams.remove(r.stream);
                const ok_route = if (self.streamFacts(r.stream)) |f|
                    std.mem.eql(u8, f.created, r.created) and @as(i64, @intCast(f.first_seq)) <= r.cut + 1
                else |_|
                    false;
                if (!ok_route) {
                    log.warn("{s}: fence not committed — {s} no longer holds the events after the cut {d} on the incarnation the chain was cut on; the pair stays unseeded with its cursor at the cut (recovery incomplete)", .{ table, r.stream, r.cut });
                    self.reseed_pending = true;
                    return;
                }
                try verified.append(a, r);
            };
            // ZB_TEST_FENCE_ABORT=before_commit: a crash with the rows replaced, the anchor not.
            if (testFenceAbort("before_commit")) std.process.exit(70);
        }

        const seed_lsn: i64 = if (man.object.get("cutoff_lsn")) |v| (if (v == .string) core.lsnToNumber(v.string) else 0) else 0;
        const cv = if (man.object.get("cutoff_version")) |v| (if (v == .string) v.string else "") else "";
        const anchor_seq: i64 = if (cdc_stream.len > 0 and gate_seq > 0) gate_seq else 0;
        // The COMMIT. Under the fence the cursors moved in PREPARE; this makes the pair
        // seeded. Only then the in-memory anchor below: published before, a failed commit
        // would leave a gate the durable state does not have.
        // A full replaces the table's rows: a frontier it held on a route (events up to there
        // already in the OLD rows) says nothing about the NEW ones, whose state is the chain's
        // cut. Deleted with the anchor.
        var replaced_by_full = false;
        for (plan.array.items) |step_| if (step_.object.get("kind")) |kv| {
            if (kv == .string and std.mem.eql(u8, kv.string, "full")) replaced_by_full = true;
        };
        // A participant of a joint fence: while others are still owed it leaves its proofs in the replica (`_zbz_joint_done`);
        // the LAST one proves every earlier participant again, on fresh facts, BEFORE its own commit, and the same
        // transaction either ends the group (the proofs deleted) or owes a lapsed participant again. A crash anywhere in
        // between leaves the owed records, which are the group.
        var joint_mode: JointMode = .none;
        var lapsed: []const Lapsed = &.{};
        if (fence) if (try self.jointFlag(a, table, tenant)) {
            if ((try self.jointOwedOthers(a, table, tenant)) > 0) {
                joint_mode = .more;
            } else {
                lapsed = try self.jointLapsed(a, table, tenant);
                joint_mode = if (lapsed.len == 0) .clean else .lapsed;
            }
        };
        const Commit = struct {
            a: std.mem.Allocator,
            args: []const storage.Value,
            key: []const storage.Value,
            drop_frontier: bool,
            mode: JointMode,
            routes: []const FenceRoute,
            lapsed: []const Lapsed,
            /// The manifest's incarnation: the rows just seeded. Installed as the scope's stamp
            /// with the anchor; writes queued against another incarnation are marked so.
            stamp: ?i64,
            fn apply(cx: @This(), s: *storage.Storage) !void {
                if (cx.stamp) |n| try installStamp(s, cx.a, cx.key[0], cx.key[1], n);
                _ = try s.query(cx.a, "INSERT INTO _zbz_generations (tbl, tenant, watermark, cutoff_lsn, seed_epoch, anchor_stream, anchor_seq, shared_seq, anchor_id, shared_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(tbl, tenant) DO UPDATE SET watermark = excluded.watermark, cutoff_lsn = excluded.cutoff_lsn, seed_epoch = excluded.seed_epoch, anchor_stream = excluded.anchor_stream, anchor_seq = excluded.anchor_seq, shared_seq = excluded.shared_seq, anchor_id = excluded.anchor_id, shared_id = excluded.shared_id", cx.args);
                _ = try s.query(cx.a, "DELETE FROM _zbz_fence WHERE tbl = ? AND tenant = ?", cx.key);
                _ = try s.query(cx.a, "DELETE FROM _zbz_joint_done WHERE tbl = ? AND tenant = ?", cx.key);
                if (cx.drop_frontier) _ = try s.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{cx.key[0]});
                switch (cx.mode) {
                    .none => {},
                    .more => for (cx.routes) |r| {
                        _ = try s.query(cx.a, "INSERT INTO _zbz_joint_done (tbl, tenant, stream, cut, created) VALUES (?, ?, ?, ?, ?)", &.{ cx.key[0], cx.key[1], .{ .text = r.stream }, .{ .integer = r.cut }, .{ .text = r.created } });
                    },
                    .clean => _ = try s.query(cx.a, "DELETE FROM _zbz_joint_done", &.{}),
                    .lapsed => for (cx.lapsed) |l| {
                        _ = try s.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = l.table }, .{ .text = l.tenant } });
                        _ = try s.query(cx.a, "INSERT INTO _zbz_fence (tbl, tenant, joint) VALUES (?, ?, 1) ON CONFLICT (tbl, tenant) DO UPDATE SET joint = 1", &.{ .{ .text = l.table }, .{ .text = l.tenant } });
                        _ = try s.query(cx.a, "DELETE FROM _zbz_frontier WHERE tbl = ?", &.{.{ .text = l.table }});
                        _ = try s.query(cx.a, "DELETE FROM _zbz_joint_done WHERE tbl = ? AND tenant = ?", &.{ .{ .text = l.table }, .{ .text = l.tenant } });
                    },
                }
            }
        };
        try self.st.transaction(Commit{
            .drop_frontier = replaced_by_full,
            .mode = joint_mode,
            .routes = verified.items,
            .lapsed = lapsed,
            .a = a,
            .args = &.{ .{ .text = table }, .{ .text = tenant }, .{ .text = cv }, .{ .integer = seed_lsn }, .{ .integer = st.seed_epoch }, .{ .text = cdc_stream }, .{ .integer = anchor_seq }, if (shared_seq) |q| .{ .integer = q } else .null, manText(man, "cutoff_id"), manText(man, "shared_cutoff_id") },
            .key = &.{ .{ .text = table }, .{ .text = tenant } },
            .stamp = if (man.object.get("incarnation")) |v| (if (v == .integer and v.integer >= 1) v.integer else null) else null,
        }, Commit.apply);
        if (replaced_by_full) st.frontiers.clearRetainingCapacity();
        self.jointAfterCommit(joint_mode, lapsed);
        if (comptime test_faults) if (std.c.getenv("ZB_TEST_SEED_COMMIT_PAUSE_FILE")) |path| {
            log.info("test: seed anchor committed for {s}", .{table});
            while (std.c.access(path, 0) == 0) std.Io.sleep(self.t.conn.io, .fromMilliseconds(25), .awake) catch {};
        };
        // ZB_TEST_FENCE_ABORT=after_commit: a crash with this participant committed, the others of a joint fence not.
        if (testFenceAbort("after_commit")) std.process.exit(70);
        if (fence) log.warn("{s}: fenced — chain g{d} cut at {d} on {s} replaced the rows; the position moved back from {d}, the events after the cut replay{s}", .{ table, if (man.object.get("gen")) |v| v.integer else 0, cutoff_seq, cdc_stream, pos, if (shared_rewind != null) " (the shared route too)" else "" });

        // Anchors (findings 7 + 10): the ONE place the gate may anchor to — per
        // stream (§10fn): this chain's cutoff on the stream it was cut on.
        if (cdc_stream.len > 0) {
            var anchor: SeedAnchor = .{ .stream = try self.aa().dupe(u8, cdc_stream), .seq = 0, .lsn = seed_lsn };
            if (gate_seq > 0) anchor.seq = @intCast(gate_seq);
            tr("{s}: seed anchor on {s}: seq {d} (chain g{d} cutoff_seq {d}, watermark {s}, position {d})", .{ table, cdc_stream, anchor.seq, if (man.object.get("gen")) |v| v.integer else 0, cutoff_seq, if (man.object.get("cutoff_version")) |v| (if (v == .string) v.string else "?") else "?", pos });
            var replaced = false;
            for (st.anchors.items) |*an| if (std.mem.eql(u8, an.stream, cdc_stream)) {
                an.* = anchor;
                replaced = true;
            };
            if (!replaced) try st.anchors.append(self.aa(), anchor);
        }
        // The chain's cutoff is a version this replica has now seen (every seeded row is
        // at or below it): feed the HLC floor, as the TS client does.
        if (cv.len > 0) {
            const norm = try core.normalizeVersion(a, try core.pgTsToWire(a, cv));
            const floor = core.maxVersion(self.seen_floor, norm);
            if (floor.ptr != self.seen_floor.ptr and floor.len <= self.seen_floor_buf.len) {
                @memcpy(self.seen_floor_buf[0..floor.len], floor);
                self.seen_floor = self.seen_floor_buf[0..floor.len];
            }
        }
        // A held event at or below the seed's LSN is inside the chain just applied:
        // superseded, not waiting (the TS client's pruneInboxSeeded).
        try pruneInboxSeeded(&self.st, a, table, seed_lsn);
        self.chain_applied = true;
        // A full replaced the rows: this client's writes still queued lost their optimistic
        // copies with them, so they go back on top (PROTOCOL §7.4c).
        const had_full = for (plan.array.items) |step| {
            const kind = if (step == .object) step.object.get("kind") else null;
            if (kind != null and kind.? == .string and std.mem.eql(u8, kind.?.string, "full")) break true;
        } else false;
        if (had_full) self.reapplyPending(a, table, tenant, !self.multiTenant(st.*)) catch |err| log.err("{s}: re-applying pending writes over the seed failed: {s}", .{ table, @errorName(err) });
        if (measure_enabled) {
            var fulls: usize = 0;
            for (plan.array.items) |step| {
                if (std.mem.eql(u8, step.object.get("kind").?.string, "full")) fulls += 1;
            }
            const full_gen: i64 = if (man.object.get("full")) |f| (if (f == .object) (if (f.object.get("gen")) |g| (if (g == .integer) g.integer else 0) else 0) else 0) else 0;
            log.info("measure {{\"m\":\"chain\",\"table\":\"{s}\",\"tenant\":\"{s}\",\"source\":\"{s}\",\"gen\":{d},\"full_gen\":{d},\"fulls\":{d},\"deltas\":{d},\"rows\":{d},\"bytes\":{d},\"t0_ms\":{d},\"t1_ms\":{d},\"fetch_ms\":{d},\"inflate_ms\":{d},\"decode_ms\":{d},\"apply_ms\":{d},\"streamed\":{d},\"cutoff_version\":\"{s}\",\"cdc_stream\":\"{s}\",\"cutoff_seq\":{d},\"shared_cutoff_seq\":{d},\"cut_age_ms\":{d},\"cdc_behind\":{d}}}", .{
                table,                                      tenant,                                           if (from_seed) "seed" else "hub", if (man.object.get("gen")) |v| v.integer else 0, full_gen, fulls, plan.array.items.len - fulls, applied, bytes_total, chain_t0, nowMillis(), ph[0], ph[1], ph[2], ph[3], streamed, cv, cdc_stream, cutoff_seq, shared_seq orelse -1,
                if (isoMs(cv)) |t| nowMillis() - t else -1, if (own_last >= 0) own_last - cutoff_seq else -1,
            });
        }
        if (streamed > 0) {
            log.info("{s}: seeded {d} row(s) from chain g{d} — fetch {d} ms, inflate {d} ms, decode {d} ms, apply {d} ms ({d} of {d} step(s) streamed: fetch+inflate as read, decode = the stage's sort)", .{ table, applied, if (man.object.get("gen")) |v| v.integer else 0, ph[0], ph[1], ph[2], ph[3], streamed, plan.array.items.len });
        } else {
            log.info("{s}: seeded {d} row(s) from chain g{d} ({s}) — fetch {d} ms, inflate {d} ms, decode {d} ms, apply {d} ms", .{ table, applied, if (man.object.get("gen")) |v| v.integer else 0, tenant, ph[0], ph[1], ph[2], ph[3] });
        }
    }

    /// §10fh: one chain step, streamed. The object is read from the store a chunk at a
    /// time and inflated through a window (StreamInflate); the document's keys are
    /// parsed from the window as they complete — a parse that runs out of bytes before
    /// the source is exhausted just means "read more", after it means malformed. Rows
    /// are copied out of the window into a chunk buffer of `seed_chunk_rows`, indexed,
    /// sorted by key and applied through the same ChainStep as the whole-object path;
    /// the chunk buffer is reused, so a step never holds more than one chunk of rows.
    /// Returns the rows applied.
    fn applyStepStreaming(self: *SyncClient, step_a: std.mem.Allocator, table: []const u8, tenant: []const u8, st: *TableState, man: Value, step: Value, pull: *transport.ObjectPull, is_full: bool, ph: *[4]i64) !usize {
        const name = step.object.get("name").?.string;
        const res = pull;
        var zs = try StreamInflate.init(self.a, res);
        defer zs.deinit();
        var scratch = std.heap.ArenaAllocator.init(self.a);
        defer scratch.deinit();

        var t_ph = msNow();
        const nkeys = try zs.parse(&scratch, MpCursor.readMapLen);
        var cols: []const []const u8 = &.{};
        var nrows: ?usize = null;
        var keys_after: usize = 0;
        for (0..nkeys) |k| {
            const mkey = try step_a.dupe(u8, try zs.parse(&scratch, MpCursor.readStr));
            if (std.mem.eql(u8, mkey, "columns")) {
                // ⚠️ Duped: the value lives in the scratch arena, reset at the next
                // parse — the list sliced into it and read row bytes as column names
                // (the key column was never found; the stage sorted by ordinal, and
                // the apply ran in arrival order: 94 s for what takes 9 s in order).
                const v = try zs.parseValue(&scratch);
                cols = try dupeStrings(step_a, try jsonStrList(scratch.allocator(), try mpToJson(scratch.allocator(), v)));
                for (cols) |col| if (!contains(st.cols, col)) {
                    log.warn("{s}: chain object {s} names column {s}, which the replica lacks — predates the schema, waiting for the producer's full", .{ table, name, col });
                    return error.ChainObjectMalformed;
                };
            } else if (std.mem.eql(u8, mkey, "rows")) {
                if (cols.len == 0) return error.ChainObjectMalformed;
                nrows = try zs.parse(&scratch, MpCursor.readArrayLen);
                keys_after = nkeys - k - 1;
                break;
            } else {
                _ = try zs.parseValue(&scratch);
            }
        }
        const total = nrows orelse return error.ChainObjectMalformed;
        // The version column is needed before the rows, and the document names it
        // after them: the manifest's is the same column, as of the chain's last step.
        const vcol_v: ?[]const u8 = if (man.object.get("version_column")) |v| (if (v == .string) v.string else null) else null;
        const vcol: ?[]const u8 = if (vcol_v != null and contains(cols, vcol_v.?)) vcol_v else null;
        const shape = try self.stepShape(step_a, table, tenant, st.*, cols, vcol, is_full);
        var copy_buf: std.ArrayList(u8) = .empty;
        defer copy_buf.deinit(self.a);
        const chunk_rows: usize = if (self.opts.seed_chunk_rows == 0) @max(total, 1) else self.opts.seed_chunk_rows;

        // On SQLite the rows are STAGED: an unindexed temp table takes them in arrival
        // order (batches of `stage_batch` in transactions of `chunk_rows`), one index
        // build sorts them on disk, and keyed pages come back in GLOBAL key order for
        // the apply. Sorting per chunk instead (the first cut) put 61 runs of random
        // keys into a 3 M-entry b-tree and took 127 s where the whole-object seed takes
        // 11 s; the staged sort keeps the order the b-tree wants, at the cost of the
        // rows written twice. On PostgreSQL the chunks go in as they come — COPY into
        // a heap needs no order.
        // §10ja: a step the producer cut in key order is applied as it arrives — each chunk
        // appends to the key index, and staging would write every row twice for an order
        // the rows already have.
        const step_sorted = if (step.object.get("sorted")) |v| v == .bool and v.bool else false;
        const staged = self.st.engine == .sqlite and !step_sorted;
        const stage_batch: usize = 64;
        if (staged) {
            self.st.execSimple("DROP TABLE IF EXISTS temp._zbz_stage") catch {};
            // The stage lives in the temp database: a file, with a cache of its own
            // kept small — the sorter and the stage's pages are what a phone must not
            // hold, the replica's cache (128 MB for the seed) is what the ordered
            // apply wants.
            self.st.execSimple("PRAGMA temp_store = FILE") catch {};
            self.st.execSimple("PRAGMA temp.cache_size = -32768") catch {};
            try self.st.execSimple("CREATE TEMP TABLE _zbz_stage (k BLOB, row BLOB)");
        }
        defer if (staged) self.st.execSimple("DROP TABLE IF EXISTS temp._zbz_stage") catch {};
        const stage_sql = try stageInsertSql(step_a, stage_batch);

        var chunk_buf: std.ArrayList(u8) = .empty;
        defer chunk_buf.deinit(self.a);
        var chunk_arena = std.heap.ArenaAllocator.init(self.a);
        defer chunk_arena.deinit();
        var batch_keys: std.ArrayList([]const u8) = .empty;
        var batch_offs: std.ArrayList(usize) = .empty;
        var in_chunk: usize = 0;
        var chunk_no: usize = 0;
        var applied: usize = 0;
        var i: usize = 0;
        if (staged and total > 0) try self.st.execSimple("BEGIN");
        // §10gm: an error while staging (the object stream timing out, a full pruned while
        // it was read) left this transaction open, and every later BEGIN on the connection
        // failed — each seed retry and each CDC batch refused with StepFailed until the
        // client was closed. A ROLLBACK outside a transaction is an error, ignored.
        errdefer if (staged) self.st.execSimple("ROLLBACK") catch {};
        while (i < total or (total == 0 and is_full and chunk_no == 0 and !staged)) {
            if (i < total) {
                const len = try zs.parseRowLen(&scratch);
                const row = zs.avail()[0..len];
                if (staged) {
                    // the key now, while the row is in the window; the row itself is
                    // copied into the batch buffer — the window moves under it
                    const ba = chunk_arena.allocator();
                    var kc = MpCursor{ .bytes = row };
                    const ki = try self.indexRows(ba, &kc, 1, cols, st.pk);
                    // the key made unique by the row's ordinal, so a page is
                    // `k > last` on the index — no row-value trick, no re-sort per page
                    const kb = try ba.alloc(u8, ki.keys[0].len + 8);
                    @memcpy(kb[0..ki.keys[0].len], ki.keys[0]);
                    std.mem.writeInt(u64, kb[ki.keys[0].len..][0..8], @intCast(i), .big);
                    try batch_keys.append(ba, kb);
                    try batch_offs.append(ba, chunk_buf.items.len);
                }
                try chunk_buf.appendSlice(self.a, row);
                zs.consumed += len;
                in_chunk += 1;
                i += 1;
                if (staged and (batch_keys.items.len == stage_batch or i == total)) {
                    const n = batch_keys.items.len;
                    const ba = chunk_arena.allocator();
                    const params = try ba.alloc(storage.Value, n * 2);
                    for (0..n) |bi| {
                        const end = if (bi + 1 < n) batch_offs.items[bi + 1] else chunk_buf.items.len;
                        params[bi * 2] = .{ .blob = batch_keys.items[bi] };
                        params[bi * 2 + 1] = .{ .blob = chunk_buf.items[batch_offs.items[bi]..end] };
                    }
                    _ = try self.st.query(ba, if (n == stage_batch) stage_sql else try stageInsertSql(ba, n), params);
                    chunk_buf.clearRetainingCapacity();
                    batch_keys = .empty;
                    batch_offs = .empty;
                    _ = chunk_arena.reset(.retain_capacity);
                }
            }
            if (in_chunk == chunk_rows or i == total) {
                if (staged) {
                    try self.st.execSimple("COMMIT");
                    if (i < total) try self.st.execSimple("BEGIN");
                    in_chunk = 0;
                    chunk_no += 1;
                    continue;
                }
                ph[1] += msNow() - t_ph;
                t_ph = msNow();
                _ = chunk_arena.reset(.retain_capacity);
                const ca = chunk_arena.allocator();
                var cur = MpCursor{ .bytes = chunk_buf.items };
                const idx = try self.indexRows(ca, &cur, in_chunk, cols, st.pk);
                const order = try sortedByKeys(ca, idx.keys);
                ph[2] += msNow() - t_ph;
                t_ph = msNow();
                const cs = shape.step(self, ca, chunk_buf.items, idx.offsets, order, 0, in_chunk, chunk_no == 0, &copy_buf);
                self.st.transaction(cs, ChainStep.apply) catch |err| {
                    log.info("{s}: chain step {s} ({s}, streaming chunk {d}, {d} row(s), {d} of {d} read) rolled back: {any}", .{
                        table, name, if (is_full) "full" else "delta", chunk_no, in_chunk, i, total, err,
                    });
                    return err;
                };
                ph[3] += msNow() - t_ph;
                t_ph = msNow();
                applied += in_chunk;
                chunk_buf.clearRetainingCapacity();
                in_chunk = 0;
                chunk_no += 1;
                if (total == 0) break;
            }
        }
        // The keys after `rows` (gen, kind, cutoff, version_column, prev_cutoff):
        // read to the end of the document, so a truncated object is an error here.
        for (0..keys_after) |_| {
            _ = try zs.parse(&scratch, MpCursor.readStr);
            _ = try zs.parseValue(&scratch);
        }
        ph[1] += msNow() - t_ph;
        t_ph = msNow();
        try res.verify();
        if (!staged) return applied;
        const trace = std.c.getenv("ZB_SEED_TRACE") != null;
        if (trace) log.debug("  trace: staged {d} rows in {d} ms, maxrss {d} MB", .{ total, msNow() - t_ph + ph[1], maxRssMb() });

        // ── the staged apply: one sort, then pages in key order ──────────────────
        // The index CARRIES the row: building it is the external sort of the rows
        // themselves (SQLite's sorter, temp files, the temp cache's memory), and a
        // page is then a sequential read of the index. An index on the key alone
        // sorted the keys and fetched each row from the stage by rowid — a random
        // read per row, 3 M of them, 60 s.
        // SQLite's sorter budgets itself on the MAIN database's cache_size, per worker
        // thread: 128 MB × 3 measured 390 MB. One thread and a 32 MB cache for the
        // build; the seed's cache back for the apply, which is what wants it.
        self.st.execSimple("PRAGMA threads = 0") catch {};
        self.st.execSimple("PRAGMA cache_size = -32768") catch {};
        try self.st.execSimple("CREATE INDEX _zbz_stage_k ON _zbz_stage (k, row)");
        self.st.execSimple("PRAGMA cache_size = -131072") catch {};
        ph[2] += msNow() - t_ph;
        if (trace) log.debug("  trace: index built in {d} ms, maxrss {d} MB", .{ msNow() - t_ph, maxRssMb() });
        t_ph = msNow();
        var sel_ms: i64 = 0;
        var app_ms: i64 = 0;
        var inversions: usize = 0;
        var prev_k: std.ArrayList(u8) = .empty;
        defer prev_k.deinit(self.a);
        var last_k: std.ArrayList(u8) = .empty;
        defer last_k.deinit(self.a);
        var page_no: usize = 0;
        while (true) {
            _ = chunk_arena.reset(.retain_capacity);
            const ca = chunk_arena.allocator();
            const t_sel = msNow();
            const rows = try self.st.query(ca, "SELECT k, row FROM _zbz_stage WHERE k > ? ORDER BY k LIMIT ?", &.{ .{ .blob = last_k.items }, .{ .integer = @intCast(chunk_rows) } });
            sel_ms += msNow() - t_sel;
            if (rows.len == 0 and !(page_no == 0 and is_full)) break;
            chunk_buf.clearRetainingCapacity();
            const offsets = try ca.alloc(usize, rows.len);
            const order = try ca.alloc(usize, rows.len);
            for (rows, 0..) |r, ri| {
                offsets[ri] = chunk_buf.items.len;
                order[ri] = ri;
                if (trace) {
                    const kk: []const u8 = switch (r[0]) {
                        .blob => |bb| bb,
                        .text => |tt| tt,
                        else => "",
                    };
                    if (prev_k.items.len > 0 and std.mem.order(u8, prev_k.items, kk) != .lt) inversions += 1;
                    prev_k.clearRetainingCapacity();
                    try prev_k.appendSlice(self.a, kk);
                }
                try chunk_buf.appendSlice(self.a, switch (r[1]) {
                    .blob => |bb| bb,
                    .text => |tt| tt,
                    else => return error.ChainObjectMalformed,
                });
            }
            if (rows.len > 0) {
                last_k.clearRetainingCapacity();
                try last_k.appendSlice(self.a, switch (rows[rows.len - 1][0]) {
                    .blob => |bb| bb,
                    .text => |tt| tt,
                    else => "",
                });
            }
            const cs = shape.step(self, ca, chunk_buf.items, offsets, order, 0, rows.len, page_no == 0, &copy_buf);
            const t_app = msNow();
            self.st.transaction(cs, ChainStep.apply) catch |err| {
                log.info("{s}: chain step {s} ({s}, staged page {d}, {d} row(s)) rolled back: {any}", .{
                    table, name, if (is_full) "full" else "delta", page_no, rows.len, err,
                });
                return err;
            };
            app_ms += msNow() - t_app;
            if (trace and (page_no < 3 or page_no % 20 == 0)) log.debug("  trace: page {d}: {d} rows, apply {d} ms, maxrss {d} MB, inversions so far {d}", .{ page_no, rows.len, msNow() - t_app, maxRssMb(), inversions });
            applied += rows.len;
            page_no += 1;
            if (rows.len < chunk_rows) break;
        }
        ph[3] += msNow() - t_ph;
        if (trace) log.debug("  trace: {d} page(s): select {d} ms, apply {d} ms, maxrss {d} MB", .{ page_no, sel_ms, app_ms, maxRssMb() });
        return applied;
    }

    /// `INSERT INTO _zbz_stage (k, row) VALUES (?, ?), …` for `n` rows.
    fn stageInsertSql(a: std.mem.Allocator, n: usize) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        try out.appendSlice(a, "INSERT INTO _zbz_stage (k, row) VALUES ");
        for (0..n) |k| try out.appendSlice(a, if (k == 0) "(?, ?)" else ", (?, ?)");
        return out.toOwnedSlice(a);
    }

    /// What every chunk of a step shares — the statement, the column indices a
    /// PostgreSQL replica renders specially, the COPY upsert — built once per step.
    const StepShape = struct {
        table: []const u8,
        sql: []const u8,
        is_full: bool,
        cols: []const []const u8,
        pk: []const []const u8,
        tomb_idx: ?usize,
        array_idx: []const usize,
        geom_idx: []const usize,
        vec_idx: []const VecIdx,
        copy: bool,
        copy_upsert_sql: []const u8,
        wipe_sql: []const u8,
        wipe_arg: ?[]const u8,
        wipe_whole: bool,

        fn step(self: StepShape, client: *SyncClient, a: std.mem.Allocator, bytes: []const u8, offsets: []const usize, order: []const usize, from: usize, to: usize, first_chunk: bool, copy_buf: *std.ArrayList(u8)) ChainStep {
            return .{
                .client = client,
                .a = a,
                .table = self.table,
                .sql = self.sql,
                .bytes = bytes,
                .offsets = offsets,
                .order = order,
                .from = from,
                .to = to,
                .is_full = self.is_full,
                .first_chunk = first_chunk,
                .cols = self.cols,
                .pk = self.pk,
                .tomb_idx = self.tomb_idx,
                .array_idx = self.array_idx,
                .geom_idx = self.geom_idx,
                .vec_idx = self.vec_idx,
                .copy = self.copy,
                .copy_upsert_sql = self.copy_upsert_sql,
                .copy_buf = copy_buf,
                .wipe_sql = self.wipe_sql,
                .wipe_arg = self.wipe_arg,
                .wipe_whole = self.wipe_whole,
            };
        }
    };

    fn stepShape(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8, st: TableState, cols: []const []const u8, vcol: ?[]const u8, is_full: bool) !StepShape {
        const whole = !self.multiTenant(st);
        var array_idx_list: std.ArrayList(usize) = .empty;
        if (self.st.engine == .postgres) for (st.array_cols) |ac| {
            if (indexOf(cols, ac)) |i| try array_idx_list.append(a, i);
        };
        var geom_idx_list: std.ArrayList(usize) = .empty;
        if (self.st.engine == .postgres) for (st.geom_cols) |gc| {
            if (indexOf(cols, gc)) |i| try geom_idx_list.append(a, i);
        };
        var vec_idx_list: std.ArrayList(VecIdx) = .empty;
        // §10fl: DuckDB takes a vector as its list text (`[1,2,3]` into FLOAT[n], '101'
        // into BIT) and keeps a sparsevec as the wire's BLOB; arrays stay JSON text,
        // which DuckDB casts to a list itself.
        if (self.st.engine == .postgres or self.st.engine == .duckdb) for (st.vec_cols) |vc| {
            if (self.st.engine == .duckdb and vc.kind == .sparsevec) continue;
            if (indexOf(cols, vc.name)) |i| try vec_idx_list.append(a, .{ .i = i, .kind = vc.kind, .bits = vc.bits });
        };
        const bulk = self.st.engine == .postgres or self.st.engine == .duckdb;
        return .{
            .table = table,
            .sql = if (is_full and whole) try core.chainInsertSql(a, table, cols) else try core.chainUpsertSql(a, table, cols, st.pk, vcol),
            .wipe_sql = if (whole) try std.fmt.allocPrint(a, "DELETE FROM {s}", .{table}) else try std.fmt.allocPrint(a, "DELETE FROM {s} WHERE \"{s}\" = ?", .{ table, st.tenant_col.? }),
            .wipe_arg = if (whole) null else tenant,
            .wipe_whole = whole,
            .is_full = is_full,
            .cols = cols,
            .pk = st.pk,
            .tomb_idx = if (st.tombstone_col) |tc| indexOf(cols, tc) else null,
            .array_idx = array_idx_list.items,
            .geom_idx = geom_idx_list.items,
            .vec_idx = vec_idx_list.items,
            .copy = bulk,
            .copy_upsert_sql = if (bulk) try core.pgUpsertFromCopySql(a, table, cols, st.pk, vcol) else "",
        };
    }

    // ─── step 3: CDC catch-up (gate → apply → hold → positions) ─────────────

    pub fn drainCdc(self: *SyncClient) !void {
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        var streams: std.array_hash_map.String(void) = .empty;
        // Public first: parents (users) ride CDC_PUBLIC — fewer FK holds.
        var it = self.states.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.routes) |r| if (std.mem.eql(u8, r, self.cdc_public)) try streams.put(a, r, {});
            if (e.value_ptr.shared_route) |sr| try streams.put(a, sr, {});
        }
        it = self.states.iterator();
        while (it.next()) |e| for (e.value_ptr.routes) |r| try streams.put(a, r, {});

        var sit = streams.iterator();
        // A stream that cannot be read right now is set aside, as one that becomes
        // unreadable while polling is (§10fq), not a failed sync: the poll retries it with
        // backoff and reseeds once it is readable. A brand-new tenant's stream appears a
        // moment after its first enrollment (storm test: 8 of 8, StreamNotFound); a
        // JetStream busy with a crowd answers late (storm through a far leaf: 9 of 250
        // opens failed on Timeout). A failure that waiting cannot cure still fails the sync.
        while (sit.next()) |se| self.drainStream(se.key_ptr.*) catch |err| {
            if (!transientStreamError(err)) return err;
            self.markDark(se.key_ptr.*, err);
        };
        self.retryHeld(null, null);
    }

    /// A stream read that may succeed later by itself: the stream not created yet, the
    /// server busy or briefly unreachable, the stream at its consumer cap, or one the next gap rule heals.
    fn transientStreamError(err: anyerror) bool {
        return switch (err) {
            error.StreamNotFound, error.Timeout, error.NoResponders, error.MaximumConsumersLimit, error.StreamRewritten => true,
            else => false,
        };
    }

    /// The streams this client reads, public first: parents (users) ride
    /// CDC_PUBLIC — fewer FK holds. Allocated from `a`.
    fn cdcStreams(self: *SyncClient, a: std.mem.Allocator) ![]const []const u8 {
        var streams: std.array_hash_map.String(void) = .empty;
        var it = self.states.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.routes) |r| if (std.mem.eql(u8, r, self.cdc_public)) try streams.put(a, r, {});
            if (e.value_ptr.shared_route) |sr| try streams.put(a, sr, {});
        }
        it = self.states.iterator();
        while (it.next()) |e| for (e.value_ptr.routes) |r| try streams.put(a, r, {});
        // A route rewound for reconciliation sits at position 0 until its heal: tailed
        // now, it would replay the stream from its first message.
        for (self.reconciling.keys()) |r| _ = streams.swapRemove(r);
        return try a.dupe([]const u8, streams.keys());
    }

    /// FK hold/retry (§10h): one bulk retry pass after every stream had its turn.
    /// The inbox is the truth (the TS client's `_zebridge_inbox`, ported — CLIENTS.md):
    /// every held event lives in `_zbz_inbox` from the batch that held it until the
    /// retry that lands it. Still missing its parent → attempts + 1, next pass. Any
    /// other failure → dropped, loudly: an event that can never apply must not sit
    /// forever pretending it will.
    /// Passes until a pass resolves nothing (§10dg): a child held behind a parent that
    /// is itself held behind a grandparent needs the second pass — measured, the
    /// single pass left the child in the inbox until an unrelated event arrived.
    fn retryHeld(self: *SyncClient, report_a: ?std.mem.Allocator, changed_map: ?*std.array_hash_map.String(void)) void {
        var passes: usize = 0;
        var total_len: usize = 0;
        var total_resolved: usize = 0;
        var total_dropped: usize = 0;
        // Limit passes to break cycles if two rows wait for each other.
        while (passes < 16) : (passes += 1) {
            const r = self.retryHeldPass(report_a, changed_map) catch return;
            if (passes == 0) total_len = r.len;
            total_resolved += r.resolved;
            total_dropped += r.dropped;
            if (r.resolved == 0 or r.len == r.resolved + r.dropped) break;
        }
        if (total_resolved > 0 or total_dropped > 0) {
            log.warn("fk held: {d}, applied on retry: {d}, dropped: {d}, still waiting: {d} ({d} pass(es))", .{ total_len, total_resolved, total_dropped, total_len -| (total_resolved + total_dropped), passes + 1 });
        }
    }

    const RetryPass = struct { len: usize, resolved: usize, dropped: usize };

    fn retryHeldPass(self: *SyncClient, report_a: ?std.mem.Allocator, changed_map: ?*std.array_hash_map.String(void)) !RetryPass {
        var ra = std.heap.ArenaAllocator.init(self.a);
        defer ra.deinit();
        const a = ra.allocator();
        const rows = try self.st.query(a, "SELECT id, tbl, ev FROM _zbz_inbox ORDER BY id", &.{});
        if (rows.len == 0) return .{ .len = 0, .resolved = 0, .dropped = 0 };
        var resolved: usize = 0;
        var dropped: usize = 0;
        for (rows) |r| {
            const id = r[0];
            const table = r[1].text;
            const ev = std.json.parseFromSliceLeaky(Value, a, r[2].text, .{}) catch {
                _ = self.st.query(a, "DELETE FROM _zbz_inbox WHERE id = ?", &.{id}) catch {};
                dropped += 1;
                continue;
            };
            if (self.applyEvent(table, ev, "", 0)) |_| {
                _ = self.st.query(a, "DELETE FROM _zbz_inbox WHERE id = ?", &.{id}) catch {};
                resolved += 1;
                // Duped: `table` is a row of this pass's arena (§10ee).
                if (report_a) |ra_| if (changed_map) |cm| {
                    if (!cm.contains(table)) cm.put(ra_, ra_.dupe(u8, table) catch table, {}) catch {};
                };
            } else |err| switch (err) {
                error.FkHeld, error.SchemaBehind => {
                    _ = self.st.query(a, "UPDATE _zbz_inbox SET attempts = attempts + 1 WHERE id = ?", &.{id}) catch {};
                },
                else => {
                    log.warn("DROPPED held event on {s}: {s}", .{ table, @errorName(err) });
                    _ = self.st.query(a, "DELETE FROM _zbz_inbox WHERE id = ?", &.{id}) catch {};
                    dropped += 1;
                },
            }
        }
        return .{ .len = rows.len, .resolved = resolved, .dropped = dropped };
    }

    /// §10gm: the subjects this client wants on `stream` — one per followed table:
    /// `cdc.<table>.>` for a public table, `cdc.<tenant>.<table>.>` for a tenant-scoped
    /// one (its open-tenant rows ride the public stream under the open tenant's name).
    /// Without them the consumer downloads every table of the stream and drops what the
    /// client does not follow: a phone that follows one table pays for the whole feed.
    /// Nothing else rides a CDC stream (PROTOCOL §4), so the filters lose nothing.
    fn cdcFilters(self: *SyncClient, a: std.mem.Allocator, stream: []const u8) ![]const []const u8 {
        var subs: std.ArrayList([]const u8) = .empty;
        var it = self.states.iterator();
        while (it.next()) |e| {
            const table = e.key_ptr.*;
            const st = e.value_ptr.*;
            if (st.tenant_col == null) {
                for (st.routes) |r| if (std.mem.eql(u8, r, stream)) {
                    try subs.append(a, try std.fmt.allocPrint(a, "{s}.{s}.>", .{ self.subject_cdc_prefix, table }));
                };
                continue;
            }
            for (self.tenantsFor(st)) |tenant| {
                const route = try self.routeFor(a, tenant);
                if (!std.mem.eql(u8, route, stream)) continue;
                try subs.append(a, try std.fmt.allocPrint(a, "{s}.{s}.{s}.>", .{ self.subject_cdc_prefix, tenant, table }));
            }
            if (st.shared_route) |sr| if (std.mem.eql(u8, sr, stream)) {
                const open = try std.fmt.allocPrint(a, "{s}.{s}.{s}.>", .{ self.subject_cdc_prefix, self.open_tenant, table });
                for (subs.items) |have| {
                    if (std.mem.eql(u8, have, open)) break;
                } else try subs.append(a, open);
            };
        }
        return subs.items;
    }

    /// A pull consumer on `stream` positioned just past the stored sequence, named
    /// uniquely per process, reaped by the server after `inactive_ns` idle.
    fn openConsumer(self: *SyncClient, stream: []const u8, inactive_ns: u64, shared: ?*@import("nats").PullInbox) !*@import("nats").PullSubscription {
        const last = try self.storedSeq(stream);
        var name_buf: [48]u8 = undefined;
        // Unique across clients: random bytes + a counter. Not the pid: in a container
        // every client is PID 1, and two clients on one stream then asked for the same
        // durable name — refused when the configs differ, SHARED (each client getting
        // part of the events) when they match. Found by smoke/ (2026-10-15).
        const Ctr = struct {
            var n = std.atomic.Value(u32).init(0);
        };
        var r: [6]u8 = undefined;
        std.Io.Threaded.global_single_threaded.io().random(&r); // as nats.zig nuid.zig
        const cname = try std.fmt.bufPrint(&name_buf, "zbz{x}x{d}", .{ r, Ctr.n.fetchAdd(1, .monotonic) });

        var cfg = transportConsumerConfig();
        cfg.name = cname;
        cfg.durable_name = cname;
        // §10gm: only this client's tables. `filter_subject` for one (every server
        // understands it), `filter_subjects` for several (nats-server >= 2.10).
        var fa = std.heap.ArenaAllocator.init(self.a);
        defer fa.deinit();
        const filters = try self.cdcFilters(fa.allocator(), stream);
        if (filters.len == 1) cfg.filter_subject = filters[0] else if (filters.len > 1) cfg.filter_subjects = filters;
        // ⚠️ Reaped by the SERVER, not deleted by us. The consumer is named (nats.zig's
        // `pullSubscribe` requires it, and sets it durable), and the client JWT has no
        // `$JS.API.CONSUMER.DELETE` grant — by design — so deleting it from here was
        // refused and cost a 5 s timeout per stream (measured 2026-08-29). An inactive
        // threshold makes the server do it: nats-server >= 2.9 honours it on durable
        // consumers as well. 30 s is well past any fetch gap in a drain and short
        // enough that a client draining on a timer never accumulates consumers.
        // (Field added by the local nats.zig patch — nats.zig/NOTES.md.)
        cfg.inactive_threshold = inactive_ns;
        if (last > 0) {
            cfg.deliver_policy = .by_start_sequence;
            cfg.opt_start_seq = last + 1;
        } else {
            cfg.deliver_policy = .all;
        }
        log.info("{s}: tail consumer {s} from seq {d}", .{ stream, cname, cfg.opt_start_seq orelse 0 });
        const sub = try self.t.js.pullSubscribe(null, cname, .{ .stream = stream, .config = cfg, .inbox = shared });
        sub.max_bytes = pull_max_bytes; // §10jc: the drain's own requests too (see `tailInbox`)
        // §10jc: two requests outstanding — the next 8 MB downloads while this client
        // applies the last batch (a phone's catch-up alternated the two: 91.8 s for a
        // 1.3M-row first seed where the link alone would take about half).
        sub.pull_depth = 2;
        return sub;
    }

    /// §10ja: is a jump in stream sequence past `pos` a hole? Only if the stream no longer
    /// holds the message right after it. A consumer filtered to this client's tables
    /// (§10gm) is handed the next message that MATCHES, so on a tenant stream shared by
    /// several tables every write to a table it does not follow is a jump — read as a
    /// prune until 2026-09-25, and answered with a re-seed: a client following
    /// test_types_v7 re-fetched 3M rows three times because test_types_v4 got a burst.
    /// Stream info unreadable → a hole: the conservative answer, as before.
    /// The drain's end: the position a caught-up consumer may move to (§10ja).
    /// `end`: the stream's end, read before the consumer was created.
    fn caughtUpTo(self: *SyncClient, stream: []const u8, consumer: []const u8, pos: u64, end: u64) u64 {
        return switch (self.tailHealth(stream, consumer, pos, 0, end)) {
            .fine => |to| to,
            else => pos,
        };
    }

    /// §10ja: where the first HOLE opens in a batch — the index of the first message
    /// whose predecessor (the position, for the first one) is not the message right
    /// before it, AND the stream no longer holds what followed that predecessor. One
    /// stream-info request per batch with a jump; a filtered consumer's jumps over other
    /// tables' messages (§10gm) still hold in the stream and are not holes. A stream that
    /// prunes while the server delivers a batch of 100 opens a hole INSIDE the batch as
    /// easily as before it: checking the first message alone, libzb applied 100 messages
    /// spanning 259 sequences and moved its position past the 159 it never saw — 41 of
    /// 120 batches lost with a healthy-looking tail (the firehose at 100k events/s).
    /// zb-client-ts checks every message; so does this now.
    fn firstHole(self: *SyncClient, stream: []const u8, position: u64, msgs: []const *@import("nats").JetStreamMessage) ?usize {
        var prev = position;
        var first_seq: ?u64 = null;
        for (msgs, 0..) |m, i| {
            const sq = m.metadata.sequence.stream;
            // Position 0 too (R2: a position certifies what was applied): a first read
            // on a stream that already pruned its start has a hole before its first
            // message unless a chain covers it — and then the seed moved the position
            // to its cut first. Exempted, a cold client joining a pruned stream with no
            // chain stood at 1,080 holding none of the 2,000 rows pruned before it
            // (recreate_recovery.py check 3), and every later chain read as older.
            if (sq > prev + 1) {
                if (first_seq == null) first_seq = self.streamFirst(stream) orelse std.math.maxInt(u64); // unreadable: a hole, as prunedAfter
                if (first_seq.? > prev + 1) return i;
            }
            prev = sq;
        }
        return null;
    }

    /// `messages` and `bytes`: the stream's state, for its average message size (the
    /// delta path's estimate of a CDC backlog).
    const StreamFacts = struct { first_seq: u64, last_seq: u64, created: []const u8, messages: u64 = 0, bytes: u64 = 0 };

    /// A new pass: what the last one learnt of the streams is forgotten. `poll`, `syncOnce`
    /// and `join` start one; a caller driving the steps itself (`gapAndSeed`, `drainCdc`)
    /// starts one first, or reads what an earlier pass learnt.
    pub fn beginPass(self: *SyncClient) void {
        if (self.pass_arena) |*ar| _ = ar.reset(.retain_capacity) else self.pass_arena = std.heap.ArenaAllocator.init(self.a);
        self.pass_streams = .empty; // its memory was the arena's
    }

    /// The stream's facts for this pass: asked of the server once, then shared.
    fn streamFacts(self: *SyncClient, stream: []const u8) !StreamFacts {
        if (self.pass_streams.get(stream)) |f| return f;
        var info = try self.t.js.getStreamInfo(stream);
        defer info.deinit();
        if (self.pass_arena == null) self.beginPass();
        const pa = self.pass_arena.?.allocator();
        const f: StreamFacts = .{
            .first_seq = info.value.state.first_seq,
            .last_seq = info.value.state.last_seq,
            .created = try pa.dupe(u8, info.value.created),
            .messages = info.value.state.messages,
            .bytes = info.value.state.bytes,
        };
        try self.pass_streams.put(pa, try pa.dupe(u8, stream), f);
        return f;
    }

    fn streamFirst(self: *SyncClient, stream: []const u8) ?u64 {
        const f = self.streamFacts(stream) catch return null;
        return f.first_seq;
    }

    /// §10jc: deliveries the server counts as outstanding on `consumer`. Everything this
    /// client received is acked after its COMMIT, so once it has nothing in hand this is
    /// what was lost in transit. Unreadable: 0 (the drain ends as before).
    fn unackedOn(self: *SyncClient, stream: []const u8, consumer: []const u8) u64 {
        var ci = self.t.js.getConsumerInfo(stream, consumer) catch return 0;
        defer ci.deinit();
        return ci.value.num_ack_pending;
    }

    fn prunedAfter(self: *SyncClient, stream: []const u8, pos: u64) bool {
        const f = self.streamFacts(stream) catch return true;
        return f.first_seq > pos + 1;
    }

    /// §10gm: the drain, with the gap rule the live tail already had. A stream that
    /// prunes faster than this client applies leaves the drain reading the oldest message
    /// the server still holds, and the server says nothing — measured at 100k events a
    /// second: 3.8M of 17M rows, no error, no re-seed. A gap here is the same answer as in
    /// the tail (§10ei): re-seed the tables routed to this stream from their chains, which
    /// moves the position to their cutoff, and drain again. Bounded: a client slower than
    /// the stream's retention would loop for ever, so after three tries the drain leaves
    /// the rest to the live tail, which takes the gap on its own terms and says so.
    fn drainStream(self: *SyncClient, stream: []const u8) !void {
        var attempt: u8 = 0;
        while (true) {
            if (!try self.drainStreamOnce(stream)) return;
            attempt += 1;
            if (attempt >= 3) {
                log.warn("{s}: pruned under the drain three times — this client applies slower than the stream prunes; the live tail continues from the chain's cutoff", .{stream});
                return;
            }
            log.info("{s}: re-seeding the tables routed to it, then draining again ({d}/3)", .{ stream, attempt });
            try self.gapAndSeed(null, null);
        }
    }

    /// The consumer, as the server described it when it was made (or found): nothing left to
    /// deliver, and nothing delivered awaiting an ack. Then a drain has nothing to fetch.
    fn nothingPending(sub: *@import("nats").PullSubscription) bool {
        const ci = sub.consumer_info.value;
        return ci.num_pending == 0 and ci.num_ack_pending == 0;
    }

    /// One pass of the drain. True when the stream pruned under it (the caller re-seeds).
    fn drainStreamOnce(self: *SyncClient, stream: []const u8) !bool {
        const last = try self.storedSeq(stream);
        // Before the consumer: what it counts as pending when it is made covers this end.
        const end: u64 = if (self.streamFacts(stream)) |f| f.last_seq else |_| 0;
        var sub = try self.openConsumer(stream, 30 * std.time.ns_per_s, null);
        defer sub.deinit(); // the server reaps the consumer itself — see openConsumer

        // §10jc: recreations of the consumer after a lost delivery, bounded — but only
        // those WITHOUT PROGRESS count (§10jh). A plain count of 50 per drain stopped a
        // follower behind a slow, lossy link: one delivery in 41 lost, the 51st loss found
        // the cap, the consumer stayed gapped, every later delivery was refused as out of
        // order, and the drain sat silent with 330,000 rows missing. A recreation after
        // which the position moved is progress, however slow; 50 in a row without it is
        // a link that loses everything, and the drain hands over to the tail (below).
        var gap_reopens: u32 = 0;
        var reopen_pos: u64 = last;
        // ONE reopen if the consumer dies under us mid-drain (a 409 under 12
        // concurrent seeding clients, §10cq): the position is the client's, so a
        // fresh consumer resumes exactly where the last batch left off. A second
        // death is a real fault and propagates.
        var reopened = false;
        // Nothing to read, as the server said when the consumer was made: no fetch. Waiting
        // out a fetch's 900 ms expiry to learn it cost every start ~1 s per stream —
        // measured 2026-10-07, a client following two streams: 2.0 s of a 2.2 s connect.
        var caught_up = nothingPending(sub);
        while (true) {
            if (caught_up) break;
            // ⚠️ Only a TIMEOUT means "caught up". A closed connection or a slow
            // consumer used to break here too — and then persist the position, which
            // is how a network blip becomes a recorded claim to have read the tail.
            //
            // ⚠️ This arm was DEAD CODE until 2026-08-29 (§10bh): the unpatched
            // nats.zig `fetch` never returned `Timeout` — it handed back an empty batch
            // with the error parked in `batch.err`, and the length check below was the
            // only thing ending the drain. Against the patched `fetch`
            // (`nats.zig-fetch-early-return-503.patch`) an empty batch with a terminal
            // status IS a returned error, so this arm is the exit and the length check
            // is a belt for a partial-batch `fetch` that returns nothing (it cannot).
            var batch = sub.fetch(100, .{ .duration = .{ .raw = .fromMilliseconds(900), .clock = .awake } }) catch |err| switch (err) {
                error.Timeout => {
                    // The expiry: caught up to the tail — unless the server still counts
                    // deliveries this client never received (§10jc: all it received is
                    // acked). Those are lost in transit: recreate from the position.
                    const idle_pos = try self.storedSeq(stream);
                    if (idle_pos > reopen_pos) {
                        gap_reopens = 0;
                        reopen_pos = idle_pos;
                    }
                    if (gap_reopens < 50 and self.unackedOn(stream, sub.consumer_info.value.name) > 0) {
                        log.warn("{s}: drain idle with deliveries unacknowledged on {s} — lost in transit; recreating the consumer from position {d}", .{ stream, sub.consumer_info.value.name, try self.storedSeq(stream) });
                        gap_reopens += 1;
                        self.resetFlow(stream);
                        const fresh = try self.openChecked(stream, 30 * std.time.ns_per_s, null);
                        sub.deinit();
                        sub = fresh;
                        caught_up = nothingPending(sub);
                        continue;
                    }
                    break;
                },
                error.ConsumerSequenceMismatch, error.NoResponders => {
                    if (reopened) return err;
                    reopened = true;
                    const fresh = try self.openChecked(stream, 30 * std.time.ns_per_s, null);
                    sub.deinit();
                    sub = fresh;
                    caught_up = nothingPending(sub);
                    continue;
                },
                else => return err,
            };
            defer batch.deinit();
            if (batch.messages.len == 0) break;
            // The last message says how many more the consumer holds: none, and this batch
            // is the tail — no further fetch to wait out.
            caught_up = batch.messages[batch.messages.len - 1].metadata.num_pending == 0;
            // The gap rule (§10ei), here too — on a jump, and only if the stream no longer
            // holds what follows the position (§10ja: a filtered consumer jumps over the
            // other tables' messages as a matter of course).
            // Every consecutive pair, not the first message alone (firstHole, §10ja): what
            // precedes the hole is applied, the position follows it, and the caller re-seeds.
            var ba = std.heap.ArenaAllocator.init(self.a);
            defer ba.deinit();
            // §10jc: duplicates out, a lost delivery flagged — before the hole scan, which
            // must not read a redelivered old message as the batch's predecessor.
            const keep = try self.admit(ba.allocator(), stream, sub.consumer_info.value.name, batch.messages);
            const pos = try self.storedSeq(stream);
            if (self.firstHole(stream, pos, keep)) |j| {
                var ms = pos;
                if (j > 0) _ = try self.applyBatch(null, stream, keep[0..j], pos, &ms, null);
                const at = try self.storedSeq(stream);
                const first_here = keep[j].metadata.sequence.stream;
                log.warn("{s}: {d} message(s) pruned under the drain (position {d}, delivered {d})", .{ stream, first_here - at - 1, at, first_here });
                return true;
            }
            var ms = pos;
            if (keep.len > 0) _ = try self.applyBatch(null, stream, keep, pos, &ms, null);
            const now_pos = try self.storedSeq(stream);
            if (now_pos > reopen_pos) {
                gap_reopens = 0;
                reopen_pos = now_pos;
            }
            if ((try self.flowFor(stream)).gap and gap_reopens >= 50) {
                // Fifty recreations without a single message applied: stop draining,
                // loudly, and leave the flow clean — the live tail reopens from the
                // position with no cap, rather than this consumer refusing every
                // delivery for ever.
                log.warn("{s}: 50 consumer recreations without progress (position {d}) — ending the drain; the tail takes over", .{ stream, now_pos });
                self.resetFlow(stream);
                break;
            }
            if ((try self.flowFor(stream)).gap) {
                log.warn("{s}: recreating the drain's consumer from position {d} after a lost delivery", .{ stream, try self.storedSeq(stream) });
                gap_reopens += 1;
                self.resetFlow(stream);
                const fresh = try self.openChecked(stream, 30 * std.time.ns_per_s, null);
                sub.deinit();
                sub = fresh;
                caught_up = nothingPending(sub);
            }
        }
        const at = try self.storedSeq(stream);
        const to = self.caughtUpTo(stream, sub.consumer_info.value.name, at, end);
        if (to > at) try self.advanceIdle(stream, to);
        log.info("{s}: drained to seq {d}", .{ stream, @max(to, at) });
        return false;
    }

    /// One fetched batch through the gate → apply → hold → position path, shared by
    /// the bounded drain and the live tail. Returns the number of events offered to
    /// `applyEvent` (applied, gated or held — D1: all three ARE the position).
    fn applyBatch(self: *SyncClient, report_a: ?std.mem.Allocator, stream: []const u8, messages: []const *@import("nats").JetStreamMessage, last: u64, max_seq: *u64, changed_map: ?*std.array_hash_map.String(void)) !usize {
        // Per-batch: every decoded event dies with the batch, except the FK-held
        // ones, which are held DURABLY in `_zbz_inbox` below (§10de finding 1).
        var ba = std.heap.ArenaAllocator.init(self.a);
        defer ba.deinit();
        const t_batch = msNow();
        const us_batch = usMono();
        if (trace_enabled) _ = self.st.cacheStats(); // reset: the counters below are this batch's

        // ONE transaction for the whole batch — the same lesson the TS client has
        // in writing: N autocommits each pay a full SQLite commit/fsync, one
        // transaction of N pays it once. Row-by-row, a swarm client applied ~7
        // events/s against a 19/s feed and fell 76 s behind by the audit (§10cq);
        // the position write rides the same transaction, so data and position
        // cannot disagree across a crash. Acks stay OUTSIDE, after COMMIT: an
        // acked-but-rolled-back batch would be lost, an unacked-but-committed one
        // merely redelivers into idempotent upserts.
        const Ctx = struct {
            client: *SyncClient,
            a: std.mem.Allocator,
            stream: []const u8,
            messages: []const *@import("nats").JetStreamMessage,
            last: u64,
            max_seq: *u64,
            offered: *usize,
            report_a: ?std.mem.Allocator,
            changed_map: ?*std.array_hash_map.String(void),
            /// §10dg: FOREIGN KEY checks deferred to COMMIT for the whole batch (the TS
            /// client's `defer_foreign_keys`): a family inserted child-first, or a
            /// cascade's deletes arriving parent-first, lands as one unit with no hold at
            /// all. A COMMIT refused (a parent missing across BATCHES) rolls back and the
            /// caller replays with immediate checks, holding what cannot land.
            deferred: bool,
            /// ZB_MEASURE: this attempt's events at or below the stream's catch-up target,
            /// reset per attempt, added to the target once a transaction commits.
            mc: *MeasureCounts,
            mt: ?*MeasureTarget,
            fn apply(cx: @This(), st_: *storage.Storage) !void {
                cx.mc.* = .{};
                if (st_.engine == .duckdb) return cx.client.applyBatchPlanned(cx, st_);
                if (cx.deferred) try st_.execSimple("PRAGMA defer_foreign_keys = ON;");
                for (cx.messages) |m| {
                    const seq = m.metadata.sequence.stream;
                    const counted = if (cx.mt) |t| seq <= t.target else false;
                    if (counted) {
                        cx.mc.messages += 1;
                        cx.mc.bytes += m.msg.data.len;
                    }
                    const doc = decodeMsgpack(cx.a, m.msg.data) catch continue;
                    const events: []const Value = if (doc == .array) doc.array.items else &.{doc};
                    for (events) |ev| {
                        if (ev != .object) continue;
                        const table = if (ev.object.get("table")) |v| (if (v == .string) v.string else continue) else continue;
                        if (cx.client.states.get(table) == null) continue;
                        cx.offered.* += 1;
                        var applied_here = true;
                        const gated_before = cx.client.gated;
                        if (counted) cx.mc.events += 1;
                        defer if (counted) {
                            if (cx.client.gated != gated_before) cx.mc.gated += 1 else if (applied_here) cx.mc.applied += 1;
                        };
                        cx.client.applyEvent(table, ev, m.metadata.stream, seq) catch |err| switch (err) {
                            // An OOM here is a `try`, not a `catch {}`: a dropped hold is an
                            // event that is acked, positioned past, and never applied.
                            // Held DURABLY, in this batch's transaction (CLIENTS.md, §10de
                            // finding 1): the position below is persisted past this event,
                            // so the inbox is the only thing that remembers it.
                            error.FkHeld => {
                                applied_here = false;
                                if (counted) cx.mc.held += 1;
                                try holdEvent(st_, cx.a, table, ev, "missing-parent");
                            },
                            error.SchemaBehind => {
                                applied_here = false;
                                if (counted) cx.mc.held += 1;
                                try holdEvent(st_, cx.a, table, ev, "unknown-column");
                            },
                            // Anything else is an event acked, positioned past and never
                            // applied — it must at least be SAID. The SQLite text names the cause.
                            else => |e| {
                                applied_here = false;
                                if (counted) cx.mc.failed += 1;
                                // §10hf: DuckDB aborts the whole transaction on a failed
                                // statement — every later statement would fail too, and the
                                // batch would be acked with nothing applied. Hand it to the
                                // isolated replay instead.
                                if (st_.engine == .duckdb) {
                                    log.err("{s}: event at seq {d} aborted the batch: {s} — duckdb: {s}", .{ table, seq, @errorName(e), st_.errMsg() });
                                    return e;
                                }
                                log.warn("{s}: event at seq {d} not applied: {s} — sqlite: {s}", .{ table, seq, @errorName(e), st_.errMsg() });
                            },
                        };
                        // The host's `changed_tables` (§10ee): only what was APPLIED — a
                        // held event changed nothing yet — and the name DUPED into the
                        // report's allocator: `table` lives in this batch's arena, which
                        // dies before the host reads the report.
                        if (applied_here) if (cx.report_a) |ra_| if (cx.changed_map) |cm| {
                            if (!cm.contains(table)) cm.put(ra_, ra_.dupe(u8, table) catch table, {}) catch {};
                        };
                    }
                    if (seq > cx.max_seq.*) cx.max_seq.* = seq;
                }
                try cx.client.positionAfter(cx.stream, cx.last, cx.max_seq.*, cx.messages);
            }
        };
        var offered: usize = 0;
        var mc: MeasureCounts = .{};
        var ctx = Ctx{
            .mc = &mc,
            .mt = measureOpen(stream),
            .client = self,
            .a = ba.allocator(),
            .stream = stream,
            .messages = messages,
            .last = last,
            .max_seq = max_seq,
            .offered = &offered,
            .report_a = report_a,
            .changed_map = changed_map,
            .deferred = true,
        };
        self.st.transaction(ctx, Ctx.apply) catch |err| {
            if (apply_stats_enabled) self.apply_stats.fallbacks += 1;
            if (self.st.engine == .duckdb) {
                // §10jn: usually the insert-only fast path meeting a key already there (a
                // batch redelivered between commit and ack); the second pass upserts.
                log.warn("{s}: batch of {d} message(s) refused as a unit ({s}: {s}) — applying it again through the upsert", .{ stream, messages.len, @errorName(err), self.st.errMsg() });
            } else log.err("{s}: batch of {d} message(s) refused as a unit ({s}: {s}) — replaying event by event, holding what cannot land", .{ stream, messages.len, @errorName(err), self.st.commitErr() });
            offered = 0;
            max_seq.* = last;
            ctx.deferred = false;
            self.st.transaction(ctx, Ctx.apply) catch |err2| {
                // §10hf: refused even with immediate checks. On DuckDB one bad row aborts
                // the transaction and takes every other row with it; the third pass is one
                // transaction per EVENT, so only the bad event is lost — and said.
                log.warn("{s}: batch refused again ({s}: {s}) — one transaction per event", .{ stream, @errorName(err2), self.st.commitErr() });
                offered = 0;
                max_seq.* = last;
                // Both attempts rolled back. The per-event transactions supply the
                // counts of their own committed outcomes, not the aborted batch's.
                mc = .{};
                try self.applyBatchIsolated(report_a, stream, messages, max_seq, changed_map, &offered, ctx.mt, &mc);
            };
        };
        // ZB_MEASURE: only committed attempts, including isolated replay, are counted.
        if (ctx.mt) |t| {
            t.counts.add(mc);
            if (max_seq.* >= t.target) {
                measureReached(t, "position", max_seq.*);
            } else if (messages.len > 0 and messages[messages.len - 1].metadata.num_pending == 0) {
                measureReached(t, "pending", max_seq.*);
            }
        }
        const us_acks = usMono();
        for (messages) |m| m.ack() catch {};
        // §10kj: the server's own count of what is left behind the last message of the
        // batch — the heartbeat reports it as this stream's backlog.
        if (messages.len > 0) self.notePending(stream, messages[messages.len - 1].metadata.num_pending);
        if (apply_stats_enabled) self.apply_stats.endBatch(messages.len, offered, us_acks - us_batch, usMono() - us_acks);
        if (trace_enabled) {
            const cs = self.st.cacheStats();
            tr("{s}: batch of {d} message(s) [{d}..{d}], {d} event(s) applied in {d} ms — page cache: {d} hit, {d} miss, {d} written; peak RSS {d} MB", .{ stream, messages.len, if (messages.len > 0) messages[0].metadata.sequence.stream else 0, if (messages.len > 0) messages[messages.len - 1].metadata.sequence.stream else 0, offered, msNow() - t_batch, cs.hit, cs.miss, cs.write, maxRssMb() });
        }
        return offered;
    }

    /// §10hf: the batch one event per transaction — the TS client's `applyBatchIsolated`.
    /// A held event is held durably as in the batch path; a refused one is printed and
    /// skipped, never poisoning its neighbours. The position is persisted last.
    fn applyBatchIsolated(self: *SyncClient, report_a: ?std.mem.Allocator, stream: []const u8, messages: []const *@import("nats").JetStreamMessage, max_seq: *u64, changed_map: ?*std.array_hash_map.String(void), offered: *usize, mt: ?*MeasureTarget, mc: *MeasureCounts) !void {
        const pos_before = max_seq.*;
        var ba = std.heap.ArenaAllocator.init(self.a);
        defer ba.deinit();
        const a = ba.allocator();
        const Outcome = enum { applied, held, refused };
        const One = struct {
            client: *SyncClient,
            a: std.mem.Allocator,
            table: []const u8,
            ev: Value,
            stream: []const u8,
            seq: u64,
            outcome: *Outcome,
            fn apply(cx: @This(), _: *storage.Storage) !void {
                // A hold is written OUTSIDE this transaction: on DuckDB the refused
                // statement has already aborted it, and an INSERT into the inbox here
                // would fail too — measured as 50 parent tombstones "refused alone" while
                // the engine kept reporting the FOREIGN KEY text (§10hh).
                try cx.client.applyEvent(cx.table, cx.ev, cx.stream, cx.seq);
            }
        };
        const Hold = struct {
            a: std.mem.Allocator,
            table: []const u8,
            ev: Value,
            reason: []const u8,
            fn apply(cx: @This(), st_: *storage.Storage) !void {
                try holdEvent(st_, cx.a, cx.table, cx.ev, cx.reason);
            }
        };
        var applied: usize = 0;
        var held: usize = 0;
        var refused: usize = 0;
        for (messages) |m| {
            const seq = m.metadata.sequence.stream;
            const counted = if (mt) |t| seq <= t.target else false;
            if (counted) {
                mc.messages += 1;
                mc.bytes += m.msg.data.len;
            }
            const doc = decodeMsgpack(a, m.msg.data) catch continue;
            const events: []const Value = if (doc == .array) doc.array.items else &.{doc};
            for (events) |ev| {
                if (ev != .object) continue;
                const table = if (ev.object.get("table")) |v| (if (v == .string) v.string else continue) else continue;
                if (self.states.get(table) == null) continue;
                offered.* += 1;
                var outcome: Outcome = .applied;
                const gated_before = self.gated;
                if (counted) mc.events += 1;
                defer if (counted) {
                    switch (outcome) {
                        .applied => if (self.gated != gated_before) {
                            mc.gated += 1;
                        } else {
                            mc.applied += 1;
                        },
                        .held => mc.held += 1,
                        .refused => mc.failed += 1,
                    }
                };
                const one = One{ .client = self, .a = a, .table = table, .ev = ev, .stream = m.metadata.stream, .seq = seq, .outcome = &outcome };
                self.st.transaction(one, One.apply) catch |err| {
                    const reason: ?[]const u8 = switch (err) {
                        error.FkHeld => "missing-parent",
                        error.SchemaBehind => "unknown-column",
                        else => null,
                    };
                    if (reason) |why| {
                        // Rolled back above; held durably in its own transaction, retried
                        // after the batch like every held event (§10dg).
                        self.st.transaction(Hold{ .a = a, .table = table, .ev = ev, .reason = why }, Hold.apply) catch |e2| {
                            refused += 1;
                            outcome = .refused;
                            log.err("{s}: event at seq {d} could not be held ({s}: {s}) — dropped", .{ table, seq, @errorName(e2), self.st.errMsg() });
                            continue;
                        };
                        outcome = .held;
                    } else {
                        refused += 1;
                        outcome = .refused;
                        log.warn("{s}: event at seq {d} refused alone ({s}: {s}) — dropped", .{ table, seq, @errorName(err), self.st.errMsg() });
                        continue;
                    }
                };
                switch (outcome) {
                    .applied => {
                        applied += 1;
                        if (report_a) |ra_| if (changed_map) |cm| {
                            if (!cm.contains(table)) cm.put(ra_, ra_.dupe(u8, table) catch table, {}) catch {};
                        };
                    },
                    .held => held += 1,
                    .refused => refused += 1,
                }
            }
            if (seq > max_seq.*) max_seq.* = seq;
        }
        const Pos = struct {
            client: *SyncClient,
            stream: []const u8,
            last: u64,
            seq: u64,
            messages: []const *@import("nats").JetStreamMessage,
            fn apply(cx: @This(), _: *storage.Storage) !void {
                try cx.client.positionAfter(cx.stream, cx.last, cx.seq, cx.messages);
            }
        };
        try self.st.transaction(Pos{ .client = self, .stream = stream, .last = pos_before, .seq = max_seq.*, .messages = messages }, Pos.apply);
        log.warn("{s}: isolated replay of {d} message(s): {d} applied, {d} held, {d} refused", .{ stream, messages.len, applied, held, refused });
    }

    // ─── live tailing (§10bh): the host-driven poll ─────────────────────────

    /// The tail for `stream`, opened on first use.
    fn tailInbox(self: *SyncClient) !*@import("nats").PullInbox {
        if (self.tail_inbox) |ib| return ib;
        // Atomic: `wake` reads it from the host's other thread.
        @atomicStore(?*@import("nats").PullInbox, &self.tail_inbox, try self.t.js.pullInbox(), .release);
        // §10jb: the inbox holds what the server sent and this thread has not fetched —
        // at most about two batches since nats.zig patch 20 requests only the deficit. The
        // library's 64 MB byte limit was one message from a drop at 75k events/s (~45 MB
        // held, 256 KB messages); past it a message is DROPPED, which reads as a gap and
        // costs a re-seed. A valve four times wider: reached only when something is wrong,
        // never in the steady state.
        self.tail_inbox.?.inbox_subscription.setPendingLimits(500_000, 256 * 1024 * 1024);
        // §10jc: and never ask the server for more than 8 MB per request — overlapping
        // requests over a slow link otherwise pass its 64 MB per-connection queue and the
        // server closes the connection (an iPhone on Wi-Fi: 66 disconnects, every
        // delivery in flight lost each time).
        self.tail_inbox.?.max_bytes = pull_max_bytes;
        // Each tail's pull request stays parked on the server for `tail_watch_ms` and
        // delivers as events are stored; a poll only reads what arrived. With the request
        // living one poll (250 ms from the Python host), an idle device sent ~6.5 pull
        // requests a second per stream — about 6,500 a second for 500 devices doing
        // nothing (measured on the hub, 2026-10-19). nats.zig re-asks after a reconnect.
        self.tail_inbox.?.request_expires_ms = tail_watch_ms;
        self.wirePollWakes();
        return self.tail_inbox.?;
    }

    /// A question to a service must not wait for the poll's wait to end: `poll` waits on
    /// the tail inbox, so each serve subscription wakes it when a question arrives
    /// (nats.zig patch 31). The inbox lives as long as the client (dropped in deinit,
    /// after the serve subscriptions), so the pointer never outlives what it names.
    /// The host's other thread has a command for this client (`zb_client_wake`): end
    /// the poll's wait now, so the command runs on the next turn instead of after
    /// `wait_ms`. A wake while the poll is not waiting is counted, and the next wait
    /// returns at once: nothing is lost either way. Safe from any thread — the inbox is
    /// set once and lives as long as the client, and the C layer holds the handle
    /// table's lock, so a close cannot free the client under it. Before the first
    /// stream is tailed there is no inbox and nothing to wake: the poll then waits on
    /// verdicts, and the command waits for the wait to end.
    pub fn wake(self: *SyncClient) void {
        const ib = @atomicLoad(?*@import("nats").PullInbox, &self.tail_inbox, .acquire) orelse return;
        ib.inbox_subscription.messages.wake();
    }

    fn wirePollWakes(self: *SyncClient) void {
        const ib = self.tail_inbox orelse return;
        for (self.serve_subs) |sub| sub.wake_on_message = ib.inbox_subscription;
        // A verdict must clock the write window even when the followed CDC
        // stream is idle. Both borrowers are released before this inbox.
        if (self.verdicts) |sub| sub.wake_on_message = ib.inbox_subscription;
    }

    /// Set aside and not yet due for a retry.
    fn isDark(self: *SyncClient, stream: []const u8) bool {
        const d = self.dark.get(stream) orelse return false;
        return nowMillis() < d.retry_at_ms;
    }

    /// The stream could not be read: set it aside, say so once, back off. Its tail, if
    /// any, is closed — a consumer that cannot be re-opened would otherwise be handed
    /// to every fetch again.
    fn markDark(self: *SyncClient, stream: []const u8, err: anyerror) void {
        if (err == error.StreamRewritten) {
            // Readable, and not to be read from here: the next poll's gap rule resets the position and
            // seeds, then a tail opens. It skips a dark stream, so this one is not.
            _ = self.dark.fetchOrderedRemove(stream);
            self.reseed_pending = true;
            return self.dropTail(stream);
        }
        const now = nowMillis();
        if (self.dark.getPtr(stream)) |d| {
            d.backoff_ms = @min(d.backoff_ms * 2, dark_backoff_max_ms);
            // Up to half again at random: devices that failed together must not retry together.
            d.retry_at_ms = now + d.backoff_ms + self.randomBelow(@intCast(@divTrunc(d.backoff_ms, 2)));
        } else {
            const key = self.aa().dupe(u8, stream) catch return;
            self.dark.put(self.aa(), key, .{ .retry_at_ms = now + dark_backoff_first_ms + self.randomBelow(dark_backoff_first_ms / 2), .backoff_ms = dark_backoff_first_ms }) catch return;
            log.warn("⚠️ {s}: unreadable ({s}) — set aside, the other streams go on; retried with backoff", .{ stream, @errorName(err) });
        }
        self.dropTail(stream);
    }

    /// NATS refused this (table, tenant) pair's seed: when to ask again, doubling. Returns the wait.
    fn refuseSeed(self: *SyncClient, pair: []const u8) !i64 {
        const e = try self.seed_refused.getOrPut(self.aa(), pair);
        if (!e.found_existing) {
            errdefer _ = self.seed_refused.swapRemove(pair);
            e.key_ptr.* = try self.aa().dupe(u8, pair);
        }
        const backoff = if (e.found_existing) @min(e.value_ptr.backoff_ms * 2, dark_backoff_max_ms) else dark_backoff_first_ms;
        // Up to half again at random, as in `markDark`: a fleet is refused together.
        const wait_ms = backoff + self.randomBelow(@intCast(@divTrunc(backoff, 2)));
        e.value_ptr.* = .{ .retry_at_ms = nowMillis() + wait_ms, .backoff_ms = backoff };
        return wait_ms;
    }

    /// Readable again: back into the fetch, and whatever it left unseeded is asked for.
    fn clearDark(self: *SyncClient, stream: []const u8) void {
        if (self.dark.fetchOrderedRemove(stream) != null) {
            log.info("✅ {s}: readable again — back in the tail", .{stream});
            self.reseed_pending = true;
        }
    }

    fn dropTail(self: *SyncClient, stream: []const u8) void {
        var k: usize = 0;
        while (k < self.tails.items.len) {
            if (std.mem.eql(u8, self.tails.items[k].stream, stream)) {
                log.warn("{s}: tail dropped", .{stream});
                self.tails.items[k].sub.deinit();
                _ = self.tails.orderedRemove(k);
            } else k += 1;
        }
    }

    /// The tenants whose streams are set aside, for the host (a stream's tenant is its
    /// name past the prefix; CDC_PUBLIC's is the open tenant).
    fn unreadableTenants(self: *SyncClient, a: std.mem.Allocator) ![]const []const u8 {
        var out: std.ArrayList([]const u8) = .empty;
        for (self.dark.keys()) |stream| {
            const t = if (std.mem.eql(u8, stream, self.cdc_public)) self.open_tenant else if (std.mem.startsWith(u8, stream, self.cdc_prefix)) stream[self.cdc_prefix.len..] else stream;
            try out.append(a, try a.dupe(u8, t));
        }
        return out.items;
    }

    /// A consumer at the stored position, once NATS still holds the message applied there. The gap rule
    /// asks the same at a reconnect, but a hub can lose its last writes with this connection up: behind a
    /// leaf only the consumers vanish, and one opened at the old position skips what took the lost
    /// sequence numbers (nats_power_loss.py run_leaf). Asked AFTER the consumer opened: the hub answers
    /// by then, so a hub still starting is not a skipped check.
    fn openChecked(self: *SyncClient, stream: []const u8, inactive_ns: u64, shared: ?*@import("nats").PullInbox) !*@import("nats").PullSubscription {
        const sub = try self.openConsumer(stream, inactive_ns, shared);
        errdefer sub.deinit();
        const at = try self.storedSeq(stream);
        if (at == 0) return sub;
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        self.msg_check_off = false;
        if ((self.sameMessageAt(qa.allocator(), stream, at) orelse true) == false) {
            log.warn("{s}: stream rewritten under an open connection (the message at position {d} is not the one applied) — healing from the chain", .{ stream, at });
            return error.StreamRewritten;
        }
        return sub;
    }

    fn tailFor(self: *SyncClient, stream: []const u8) !*Tail {
        if (self.frontier_parked.contains(stream)) return error.FrontiersParked;
        if (self.joint_parked.contains(stream)) return error.FrontiersParked; // a joint fence still has participants to replace
        for (self.tails.items) |*t| {
            if (std.mem.eql(u8, t.stream, stream)) return t;
        }
        const sub = try self.openChecked(stream, tail_inactive_ns, try self.tailInbox());
        errdefer sub.deinit();
        try self.tails.append(self.aa(), .{ .stream = stream, .sub = sub, .delivered_ms = nowMillis(), .filters = try self.filterHash(stream) });
        return &self.tails.items[self.tails.items.len - 1];
    }

    /// The consumer behind a tail is gone (reaped, or deleted): open a fresh one at
    /// the stored position. Positions are the client's, not the consumer's (D1), so
    /// nothing is lost — the new consumer starts where the replica actually is.
    fn reopenTail(self: *SyncClient, t: *Tail) !void {
        // OPEN-THEN-SWAP. Opening can fail — a JS API request mid-outage times out —
        // and deinit-first left `t.sub` DANGLING on exactly that failure: every later
        // poll handed the freed pointer to PullInbox.fetch, which refused it
        // (NotOnThisInbox) for the rest of the process — the silent tail wedge of
        // §10cp/§10cq, measured as one Timeout then 154 refusals while verdicts kept
        // flowing on the same connection. The old consumer needs no explicit delete:
        // the server reaps it via inactive_threshold.
        const fresh = try self.openChecked(t.stream, tail_inactive_ns, try self.tailInbox());
        t.sub.deinit();
        t.sub = fresh;
        t.filters = try self.filterHash(t.stream);
        t.delivered_ms = nowMillis();
        t.watch_ms = 0;
        t.silent = 0;
    }

    /// What the server says about an idle tail's consumer (§10ja).
    const TailHealth = union(enum) {
        /// Caught up, or nothing to say: the position it may move to (unchanged: `pos`).
        fine: u64,
        /// Messages pending on the server for this consumer, and it delivered nothing
        /// for a watch interval: deaf.
        deaf: u64,
        /// The server SAID that it does not know the consumer (reaped, or the stream went).
        gone,
        /// No answer about the consumer: an election, a server away. It says nothing about the consumer.
        silent: anyerror,
        /// §10jh: nothing pending, but the stream no longer holds what follows the
        /// position (its first sequence, given): messages were dropped before this
        /// client saw them. The position stays; the gap rule heals it from the chain.
        pruned: u64,
    };

    fn saysGone(err: anyerror) bool {
        return err == error.ConsumerNotFound or err == error.StreamNotFound;
    }

    /// Silence is not "gone". During an election nobody answers, and a fleet that took it for that created its
    /// consumers again while the leader was missing. Not for ever: a consumer kept by one member of a cluster
    /// stays silent as long as that member is away. Returns the wait before the next check, null to reopen.
    fn afterSilence(self: *SyncClient, tl: *Tail, now: i64) ?i64 {
        tl.silent += 1;
        if (tl.silent >= silent_checks_max) return null;
        const wait = silent_recheck_ms + self.randomBelow(silent_recheck_ms);
        tl.watch_ms = now + wait - tail_watch_ms;
        return wait;
    }

    /// `end`: how far the position may move, see core.caughtUpPosition.
    fn tailHealth(self: *SyncClient, stream: []const u8, consumer: []const u8, pos: u64, idle_ms: i64, end: u64) TailHealth {
        var ci = self.t.js.getConsumerInfo(stream, consumer) catch |e| {
            tr("{s}: idle check — consumer {s} info failed ({s})", .{ stream, consumer, @errorName(e) });
            return if (saysGone(e)) .gone else .{ .silent = e };
        };
        defer ci.deinit();
        const c = ci.value;
        // ZB_TEST_IDLE_PAUSE_FILE=<path> (idle_check.py): while it exists the check of a tenant's stream
        // waits here, so that a message stored meanwhile is one this consumer's info knows nothing of.
        if (comptime test_faults) if (std.c.getenv("ZB_TEST_IDLE_PAUSE_FILE")) |path| if (idle_ms > 0 and !std.mem.eql(u8, stream, self.cdc_public)) {
            log.info("test: idle check of {s} paused", .{stream});
            while (std.c.access(path, 0) == 0) std.Io.sleep(self.t.conn.io, .fromMilliseconds(25), .awake) catch {};
        };
        const si = self.streamFacts(stream) catch |e| {
            tr("{s}: idle check — stream info failed ({s})", .{ stream, @errorName(e) });
            return .{ .fine = pos };
        };
        const last = si.last_seq;
        tr("{s}: idle {d} s, position {d}; server: first {d} last {d}; consumer {s}: pending {d}, ack_pending {d}, delivered {d} (stream seq {d})", .{ stream, @divTrunc(idle_ms, 1000), pos, si.first_seq, last, consumer, c.num_pending, c.num_ack_pending, c.delivered.consumer_seq, c.delivered.stream_seq });
        if (c.num_pending > 0 and idle_ms >= tail_watch_ms) return .{ .deaf = c.num_pending };
        // §10jc: nothing in hand, yet deliveries unacknowledged — lost in transit, and the
        // server re-sends them only after ack_wait, out of order. Reopen from the position.
        if (c.num_ack_pending > 0 and idle_ms >= tail_watch_ms) return .{ .deaf = c.num_ack_pending };
        if (last <= pos) return .{ .fine = pos };
        // §10jh: the stream dropped what follows the position before it was delivered —
        // a filtered consumer created there has nothing pending and would look caught up.
        if (c.num_pending == 0 and c.num_ack_pending == 0 and si.first_seq > pos + 1)
            return .{ .pruned = si.first_seq };
        return .{ .fine = core.caughtUpPosition(pos, si.first_seq, @min(last, end), c.num_pending, c.num_ack_pending, c.delivered.consumer_seq, c.delivered.stream_seq) };
    }

    /// A request taken off a queue subscription and handed to the host: the id the host
    /// answers with, and the inbox to answer on. Both live in the client's allocator
    /// until `reply` (or `deinit`) frees them — a poll's arena is gone by then.
    const Pending = struct {
        id: u64,
        reply_subject: []const u8,
        /// §10hq: which tenant asked — an answer too large for one message goes to
        /// THAT tenant's bucket, which is the only one its asker may read.
        tenant: []const u8,
    };

    /// One question for the host, as `poll` reports it.
    pub const Request = struct {
        id: u64,
        tenant: []const u8,
        name: []const u8,
        payload: []const u8,
    };

    pub const PollReport = struct {
        applied: usize,
        settled: usize,
        changed_tables: []const []const u8,
        seeded: []const []const u8,
        /// §10fq: tenants whose streams are set aside (unreadable now, retried with
        /// backoff). A host that followed them by choice may `leave` them.
        unreadable: []const []const u8 = &.{},
        /// §10hp: questions that arrived on this client's `serve` subscriptions. Each
        /// must be answered with `reply(id, …)`; an unanswered one leaves its asker
        /// waiting out its own timeout.
        requests: []const Request = &.{},
    };

    /// One turn of the host's loop: wait up to `wait_ms` for CDC on the persistent
    /// tails, apply what arrived, retry the FK-held, then sweep verdicts without
    /// waiting. Blocks the calling thread only — the host owns the thread, which is
    /// the C-ABI-honest shape (§10bh). The wait is shared across the streams in turn;
    /// once anything arrives the remaining streams get a quick look, not the full wait.
    /// The server's own auth verdict, if the connection was terminally closed for
    /// one (§10cj). Consulted by the C ABI so a poll that fails on a dead socket is
    /// named "AuthExpired"/"AuthRevoked" — actionable — not a bare transport error.
    pub fn authError(self: *SyncClient) ?anyerror {
        return self.t.conn.lastAuthError();
    }

    /// §10hp: answer `query.<tenant>.<name>` for these tenants, in ONE queue group.
    /// Idempotent per call in the sense that it ADDS: calling it twice subscribes
    /// twice. Returns how many subjects this client now answers.
    ///
    /// A responder is a client that answers questions about its own replica. It needs
    /// no second connection and no thread of its own: the questions arrive on this
    /// client's socket and are handed to the host by `poll`, like everything else.
    pub fn serve(self: *SyncClient, tenants: []const []const u8, names: []const []const u8, queue: []const u8) !usize {
        const ca = self.aa();
        var subs: std.ArrayList(*@import("nats").Subscription) = .empty;
        try subs.appendSlice(ca, self.serve_subs);
        for (tenants) |tenant| {
            for (names) |name| {
                const subject = try std.fmt.allocPrint(ca, "{s}.{s}.{s}", .{ self.subject_query_prefix, tenant, name });
                try subs.append(ca, try self.t.queueSubscribeSync(subject, queue));
            }
        }
        self.serve_queue = try ca.dupe(u8, queue);
        self.serve_subs = try subs.toOwnedSlice(ca);
        self.wirePollWakes();
        return self.serve_subs.len;
    }

    /// Take what is waiting on the serve subscriptions, without blocking. Each becomes
    /// a `Request` for the host and a `Pending` here, holding the inbox to answer on.
    fn drainServe(self: *SyncClient, report_a: std.mem.Allocator, out: *std.ArrayList(Request)) !void {
        const now: std.Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(0), .clock = .awake } };
        for (self.serve_subs) |sub| {
            while (true) {
                const msg = sub.nextMsgTimeout(now) catch break;
                defer msg.deinit();
                // No reply subject: nobody is waiting, so there is nothing to answer.
                const reply_subject = msg.reply orelse continue;
                const dot = std.mem.findScalarLast(u8, msg.subject, '.') orelse continue;
                const head = msg.subject[0..dot];
                const tenant_dot = std.mem.findScalarLast(u8, head, '.') orelse continue;
                const id = self.next_request_id;
                self.next_request_id += 1;
                try self.pending.append(self.a, .{
                    .id = id,
                    .reply_subject = try self.a.dupe(u8, reply_subject),
                    .tenant = try self.a.dupe(u8, head[tenant_dot + 1 ..]),
                });
                try out.append(report_a, .{
                    .id = id,
                    .tenant = try report_a.dupe(u8, head[tenant_dot + 1 ..]),
                    .name = try report_a.dupe(u8, msg.subject[dot + 1 ..]),
                    .payload = try report_a.dupe(u8, msg.data),
                });
            }
        }
    }

    /// §10hp: the answer to one request, on the asker's inbox. A core publish: no
    /// stream, no ack, no position. An id answered twice, or never seen, is an error.
    pub fn reply(self: *SyncClient, id: u64, answer: []const u8) !void {
        for (self.pending.items, 0..) |p, i| {
            if (p.id != id) continue;
            defer {
                self.a.free(p.reply_subject);
                self.a.free(p.tenant);
                _ = self.pending.orderedRemove(i);
            }
            // §10hq: an answer that fits goes as it is. One that does not becomes an
            // OBJECT in the asking tenant's bucket, and the reply is a small envelope
            // naming it — which the asking library resolves, so the host never sees the
            // difference. NATS caps a message near a megabyte; a service that answers
            // rows cannot promise to stay under it.
            var sa = std.heap.ArenaAllocator.init(self.a);
            defer sa.deinit();
            const a = sa.allocator();
            // §10ip: compressed FIRST, so the inline-or-object decision is made on what
            // actually travels. An answer is JSON or a zstd frame and nothing else, and
            // JSON never begins 0x28 — so the asking side needs no flag, just the magic
            // bytes it already checks for chain objects.
            const body = compressAnswer(a, answer) catch answer;
            if (body.len <= self.results_inline_max) {
                try self.t.publishCore(p.reply_subject, body);
                return;
            }
            const bucket = try std.fmt.allocPrint(a, "{s}{s}", .{ self.results_bucket_prefix, p.tenant });
            // Unique-enough per process: pid, a monotonic counter and the request id
            // (std.crypto.random wants an Io in 0.16; libc is already linked). The
            // object lives minutes and is read once.
            const Ctr = struct {
                var n = std.atomic.Value(u32).init(0);
            };
            const name = try std.fmt.allocPrint(a, "ans-{d}-{d}-{d}", .{ std.c.getpid(), Ctr.n.fetchAdd(1, .monotonic), id });
            try self.t.objectPutBytes(bucket, name, body, self.results_max_age_ns);
            const envelope = try std.fmt.allocPrint(a, "{{\"zb_object\":{{\"bucket\":\"{s}\",\"name\":\"{s}\",\"bytes\":{d}}}}}", .{ bucket, name, body.len });
            try self.t.publishCore(p.reply_subject, envelope);
            return;
        }
        return error.UnknownRequest;
    }

    /// The host's loop body. With `serve` subscriptions the questions are drained
    /// BEFORE the CDC wait and again after it, so `wait_ms` bounds how long a question
    /// can sit unseen: a responder polls with a short wait.
    pub fn poll(self: *SyncClient, report_a: std.mem.Allocator, wait_ms: u64) !PollReport {
        // A host that polls after a failed first sync gets the sync retried here, and its
        // error, until it succeeds: nothing below is meaningful before it.
        // A failed attempt waits out `wait_ms` like any poll: an unreachable hub answers
        // NoResponders at once, and a host polling in a loop spun on it (1.1 M errors in
        // a 90 s leaf cut, and the leaf's CPU with it).
        if (!self.synced_once) _ = self.syncOnce() catch |err| {
            if (wait_ms > 0) std.Io.sleep(self.t.conn.io, .fromMilliseconds(@intCast(wait_ms)), .awake) catch {};
            return err;
        };
        self.beginPass();
        const early = if (self.t.conn.getStatus() == .connected and !self.revoked)
            try self.drainVerdictsWith(0, 1)
        else
            0;
        self.pumpOutbox();
        var requests: std.ArrayList(Request) = .empty;
        if (self.serve_subs.len > 0) try self.drainServe(report_a, &requests);
        var r = try self.pollInner(report_a, wait_ms);
        r.settled += early;
        if (self.serve_subs.len > 0) {
            try self.drainServe(report_a, &requests);
            r.requests = requests.items;
        }
        // Verdicts drained by pollInner free slots immediately, without a timer.
        self.pumpOutbox();
        self.undoAfterPass(r);
        return r;
    }

    /// An owed undo waits on a row that CDC or a reseed may just have removed: a pass that
    /// applied or seeded anything tries again, outside their transactions.
    fn undoAfterPass(self: *SyncClient, r: PollReport) void {
        if (self.undo_owed and (r.applied > 0 or r.seeded.len > 0)) self.runUndos();
        if (self.ledger_active) {
            var arena = std.heap.ArenaAllocator.init(self.a);
            defer arena.deinit();
            self.ledger_active = self.ledgerHasRows(arena.allocator()) catch true;
            if (!self.ledger_active) self.ledger_keys.reset();
        }
    }

    fn ledgerHasRows(self: *SyncClient, a: std.mem.Allocator) !bool {
        return (try self.st.query(a, "SELECT 1 WHERE EXISTS (SELECT 1 FROM _zebridge_outbox) OR EXISTS (SELECT 1 FROM _zbz_undo)", &.{})).len > 0;
    }

    /// True once per reconnection: every write sent before it may be lost, and is due again. Asked by every
    /// send, not only by the poll: a `mutate` between the two sent the new write alone, ahead of the ones it names.
    fn noteReconnect(self: *SyncClient) bool {
        const epoch = self.t.conn.reconnect_epoch.load(.acquire);
        if (epoch == self.outbox_reconnect_epoch) return false;
        self.outbox_reconnect_epoch = epoch;
        self.outbox_retry_on_reconnect = true;
        return true;
    }

    fn pumpOutbox(self: *SyncClient) void {
        if (self.t.conn.getStatus() != .connected or self.revoked) return;
        const now = @divTrunc(usMono(), 1000);
        if (self.outbox_first_pump) {
            self.outbox_first_pump = false;
            self.next_outbox_retry_ms = now + 5 * self.outboxRetryJitter();
        }
        if (self.noteReconnect()) {
            self.outbox_next_check_ms = 0;
            // Leave the reconnect control plane room before replaying a fleet's
            // windows; this is a start delay, never steady-state write pacing.
            self.next_outbox_retry_ms = @max(self.next_outbox_retry_ms, now + 5 * self.outboxRetryJitter());
        }
        const wall = nowMillis();
        if (wall < self.outbox_clock_ms) self.outbox_next_check_ms = 0;
        self.outbox_clock_ms = wall;
        if (now < self.next_outbox_retry_ms or wall < self.outbox_next_check_ms or wall < self.hold_until_ms) return;
        _ = self.flushOutbox() catch |err| {
            log.info("outbox recovery: {s} — pending writes retained", .{@errorName(err)});
        };
    }

    /// After an automatic reconnect, consumers are re-created only after a random part of
    /// `reconnect_spread_ms`; those that survived deliver meanwhile. A NATS restart forgets
    /// every tail consumer (they live in its memory), and a fleet that re-creates them at once
    /// times out on the JetStream API (fleet bench, 12,000 devices: 9,943 creations timed out,
    /// a quarter back after 55 s). zb-client-ts holds the same way.
    fn reconnectHold(self: *SyncClient) bool {
        const now = @divTrunc(usMono(), 1000);
        const epoch = self.t.conn.reconnect_epoch.load(.acquire);
        if (self.reopen_epoch) |seen| if (seen != epoch) {
            const d = self.randomBelow(reconnect_spread_ms);
            self.reopen_after_ms = now + d;
            log.info("reconnected — consumers re-open in {d} ms (spread over {d} s so a fleet does not ask NATS at once)", .{ d, reconnect_spread_ms / 1000 });
        };
        self.reopen_epoch = epoch;
        return now < self.reopen_after_ms;
    }

    fn randomBelow(self: *SyncClient, n: u32) i64 {
        var bytes: [4]u8 = undefined;
        self.t.conn.io.random(&bytes);
        return std.mem.readInt(u32, &bytes, .little) % n;
    }

    fn outboxRetryJitter(self: *SyncClient) i64 {
        var bytes: [2]u8 = undefined;
        self.t.conn.io.random(&bytes);
        return @intCast(std.mem.readInt(u16, &bytes, .little) % 1_000);
    }

    fn pollInner(self: *SyncClient, report_a: std.mem.Allocator, wait_ms: u64) !PollReport {
        try self.refuseIfRevoked();
        // A connection closed for good (credentials refused, say) fails every call at
        // once: without this wait, a host's poll loop spun, logging a line per pass.
        if (self.t.conn.getStatus() == .closed) {
            if (wait_ms > 0) std.Io.sleep(self.t.conn.io, .fromMilliseconds(@intCast(wait_ms)), .awake) catch {};
            return error.ConnectionClosed;
        }

        var changed_map: std.array_hash_map.String(void) = .empty;
        var seeded_map: std.array_hash_map.String(void) = .empty;

        try self.ensureJointRestored();
        self.restoreParked();
        // Schema first: a row in a new shape must find its table already moved.
        // ZB_TEST_SCHEMA_PAUSE_FILE=<path> (recreate_recovery.py check 13): while the file
        // exists the schema watch is not drained, so the tails keep applying while a chain
        // sits ready — the position runs ahead of its cut by as long as the test waits.
        if (!schemaPaused()) self.drainSchemaWatch(report_a, &changed_map, &seeded_map) catch |err| log.info("schema watch: {s}", .{@errorName(err)});
        // Then the writes answered `indeterminate`, before any route is tailed.
        self.reconcile(report_a, &seeded_map) catch |err| log.warn("reconcile: {s} — retried at the next pass", .{@errorName(err)});
        // An automatic reconnect, this handle alive: the backlog it left behind may be
        // cheaper as its chains' deltas (core.streamDeltaChoice), exactly as on a reopen.
        // Before any tail is read; a stream that moves forward drops its tail, and what
        // the old consumer still delivers is a straggler, acked and not applied.
        const holding = self.reconnectHold();
        // Held, the delta path waits too (it asks the JetStream API for every stream).
        if (!holding) {
            const epoch = self.t.conn.reconnect_epoch.load(.acquire);
            if (self.delta_epoch) |seen| if (seen != epoch and self.synced_once and self.t.conn.getStatus() == .connected) {
                log.info("reconnected — weighing the delta path for the backlog", .{});
                self.offer_deltas = true;
                defer self.offer_deltas = false;
                self.gapAndSeed(report_a, &seeded_map) catch |err| log.info("delta path after the reconnect: {s} — the tails replay", .{@errorName(err)});
            };
            self.delta_epoch = epoch;
        }
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const streams = try self.cdcStreams(ca.allocator());
        if (streams.len == 0) {
            // A responder with no table to follow (one that forwards to a routing engine,
            // say): nothing to tail, so wait on its questions instead. Each serve
            // subscription wakes the tail inbox (patch 31), and a wake that lands between
            // two waits is counted: the next wait returns at once, nothing is missed.
            // Without this, `poll` returned at once and the host's loop spun.
            if (self.serve_subs.len > 0 and wait_ms > 0) {
                const ib = try self.tailInbox();
                const t: std.Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(@intCast(wait_ms)), .clock = .awake } };
                if (ib.inbox_subscription.nextMsgTimeout(t)) |stray| stray.deinit() else |_| {}
            }
            // An on-demand-only client still has writes to settle. Omitting this
            // drain makes its window advance only through timed direct-get retries.
            const settled = try self.drainVerdictsWith(if (self.serve_subs.len > 0) 0 else wait_ms, 1);
            return .{ .applied = 0, .settled = settled, .changed_tables = changed_map.keys(), .seeded = seeded_map.keys() };
        }

        // ONE wait over every stream (nats.zig `PullInbox`, §10bh): one pull per
        // tail into a shared inbox, and the first message from any of them ends the
        // wait. This replaced a 250 ms round-robin whose cost was not the average
        // slice but a FIXED one: the write always lands on CDC_<tenant>, every poll
        // began with CDC_PUBLIC's full idle slice, and the row waited 265 ± 1 ms on
        // every one of 20 runs. Idle now costs one pull per stream per `wait_ms`.
        const a = ca.allocator();
        // §10fq: one unreadable stream must not stall the others. A tail that cannot be
        // opened sets its stream aside instead of failing the poll; the fetch runs over
        // what is readable, in the same order as `live`.
        var live: std.ArrayList([]const u8) = .empty;
        var subs_list: std.ArrayList(*@import("nats").PullSubscription) = .empty;
        for (streams) |stream| {
            if (self.isDark(stream) or self.frontier_parked.contains(stream) or self.joint_parked.contains(stream)) continue;
            const tl = self.tailFor(stream) catch |err| {
                self.markDark(stream, err);
                continue;
            };
            self.clearDark(stream);
            try live.append(a, stream);
            try subs_list.append(a, tl.sub);
        }
        const unreadable = try self.unreadableTenants(report_a);
        if (subs_list.items.len == 0) {
            // Everything is dark: the wait still costs `wait_ms` (spent on verdicts), so
            // a host's loop does not spin against the backoff.
            const settled0 = try self.drainVerdictsWith(wait_ms, 1);
            return .{ .applied = 0, .settled = settled0, .changed_tables = changed_map.keys(), .seeded = seeded_map.keys(), .unreadable = unreadable };
        }
        const subs = subs_list.items;
        const t: std.Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(@intCast(@max(1, wait_ms))), .clock = .awake } };
        var applied: usize = 0;
        // §10jb: what the shared inbox already holds before this pull is requested — a
        // queue that climbs across polls is a pull requested on top of one still arriving.
        const q_msgs = (try self.tailInbox()).inbox_subscription.pending_msgs.load(.acquire);
        const q_bytes = (try self.tailInbox()).inbox_subscription.pending_bytes.load(.acquire);
        var mb = (try self.tailInbox()).fetch(subs, 100, t) catch |err| switch (err) {
            // EVERY tail's consumer is gone (a long pause past inactive_threshold):
            // re-open them all at the stored positions; the next poll reads. One that
            // cannot be re-opened is set aside rather than failing the rest.
            error.NoResponders => {
                // Spent as a wait, so a host's loop does not spin until the hold ends.
                if (holding) return .{ .applied = 0, .settled = try self.drainVerdictsWith(wait_ms, 1), .changed_tables = changed_map.keys(), .seeded = seeded_map.keys(), .unreadable = unreadable };
                tr("fetch → NoResponders: every tail's consumer is gone — reopening all", .{});
                for (live.items) |stream| {
                    const tl = self.tailFor(stream) catch |e| {
                        self.markDark(stream, e);
                        continue;
                    };
                    self.reopenTail(tl) catch |e| self.markDark(stream, e);
                }
                return .{ .applied = 0, .settled = try self.drainVerdictsWith(0, 1), .changed_tables = changed_map.keys(), .seeded = seeded_map.keys(), .unreadable = try self.unreadableTenants(report_a) };
            },
            else => return err,
        };
        defer mb.deinit();
        // A consumer that went away while the others answered: re-open it alone.
        // By NAME, not by index — `gone` is ordered like `live`. A re-open that fails
        // (the stream was deleted, the grant withdrawn) sets that stream aside.
        for (mb.gone, 0..) |g, i| {
            if (!g or holding) continue;
            log.warn("{s}: tail consumer gone — reopening", .{live.items[i]});
            const tl = self.tailFor(live.items[i]) catch |e| {
                self.markDark(live.items[i], e);
                continue;
            };
            self.reopenTail(tl) catch |e| self.markDark(live.items[i], e);
        }
        // Messages come interleaved across streams; the applier positions per stream,
        // so group them (order within a stream is preserved).
        for (streams) |stream| {
            var mine: std.ArrayList(*@import("nats").JetStreamMessage) = .empty;
            for (mb.messages) |m| {
                if (std.mem.eql(u8, m.metadata.stream, stream)) try mine.append(a, m);
            }
            if (trace_enabled) {
                const lo: u64 = if (mine.items.len > 0) mine.items[0].metadata.sequence.stream else 0;
                const hi: u64 = if (mine.items.len > 0) mine.items[mine.items.len - 1].metadata.sequence.stream else 0;
                var bytes: usize = 0;
                for (mine.items) |m| bytes += m.msg.data.len;
                tr("{s}: fetched {d} msg(s) [{d}..{d}] of {d} in the batch ({d} KiB), position {d}; inbox held {d} msg(s) / {d} KiB before the pull", .{ stream, mine.items.len, lo, hi, mb.messages.len, bytes / 1024, try self.storedSeq(stream), q_msgs, q_bytes / 1024 });
            }
            if (mine.items.len == 0) {
                // Idle this poll: now and then, ask the server about the tail (§10ja) —
                // caught up (the position moves to the stream's end), gone, or deaf.
                if (self.isDark(stream)) continue;
                const tl = self.tailFor(stream) catch continue;
                const now = nowMillis();
                if (now - tl.watch_ms < tail_watch_ms) continue;
                tl.watch_ms = now;
                const pos = try self.storedSeq(stream);
                const health = self.tailHealth(stream, tl.sub.consumer_info.value.name, pos, now - tl.delivered_ms, tl.end_seen);
                if (health != .silent) if (self.streamFacts(stream)) |f| {
                    tl.end_seen = f.last_seq; // the pass's own answer: no request
                } else |_| {};
                if (health != .silent) tl.silent = 0;
                switch (health) {
                    .silent => |err| if (self.afterSilence(tl, nowMillis())) |wait| {
                        log.info("{s}: NATS did not answer for consumer {s} ({s}) — asking again in {d} ms", .{ stream, tl.sub.consumer_info.value.name, @errorName(err), wait });
                    } else {
                        log.warn("{s}: NATS did not answer {d} times for tail consumer {s} (position {d}) — reopening", .{ stream, silent_checks_max, tl.sub.consumer_info.value.name, pos });
                        self.reopenTail(tl) catch |e| self.markDark(stream, e);
                    },
                    .fine => |to| if (to > pos) try self.advanceIdle(stream, to),
                    .deaf => |pending| {
                        log.warn("{s}: tail deaf — {d} message(s) pending on the server for {s}, nothing delivered for {d} s (position {d}); reopening", .{ stream, pending, tl.sub.consumer_info.value.name, @divTrunc(now - tl.delivered_ms, 1000), pos });
                        self.reopenTail(tl) catch |e| self.markDark(stream, e);
                    },
                    .gone => {
                        log.warn("{s}: tail consumer {s} gone from the server (position {d}) — reopening", .{ stream, tl.sub.consumer_info.value.name, pos });
                        self.reopenTail(tl) catch |e| self.markDark(stream, e);
                    },
                    .pruned => |first| {
                        // §10jh: the gap no delivery will ever show. gapAndSeed sees it
                        // (the position is below first - 1) and brings every table on
                        // the stream to a chain cutoff at or past it — the deltas if the
                        // table changed, nothing if it did not — then resumes there.
                        log.warn("{s}: the stream dropped {d} message(s) after position {d} before they were delivered — healing from the chain", .{ stream, first - pos - 1, pos });
                        self.reseed_pending = false;
                        self.gapAndSeed(report_a, &seeded_map) catch |err| log.err("{s}: re-seed after the prune failed: {s}", .{ stream, @errorName(err) });
                        if (self.reseed_pending) log.warn("{s}: the gap stays open — waiting for the producer's next generation", .{stream});
                    },
                }
                continue;
            }
            if (self.tailFor(stream)) |tl| tl.delivered_ms = nowMillis() else |_| {}
            var last = try self.storedSeq(stream);
            // §10jc: duplicates out and a lost delivery flagged, before anything else.
            const cons_name: []const u8 = if (self.tailFor(stream)) |t2| t2.sub.consumer_info.value.name else |_| "";
            const admitted = try self.admit(a, stream, cons_name, mine.items);
            // §10ei: the gap rule, LIVE. The next message this tail is handed is `last + 1`
            // unless the stream pruned under the consumer while the host did not poll —
            // or (§10ja) the consumer is filtered to this client's tables and skipped
            // other tables' messages, which is no hole at all: `firstHole` asks the
            // stream which of the two a jump is, for EVERY consecutive pair of the batch
            // (a stream pruning under a delivery opens holes inside it too). The server
            // continues from the oldest it holds and says nothing; the numbering does.
            // Measured: a client idle 267 s against a 263 s window resumed past twelve
            // messages, two deletes among them, and disagreed with PostgreSQL until it
            // was reopened. A hole is §7's gap taken now: what precedes it is applied,
            // then re-seed what rides this stream, then the rest — the seed gate drops
            // what the chain already carries. A chain that predates the stream leaves the
            // hole OPEN: the position stays below it, the rest is not acked, and the next
            // poll asks again.
            var pending: []const *@import("nats").JetStreamMessage = admitted;
            while (pending.len > 0) {
                const cut = self.firstHole(stream, last, pending);
                if (cut) |j| if (j > 0) {
                    // Contiguous up to the hole: applied first, the position follows.
                    var ms: u64 = last;
                    const gb = self.gated;
                    const off = try self.applyBatch(report_a, stream, pending[0..j], last, &ms, &changed_map);
                    applied += off;
                    tr("{s}: offered {d} event(s) before a hole, gated {d}, position {d} → {d}", .{ stream, off, self.gated - gb, last, ms });
                    last = ms;
                    pending = pending[j..];
                    continue;
                };
                if (cut != null) {
                    const first_here = pending[0].metadata.sequence.stream;
                    log.warn("{s}: {d} message(s) pruned under the live consumer (position {d}, delivered {d}) — taking the gap: re-seeding the tables routed to it", .{ stream, first_here - last - 1, last, first_here });
                    self.reseed_pending = false;
                    self.in_hand = stream;
                    self.gapAndSeed(report_a, &seeded_map) catch |err| log.err("{s}: re-seed after the hole failed: {s}", .{ stream, @errorName(err) });
                    self.in_hand = null;
                    if (self.reseed_pending) {
                        log.warn("{s}: the hole stays open — waiting for the producer's next generation before moving past it", .{stream});
                        break;
                    }
                    // §10ja: the batch in hand was fetched BEFORE this re-seed, and the chain
                    // just applied is newer than all of it — the heal moved the position to
                    // the stream's oldest message, which under a firehose is far past this
                    // batch (a 108 s re-seed at 100k: position 10175 → 18136, batch 11098..
                    // 11197). Applied, its old events land over the newer chain and its max
                    // seq overwrites the healed position — backwards (11197) — so the next
                    // message reads as a hole: re-seed, again, for ever. What the chain covers
                    // is acked, not applied; zb-client-ts drops the batch in hand the same way.
                    // Nor is the rest of the batch applied: while the hole stayed open,
                    // earlier polls were handed the messages after the healed position and
                    // left them unacked, so this consumer's delivery is past them. Applying
                    // what it holds now skipped them, and their redeliveries then read as
                    // duplicates (a 90 s leaf cut, 2026-10-22: two shared deletes lost). The
                    // tail is reopened at the healed position, and the server sends the
                    // rest again in order — what the TS client does by stopping its tails
                    // before a chain applies.
                    const healed = try self.storedSeq(stream);
                    if (healed > last) {
                        for (pending) |m| if (m.metadata.sequence.stream <= healed) m.ack() catch {};
                        self.dropTail(stream);
                        self.resetFlow(stream);
                        break;
                    }
                    // A fence moved the position BACK (a chain cut behind it replaced the
                    // rows): the batch in hand lies past the replay that must come first.
                    // Not applied, not acked; the tail reopens at the cut.
                    if (healed < last) {
                        self.dropTail(stream);
                        self.resetFlow(stream);
                        break;
                    }
                }
                var max_seq = last;
                const gated_before = self.gated;
                const offered = try self.applyBatch(report_a, stream, pending, last, &max_seq, &changed_map);
                applied += offered;
                tr("{s}: offered {d} event(s), gated {d}, position {d} → {d}", .{ stream, offered, self.gated - gated_before, last, max_seq });
                break;
            }
            // §10jc: a delivery lost — this tail is closed; the next poll reopens it from the
            // position and the server re-sends from the lost message on, in order.
            if ((try self.flowFor(stream)).gap) {
                log.warn("{s}: reopening the tail from position {d} after a lost delivery", .{ stream, try self.storedSeq(stream) });
                self.dropTail(stream);
                self.resetFlow(stream);
            }
        }
        if (applied > 0) self.retryHeld(report_a, &changed_map);
        // ZB_MEASURE: a position moved without a delivery — the idle check advancing a
        // filtered consumer past others' messages, or a chain landing past the target.
        if (measure_enabled) for (measure_targets[0..measure_n]) |*mt| if (!mt.reached) {
            const pos = self.storedSeq(mt.stream()) catch continue;
            if (pos >= mt.target) measureReached(mt, "position", pos);
        };
        self.drainRebase();
        const settled = try self.drainVerdictsWith(0, 1);
        self.heartbeatIfDue() catch |err| log.info("heartbeat: {s}", .{@errorName(err)});
        return .{ .applied = applied, .settled = settled, .changed_tables = changed_map.keys(), .seeded = seeded_map.keys(), .unreadable = try self.unreadableTenants(report_a) };
    }

    fn applyEvent(self: *SyncClient, table: []const u8, ev: Value, stream: []const u8, seq: u64) !void {
        const st = self.states.get(table).?;
        // The seed gate (findings 7 + 10) — seq primary on the event's own stream,
        // seed-anchored lsn fallback (the lowest anchor: the strictest floor that is
        // still inside every chain applied).
        if (seq != 0) {
            for (st.anchors.items) |an| if (an.seq > 0 and std.mem.eql(u8, an.stream, stream)) {
                if (seq <= an.seq) {
                    self.gated += 1;
                    return;
                }
            };
            // The applied frontier (`Frontier`): a fence rewound this route for another table,
            // and this one already holds everything up to its frontier.
            for (st.frontiers.items) |fr| if (seq <= fr.seq and std.mem.eql(u8, fr.stream, stream)) {
                self.gated += 1;
                self.frontier_gated += 1;
                return;
            };
        } else if (st.anchors.items.len > 0) {
            var floor: i64 = std.math.maxInt(i64);
            for (st.anchors.items) |an| floor = @min(floor, an.lsn);
            const lsn: i64 = if (ev.object.get("lsn")) |v| (if (v == .integer) v.integer else 0) else 0;
            if (lsn != 0 and lsn < floor) {
                self.gated += 1;
                return;
            }
        }

        const op = if (ev.object.get("operation")) |v| (if (v == .string) v.string else "") else "";
        var data = ev.object.get("data") orelse return;
        if (data != .object) return;

        // A column this table does not have yet: the row is newer than the schema
        // (a migration whose descriptor has not reached us). Held — durably, in the
        // inbox — never dropped, never upserted into the wrong shape (the TS client's
        // unknown-column hold, CLIENTS.md divergence 2).
        if (!std.mem.eql(u8, op, "DELETE")) {
            var kit = data.object.iterator();
            while (kit.next()) |e| {
                const k = e.key_ptr.*;
                if (std.mem.startsWith(u8, k, "old.")) continue;
                const known = for (st.cols) |c| {
                    if (std.mem.eql(u8, c, k)) break true;
                } else false;
                if (!known) return error.SchemaBehind;
            }
        }

        var ta = std.heap.ArenaAllocator.init(self.a);
        defer ta.deinit();
        const taa = ta.allocator();
        try self.pgArrayFixup(taa, st, &data);

        // ⚠️ The HLC floor (§7.2, NOTES §10q), fed from every arriving row's version
        // column — OBSERVED remote versions, never our own stamps. This field was
        // declared, read by `hlcVersion` and never written (found by the 2026-08-29
        // NOTES reread): a lagging clock could stamp under a row this replica had
        // already seen, the exact case the floor exists to prevent. A fixed buffer, not
        // an arena dupe, for the same reason as `last_version`.
        try self.feedFloor(taa, st, data);

        // A hard DELETE (tables without a tombstone column) and a soft delete (an
        // update that SETS the tombstone, §7.5) end the same way here: the row goes.
        if (std.mem.eql(u8, op, "DELETE") or tombstoned(st, data)) {
            if (try core.planDelete(taa, table, st.pk, data)) |stp| {
                // A parent's DELETE ahead of its children's (a cascade split across
                // batches) is HELD like a child ahead of its parent, and lands on retry.
                _ = self.stepExec(taa, stp) catch |err| {
                    if (err == storage.Error.StepFailed and self.fkRefused()) return error.FkHeld;
                    return err;
                };
            }
            // §10dg: whatever was held for this key (an INSERT waiting for its parent)
            // must not replay after the row's DELETE went by — it would resurrect it.
            pruneInboxKey(&self.st, taa, table, st.pk, data) catch {};
            try self.recordAuthoritative(taa, table, st, data, true);
            return;
        }
        if (try core.planKeyChange(taa, table, st.pk, data)) |kc| _ = try self.stepExec(taa, kc);
        const up = try self.updateOrUpsert(taa, table, st, op, data);
        _ = self.stepExec(taa, up) catch |err| {
            if (err == storage.Error.StepFailed and self.fkRefused()) return error.FkHeld;
            return err;
        };
        // §10do: a row arriving may be the winner a held edit waits for.
        if (self.rebase.count() > 0) self.rebase_due = true;
        try self.recordAuthoritative(taa, table, st, data, false);
        self.forgetConfirmed(taa, table, st.pk, data);
    }

    /// An authoritative row for a key: my overlays on it are gone, and the confirmed row kept
    /// beneath them with them.
    fn forgetConfirmed(self: *SyncClient, a: std.mem.Allocator, table: []const u8, pk: []const []const u8, data: Value) void {
        if (self.confirmed.map.count() == 0 or data != .object) return;
        var id: std.ArrayList(u8) = .empty;
        for (pk, 0..) |c, i| {
            if (i > 0) id.append(a, '|') catch return;
            id.appendSlice(a, core.scalarToString(a, data.object.get(c) orelse .null) catch return) catch return;
        }
        self.confirmed.remove(self.a, ConfirmedBases.key(a, table, id.items) catch return);
    }

    /// §10hh: did the last statement fail on a FOREIGN KEY? Each engine says it in its own
    /// words — SQLite "FOREIGN KEY constraint failed", DuckDB "Violates foreign key
    /// constraint because key … is still referenced", PostgreSQL "violates foreign key
    /// constraint". Matching SQLite's capitals alone let DuckDB DROP a parent's tombstone
    /// that arrived ahead of its children's (measured: 50 closed stations kept, §10hh);
    /// recognised, it is HELD and lands on the retry, as §10dg designed.
    fn fkRefused(self: *SyncClient) bool {
        return std.ascii.findIgnoreCase(self.st.errMsg(), "foreign key") != null;
    }

    /// §10q: the HLC floor, fed from every arriving row's version column — observed
    /// remote versions, never our own stamps. Per event, on both apply paths.
    fn feedFloor(self: *SyncClient, a: std.mem.Allocator, st: TableState, data: Value) !void {
        if (data != .object) return;
        if (st.version_col) |vc| if (data.object.get(vc)) |sv| if (sv == .string) {
            const wire = try core.pgTsToWire(a, sv.string);
            const norm = try core.normalizeVersion(a, wire);
            const floor = core.maxVersion(self.seen_floor, norm);
            if (floor.ptr != self.seen_floor.ptr and floor.len <= self.seen_floor_buf.len) {
                @memcpy(self.seen_floor_buf[0..floor.len], floor);
                self.seen_floor = self.seen_floor_buf[0..floor.len];
            }
        };
    }

    /// §10hg: a CDC batch on DuckDB, planned. Row-at-a-time upserts exhaust DuckDB's memory
    /// (an in-transaction UPDATE keeps an undo copy per column vector: ~39k of them hit the
    /// limit, §10hf), so a `bulk` segment of `core.planCdcBulk` goes the way the chain does
    /// on this engine — appended into a temp table, then ONE set-based upsert, no version
    /// guard (the stream's order is the truth; a key repeated in the segment keeps its LAST
    /// row, since DuckDB refuses to update one row twice in a statement). `single`s take
    /// `applyEvent`; a refused one aborts the batch for the isolated replay.
    /// §10jn: a CDC event that is an INSERT (the wire's capitals).
    fn isInsert(ev: Value) bool {
        const op = ev.object.get("operation") orelse return false;
        return op == .string and std.mem.eql(u8, op.string, "INSERT");
    }

    /// §10jn: for each column of the DuckDB table in its own order, the index of that
    /// column in the segment's `cols` — or null when the two are not the same set (the
    /// appender fills every column, so a missing one would be written NULL, not its default).
    fn appendOrder(self: *SyncClient, a: std.mem.Allocator, st_: *storage.Storage, table: []const u8, cols: []const []const u8) !?[]const usize {
        const stp = self.states.getPtr(table) orelse return null;
        if (stp.dk_order == null) stp.dk_order = try dupeStrings(self.aa(), try st_.tableColumns(a, table));
        const order = stp.dk_order.?;
        if (order.len != cols.len) return null;
        const map = try a.alloc(usize, order.len);
        for (order, 0..) |name, oi| {
            map[oi] = for (cols, 0..) |cn, ci| {
                if (std.mem.eql(u8, cn, name)) break ci;
            } else return null;
        }
        return map;
    }

    fn applyBatchPlanned(self: *SyncClient, cx: anytype, st_: *storage.Storage) !void {
        const a = cx.a;
        const ps = &self.apply_stats;
        var t_ph = usMono();
        const Ev = struct { table: []const u8, ev: Value, seq: u64, stream: []const u8 };
        var evs: std.ArrayList(Ev) = .empty;
        var tables_v: std.json.ObjectMap = .empty;
        var events_v = std.json.Array.init(a);
        for (cx.messages) |m| {
            const seq = m.metadata.sequence.stream;
            const counted = if (cx.mt) |t| seq <= t.target else false;
            if (counted) {
                cx.mc.messages += 1;
                cx.mc.bytes += m.msg.data.len;
            }
            const doc = decodeMsgpack(a, m.msg.data) catch continue;
            const items: []const Value = if (doc == .array) doc.array.items else &.{doc};
            for (items) |ev| {
                if (ev != .object) continue;
                const table = if (ev.object.get("table")) |v| (if (v == .string) v.string else continue) else continue;
                const st = self.states.get(table) orelse continue;
                if (counted) cx.mc.events += 1;
                if (tables_v.get(table) == null) {
                    var tv: std.json.ObjectMap = .empty;
                    var cols = std.json.Array.init(a);
                    for (st.cols) |cn| try cols.append(.{ .string = cn });
                    var pk = std.json.Array.init(a);
                    for (st.pk) |cn| try pk.append(.{ .string = cn });
                    try tv.put(a, "columns", .{ .array = cols });
                    try tv.put(a, "pkCols", .{ .array = pk });
                    try tv.put(a, "tombstoneColumn", if (st.tombstone_col) |tc| Value{ .string = tc } else .null);
                    // The gate's anchor on this batch's stream (the planner takes one; libzb
                    // keeps one per stream): the highest seq a chain of this table was cut at.
                    var gate: u64 = 0;
                    for (st.anchors.items) |an| if (std.mem.eql(u8, an.stream, m.metadata.stream) and an.seq > gate) {
                        gate = an.seq;
                    };
                    // …and the applied frontier on it (`Frontier`), which gates the same way.
                    for (st.frontiers.items) |fr| if (std.mem.eql(u8, fr.stream, m.metadata.stream) and fr.seq > gate) {
                        gate = fr.seq;
                    };
                    if (gate > 0) {
                        var av: std.json.ObjectMap = .empty;
                        try av.put(a, "seedSeq", .{ .integer = @intCast(gate) });
                        try av.put(a, "seedStream", .{ .string = m.metadata.stream });
                        try tv.put(a, "anchor", .{ .object = av });
                    }
                    // Bytes (PostGIS) stay row by row, as on SQLite.
                    if (st.geom_cols.len > 0) {
                        var bc = std.json.Array.init(a);
                        for (st.geom_cols) |cn| try bc.append(.{ .string = cn });
                        try tv.put(a, "blobCols", .{ .array = bc });
                    }
                    try tables_v.put(a, table, .{ .object = tv });
                }
                // The engine's value shaping (vectors as text) before the rows are cut.
                var ev_m = ev;
                if (ev_m.object.getPtr("data")) |dp| try self.pgArrayFixup(a, st, dp);
                var pv: std.json.ObjectMap = .empty;
                try pv.put(a, "table", .{ .string = table });
                try pv.put(a, "operation", ev_m.object.get("operation") orelse .null);
                try pv.put(a, "data", ev_m.object.get("data") orelse .null);
                try pv.put(a, "seq", .{ .integer = @intCast(seq) });
                try pv.put(a, "stream", .{ .string = m.metadata.stream });
                try pv.put(a, "lsn", ev_m.object.get("lsn") orelse .null);
                try events_v.append(.{ .object = pv });
                try evs.append(a, .{ .table = table, .ev = ev_m, .seq = seq, .stream = m.metadata.stream });
            }
            if (seq > cx.max_seq.*) cx.max_seq.* = seq;
        }
        ps.decode += usMono() - t_ph;
        t_ph = usMono();
        const segments = try core.planCdcBulk(a, "duckdb", .{ .object = tables_v }, .{ .array = events_v });
        ps.plan += usMono() - t_ph;
        var bulked: usize = 0;
        var statements: usize = 0;
        var singles: usize = 0;
        for (segments.array.items) |seg| {
            const kind = seg.object.get("kind").?.string;
            if (std.mem.eql(u8, kind, "drop")) {
                cx.offered.* += 1;
                const i: usize = @intCast(seg.object.get("event").?.integer);
                if (cx.mt) |t| if (evs.items[i].seq <= t.target) {
                    const why = seg.object.get("why").?.string;
                    if (std.mem.eql(u8, why, "gate")) cx.mc.gated += 1 else cx.mc.failed += 1;
                };
                continue;
            }
            if (std.mem.eql(u8, kind, "single")) {
                const t_single = usMono();
                defer ps.single += usMono() - t_single;
                const i: usize = @intCast(seg.object.get("event").?.integer);
                const e = evs.items[i];
                cx.offered.* += 1;
                singles += 1;
                var applied_here = true;
                const counted = if (cx.mt) |t| e.seq <= t.target else false;
                const gated_before = self.gated;
                defer if (counted) {
                    if (applied_here) {
                        if (self.gated != gated_before) cx.mc.gated += 1 else cx.mc.applied += 1;
                    }
                };
                self.applyEvent(e.table, e.ev, e.stream, e.seq) catch |err| switch (err) {
                    error.FkHeld => {
                        applied_here = false;
                        try holdEvent(st_, a, e.table, e.ev, "missing-parent");
                        if (counted) cx.mc.held += 1;
                    },
                    error.SchemaBehind => {
                        applied_here = false;
                        try holdEvent(st_, a, e.table, e.ev, "unknown-column");
                        if (counted) cx.mc.held += 1;
                    },
                    else => |err2| {
                        log.err("{s}: event at seq {d} aborted the batch: {s} — duckdb: {s}", .{ e.table, e.seq, @errorName(err2), st_.errMsg() });
                        return err2;
                    },
                };
                if (applied_here) if (cx.report_a) |ra_| if (cx.changed_map) |cm| {
                    if (!cm.contains(e.table)) cm.put(ra_, ra_.dupe(u8, e.table) catch e.table, {}) catch {};
                };
                continue;
            }
            // bulk
            t_ph = usMono();
            const table = seg.object.get("table").?.string;
            const st = self.states.get(table).?;
            const cols = try core.strArrPub(a, seg.object.get("cols").?.array);
            const rows_v = seg.object.get("rows").?.array.items;
            const ev_idx = seg.object.get("events").?.array.items;
            // Keys de-duplicated: the last occurrence's row stays, in the first's slot.
            var pk_idx = try a.alloc(usize, st.pk.len);
            for (st.pk, 0..) |pc, k| {
                pk_idx[k] = for (cols, 0..) |cn, ci| {
                    if (std.mem.eql(u8, cn, pc)) break ci;
                } else return error.ChainObjectMalformed;
            }
            var slot: std.array_hash_map.String(usize) = .empty;
            var rows: std.ArrayList([]const storage.Value) = .empty;
            // §10jn: per key, whether its FIRST event in this segment is an INSERT — a key
            // born here, whose final row can be appended straight into the table.
            var born: std.ArrayList(bool) = .empty;
            for (rows_v, 0..) |rv, ri_v| {
                const cells = rv.array.items;
                var key: std.ArrayList(u8) = .empty;
                for (pk_idx) |ci| {
                    try key.appendSlice(a, try core.valueToString(a, cells[ci]));
                    try key.append(a, 0x1f);
                }
                const params = try a.alloc(storage.Value, cols.len);
                for (params, 0..) |*p, ci| p.* = if (ci < cells.len) try jsonToStorage(a, cells[ci]) else .null;
                if (slot.get(key.items)) |at| {
                    rows.items[at] = params;
                } else {
                    try slot.put(a, key.items, rows.items.len);
                    try rows.append(a, params);
                    try born.append(a, isInsert(evs.items[@intCast(ev_idx[ri_v].integer)].ev));
                }
            }
            const col_list = try core.quotedJoin(a, cols);
            // §10jn: the keys BORN in this segment (first event an INSERT) are appended
            // straight into the table — no temp table, no upsert, no drop — and only the
            // rest take the upsert, so a mixed segment costs one of each and a pure one
            // costs one. Safe per key: a segment holds INSERTs and full UPDATEs only (a
            // DELETE, a tombstone or a partial UPDATE cuts it), reduced to one final row
            // per key. Only on the first pass (`deferred`), and only when the rows cover
            // exactly the table's columns: a born key that is in fact already there (a
            // batch redelivered between commit and ack) makes the appender refuse, DuckDB
            // aborts the transaction, and applyBatch's second pass upserts every row.
            const direct_order: ?[]const usize = if (cx.deferred and std.mem.findScalar(bool, born.items, true) != null) try self.appendOrder(a, st_, table, cols) else null;
            var upsert_rows = rows.items;
            ps.shape += usMono() - t_ph;
            t_ph = usMono();
            if (direct_order) |order| {
                var appended: std.ArrayList([]const storage.Value) = .empty;
                var rest: std.ArrayList([]const storage.Value) = .empty;
                for (rows.items, born.items) |r, is_born| {
                    if (!is_born) {
                        try rest.append(a, r);
                        continue;
                    }
                    const out = try a.alloc(storage.Value, order.len);
                    for (order, 0..) |ci, oi| out[oi] = r[ci];
                    try appended.append(a, out);
                }
                try st_.dkAppend(try a.dupeSentinel(u8, table, 0), appended.items);
                ps.append += usMono() - t_ph;
                ps.direct += 1;
                if (rest.items.len > 0) ps.split += 1;
                upsert_rows = rest.items;
                t_ph = usMono();
            }
            if (upsert_rows.len > 0) {
                try st_.execSimple(try std.fmt.allocPrint(a, "CREATE OR REPLACE TEMP TABLE _zbz_copy AS SELECT {s} FROM {s} LIMIT 0", .{ col_list, table }));
                try st_.dkAppend("_zbz_copy", upsert_rows);
                ps.append += usMono() - t_ph;
                t_ph = usMono();
                try st_.execSimple(try core.pgUpsertFromCopySql(a, table, cols, st.pk, null));
                try st_.execSimple("DROP TABLE _zbz_copy");
                ps.upsert += usMono() - t_ph;
            }
            statements += 1;
            bulked += ev_idx.len;
            for (ev_idx) |iv| {
                const e = evs.items[@intCast(iv.integer)];
                cx.offered.* += 1;
                if (cx.mt) |t| if (e.seq <= t.target) {
                    cx.mc.applied += 1;
                };
                if (e.ev.object.get("data")) |dv| {
                    try self.feedFloor(a, st, dv);
                    try self.recordAuthoritative(a, table, st, dv, false);
                    self.forgetConfirmed(a, table, st.pk, dv);
                }
            }
            if (cx.report_a) |ra_| if (cx.changed_map) |cm| {
                if (!cm.contains(table)) cm.put(ra_, ra_.dupe(u8, table) catch table, {}) catch {};
            };
            if (self.rebase.count() > 0) self.rebase_due = true;
        }
        if (bulked > 0 or singles > 0) self.bulk_stats.add(bulked, statements, singles);
        try self.positionAfter(cx.stream, cx.last, cx.max_seq.*, cx.messages);
    }

    /// An UPDATE for a row that is HERE is applied as an UPDATE (core.planUpdate —
    /// only the columns sent), never as the upsert whose INSERT arm fails NOT NULL on
    /// a partial payload before the conflict is resolved (§7's asymmetry; measured in
    /// the soak as a bare StepFailed on a four-field UPDATE). A row that is not here,
    /// or an INSERT, takes the upsert. The probe is core.planExists.
    fn updateOrUpsert(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, op: []const u8, data: Value) !Value {
        if (std.mem.eql(u8, op, "UPDATE")) {
            if (try core.planExists(a, table, st.pk, data)) |ex| {
                const hit = self.stepExec(a, ex) catch &.{};
                if (hit.len > 0) {
                    if (try core.planUpdate(a, table, st.pk, data)) |upd| return upd;
                }
            }
        }
        return core.planUpsert(a, table, st.pk, data);
    }

    // ── §10hj: ask a service, keep its answer ───────────────────────────────

    /// One request/reply on the card's own connection: `subject` is a query subject the
    /// principal may publish to (`query.<tenant>.<name>`), `payload` the question, the
    /// reply's bytes come back allocated from `a` — JSON by convention, but bytes here.
    pub fn request(self: *SyncClient, a: std.mem.Allocator, subject: []const u8, payload: []const u8, timeout_ms: u64) ![]u8 {
        const t: std.Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(@intCast(@max(1, timeout_ms))), .clock = .awake } };
        const t0 = msNow();
        const msg = try self.t.requestQuery(a, self.opts.principal, self.subject_query_prefix, subject, payload, t);
        defer msg.deinit();
        const wire_ms = msNow() - t0;
        // §10hq: an answer too large for one message arrives as a small envelope naming
        // an object; read it and hand back the answer itself. The host asked a question
        // and gets an answer, whichever way it travelled.
        // §10hu: …and is TOLD which way, on the same clock either way. Without this a
        // host times the two paths differently and reads the difference as the cost of
        // the data rather than the cost of the fetch.
        if (try self.objectEnvelope(a, msg.data)) |fetched| {
            const fetch_ms = msNow() - t0 - wire_ms;
            // §10ip: `maybeZstd` returns its input untouched when the bytes are not a
            // frame, so an uncompressed answer costs one magic-byte check.
            const body = try maybeZstd(a, fetched);
            return try spliceTransport(a, body, "object", fetched.len, wire_ms, fetch_ms);
        }
        const body = try maybeZstd(a, msg.data);
        return try spliceTransport(a, body, "inline", msg.data.len, wire_ms, 0);
    }

    /// How the answer travelled, spliced into the answer itself as `zb_transport`:
    /// `via` ("inline" or "object"), `bytes` (the answer's own size, not the reply's),
    /// `wire_ms` (ask → reply) and `fetch_ms` (0 inline, the object read otherwise).
    /// ⚠️ TEXTUAL, not parse-then-reprint: re-serialising a megabyte to add four
    /// numbers would cost more than the fetch it reports and spoil the measurement.
    /// A body that is not a JSON object travels unchanged — a service may answer with
    /// anything, and this must never corrupt it.
    fn spliceTransport(a: std.mem.Allocator, body: []const u8, via: []const u8, bytes: usize, wire_ms: i64, fetch_ms: i64) ![]u8 {
        if (body.len == 0 or body[0] != '{') return try a.dupe(u8, body);
        const head = try std.fmt.allocPrint(a, "{{\"zb_transport\":{{\"via\":\"{s}\",\"bytes\":{d},\"wire_ms\":{d},\"fetch_ms\":{d}}}", .{ via, bytes, wire_ms, fetch_ms });
        // `{}` takes no comma; `{"a":1}` does.
        var i: usize = 1;
        while (i < body.len and std.ascii.isWhitespace(body[i])) i += 1;
        const empty = i >= body.len or body[i] == '}';
        const out = try a.alloc(u8, head.len + @as(usize, if (empty) 0 else 1) + (body.len - 1));
        @memcpy(out[0..head.len], head);
        var n = head.len;
        if (!empty) {
            out[n] = ',';
            n += 1;
        }
        @memcpy(out[n..][0 .. body.len - 1], body[1..]);
        return out;
    }

    /// `{"zb_object":{"bucket","name","bytes"}}` → the object's bytes; null when the
    /// reply is an ordinary answer. Anything malformed is treated as an ordinary
    /// answer: a service is free to send a body that happens to have one of these keys.
    fn objectEnvelope(self: *SyncClient, a: std.mem.Allocator, body: []const u8) !?[]u8 {
        if (body.len == 0 or body[0] != '{') return null;
        if (std.mem.find(u8, body, "\"zb_object\"") == null) return null;
        var sa = std.heap.ArenaAllocator.init(self.a);
        defer sa.deinit();
        const parsed = std.json.parseFromSlice(Value, sa.allocator(), body, .{}) catch return null;
        if (parsed.value != .object) return null;
        const env = parsed.value.object.get("zb_object") orelse return null;
        if (env != .object) return null;
        const bucket = env.object.get("bucket") orelse return null;
        const name = env.object.get("name") orelse return null;
        if (bucket != .string or name != .string) return null;
        return try self.t.objectGetBytes(a, bucket.string, name.string);
    }

    /// A service's answer into a table, `{"columns":[…],"rows":[[…],…]}` — the chain
    /// object's own shape — through the chain's version-guarded upsert (a fresher row
    /// wins, an unconfirmed local edit is not overwritten). `scope` names the area the
    /// answer is authoritative for: rows of the table inside it that the answer did not
    /// carry are gone upstream and are deleted here (`{"where": "lat BETWEEN ? AND ? …",
    /// "params": […]}`); null keeps every local row. Returns rows applied.
    pub fn ingest(self: *SyncClient, a: std.mem.Allocator, table: []const u8, answer: Value, scope: ?Value) !usize {
        const st = self.states.get(table) orelse return error.UnknownTable;
        if (answer != .object) return error.Malformed;
        const cols = try core.strArrPub(a, (answer.object.get("columns") orelse return error.Malformed).array);
        const rows = (answer.object.get("rows") orelse return error.Malformed).array.items;
        for (cols) |cn| {
            const known = for (st.cols) |c| {
                if (std.mem.eql(u8, c, cn)) break true;
            } else false;
            if (!known) return error.SchemaBehind;
        }
        const vcol: ?[]const u8 = if (st.version_col) |vc| (for (cols) |cn| {
            if (std.mem.eql(u8, cn, vc)) break vc;
        } else null) else null;
        const Ctx = struct {
            client: *SyncClient,
            a: std.mem.Allocator,
            table: []const u8,
            st: TableState,
            cols: []const []const u8,
            rows: []const Value,
            vcol: ?[]const u8,
            scope: ?Value,
            applied: *usize,
            fn apply(cx: @This(), st_: *storage.Storage) !void {
                // The engine's text is gone once the wrapper rolls back: say it here.
                errdefer log.warn("ingest {s}: refused — {s}", .{ cx.table, st_.errMsg() });
                const sql = try core.chainUpsertSql(cx.a, cx.table, cx.cols, cx.st.pk, cx.vcol);
                var keys_seen: std.ArrayList(storage.Value) = .empty;
                const pk_idx: ?usize = if (cx.st.pk.len == 1) (for (cx.cols, 0..) |cn, i| {
                    if (std.mem.eql(u8, cn, cx.st.pk[0])) break i;
                } else null) else null;
                for (cx.rows) |rv| {
                    if (rv != .array) continue;
                    const cells = rv.array.items;
                    const params = try cx.a.alloc(storage.Value, cx.cols.len);
                    for (params, 0..) |*p, i| p.* = if (i < cells.len) try chainCellToStorage(cx.a, cells[i]) else .null;
                    _ = try st_.query(cx.a, sql, params);
                    if (pk_idx) |pi| if (pi < params.len) try keys_seen.append(cx.a, params[pi]);
                    cx.applied.* += 1;
                }
                // The scope: what the answer did not carry inside it is gone.
                if (cx.scope) |sc| if (sc == .object) if (sc.object.get("where")) |w| if (w == .string) if (pk_idx != null) {
                    try st_.execSimple("CREATE TEMP TABLE IF NOT EXISTS _zbz_seen (k)");
                    try st_.execSimple("DELETE FROM _zbz_seen");
                    for (keys_seen.items) |k| _ = try st_.query(cx.a, "INSERT INTO _zbz_seen (k) VALUES (?)", &.{k});
                    const pv = sc.object.get("params") orelse Value.null;
                    const n: usize = if (pv == .array) pv.array.items.len else 0;
                    const params = try cx.a.alloc(storage.Value, n);
                    if (pv == .array) for (pv.array.items, 0..) |v, i| {
                        params[i] = try jsonToStorage(cx.a, v);
                    };
                    const del = try std.fmt.allocPrint(cx.a, "DELETE FROM {s} WHERE ({s}) AND \"{s}\" NOT IN (SELECT k FROM _zbz_seen)", .{ cx.table, w.string, cx.st.pk[0] });
                    _ = try st_.query(cx.a, del, params);
                    try st_.execSimple("DELETE FROM _zbz_seen");
                };
            }
        };
        var applied: usize = 0;
        try self.st.transaction(Ctx{ .client = self, .a = a, .table = table, .st = st, .cols = cols, .rows = rows, .vcol = vcol, .scope = scope, .applied = &applied }, Ctx.apply);
        return applied;
    }

    // ── the write path (PROTOCOL.md §7.1) ───────────────────────────────────

    /// The outbox: what makes this a queue rather than a log. An entry leaves only on
    /// a definitive verdict — never on a send failure, which is why a flush is safe to
    /// repeat and why the original msg_id must survive a restart.
    ///
    /// `published` is set, durably, before the first send: a write never published cannot
    /// have committed, so the GC gate may revert it here; a published one goes to the
    /// bridge, whose receipt knows.
    /// `tenant` is the row's tenant (the open tenant for a public table; NULL when the
    /// write did not name it), `optimistic` the local apply, kept for re-applying after a
    /// full seed replaced the rows.
    pub fn ensureOutbox(self: *SyncClient) !void {
        if (self.outbox_ready) return;
        try execDdl(&self.st,
            \\CREATE TABLE IF NOT EXISTS _zebridge_outbox (
            \\  msg_id     TEXT PRIMARY KEY,
            \\  subject    TEXT NOT NULL,
            \\  payload    TEXT NOT NULL,
            \\  tbl        TEXT NOT NULL,
            \\  row_id     TEXT NOT NULL,
            \\  before     TEXT,
            \\  created_at INTEGER NOT NULL,
            \\  attempts   INTEGER NOT NULL DEFAULT 0,
            \\  published  INTEGER NOT NULL DEFAULT 1,
            \\  retry_at   INTEGER NOT NULL DEFAULT 0,
            \\  tenant     TEXT,
            \\  optimistic TEXT,
            \\  basis      TEXT
            \\)
        );
        // `basis`: the row as the user saw it when making the edit, written once and never
        // rewritten. `before` is the rollback target, which a reseed refreshes; a rebase judges
        // the winner against `basis` (an outbox from before the column falls back to `before`).
        // Added: the existing entries' `before` is copied in at once, before any reseed of this
        // session can rewrite it; an entry with no `before` keeps an unknown basis, which a
        // rebase treats as a conflict (lost, never re-sent).
        try addOutboxBasis(&self.st);
        // `authoritative`: whether `before` is the server's row, not an overlay of an earlier
        // write (`beforeIsAuthoritative`). NULL: not known (an entry from before the column).
        execDdl(&self.st, "ALTER TABLE _zebridge_outbox ADD COLUMN authoritative INTEGER") catch {};
        // The ordered envelope: `ordered` marks an entry sent with it, `predecessor` the ID it
        // names (both also in `payload`, which is what is sent). An entry from before these
        // columns is unordered (0): no history is invented for it.
        execDdl(&self.st, "ALTER TABLE _zebridge_outbox ADD COLUMN ordered INTEGER DEFAULT 0") catch {}; // no constraint: DuckDB refuses one in ADD COLUMN
        execDdl(&self.st, "ALTER TABLE _zebridge_outbox ADD COLUMN predecessor TEXT") catch {};
        // The table incarnation a write was made against (`incarnation`; NULL: an unstamped,
        // legacy write) and whether its scope moved to another one since (`other_incarnation`):
        // such a write is settled by the bridge alone and never touches the local rows.
        // `_zbz_stamp`: the incarnation of the rows the user can edit, per anchor scope,
        // installed with the anchor (twin: zb-client-ts `_zebridge_stamp`).
        execDdl(&self.st, "ALTER TABLE _zebridge_outbox ADD COLUMN incarnation INTEGER") catch {};
        execDdl(&self.st, "ALTER TABLE _zebridge_outbox ADD COLUMN other_incarnation INTEGER DEFAULT 0") catch {}; // no constraint: DuckDB
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_stamp (tbl TEXT NOT NULL, tenant TEXT NOT NULL DEFAULT '', incarnation INTEGER NOT NULL, PRIMARY KEY (tbl, tenant))");
        try execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_outbox_tail ON _zebridge_outbox (ordered, created_at)");
        try execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_outbox_retry ON _zebridge_outbox (retry_at, attempts, created_at, msg_id)");
        try execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_outbox_recovery ON _zebridge_outbox (attempts, created_at, msg_id)");
        // A write answered `indeterminate`: settled for retransmission, its outcome
        // unknown until an authoritative reseed of its route (PROTOCOL §7.4c). `state`:
        // pending (not rewound yet), rewound (its routes wait for the heal), healed (the
        // tail catches up to `targets`, `route:seq,…`: each stream's end at the heal).
        try execDdl(&self.st,
            \\CREATE TABLE IF NOT EXISTS _zbz_reconcile (
            \\  msg_id  TEXT PRIMARY KEY,
            \\  tbl     TEXT NOT NULL,
            \\  tenant  TEXT,
            \\  reason  TEXT NOT NULL,
            \\  version TEXT NOT NULL DEFAULT '',
            \\  data    TEXT,
            \\  routes  TEXT NOT NULL DEFAULT '',
            \\  targets TEXT NOT NULL DEFAULT '',
            \\  since   INTEGER NOT NULL,
            \\  state   TEXT NOT NULL DEFAULT 'pending'
            \\)
        );
        // Independent confirmed state under a row's optimistic history. NULL data is
        // certified absence; no record is unknown. `at` bounds later overlays.
        try execDdl(&self.st, "CREATE TABLE IF NOT EXISTS _zbz_base (tbl TEXT NOT NULL, row_id TEXT NOT NULL, \"at\" BIGINT NOT NULL, data TEXT, PRIMARY KEY(tbl,row_id))");
        // A refused write's local undo, owed until it is done (`runUndos`). `mode`: `restore`
        // (the before-image, or no row) for `rejected`, `delete` for `row_deleted`.
        try execDdl(&self.st,
            \\CREATE TABLE IF NOT EXISTS _zbz_undo (
            \\  msg_id     TEXT PRIMARY KEY,
            \\  tbl        TEXT NOT NULL,
            \\  row_id     TEXT NOT NULL,
            \\  tenant     TEXT,
            \\  payload    TEXT NOT NULL,
            \\  before     TEXT,
            \\  optimistic TEXT,
            \\  created_at INTEGER NOT NULL,
            \\  authoritative INTEGER,
            \\  mode       TEXT NOT NULL,
            \\  since      INTEGER NOT NULL,
            \\  attempts   INTEGER NOT NULL DEFAULT 0
            \\)
        );
        var fa = std.heap.ArenaAllocator.init(self.a);
        defer fa.deinit();
        const m = try self.st.query(fa.allocator(), "SELECT max(m) FROM (SELECT max(created_at) AS m FROM _zebridge_outbox UNION ALL SELECT max(created_at) FROM _zbz_undo UNION ALL SELECT max(\"at\") FROM _zbz_base)", &.{});
        if (m.len > 0 and m[0][0] == .integer) self.last_created = @max(self.last_created, m[0][0].integer);
        try execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_outbox_row ON _zebridge_outbox (tbl, row_id, created_at)");
        try execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_undo_row ON _zbz_undo (tbl, row_id, created_at)");
        // Owed undos only: `mode <> 'accepted'` on the row index read a row's whole accepted history.
        // A speed-up, not a rule: an engine without partial indexes (DuckDB) goes without it.
        execDdl(&self.st, "CREATE INDEX IF NOT EXISTS _zbz_undo_owed ON _zbz_undo (tbl, row_id) WHERE mode <> 'accepted'") catch {};
        self.baseline_active = (try self.st.query(fa.allocator(), "SELECT 1 FROM _zbz_base LIMIT 1", &.{})).len > 0;
        self.ledger_active = try self.ledgerHasRows(fa.allocator());
        self.ledger_keys.reset();
        if (self.ledger_active) self.ledger_keys.load(self.a, fa.allocator(), &self.st) catch {
            self.ledger_keys.complete = false;
        };
        self.outbox_ready = true;
    }

    /// The GC watermark as THIS replica sees it — the one row of
    /// `zebridge_gc_watermark`, which arrives over CDC like any other table. null
    /// whenever the answer is not known (not replicated here, no row yet, read
    /// failed), and `core.outboxWatermarkGate` treats null as "refuse nothing".
    pub fn gcWatermark(self: *SyncClient, a: std.mem.Allocator) ?[]const u8 {
        const rows = self.st.query(a, "SELECT watermark FROM zebridge_gc_watermark LIMIT 1", &.{}) catch return null;
        if (rows.len == 0 or rows[0].len == 0) return null;
        const v = rows[0][0];
        return if (v == .text and v.text.len > 0) v.text else null;
    }

    /// How far the oldest waiting write is ahead of the GC floor, in ms (`core.outboxFloorMargin`):
    /// the time it has before it is refused (`PredatesGcWatermark`). null when unknown or nothing
    /// waits. Read again at most every 10 s, as zb-client-ts's `outboxStatus()`, and a warning,
    /// in the same words there, at most once an hour while it is under a day.
    pub fn floorMargin(self: *SyncClient, a: std.mem.Allocator) ?i64 {
        const now = nowMillis();
        if (now - self.floor_margin_at_ms < 10_000) return self.floor_margin_ms;
        self.floor_margin_at_ms = now;
        self.floor_margin_ms = null;
        const rows = self.st.query(a, "SELECT payload FROM _zebridge_outbox", &.{}) catch return null;
        if (rows.len == 0) return null;
        const versions = a.alloc(?[]const u8, rows.len) catch return null;
        for (rows, 0..) |r, i| {
            const env = if (r[0] == .text) parseStoredJson(a, r[0].text) catch Value.null else Value.null;
            const ver = if (env == .object) env.object.get("version") else null;
            versions[i] = if (ver) |v| (if (v == .string) v.string else null) else null;
        }
        const m = (core.outboxFloorMargin(a, versions, self.gcWatermark(a)) catch null) orelse return null;
        self.floor_margin_ms = m;
        // shortcut: a fixed day and hour, not the deployment's retention; make them options if asked.
        if (m < 86_400_000 and now - self.floor_warned_at_ms >= 3_600_000) {
            self.floor_warned_at_ms = now;
            log.warn("libzb: outbox: the oldest waiting write is {d:.1} h from the GC floor — once the floor reaches it, it is refused (PredatesGcWatermark)", .{@as(f64, @floatFromInt(m)) / 3_600_000.0});
        }
        return m;
    }

    /// One edit: stamp it, apply it locally, queue it, send it.
    ///
    /// The order is the contract. The optimistic apply and the outbox row are written
    /// BEFORE the publish, so a crash between them leaves a queued write that the next
    /// flush repeats — never a write that was sent but not remembered.
    ///
    /// `result_a` owns the returned msg_id and nothing else: everything this call
    /// builds — envelope, before-image, JSON, msgpack — is per-call and freed on return.
    pub fn mutate(self: *SyncClient, result_a: std.mem.Allocator, table: []const u8, op: []const u8, key: Value, values: ?Value) ![]const u8 {
        return self.mutateWith(result_a, table, op, key, values, .{});
    }

    /// How one write is ordered on a table whose bridge offers ordering (`ordering` in the
    /// write contract). The default follows the tail: the newest unsettled ordered write.
    pub const MutateOptions = struct {
        /// The caller's own version stamp (`mutateAt`).
        stamp: ?[]const u8 = null,
        /// Wait for this earlier write of the same client instead of the tail; the write then
        /// becomes the tail. It may have left the outbox already: the bridge has its receipt.
        after: ?[]const u8 = null,
        /// No predecessor and no ordered envelope; the tail is left as it was.
        independent: bool = false,
    };

    /// `mutate` with the caller's own stamp (the TypeScript client's `opts.version`):
    /// a host that keeps its own clock, or a test modelling a slow one. The HLC only
    /// advances: a stamp above it is followed, one below it is sent and forgotten.
    /// A register stamp (COOPERATIVE_EDITING.md, the `t` of {v, t, w}): the same clock a
    /// write's version comes from — the bridge's time as estimated here, never behind what
    /// this client has seen or stamped — and it advances that clock, as a write does.
    pub fn registerStamp(self: *SyncClient, a: std.mem.Allocator) ![]const u8 {
        const version = try core.hlcVersion(a, try nowWireIsoAt(a, self.clock_offset_ms), self.last_version, self.seen_floor);
        if (version.len > self.last_version_buf.len) return error.VersionTooLong;
        @memcpy(self.last_version_buf[0..version.len], version);
        self.last_version = self.last_version_buf[0..version.len];
        return version;
    }

    pub fn mutateAt(self: *SyncClient, result_a: std.mem.Allocator, table: []const u8, op: []const u8, key: Value, values: ?Value, stamp: ?[]const u8) ![]const u8 {
        return self.mutateWith(result_a, table, op, key, values, .{ .stamp = stamp });
    }

    /// `mutate` with its options. Returns the ID of a write durably queued in the outbox, and
    /// nothing else: a write refused before queueing (the GC floor, an `after` that cannot
    /// hold) is an error, so no caller can name a write that will never have a receipt.
    pub fn mutateWith(self: *SyncClient, result_a: std.mem.Allocator, table: []const u8, op_in: []const u8, key: Value, values: ?Value, opts: MutateOptions) ![]const u8 {
        const stamp = opts.stamp;
        // §10jm: any case in, capitals from here on — the `"DELETE"` checks below read this.
        const op = core.normalizeOp(op_in) orelse return error.UnknownOperation;
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        const st = self.states.get(table) orelse return error.UnknownTable;
        try self.ensureOutbox();
        if (opts.after) |x| {
            if (opts.independent) {
                log.warn("libzb: after and independent cannot be combined", .{});
                return error.AfterWithIndependent;
            }
            if (st.ordering == 0) {
                log.warn("libzb: after needs ordering: the bridge does not offer it for '{s}'", .{table});
                return error.AfterNeedsOrdering;
            }
            if (!try core.messageIdOfClient(a, x, self.opts.client_id)) {
                log.warn("libzb: after: '{s}' is not a write of this client", .{x});
                return error.AfterNotThisClient;
            }
        }
        const ordered = st.ordering > 0 and !opts.independent;

        const version = stamp orelse try core.hlcVersion(a, try nowWireIsoAt(a, self.clock_offset_ms), self.last_version, self.seen_floor);
        if (version.len > self.last_version_buf.len) return error.VersionTooLong;
        // An empty stamp makes an ID that ends in `-`, which no `after` can name.
        if (version.len == 0) {
            log.warn("libzb: a write's version cannot be empty", .{});
            return error.EmptyVersion;
        }
        // The clock only moves forward: a caller's stamp from the past is sent as
        // given but never becomes what the next unstamped write follows.
        if (stamp == null or std.mem.order(u8, version, self.last_version) == .gt) {
            @memcpy(self.last_version_buf[0..version.len], version);
            self.last_version = self.last_version_buf[0..version.len];
        }

        var args: std.json.ObjectMap = .empty;
        try args.put(a, "principal", .{ .string = self.opts.principal });
        try args.put(a, "clientId", .{ .string = self.opts.client_id });
        try args.put(a, "table", .{ .string = table });
        try args.put(a, "op", .{ .string = op });
        try args.put(a, "version", .{ .string = version });
        // The ordering tail is the outbox itself: its newest ordered entry. An entry leaves
        // only on a terminal verdict (the bridge evaluated it, and it evaluated
        // every write that entry named) or as `indeterminate` (reconciled, so a new write must
        // not depend on it). Read and inserted in this one call, single-threaded, so the link
        // is fixed when the write is made and survives restart with the entry.
        // `after` names the predecessor itself; `independent` has none.
        const predecessor: ?[]const u8 = if (opts.after) |x| x else if (ordered) blk: {
            const tail = try self.st.query(a, "SELECT msg_id FROM _zebridge_outbox WHERE ordered = 1 ORDER BY created_at DESC LIMIT 1", &.{});
            break :blk if (tail.len == 1 and tail[0][0] == .text) tail[0][0].text else null;
        } else null;
        // The ID's creation time: the bridge's clock as this device estimates it, taken
        // once here; the outbox keeps the resulting ID, so a retry never regenerates it.
        // Never before the predecessor's (the bridge refuses a successor dated earlier): a
        // clock stepped back, or a new offset after reopening, gives an equal time, not an
        // earlier one. Equal is allowed, so no millisecond is invented.
        const created_ms = @max(nowMillis() + self.clock_offset_ms, if (predecessor) |p| core.messageIdCreatedMs(p) orelse 0 else 0);
        try args.put(a, "createdMs", .{ .integer = created_ms });
        try args.put(a, "key", key);
        if (values) |v| try args.put(a, "values", v);
        var pk_arr = std.json.Array.init(a);
        for (st.pk) |c| try pk_arr.append(.{ .string = c });
        try args.put(a, "pkCols", .{ .array = pk_arr });
        try args.put(a, "mutationsPrefix", .{ .string = self.subject_mutations_prefix });
        if (ordered) {
            try args.put(a, "ordering", .{ .integer = st.ordering });
            if (predecessor) |p| try args.put(a, "predecessor", .{ .string = p });
        }

        const env = try core.buildMutation(a, .{ .object = args });
        const msg_id = env.object.get("msgId").?.string;
        const row_id = env.object.get("id").?.string;
        const payload = env.object.get("payload").?;

        // A caller's stamp, the same operation and key, and a clock at or behind the named
        // write's time give back that write's own ID: refused before anything is touched.
        if (opts.after) |x| if (std.mem.eql(u8, msg_id, x)) {
            log.warn("libzb: after: a write cannot depend on itself ({s})", .{x});
            return error.AfterSelf;
        };
        // The GC floor, before the write is applied or queued: a refused write must never yield
        // an ID a successor could wait on. The flush checks again, for a floor that moved on
        // while this write waited offline.
        {
            const watermark = self.gcWatermark(a);
            var one = std.json.Array.init(a);
            var e: std.json.ObjectMap = .empty;
            try e.put(a, "msgId", .{ .string = msg_id });
            try e.put(a, "version", .{ .string = version });
            try one.append(.{ .object = e });
            const gate = try core.outboxWatermarkGate(a, one, watermark);
            if (gate.object.get("refuse").?.array.items.len > 0) {
                log.warn(
                    "outbox: {s}[{s}] {s} predates the GC watermark ({s}) and CANNOT be sent — " ++
                        "its tombstone was reaped, so sending it would resurrect a deleted row " ++
                        "(PROTOCOL MUST 6). Not applied, not queued; this edit is lost.",
                    .{ table, row_id, msg_id, watermark orelse "?" },
                );
                self.noteOutcome(a, msg_id, version, table, if (payload == .object) payload.object.get("data") else null, "rejected", &.{.{ "reason", .{ .string = "PredatesGcWatermark" } }});
                return error.PredatesGcWatermark;
            }
        }

        const returned_id = try result_a.dupe(u8, msg_id);
        errdefer result_a.free(returned_id);
        var edit = LocalMutation{ .client = self, .arena = a, .table = table, .op = op, .key = key, .values = values, .version = version, .env = env, .state = st, .ordered = ordered, .predecessor = predecessor };
        self.st.transactionSynced(&edit, LocalMutation.store) catch |err| {
            if (err != error.OptimisticApplyFailed) return err;
            // Some backends abort a transaction on a local constraint failure. Preserve
            // the existing wire-only submission, with a fresh transaction and stamp check.
            edit.optimistic = false;
            try self.st.transactionSynced(&edit, LocalMutation.store);
        };
        self.ledger_active = true;
        self.ledger_keys.include(self.a, table, row_id);

        // ⚠️ Sent through flushOutbox, NOT published directly from here.
        //
        // Publishing here was a hole the first live test walked straight into: the
        // watermark gate lives in the flush, so a write's FIRST send skipped it and
        // only replays were checked. Measured — a write the gate then refused was
        // already in PostgreSQL, printed as "flushed: 0" next to a row that existed.
        //
        self.outbox_next_check_ms = 0;
        // Mutations share the same window as recovery; a full window leaves this
        // edit queued, and each subsequent verdict lets the poll refill it.
        if (self.t.conn.getStatus() == .connected) {
            // Not waiting for the PubAck: an app's loop of mutate() calls is not one round trip per write.
            _ = self.flushOutboxPass(false) catch |err| log.info("mutate: {s} — queued as {s}", .{ @errorName(err), msg_id });
        }
        return returned_id;
    }

    const LocalMutation = struct {
        client: *SyncClient,
        arena: std.mem.Allocator,
        table: []const u8,
        op: []const u8,
        key: Value,
        values: ?Value,
        version: []const u8,
        env: Value,
        state: TableState,
        ordered: bool,
        predecessor: ?[]const u8,
        optimistic: bool = true,

        fn store(edit: *const LocalMutation, _: *storage.Storage) !void {
            const self = edit.client;
            const a = edit.arena;
            const table = edit.table;
            const st = edit.state;
            const env = edit.env;
            const row_id = env.object.get("id").?.string;
            var payload = env.object.get("payload").?;
            // The before-image, for the revert a refusal or a rejection needs. Captured
            // BEFORE the optimistic apply overwrites it, obviously.
            const before = try self.beforeImage(a, table, st, edit.key);
            // The row's tenant: a public table's is the open tenant; a tenant-scoped one's is
            // its tenant column, from the write or the row it replaces.
            const row_tenant: storage.Value = blk: {
                const tc = st.tenant_col orelse break :blk .{ .text = self.open_tenants[0] };
                for ([_]?Value{ edit.values, edit.key, before }) |src| {
                    const o = src orelse continue;
                    if (o != .object) continue;
                    const tv = o.object.get(tc) orelse continue;
                    if (tv == .string) break :blk .{ .text = tv.string };
                }
                break :blk .null;
            };
            // Permission to queue a NEW edit, and its stamp (core.decideStamp; twin: zb-client-ts
            // `enqueueMutation`), per the anchor's scope (table, tenant): decided before anything
            // is applied or queued.
            {
                const scope: []const storage.Value = &.{ .{ .text = table }, if (row_tenant == .text) row_tenant else .{ .text = self.tenant } };
                const stamp_rows: []const []storage.Value = try self.st.query(a, "SELECT incarnation FROM _zbz_stamp WHERE tbl = ? AND tenant = ?", scope);
                const anchor_rows: []const []storage.Value = try self.st.query(a, "SELECT seed_epoch FROM _zbz_generations WHERE tbl = ? AND tenant = ?", scope);
                const fence_rows: []const []storage.Value = try self.st.query(a, "SELECT 1 FROM _zbz_fence WHERE tbl = ? AND tenant = ?", scope);
                const replacing = fence_rows.len > 0;
                const decided = core.decideStamp(.{
                    .writable = st.writable,
                    .advertised = st.advertised,
                    .incarnation = st.incarnation,
                    .replacing = replacing,
                    .scope_stamp = if (stamp_rows.len == 1 and stamp_rows[0][0] == .integer) stamp_rows[0][0].integer else null,
                    .anchor_epoch = if (anchor_rows.len == 1 and anchor_rows[0][0] == .integer) anchor_rows[0][0].integer else null,
                    .seed_epoch = st.seed_epoch,
                    .on_demand = self.isOnDemand(table),
                });
                switch (decided) {
                    .refuse => |why| {
                        log.warn("libzb: write refused: {s} — nothing applied, nothing queued", .{try refusalWords(a, table, why)});
                        return refusalError(why);
                    },
                    .unstamped => {},
                    .stamp => |n| {
                        try payload.object.put(a, "incarnation", .{ .integer = n });
                        // A replica seeded before stamps adopts the descriptor's: recorded, as an anchor would.
                        if (stamp_rows.len == 0) _ = try self.st.query(a, "INSERT INTO _zbz_stamp (tbl, tenant, incarnation) VALUES (?, ?, ?)", &.{ scope[0], scope[1], .{ .integer = n } });
                    },
                }
            }
            const authoritative = try self.beforeIsAuthoritative(a, table, st, row_id);
            const before_json: storage.Value = if (before) |b| .{ .text = try core.valueToString(a, b) } else .null;
            const created = self.nextCreated();
            // No base copy here: until CDC says more, the authoritative before-image in the
            // ledger IS the server's state (`recordAuthoritative` materializes one lazily).

            // NON-FATAL, matching the TS client (its failed optimistic upsert is a log
            // line and the write still queues): the payload is valid ON THE WIRE — the
            // bridge builds the UPDATE from key + data — so a local echo that cannot
            // apply (an UPDATE whose values do not repeat the pk fails the upsert arm's
            // NOT NULL) must not abort the queueing. Aborting here LOST every such
            // update: 24 per client per swarm smoke, audible but wrong (§10cp). The
            // CDC echo applies the row properly moments later.
            // §10dx: the optimistic row carries the write's own stamp in the version column
            // (the ingress sets it from `version`); without it a NOT NULL version column
            // refused every optimistic INSERT locally.
            var opt = env.object.get("optimistic").?;
            if (st.version_col) |vc| {
                if (opt == .object and !std.mem.eql(u8, edit.op, "DELETE")) {
                    if (opt.object.get("data")) |d| {
                        if (d == .object and d.object.get(vc) == null) {
                            var stamped = d;
                            try stamped.object.put(a, vc, .{ .string = edit.version });
                            try opt.object.put(a, "data", stamped);
                        }
                    }
                }
            }
            if (edit.optimistic) self.applyOptimistic(table, st, opt) catch return error.OptimisticApplyFailed;

            const payload_json = try core.valueToString(a, payload);
            _ = try self.st.query(a,
                \\INSERT INTO _zebridge_outbox (msg_id, subject, payload, tbl, row_id, before, basis, created_at, attempts, published, tenant, optimistic, authoritative, ordered, predecessor, incarnation)
                \\VALUES (?,?,?,?,?,?,?,?,0,0,?,?,?,?,?,?)
                \\ON CONFLICT(msg_id) DO UPDATE SET attempts = _zebridge_outbox.attempts + 1
            , &.{
                .{ .text = env.object.get("msgId").?.string },         .{ .text = env.object.get("subject").?.string }, .{ .text = payload_json },
                .{ .text = table },                                    .{ .text = row_id },                             before_json,
                before_json,                                           .{ .integer = created },                         row_tenant,
                .{ .text = try core.valueToString(a, opt) },           .{ .integer = @intFromBool(authoritative) },     .{ .integer = @intFromBool(edit.ordered) },
                if (edit.predecessor) |pr| .{ .text = pr } else .null,
                if (payload.object.get("incarnation")) |inc| inc_blk: {
                    break :inc_blk if (inc == .integer) storage.Value{ .integer = inc.integer } else storage.Value.null;
                } else .null,
            });
        }
    };

    /// Fill free window slots and retry due reservations; refuse writes the GC
    /// watermark outlived (§10at). Returns the number actually sent.
    ///
    /// A publish failure keeps its slot and ends this pump. Other reserved entries
    /// remain eligible on the next pump. If NOTHING could be sent the last error
    /// is returned — "flushed: 0" next to a broker that is down should say why.
    pub fn flushOutbox(self: *SyncClient) !usize {
        return self.flushOutboxPass(true);
    }

    /// A self-clocking window, not a rate limit. New slots are filled on every
    /// pump; only already-reserved entries wait for their own retry deadline.
    fn flushOutboxPass(self: *SyncClient, await_acks: bool) !usize {
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        try self.ensureOutbox();
        // A full quiet window sleeps until its nearest per-entry deadline. A
        // verdict or newly queued edit invalidates this cache immediately.
        defer {
            if (self.st.query(a, "SELECT CASE WHEN (SELECT count(*) FROM _zebridge_outbox WHERE retry_at>0)<" ++ outbox_window_text ++ " AND EXISTS(SELECT 1 FROM _zebridge_outbox WHERE retry_at=0) THEN 0 ELSE COALESCE((SELECT min(retry_at) FROM _zebridge_outbox WHERE retry_at>0),9223372036854775807) END", &.{})) |next| {
                self.outbox_next_check_ms = next[0][0].integer;
            } else |_| self.outbox_next_check_ms = nowMillis() + 1000;
        }
        if (nowMillis() < self.hold_until_ms) return 0;
        _ = self.noteReconnect();
        if (self.outbox_retry_on_reconnect) {
            _ = try self.st.query(a, "UPDATE _zebridge_outbox SET retry_at = 1 WHERE retry_at > 0", &.{});
            self.outbox_retry_on_reconnect = false;
        }
        const rows = try reserveOutbox(&self.st, a, nowMillis());
        if (rows.len == 0) return 0;

        // ⚠️ Gated ONCE, before the first publish — one read of the watermark for the
        // whole pass, and an entry that must not be sent is not sent even if an
        // earlier publish throws.
        const watermark = self.gcWatermark(a);
        var entries = std.json.Array.init(a);
        for (rows) |r| {
            var e: std.json.ObjectMap = .empty;
            try e.put(a, "msgId", .{ .string = if (r[0] == .text) r[0].text else "" });
            const env = if (r[2] == .text) parseStoredJson(a, r[2].text) catch Value.null else Value.null;
            const ver = if (env == .object) env.object.get("version") else null;
            // Only a write never published is judged here. A published one may have
            // committed: the bridge answers it from its receipt, or refuses it itself
            // (PredatesGcWatermark) when no attempt did.
            const published = !(r[6] == .integer and r[6].integer == 0);
            try e.put(a, "version", if (published) .null else if (ver) |v| v else .null);
            try entries.append(.{ .object = e });
        }
        const gate = try core.outboxWatermarkGate(a, entries, watermark);

        var refused: std.array_hash_map.String(void) = .empty;
        for (gate.object.get("refuse").?.array.items) |v| try refused.put(a, v.string, {});
        var sent: usize = 0;
        var failed: usize = 0;
        var last_err: ?anyerror = null;
        var collected: usize = 0;
        var window: std.ArrayList(transport.Transport.WindowWrite) = .empty;
        var probed = false;
        for (rows) |r| {
            const msg_id = if (r[0] == .text) r[0].text else continue;
            if (nowMillis() < self.hold_until_ms) break;
            const attempts: u6 = @intCast(@min(4, @max(0, r[7].integer)));
            const delay = @min(@as(i64, 60_000), @as(i64, 5_000) << attempts) + self.outboxRetryJitter();
            // Claim the slot BEFORE the get/send; an ambiguous PubAck must not
            // release it or let a restart admit another window of unknown writes.
            _ = try self.st.query(a, "UPDATE _zebridge_outbox SET retry_at = ?, attempts = CASE WHEN attempts < 2147483647 THEN attempts + 1 ELSE attempts END WHERE msg_id = ?", &.{ .{ .integer = nowMillis() + delay }, .{ .text = msg_id } });
            // The verdicts this client MISSED (PROTOCOL §7.4b): one per-key direct get per
            // pending entry, settled through the same handler `drainVerdicts` uses. Until
            // 2026-08-29 nothing read a stored verdict — the replay earned a fresh one,
            // at the cost of a second PostgreSQL attempt and, past the duplicate window,
            // a `stale` for a write that had been accepted.
            const published = !(r[6] == .integer and r[6].integer == 0);
            if (published and !refused.contains(msg_id)) {
                const ack_subject = try std.fmt.allocPrint(a, "{s}.{s}.{s}", .{ self.subject_mutation_ack_prefix, self.opts.principal, msg_id });
                if (self.t.lastBySubject(self.stream_verdicts, ack_subject) catch null) |vm| {
                    defer vm.deinit();
                    // A retained `failed` verdict is not a new rate-limit signal.
                    // Only the live subscription applies its relative retry_after_ms.
                    const stored = parseStoredJson(a, vm.data) catch Value.null;
                    const old_failed = stored == .object and (if (stored.object.get("status")) |v| v == .string and std.mem.eql(u8, v.string, "failed") else false);
                    if (!old_failed and try self.settleVerdict(a, msg_id, vm.data)) {
                        collected += 1;
                        continue;
                    }
                }
            }
            if (nowMillis() < self.hold_until_ms) break;
            if (refused.contains(msg_id)) {
                // Exactly a `rejected` verdict's handling, because that is what it is:
                // this write was never published, so it never committed, and it will
                // never be sent. Restore and SAY SO — the user's edit is being dropped.
                try self.oweUndo(a, msg_id, "restore");
                self.runUndos();
                log.warn(
                    "outbox: {s}[{s}] {s} predates the GC watermark ({s}) and CANNOT be sent — " ++
                        "its tombstone was reaped, so sending it would resurrect a deleted row " ++
                        "(PROTOCOL MUST 6). Local copy reverted; this edit is lost.",
                    .{ if (r[3] == .text) r[3].text else "?", if (r[4] == .text) r[4].text else "?", msg_id, watermark orelse "?" },
                );
                const genv = if (r[2] == .text) parseStoredJson(a, r[2].text) catch Value.null else Value.null;
                const gver = if (genv == .object) (if (genv.object.get("version")) |x| (if (x == .string) x.string else "") else "") else "";
                self.noteOutcome(a, msg_id, gver, if (r[3] == .text) r[3].text else "", if (genv == .object) genv.object.get("data") else null, "rejected", &.{.{ "reason", .{ .string = "PredatesGcWatermark" } }});
                continue;
            }
            // Published from here on: recorded BEFORE the publish, so a crash after it can
            // never leave a sent write that this client believes unsent.
            if (r[6] == .integer and r[6].integer == 0) {
                _ = try self.st.query(a, "UPDATE _zebridge_outbox SET published = 1 WHERE msg_id = ?", &.{.{ .text = msg_id }});
            }
            const env = if (r[2] == .text) try parseStoredJson(a, r[2].text) else Value.null;
            const w: transport.Transport.WindowWrite = .{ .subject = r[1].text, .data = try encodeMsgpack(a, env), .msg_id = msg_id };
            // The pass's first write is a probe when it awaits acks: an ambiguous failure stops the
            // pass with its peers still eligible, instead of spending every slot's backoff at once.
            if (await_acks and !probed) {
                probed = true;
                var one = [_]?anyerror{null};
                self.t.publishWindow(a, self.opts.principal, &.{w}, &one, 5_000, true) catch |err| {
                    one[0] = err;
                };
                if (one[0]) |err| {
                    failed += 1;
                    last_err = err;
                    log.info("outbox: {s} not sent ({any}) — still queued", .{ msg_id, err });
                    break;
                }
                sent += 1;
                continue;
            }
            try window.append(a, w);
        }
        // The window goes out whole, then its PubAcks are collected: one round trip for the
        // window instead of one per write. Every entry above is already reserved and marked
        // published, so a write whose ack does not come stays queued for its retry, as before.
        // Sent in order on one connection, the stream stores them in order; a write retried
        // after a later one landed is judged by its version, like any late write.
        if (window.items.len > 0) {
            const results = try a.alloc(?anyerror, window.items.len);
            self.t.publishWindow(a, self.opts.principal, window.items, results, 5_000, await_acks) catch |err| @memset(results, err);
            for (window.items, results) |w, res| {
                if (res) |err| {
                    failed += 1;
                    last_err = err;
                    log.info("outbox: {s} not sent ({any}) — still queued", .{ w.msg_id, err });
                } else sent += 1;
            }
        }
        if (collected > 0) log.info("outbox: collected {d} verdict(s) published while this client was away — settled without replay", .{collected});
        if (sent == 0 and failed > 0) return last_err.?;
        return sent;
    }

    /// One verdict, live or collected: true when definitive (the outbox entry is
    /// settled one way or another), false for `failed` (kept for retry).
    /// One outcome for the next poll report. `columns` is the write's data minus the
    /// version column, as a JSON array; `extra` adds lostColumns / rebasedAs / reason.
    fn noteOutcome(self: *SyncClient, a: std.mem.Allocator, mid: []const u8, version: []const u8, table: []const u8, data: ?Value, outcome: []const u8, extra: []const struct { []const u8, Value }) void {
        var o: std.json.ObjectMap = .empty;
        var cols: std.json.Array = .init(a);
        const vcol = if (self.states.get(table)) |st| st.version_col orelse "" else "";
        if (data) |d| if (d == .object) for (d.object.keys()) |c| {
            if (!std.mem.eql(u8, c, vcol)) cols.append(.{ .string = c }) catch return;
        };
        o.put(a, "msgId", .{ .string = mid }) catch return;
        o.put(a, "version", .{ .string = version }) catch return;
        o.put(a, "table", .{ .string = table }) catch return;
        o.put(a, "columns", .{ .array = cols }) catch return;
        o.put(a, "outcome", .{ .string = outcome }) catch return;
        for (extra) |kv| o.put(a, kv[0], kv[1]) catch return;
        const text = core.valueToString(a, .{ .object = o }) catch return;
        const owned = self.a.dupe(u8, text) catch return;
        self.outcomes.append(self.a, owned) catch self.a.free(owned);
    }

    /// The outcomes since the last call, for the poll report; the caller frees each
    /// with `freeOutcomes`.
    pub fn takeOutcomes(self: *SyncClient) [][]u8 {
        return self.outcomes.toOwnedSlice(self.a) catch &.{};
    }

    pub fn freeOutcomes(self: *SyncClient, list: [][]u8) void {
        for (list) |o| self.a.free(o);
        self.a.free(list);
    }

    /// The writes still in the outbox: applied here, not yet judged.
    pub fn pendingCount(self: *SyncClient, a: std.mem.Allocator) usize {
        const r = self.st.query(a, "SELECT count(*) FROM _zebridge_outbox", &.{}) catch return 0;
        if (r.len == 0 or r[0][0] != .integer) return 0;
        return @intCast(r[0][0].integer);
    }

    /// A `held` notice: the write's predecessor is unresolved and the bridge parked it. The
    /// write stays pending; its replay (a direct get of its verdict, then the same message
    /// again) is due when the lease ends. A write already settled has no row and is untouched.
    fn noteHeld(self: *SyncClient, a: std.mem.Allocator, subject: []const u8, data: []const u8) !void {
        const end = std.mem.lastIndexOfScalar(u8, subject, '.') orelse return;
        const start = (std.mem.lastIndexOfScalar(u8, subject[0..end], '.') orelse return) + 1;
        const mid = subject[start..end];
        const v = parseStoredJson(a, data) catch return;
        const lease: i64 = if (v == .object) (if (v.object.get("lease_ms")) |x| (if (x == .integer and x.integer > 0) x.integer else 0) else 0) else 0;
        if (lease == 0) return;
        _ = try self.st.query(a, "UPDATE _zebridge_outbox SET retry_at = CASE WHEN retry_at < ? THEN ? ELSE retry_at END WHERE msg_id = ? AND retry_at > 0", &.{ .{ .integer = nowMillis() + lease }, .{ .integer = nowMillis() + lease }, .{ .text = mid } });
        self.outbox_next_check_ms = 0;
        log.debug("libzb: {s} held behind its predecessor, replay due in {d} ms", .{ mid, lease });
    }

    fn settleVerdict(self: *SyncClient, a: std.mem.Allocator, mid: []const u8, data: []const u8) !bool {
        const v = parseStoredJson(a, data) catch return false;
        const status = if (v == .object) (if (v.object.get("status")) |x| (if (x == .string) x.string else "") else "") else "";
        const reason0 = if (v == .object) (if (v.object.get("reason")) |x| (if (x == .string) x.string else "") else "") else "";
        // §10fk: rate limited — keep the write, hold the outbox for what the verdict says.
        if (std.mem.eql(u8, status, "failed") and std.mem.eql(u8, reason0, "rate_limited")) {
            const wait: i64 = if (v.object.get("retry_after_ms")) |x| (if (x == .integer) x.integer else 1000) else 1000;
            self.hold_until_ms = @max(self.hold_until_ms, nowMillis() + wait);
            self.verdict_counts.rate_limited += 1;
            return false;
        }
        self.verdict_counts.count(status);
        // What the outcome reports, read while the outbox row is still there. No row: not
        // this client's write — verdicts travel on the PRINCIPAL's subject, and another
        // device of the same principal hears them too.
        const ob = try self.st.query(a, "SELECT tbl, payload FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = mid }});
        const own: ?struct { table: []const u8, version: []const u8, data: ?Value } = if (ob.len == 1 and ob[0][0] == .text and ob[0][1] == .text) blk: {
            const env = parseStoredJson(a, ob[0][1].text) catch break :blk null;
            if (env != .object) break :blk null;
            const ver = if (env.object.get("version")) |x| (if (x == .string) x.string else "") else "";
            break :blk .{ .table = ob[0][0].text, .version = ver, .data = env.object.get("data") };
        } else null;
        if (!std.mem.eql(u8, status, "accepted")) {
            // Say it: a refusal that only the counters knew about was found by a run
            // whose every INSERT was rejected in silence (§10dx).
            const reason = reason0;
            const detail = if (v == .object) (if (v.object.get("detail")) |x| (if (x == .string) x.string else "") else "") else "";
            log.info("libzb: verdict {s} for {s}{s}{s}{s}{s}", .{ status, mid, if (reason.len > 0) " — " else "", reason, if (detail.len > 0) ": " else "", detail });
        }
        if (std.mem.eql(u8, status, "failed")) return false;
        // A write of another incarnation of its table: its verdict settles it and is reported
        // once; nothing local is reverted, rebased or reconciled (its rows are not these).
        if ((try self.st.query(a, "SELECT 1 FROM _zebridge_outbox WHERE msg_id = ? AND other_incarnation = 1", &.{.{ .text = mid }})).len > 0) {
            if (own) |w| {
                const outcome: []const u8 = if (std.mem.eql(u8, status, "accepted")) "applied" else if (std.mem.eql(u8, status, "stale")) "lost" else if (std.mem.eql(u8, status, "rejected")) "rejected" else if (std.mem.eql(u8, status, "row_deleted")) "deleted" else "indeterminate";
                const reason: []const struct { []const u8, Value } = if (reason0.len > 0) &.{.{ "reason", .{ .string = reason0 } }} else &.{};
                self.noteOutcome(a, mid, w.version, w.table, w.data, outcome, reason);
            }
            _ = try self.st.query(a, "DELETE FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = mid }});
            log.warn("libzb: {s} settled ({s}{s}{s}) — made against another incarnation of its table, so nothing local changes", .{ mid, status, if (reason0.len > 0) " " else "", reason0 });
            return true;
        }
        // `indeterminate`, or a status this client does not know: settled for
        // retransmission, outcome unknown. Never reverted, never re-sent under a new ID.
        const known = for ([_][]const u8{ "accepted", "stale", "rejected", "row_deleted" }) |k| {
            if (std.mem.eql(u8, status, k)) break true;
        } else false;
        if (!known) {
            const why = if (std.mem.eql(u8, status, "indeterminate")) reason0 else try std.fmt.allocPrint(a, "UnknownStatus:{s}", .{status});
            try self.settleIndeterminate(a, mid, why, if (own) |w| .{ .table = w.table, .version = w.version, .data = w.data } else null);
            return true;
        }
        // `stale` does not revert: the authoritative row is already on its way over
        // CDC, and restoring a before-image could undo a newer value. §10do: the edit
        // is kept aside instead — resubmitted if its columns are disjoint from the
        // winner's, dropped and surfaced otherwise (see `tryRebase`).
        if (std.mem.eql(u8, status, "stale")) {
            self.holdForRebase(a, mid) catch |err| log.err("libzb: rebase hold for {s} failed: {any}", .{ mid, err });
        }
        if (own) |w| {
            const reason: []const struct { []const u8, Value } = if (reason0.len > 0) &.{.{ "reason", .{ .string = reason0 } }} else &.{};
            if (std.mem.eql(u8, status, "accepted")) {
                self.noteOutcome(a, mid, w.version, w.table, w.data, "applied", reason);
            } else if (std.mem.eql(u8, status, "rejected")) {
                // PostgreSQL's own word, when it refused the write: its SQLSTATE (22023 a
                // malformed register document, 42501 row-level security) and its message.
                // `reason` alone names the bridge's error, which is the same for both.
                var extra: [3]struct { []const u8, Value } = undefined;
                var n: usize = 0;
                if (reason0.len > 0) {
                    extra[n] = .{ "reason", .{ .string = reason0 } };
                    n += 1;
                }
                for ([_][]const u8{ "sqlstate", "detail" }) |key| {
                    const s = if (v == .object) (if (v.object.get(key)) |x| (if (x == .string) x.string else "") else "") else "";
                    if (s.len > 0) {
                        extra[n] = .{ key, .{ .string = s } };
                        n += 1;
                    }
                }
                self.noteOutcome(a, mid, w.version, w.table, w.data, "rejected", extra[0..n]);
            } else if (std.mem.eql(u8, status, "row_deleted")) {
                self.noteOutcome(a, mid, w.version, w.table, w.data, "deleted", &.{});
            } else if (std.mem.eql(u8, status, "stale") and !self.rebase.contains(mid)) {
                // Not held (not an UPDATE): it lost, whole. A held one is decided by tryRebase.
                var lost: std.json.Array = .init(a);
                if (w.data) |d| if (d == .object) for (d.object.keys()) |c| try lost.append(.{ .string = c });
                self.noteOutcome(a, mid, w.version, w.table, w.data, "lost", &.{.{ "lostColumns", .{ .array = lost } }});
            }
        }
        // §10dy: `rejected` restores the before-image (nothing changed server-side);
        // `row_deleted` REMOVES the local row — the server's word is "deleted", and
        // restoring a before-image resurrected, on the emitter's own replica, a row
        // it had itself deleted a tick later (the TS client always deleted here).
        if (std.mem.eql(u8, status, "rejected") or std.mem.eql(u8, status, "row_deleted")) {
            try self.oweUndo(a, mid, if (std.mem.eql(u8, status, "row_deleted")) "delete" else "restore");
            self.runUndos();
        } else if (ob.len > 0) { // another device's verdict (same principal): nothing here to settle
            try self.settleAccepted(a, mid, std.mem.eql(u8, status, "accepted"));
        }
        if (ob.len > 0) self.outbox_next_check_ms = 0;
        return true;
    }

    // ─── reconciliation of `indeterminate` writes (PROTOCOL §7.4c) ───────────

    const OwnWrite = struct { table: []const u8, version: []const u8, data: ?Value };

    /// Settle an `indeterminate` write: in ONE local transaction its outbox entry goes
    /// and its reconciliation marker comes, so a crash leaves either the queued write
    /// (re-sent, answered again) or the marker (reconciled at the next pass). The
    /// optimistic row stays as it is, and the write stays visibly unresolved (the poll's
    /// `reconciling`), until the reseed decides it.
    fn settleIndeterminate(self: *SyncClient, a: std.mem.Allocator, mid: []const u8, reason: []const u8, own: ?OwnWrite) !void {
        const ob = try self.st.query(a, "SELECT tbl, tenant FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = mid }});
        if (ob.len == 0) return; // another device's write: nothing of it is here
        const data_text: storage.Value = if (own) |w| (if (w.data) |d| .{ .text = try core.valueToString(a, d) } else .null) else .null;
        const Ctx = struct {
            a: std.mem.Allocator,
            mid: []const u8,
            row: storage.Row,
            reason: []const u8,
            version: []const u8,
            data: storage.Value,
            fn apply(cx: @This(), s: *storage.Storage) !void {
                _ = try s.query(cx.a, "DELETE FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = cx.mid }});
                _ = try s.query(cx.a, "INSERT INTO _zbz_reconcile (msg_id, tbl, tenant, reason, version, data, since, state) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending') ON CONFLICT(msg_id) DO NOTHING", &.{
                    .{ .text = cx.mid }, cx.row[0], cx.row[1], .{ .text = cx.reason }, .{ .text = cx.version }, cx.data, .{ .integer = nowMillis() },
                });
            }
        };
        try self.st.transaction(Ctx{ .a = a, .mid = mid, .row = ob[0], .reason = reason, .version = if (own) |w| w.version else "", .data = data_text }, Ctx.apply);
        self.outbox_next_check_ms = 0;
        log.warn("libzb: {s} on '{s}' is indeterminate ({s}) — its outcome is unknown; reconciling from the hub", .{ mid, if (ob[0][0] == .text) ob[0][0].text else "?", reason });
        if (own) |w| self.noteOutcome(a, mid, w.version, w.table, w.data, "indeterminate", &.{.{ "reason", .{ .string = reason } }});
    }

    /// Durable authoritative recovery still pending (indeterminate writes or missing undo baselines).
    pub fn reconcilingCount(self: *SyncClient, a: std.mem.Allocator) usize {
        const r = self.st.query(a, "SELECT count(*) FROM _zbz_reconcile", &.{}) catch return 0;
        if (r.len == 0 or r[0][0] != .integer) return 0;
        return @intCast(r[0][0].integer);
    }

    /// Reconcile the `indeterminate` writes: whether an earlier attempt committed is
    /// something only the authoritative state can say. For each marked write, its
    /// (table, tenant) watermark is dropped (the reseed must be a FULL, which replaces
    /// the optimistic row) and its CDC route rewound to 0 — the gap path then seeds from
    /// the HUB's chain (never a seeding leaf, which may be behind) and resumes the tail at
    /// the chain's cut. Rewinding the whole route, rather than waiting for a chain newer
    /// than the replica's position, cannot starve under continuing load; the other tables
    /// on the route heal like any gap (deltas from their watermarks, then the tail).
    /// Repeated markers coalesce on their routes. A marker clears once its routes healed
    /// AND the tail reached each stream's end as it was at the heal — a commit after the
    /// chain's cut arrives by the tail, not the seed. A crash or a lost connection leaves
    /// the marker for the next pass.
    fn reconcile(self: *SyncClient, report_a: ?std.mem.Allocator, seeded_map: ?*std.array_hash_map.String(void)) !void {
        var ca = std.heap.ArenaAllocator.init(self.a);
        defer ca.deinit();
        const a = ca.allocator();
        try self.ensureOutbox();
        const select = "SELECT msg_id, tbl, tenant, state, routes, version, data, targets FROM _zbz_reconcile ORDER BY since";
        var rows = try self.st.query(a, select, &.{});
        if (!self.reconcile_loaded) {
            // After a restart: a rewound route still at 0 waits for its heal; one past 0
            // healed before the marker moved on, and its tail catches up to now.
            self.reconcile_loaded = true;
            for (rows) |r| {
                if (!(r[3] == .text and std.mem.eql(u8, r[3].text, "rewound")) or r[4] != .text) continue;
                var it = std.mem.splitScalar(u8, r[4].text, ',');
                while (it.next()) |route| {
                    if (route.len == 0 or self.reconciling.contains(route)) continue;
                    if ((try self.storedSeq(route)) == 0) try self.reconciling.put(self.aa(), try self.aa().dupe(u8, route), {});
                }
            }
        }
        if (rows.len == 0 and self.reconciling.count() == 0) return;

        // 1. Rewind what the new markers need, in one transaction with their state.
        var rewind: std.array_hash_map.String(void) = .empty;
        const Mark = struct { mid: storage.Value, routes: []const u8, tbl: []const u8, tenant: ?[]const u8 };
        var marks: std.ArrayList(Mark) = .empty;
        for (rows) |r| {
            // Empty-route markers from older clients stay unresolved until their table
            // is followed again and has an authoritative recovery route.
            const no_routes = r[4] != .text or r[4].text.len == 0;
            if (!(r[3].eqlText("pending") or no_routes)) continue;
            const tbl = if (r[1] == .text) r[1].text else continue;
            const tenant: ?[]const u8 = if (r[2] == .text) r[2].text else null;
            var routes: std.ArrayList(u8) = .empty;
            if (self.states.get(tbl)) |st| {
                if (!self.isOnDemand(tbl)) {
                    if (tenant) |t| {
                        try routes.appendSlice(a, try self.routeFor(a, t));
                    } else for (st.routes, 0..) |rt, i| {
                        if (i > 0) try routes.append(a, ',');
                        try routes.appendSlice(a, rt);
                    }
                }
            }
            if (routes.items.len == 0) continue; // on-demand/unfollowed: no refresh proof
            var it = std.mem.splitScalar(u8, routes.items, ',');
            while (it.next()) |route| if (route.len > 0 and !self.reconciling.contains(route)) try rewind.put(a, route, {});
            try marks.append(a, .{ .mid = r[0], .routes = routes.items, .tbl = tbl, .tenant = tenant });
        }
        if (marks.items.len > 0) {
            const Ctx = struct {
                client: *SyncClient,
                a: std.mem.Allocator,
                marks: []const Mark,
                rewind: []const []const u8,
                fn apply(cx: @This(), s: *storage.Storage) !void {
                    for (cx.rewind) |route| {
                        try cx.client.persistSeq(route, 0);
                        // A reset position is no longer "born empty" (core.streamHasGap): left set, an empty route at 0 is
                        // not a gap, nothing reseeds and the marker never heals.
                        _ = try s.query(cx.a, "UPDATE _zbz_stream_seq SET born_empty = 0 WHERE stream = ?", &.{.{ .text = route }});
                        _ = try s.query(cx.a, "DELETE FROM _zbz_frontier WHERE stream = ?", &.{.{ .text = route }}); // replayed from 0: nothing taken on this numbering counts
                    }
                    for (cx.marks) |m| {
                        if (m.tenant) |t| {
                            _ = try s.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = m.tbl }, .{ .text = t } });
                        } else {
                            _ = try s.query(cx.a, "DELETE FROM _zbz_generations WHERE tbl = ?", &.{.{ .text = m.tbl }});
                        }
                        _ = try s.query(cx.a, "UPDATE _zbz_reconcile SET state = 'rewound', routes = ? WHERE msg_id = ?", &.{ .{ .text = m.routes }, m.mid });
                    }
                }
            };
            try self.st.transaction(Ctx{ .client = self, .a = a, .marks = marks.items, .rewind = rewind.keys() }, Ctx.apply);
            for (rewind.keys()) |route| self.forgetFrontiers(route);
            for (rewind.keys()) |route| {
                self.dropTail(route);
                try self.reconciling.put(self.aa(), try self.aa().dupe(u8, route), {});
                log.info("{s}: rewound for reconciliation — reseeding from the hub", .{route});
            }
        }

        // 2. Heal: the gap path, hub-only for these routes.
        if (self.reconciling.count() > 0) {
            self.gapAndSeed(report_a, seeded_map) catch |err| log.info("reconcile: reseed not finished ({s}) — retried at the next pass", .{@errorName(err)});
            for (self.healed_routes.keys()) |route| _ = self.reconciling.swapRemove(route);
            // A route no followed table rides any more has nothing left to heal.
            const live = try self.allRoutes(a);
            var i: usize = 0;
            while (i < self.reconciling.count()) {
                const route = self.reconciling.keys()[i];
                if (!live.contains(route)) _ = self.reconciling.swapRemove(route) else i += 1;
            }
        }

        // 3. A rewound marker whose routes all healed waits for the tail to reach each
        // stream's end as it is now; a healed one clears once it did.
        rows = try self.st.query(a, select, &.{});
        for (rows) |r| {
            const state = if (r[3] == .text) r[3].text else "";
            const routes = if (r[4] == .text) r[4].text else "";
            const tbl = if (r[1] == .text) r[1].text else continue;
            if (!self.states.contains(tbl) or self.isOnDemand(tbl)) {
                // Configuration can remove a recovery path after it was rewound.
                // Following the table again must require a new full and rewind.
                if (!std.mem.eql(u8, state, "pending") or routes.len > 0) {
                    _ = try self.st.query(a, "UPDATE _zbz_reconcile SET state = 'pending', routes = '', targets = '' WHERE msg_id = ?", &.{r[0]});
                }
                continue;
            }
            if (routes.len == 0) continue;
            const no_targets = r[7] != .text or r[7].text.len == 0;
            if (std.mem.eql(u8, state, "rewound") or (std.mem.eql(u8, state, "healed") and no_targets)) {
                var it = std.mem.splitScalar(u8, routes, ',');
                const waiting = while (it.next()) |route| {
                    if (route.len > 0 and self.reconciling.contains(route)) break true;
                } else false;
                if (waiting) continue;
                const Reader = struct {
                    client: *SyncClient,
                    fn last(reader: @This(), route: []const u8) !u64 {
                        return (try reader.client.streamFacts(route)).last_seq;
                    }
                };
                // All targets must be verified. A timeout, permission error or missing
                // stream cannot turn a partially captured target list into completion.
                const targets = reconciliationTargets(a, routes, Reader{ .client = self }) catch |err| {
                    log.info("reconcile {s}: tail targets unavailable ({s}) — marker retained", .{ if (r[0] == .text) r[0].text else "?", @errorName(err) });
                    continue; // an unavailable route cannot stall unrelated markers
                };
                _ = try self.st.query(a, "UPDATE _zbz_reconcile SET state = 'healed', targets = ? WHERE msg_id = ?", &.{ .{ .text = targets }, r[0] });
                continue;
            }
            if (!std.mem.eql(u8, state, "healed")) continue;
            var it = std.mem.splitScalar(u8, if (r[7] == .text) r[7].text else "", ',');
            const behind = while (it.next()) |pair| {
                const colon = std.mem.lastIndexOfScalar(u8, pair, ':') orelse continue;
                const want = std.fmt.parseInt(u64, pair[colon + 1 ..], 10) catch continue;
                if ((try self.storedSeq(pair[0..colon])) < want) break true;
            } else false;
            if (behind) continue;
            _ = try self.st.query(a, "DELETE FROM _zbz_reconcile WHERE msg_id = ?", &.{r[0]});
            const mid = if (r[0] == .text) r[0].text else "";
            const data: ?Value = if (r[6] == .text) parseStoredJson(a, r[6].text) catch null else null;
            log.info("libzb: {s} reconciled — the local copy is the authoritative state", .{mid});
            if (!std.mem.startsWith(u8, mid, "undo:")) self.noteOutcome(a, mid, if (r[5] == .text) r[5].text else "", if (r[1] == .text) r[1].text else "", data, "reconciled", &.{});
        }
    }

    /// Every CDC route any followed table rides, own or shared.
    fn allRoutes(self: *SyncClient, a: std.mem.Allocator) !std.array_hash_map.String(void) {
        var out: std.array_hash_map.String(void) = .empty;
        var it = self.states.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.routes) |r| try out.put(a, r, {});
            if (e.value_ptr.shared_route) |sr| try out.put(a, sr, {});
        }
        return out;
    }

    /// A full step replaced the rows of (table, tenant) with the chain's, which knows
    /// nothing of this client's writes still in the outbox: their optimistic copies are
    /// gone. Re-apply them, oldest first, each over a fresh before-image (the seeded row,
    /// or the previous pending write's), so a later rejection restores the authoritative
    /// state plus the writes before it. `whole`: the full replaced every tenant's rows.
    /// A write queued before the `optimistic` column cannot be re-applied (logged).
    fn reapplyPending(self: *SyncClient, a: std.mem.Allocator, table: []const u8, tenant: []const u8, whole: bool) !void {
        const st = self.states.get(table) orelse return;
        const rows = if (whole)
            try self.st.query(a, "SELECT msg_id, payload, optimistic, row_id, created_at FROM _zebridge_outbox WHERE tbl = ? AND other_incarnation = 0 ORDER BY created_at", &.{.{ .text = table }})
        else
            try self.st.query(a, "SELECT msg_id, payload, optimistic, row_id, created_at FROM _zebridge_outbox WHERE tbl = ? AND tenant = ? AND other_incarnation = 0 ORDER BY created_at", &.{ .{ .text = table }, .{ .text = tenant } });
        // The first write re-applied on a row covers the seeded row: the server's state.
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        var applied: usize = 0;
        var skipped: usize = 0;
        for (rows) |r| {
            if (r[1] != .text or r[2] != .text) {
                skipped += 1;
                continue;
            }
            const env = parseStoredJson(a, r[1].text) catch continue;
            const key = if (env == .object) env.object.get("key") orelse continue else continue;
            const before = try self.beforeImage(a, table, st, key);
            const before_v: storage.Value = if (before) |b| .{ .text = try core.valueToString(a, b) } else .null;
            const first = !(try seen.getOrPut(a, if (r[3] == .text) r[3].text else "")).found_existing;
            if (first and r[3] == .text and r[4] == .integer) try self.saveBaseline(a, table, r[3].text, r[4].integer, before_v);
            _ = try self.st.query(a, "UPDATE _zebridge_outbox SET before = ?, authoritative = ? WHERE msg_id = ?", &.{ before_v, .{ .integer = @intFromBool(first) }, r[0] });
            const opt = parseStoredJson(a, r[2].text) catch continue;
            self.applyOptimistic(table, st, opt) catch {};
            applied += 1;
        }
        if (applied > 0) log.info("{s}: {d} pending write(s) re-applied over the seed", .{ table, applied });
        if (skipped > 0) log.warn("{s}: {d} pending write(s) queued before this version cannot be re-applied over the seed — their verdicts or echoes restore them", .{ table, skipped });
        // The seeded rows plus the pending writes ARE the settled state: a refused write is in
        // neither, so its owed undo is done. Another table's may have waited on these rows.
        if (whole)
            _ = try self.st.query(a, "DELETE FROM _zbz_undo WHERE tbl = ?", &.{.{ .text = table }})
        else
            _ = try self.st.query(a, "DELETE FROM _zbz_undo WHERE tbl = ? AND tenant IS ?", &.{ .{ .text = table }, .{ .text = tenant } });
        self.undo_owed = true;
    }

    // ─── §10do: rebase on stale ───────────────────────────────────────────────

    /// A `stale` verdict names an UPDATE that lost to a newer version. Its columns
    /// are not necessarily the columns the winner changed: when the two sets are
    /// disjoint the edit is still right and is resubmitted with a fresh stamp (the
    /// HLC floor puts it above the winner); when they overlap it is dropped and
    /// surfaced — LWW's word stands. Only an UPDATE qualifies; read BEFORE the
    /// outbox row goes.
    fn holdForRebase(self: *SyncClient, a: std.mem.Allocator, mid: []const u8) !void {
        const rows = try self.st.query(a, "SELECT subject, payload, tbl, before, basis, row_id, created_at FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = mid }});
        if (rows.len != 1) return;
        const r = rows[0];
        if (r[0] != .text or r[1] != .text or r[2] != .text) return;
        const dot = std.mem.findScalarLast(u8, r[0].text, '.') orelse return;
        if (!std.mem.eql(u8, r[0].text[dot + 1 ..], "update")) return;
        const env = try parseStoredJson(a, r[1].text);
        if (env != .object) return;
        const key = env.object.get("key") orelse return;
        const data = env.object.get("data") orelse return;
        const ver = env.object.get("version") orelse return;
        if (key != .object or data != .object or ver != .string) return;
        const la = self.aa();
        try self.rebase.put(la, try la.dupe(u8, mid), .{
            .table = try la.dupe(u8, r[2].text),
            .key = try la.dupe(u8, try core.valueToString(a, key)),
            .values = try la.dupe(u8, try core.valueToString(a, data)),
            .before = if (r[3] == .text) try la.dupe(u8, r[3].text) else null,
            .basis = if (r[4] == .text) try la.dupe(u8, r[4].text) else null,
            .row_id = if (r[5] == .text) try la.dupe(u8, r[5].text) else "",
            .created_at = if (r[6] == .integer) r[6].integer else 0,
            .version = try la.dupe(u8, try core.normalizeVersion(a, ver.string)),
            .sent_version = try la.dupe(u8, ver.string),
        });
        self.rebase_due = true;
    }

    /// Runs at the end of poll() and flush(), outside any apply transaction: the
    /// resubmit is a full mutate() (outbox + optimistic apply), sent by the host's
    /// next flush like any other write.
    fn drainRebase(self: *SyncClient) void {
        if (!self.rebase_due or self.rebase.count() == 0) return;
        self.rebase_due = false;
        var ta = std.heap.ArenaAllocator.init(self.a);
        defer ta.deinit();
        var i: usize = 0;
        while (i < self.rebase.count()) {
            const mid = self.rebase.keys()[i];
            const done = self.tryRebase(ta.allocator(), mid) catch |err| blk: {
                log.info("libzb: rebase of {s} deferred: {any}", .{ mid, err });
                self.rebase_due = true;
                break :blk false;
            };
            if (done) _ = self.rebase.swapRemoveAt(i) else i += 1;
        }
    }

    /// True once the entry is settled (rebased or dropped); false while the winning
    /// row is not here yet — it is, when its version is above the refused stamp.
    fn tryRebase(self: *SyncClient, a: std.mem.Allocator, mid: []const u8) !bool {
        const e = self.rebase.get(mid) orelse return true;
        const st = self.states.get(e.table) orelse return true;
        const vcol = st.version_col orelse return true;
        const key = try parseStoredJson(a, e.key);
        const cur = (try self.beforeImage(a, e.table, st, key)) orelse {
            log.warn("libzb: rebase of {s} abandoned: the row is gone", .{mid});
            self.noteOutcome(a, mid, e.sent_version, e.table, parseStoredJson(a, e.values) catch null, "deleted", &.{});
            return true;
        };
        if (cur != .object) return true;
        const values = try parseStoredJson(a, e.values);
        const before: ?Value = if (e.before) |b| try parseStoredJson(a, b) else null;
        const basis: ?Value = if (e.basis) |b| try parseStoredJson(a, b) else null; // unknown: every column counts as lost
        // The row here may be ANY of my pending edits on this key: after a reseed, each pending
        // edit is laid over the one before it. The confirmed row is beneath all of them: the
        // `before` of the oldest pending edit on the key.
        var mine_versions: std.ArrayList([]const u8) = .empty;
        try mine_versions.append(a, e.version);
        var pending: std.ArrayList(PendingBase) = .empty;
        for (try self.st.query(a, "SELECT payload, before, created_at FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0", &.{ .{ .text = e.table }, .{ .text = e.row_id } })) |o| {
            if (o[0] == .text) if (parseStoredJson(a, o[0].text)) |env| {
                if (env == .object) if (env.object.get("version")) |v| if (v == .string) try mine_versions.append(a, try core.normalizeVersion(a, v.string));
            } else |_| {};
            try pending.append(a, .{ .before = if (o[1] == .text) try parseStoredJson(a, o[1].text) else null, .at = if (o[2] == .integer) o[2].integer else std.math.maxInt(i64) });
        }
        const ckey = try ConfirmedBases.key(a, e.table, e.row_id);
        const chosen = try oldestBase(a, before, if (e.created_at > 0) e.created_at else std.math.maxInt(i64), pending.items, self.confirmed.get(ckey));
        const base = chosen.base;
        const base_at = chosen.at;
        const decision = try rebaseDecision(a, cur, base, basis, values, vcol, e.version, mine_versions.items);
        if (decision == .wait) return false;
        // Decided: the confirmed row stays for the other edits on this key, if any remain.
        var dependents = (try self.st.query(a, "SELECT count(*) FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0", &.{ .{ .text = e.table }, .{ .text = e.row_id } }))[0][0].integer > 0;
        for (self.rebase.keys(), self.rebase.values()) |k, other| {
            if (!std.mem.eql(u8, k, mid) and std.mem.eql(u8, other.table, e.table) and std.mem.eql(u8, other.row_id, e.row_id)) dependents = true;
        }
        if (dependents and base != null) {
            try self.confirmed.put(self.a, ckey, try core.valueToString(a, base.?), base_at);
        } else self.confirmed.remove(self.a, ckey);
        var mine: std.ArrayList(u8) = .empty;
        for (values.object.keys()) |c| {
            if (std.mem.eql(u8, c, vcol)) continue;
            if (mine.items.len > 0) try mine.appendSlice(a, ", ");
            try mine.appendSlice(a, c);
        }
        var overlap: std.ArrayList(u8) = .empty;
        var lost: std.json.Array = .init(a);
        if (decision == .lost) for (decision.lost) |c| {
            if (overlap.items.len > 0) try overlap.appendSlice(a, ", ");
            try overlap.appendSlice(a, c);
            try lost.append(.{ .string = c });
        };
        if (overlap.items.len > 0) {
            log.warn("libzb: {s} edit LOST to a newer version on the same column(s) {s} — the winning row stands; surface this to the user", .{ e.table, overlap.items });
            self.noteOutcome(a, mid, e.sent_version, e.table, values, "lost", &.{.{ "lostColumns", .{ .array = lost } }});
            return true;
        }
        const ver = try self.mutate(a, e.table, "UPDATE", key, values);
        log.info("libzb: rebased {s} of {s} onto the newer row as {s}", .{ mine.items, e.table, ver });
        self.noteOutcome(a, mid, e.sent_version, e.table, values, "rebased", &.{.{ "rebasedAs", .{ .string = ver } }});
        return true;
    }

    /// Pop entries whose fate is settled. `applied` is confirmation; `rejected` and
    /// `row_deleted` are refusals that also undo the optimistic copy; `failed` is
    /// retryable and deliberately left queued.
    /// Open the verdict channel. Call BEFORE the first write — see the field comment.
    ///
    /// ⚠️ Core, not JetStream, which bounds what this can promise: verdicts are also
    /// STORED in the MUTATIONS stream precisely so a client that was offline when its
    /// write was judged can collect the verdict on reconnect (§7.1). A core
    /// subscription cannot do that — it only sees what arrives while it is open. A
    /// JetStream consumer filtered to this subject is the durable form, and the
    /// follow-up; this is correct for a client that stays connected.
    pub fn subscribeVerdicts(self: *SyncClient) !void {
        if (self.verdicts != null) return;
        const subject = try std.fmt.allocPrint(self.aa(), "{s}.{s}.>", .{ self.subject_mutation_ack_prefix, self.opts.principal });
        self.verdicts = try self.t.subscribeSync(subject);
        self.wirePollWakes();
    }

    /// `wait_ms` is a BUDGET for the first verdict, not a per-message timeout. A
    /// verdict costs the bridge a PostgreSQL round trip, so a single 250 ms wait gave
    /// up before the answer existed — measured: 0 of 1 settled while the row was
    /// already in PostgreSQL. Once messages start arriving the loop drains them all
    /// and stops at the first gap.
    ///
    /// The GAP follows the budget, capped at 250 ms (§10ef). It was a fixed 250 ms,
    /// so `flush(0)` — the loop's "send what is queued, take what is there" turn —
    /// blocked a quarter second after the last verdict, every turn: a 5 ms sting
    /// ran at four ticks a second, and the Flutter worker's turn cost 350 ms against
    /// the 100 ms the README promised. A short budget now means a short gap; what a
    /// 1 ms gap leaves behind, the next poll's sweep takes.
    pub fn drainVerdicts(self: *SyncClient, wait_ms: u64) !usize {
        return self.drainVerdictsWith(wait_ms, @min(250, @max(1, wait_ms)));
    }

    /// `per_msg_ms` is the wait for EACH next message; `poll` passes 1 so a sweep with
    /// nothing pending costs a millisecond, not the 250 ms a settle wait affords.
    fn drainVerdictsWith(self: *SyncClient, wait_ms: u64, per_msg_ms: u64) !usize {
        try self.subscribeVerdicts();
        const sub = self.verdicts.?;
        var settled: usize = 0;
        const started = nowMillis();
        var first = true;
        while (true) {
            if (!first and settled == 0 and @as(u64, @intCast(nowMillis() - started)) > wait_ms) break;
            const pause_ms = if (first) @max(1, wait_ms) else per_msg_ms;
            first = false;
            // The bridge's own idiom (nats_publisher.zig): a bounded wait, so a
            // drain with nothing pending returns instead of blocking forever.
            // Only a timeout ends the drain quietly; a closed connection is an error.
            const msg = sub.nextMsgTimeout(
                .{ .duration = .{ .raw = .fromMilliseconds(@intCast(pause_ms)), .clock = .awake } },
            ) catch |err| switch (err) {
                error.Timeout => break,
                else => return err,
            };
            // ⚠️ The message is OURS: `nextMsgTimeout` hands over a `*Message` and
            // nats.zig frees nothing on our behalf. Without this, every verdict leaked
            // its arena (or its pool slot) — invisible to `std.testing.allocator`
            // because no unit test drains a verdict, and to the soak because nothing
            // measured RSS across it.
            defer msg.deinit();
            // Per-verdict arena: the parsed JSON and the outbox row are dead once the
            // entry is popped.
            var va = std.heap.ArenaAllocator.init(self.a);
            defer va.deinit();
            const a = va.allocator();
            // ⚠️ The msg id is in the SUBJECT, not the body — `mutation_ack.<principal>.<msg_id>`
            // — for the same reason a mutation carries no `table` field: NATS authorizes
            // subjects and not payloads, so identity belongs where the broker can see it.
            // Reading it from the body found nothing and silently settled zero verdicts
            // while the row was already in PostgreSQL (measured).
            switch (try self.routeVerdict(a, msg.subject, msg.data)) {
                .settled => settled += 1,
                .kept, .held => {},
                .revoked => {
                    self.notePurge(msg.data);
                    return self.hangUpRevoked();
                },
            }
        }
        return settled;
    }

    /// One message on `mutation_ack.<principal>.>`, by its subject's last token: the write's
    /// ID (a verdict), `held` (`<id>.held`: a notice, never a verdict), or `revoked` (the ban,
    /// acted on by the caller).
    fn routeVerdict(self: *SyncClient, a: std.mem.Allocator, subject: []const u8, data: []const u8) !enum { settled, kept, held, revoked } {
        const mid = blk: {
            var last: []const u8 = "";
            var it = std.mem.splitScalar(u8, subject, '.');
            while (it.next()) |part| last = part;
            break :blk last;
        };
        if (std.mem.eql(u8, mid, "tenants")) {
            self.membership_dirty = true;
            return .kept;
        }
        if (mid.len == 0) return .kept;
        // `mutation_ack.<principal>.<id>.held`: the write waits for its predecessor. Not a
        // verdict (it never touches the verdict subject, so it cannot replace one): it only
        // moves the write's replay deadline out by its lease.
        if (std.mem.eql(u8, mid, "held")) {
            self.noteHeld(a, subject, data) catch |err| log.warn("libzb: a held notice was not applied ({s})", .{@errorName(err)});
            return .held;
        }
        if (std.mem.eql(u8, mid, "revoked")) return .revoked;
        // ⚠️ JSON, not msgpack. CDC and mutations are msgpack; a verdict is JSON —
        // it is read by humans and by `nats sub` as often as by a client. The wire
        // names are the bridge's: accepted / stale / row_deleted / rejected settle
        // the entry (the last two revert the optimistic copy); `failed` stays queued.
        return if (try self.settleVerdict(a, mid, data)) .settled else .kept;
    }

    /// §10dm: the ban, acted on — the socket dropped now, the flag set for every later
    /// call. Cooperative: this library obeys; the JWT revocation is the enforcement.
    fn hangUpRevoked(self: *SyncClient) error{Revoked} {
        self.revoked = true;
        log.info("{s}: REVOKED by the operator (mutation_ack.{s}.revoked) — hanging up now; every later call answers Revoked. The local rows stay; the wipe is the application's (zb_client_wipe).", .{ self.opts.principal, self.opts.principal });
        // The socket is dropped at the NEXT entry point, not here: this runs inside the
        // verdict drain, over a subscription the close would free under the loop's feet
        // (measured: SIGSEGV in the host right after the ban).
        return error.Revoked;
    }

    /// Every entry point: once revoked, drop the socket (once) and answer Revoked.
    fn refuseIfRevoked(self: *SyncClient) !void {
        if (!self.revoked) return;
        if (!self.hung_up) {
            self.hung_up = true;
            self.t.conn.close();
        }
        return error.Revoked;
    }

    /// At connect: a ban published while this client was away is retained on the
    /// MUTATIONS stream — one direct get, before anything is read.
    fn probeRevoked(self: *SyncClient) !void {
        var buf: [256]u8 = undefined;
        const subject = try std.fmt.bufPrint(&buf, "{s}.{s}.revoked", .{ self.subject_mutation_ack_prefix, self.opts.principal });
        if (self.t.lastBySubject(self.stream_verdicts, subject) catch null) |m| {
            self.notePurge(m.data);
            m.deinit();
            return self.hangUpRevoked();
        }
    }

    /// §10kn: whether the ban asks for the device's data to go too (`"purge": true`).
    fn notePurge(self: *SyncClient, data: []const u8) void {
        const parsed = std.json.parseFromSlice(std.json.Value, std.heap.c_allocator, data, .{}) catch return;
        defer parsed.deinit();
        if (parsed.value != .object) return;
        if (parsed.value.object.get("purge")) |v| {
            if (v == .bool and v.bool) self.purge_requested = true;
        }
    }

    /// The row as it stands, as a JSON object — or null when there is none.
    fn beforeImage(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, key: Value) !?Value {
        var where: std.ArrayList(u8) = .empty;
        var params = try a.alloc(storage.Value, st.pk.len);
        for (st.pk, 0..) |c, i| {
            if (i > 0) try where.appendSlice(a, " AND ");
            // ⚠️ No `.writer(a)` on an unmanaged ArrayList in 0.16 — allocPrint then
            // append, which is what the rest of this file does.
            try where.appendSlice(a, try std.fmt.allocPrint(a, "\"{s}\" = ?", .{c}));
            const kv = if (key == .object) key.object.get(c) orelse Value.null else Value.null;
            params[i] = try jsonToStorage(a, kv);
        }
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM \"{s}\" WHERE {s}", .{ table, where.items });
        const rows = self.st.query(a, sql, params) catch return null;
        if (rows.len == 0) return null;
        var obj: std.json.ObjectMap = .empty;
        for (st.cols, 0..) |c, i| {
            if (i >= rows[0].len) break;
            try obj.put(a, c, try storageToJson(a, rows[0][i]));
        }
        return .{ .object = obj };
    }

    /// Apply this client's own edit locally, before the server has seen it.
    ///
    /// ⚠️ A partial payload fails here, and the message must say so. The local apply is
    /// an UPSERT, so SQLite evaluates the INSERT arm first — a payload missing a
    /// `NOT NULL` column violates it before the conflict is ever resolved, and the
    /// error is a bare `StepFailed` unless the SQLite text is carried out with it.
    /// This is PROTOCOL §7's asymmetry exactly: a partial payload succeeds on the
    /// update path and fails on the insert path, which is why the wire carries FULL
    /// rows.
    fn applyOptimistic(self: *SyncClient, table: []const u8, st: TableState, ev: Value) !void {
        var ta = std.heap.ArenaAllocator.init(self.a);
        defer ta.deinit();
        const taa = ta.allocator();
        const op = if (ev.object.get("operation")) |v| (if (v == .string) v.string else "") else "";
        var data = ev.object.get("data") orelse return;
        try self.pgArrayFixup(taa, st, &data);
        // The same §7.5 rule as the CDC path: our own edit that sets the tombstone
        // removes the row locally, exactly as the server's echo of it would.
        if (std.mem.eql(u8, op, "DELETE") or tombstoned(st, data)) {
            if (try core.planDelete(taa, table, st.pk, data)) |stp| _ = try self.stepExec(taa, stp);
            return;
        }
        const up = try self.updateOrUpsert(taa, table, st, op, data);
        _ = self.stepExec(taa, up) catch |err| {
            log.err(
                "optimistic apply of {s} failed: {any} — sqlite: {s}",
                .{ table, err, self.st.errMsg() },
            );
            return err;
        };
    }

    /// A definitive refusal settles the write; undoing its optimistic copy is a separate
    /// obligation. In ONE transaction the outbox entry goes (never sent again) and the undo
    /// is owed (`_zbz_undo`), so a crash leaves one or the other, never neither.
    fn oweUndo(self: *SyncClient, a: std.mem.Allocator, mid: []const u8, mode: []const u8) !void {
        const Ctx = struct {
            a: std.mem.Allocator,
            mid: []const u8,
            mode: []const u8,
            fn apply(cx: @This(), s: *storage.Storage) !void {
                _ = try s.query(cx.a, "INSERT INTO _zbz_undo (msg_id, tbl, row_id, tenant, payload, before, optimistic, created_at, authoritative, mode, since) SELECT msg_id, tbl, row_id, tenant, payload, before, optimistic, created_at, authoritative, ?, ? FROM _zebridge_outbox WHERE msg_id = ? ON CONFLICT(msg_id) DO NOTHING", &.{
                    .{ .text = cx.mode }, .{ .integer = nowMillis() }, .{ .text = cx.mid },
                });
                _ = try s.query(cx.a, "DELETE FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = cx.mid }});
            }
        };
        try self.st.transaction(Ctx{ .a = a, .mid = mid, .mode = mode }, Ctx.apply);
        self.undo_owed = true;
    }

    fn saveBaseline(self: *SyncClient, a: std.mem.Allocator, table: []const u8, row_id: []const u8, at: i64, data: storage.Value) !void {
        _ = try self.st.query(a, "INSERT INTO _zbz_base (tbl,row_id,\"at\",data) VALUES (?,?,?,?) ON CONFLICT(tbl,row_id) DO UPDATE SET \"at\"=excluded.\"at\",data=excluded.data", &.{ .{ .text = table }, .{ .text = row_id }, .{ .integer = at }, data });
        self.baseline_active = true;
    }

    /// A CDC row for a key with writes in the ledger is the server's newest state: kept as
    /// the base a rebuild starts from. Nothing is kept for the echo of a row's only write
    /// (its verdict settles it), nor for a key with no writes. An UPDATE omits a column it
    /// did not change (an unchanged TOAST value): taken from the newest trusted server copy
    /// (the base, or the ledger's authoritative before-image), never from the displayed
    /// row; with none, the row is recovered from the hub instead.
    fn recordAuthoritative(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, data: Value, removed: bool) !void {
        if (!self.ledger_active or data != .object or st.pk.len == 0) return;
        var id: std.ArrayList(u8) = .empty;
        for (st.pk, 0..) |col, i| {
            if (i > 0) try id.append(a, '|');
            try id.appendSlice(a, try core.scalarToString(a, data.object.get(col) orelse return));
        }
        if (!self.ledger_keys.mayContain(table, id.items)) return;
        const key: []const storage.Value = &.{ .{ .text = table }, .{ .text = id.items }, .{ .text = table }, .{ .text = id.items } };
        const ledger = try self.st.query(a, "SELECT payload,1 FROM _zebridge_outbox WHERE tbl=? AND row_id=? AND other_incarnation = 0 UNION ALL SELECT payload,0 FROM _zbz_undo WHERE tbl=? AND row_id=? LIMIT 2", key);
        if (ledger.len == 0) return;
        if (ledger.len == 1 and ledger[0][1] == .integer and ledger[0][1].integer == 1 and !removed and try self.isEchoOf(a, st, data, ledger[0][0])) return;
        var normalized = data;
        try self.pgArrayFixup(a, st, &normalized);
        if (removed) return self.saveBaseline(a, table, id.items, self.nextCreated(), .null);
        var row: std.json.ObjectMap = .empty;
        var prior: ?Value = null;
        for (st.cols) |col| {
            if (normalized.object.get(col)) |v| { // an explicit NULL overwrites; only omission is filled
                try row.put(a, col, v);
                continue;
            }
            if (prior == null) prior = try self.trustedPrior(a, table, id.items);
            const v = if (prior) |p| (if (p == .object) p.object.get(col) else null) else null;
            try row.put(a, col, v orelse return self.requestUndoRecovery(a, table, id.items));
        }
        try self.saveBaseline(a, table, id.items, self.nextCreated(), .{ .text = try core.valueToString(a, .{ .object = row }) });
    }

    /// Whether `data` carries the version stamp of the stored write `payload`: its own echo.
    fn isEchoOf(self: *SyncClient, a: std.mem.Allocator, st: TableState, data: Value, payload: storage.Value) !bool {
        _ = self;
        const vc = st.version_col orelse return false;
        const tc = st.tiebreak_col orelse return false;
        const writer = data.object.get(tc) orelse return false;
        if (writer != .string) return false;
        const sv = data.object.get(vc) orelse return false;
        if (sv != .string or payload != .text) return false;
        const env = parseStoredJson(a, payload.text) catch return false;
        const mine = if (env == .object) env.object.get("version") orelse return false else return false;
        const client = if (env == .object) env.object.get("client_id") orelse return false else return false;
        if (client != .string or client.string.len == 0 or !std.mem.eql(u8, client.string, writer.string)) return false;
        if (mine != .string) return false;
        return std.mem.eql(u8, try core.normalizeVersion(a, try core.pgTsToWire(a, sv.string)), try core.normalizeVersion(a, try core.pgTsToWire(a, mine.string)));
    }

    /// The newest server state known for a key: the base copy, or the before-image of its
    /// newest authoritative write, whichever is later. Null when neither holds a row.
    fn trustedPrior(self: *SyncClient, a: std.mem.Allocator, table: []const u8, row_id: []const u8) !?Value {
        const r = try self.st.query(a,
            \\SELECT data FROM (SELECT data, "at" AS t FROM _zbz_base WHERE tbl=? AND row_id=?
            \\UNION ALL SELECT before, created_at FROM _zebridge_outbox WHERE tbl=? AND row_id=? AND other_incarnation = 0 AND authoritative=1
            \\UNION ALL SELECT before, created_at FROM _zbz_undo WHERE tbl=? AND row_id=? AND authoritative=1) p ORDER BY t DESC LIMIT 1
        , &.{ .{ .text = table }, .{ .text = row_id }, .{ .text = table }, .{ .text = row_id }, .{ .text = table }, .{ .text = row_id } });
        if (r.len == 0 or r[0][0] != .text) return null;
        return try parseStoredJson(a, r[0][0].text);
    }

    fn requestUndoRecovery(self: *SyncClient, a: std.mem.Allocator, table: []const u8, row_id: []const u8) !void {
        // The original verdict remains final: this marker asks for state, not another write.
        // Its tenant comes from the owed row, so multi-tenant handles recover that pair.
        const mid = try std.fmt.allocPrint(a, "undo:{d}:{s}{s}", .{ table.len, table, row_id });
        _ = try self.st.query(a, "INSERT INTO _zbz_reconcile (msg_id,tbl,tenant,reason,since,state) SELECT ?,tbl,tenant,'UndoNeedsBaseline',?,'pending' FROM (SELECT tbl,row_id,tenant FROM _zbz_undo UNION ALL SELECT tbl,row_id,tenant FROM _zebridge_outbox) u WHERE tbl=? AND row_id=? LIMIT 1 ON CONFLICT(msg_id) DO NOTHING", &.{ .{ .text = mid }, .{ .integer = nowMillis() }, .{ .text = table }, .{ .text = row_id } });
    }

    /// History left by a write settled elsewhere (an indeterminate one, a seed): once per undo pass.
    fn pruneAccepted(self: *SyncClient, a: std.mem.Allocator) !void {
        _ = try self.st.query(a,
            \\DELETE FROM _zbz_undo WHERE mode = 'accepted'
            \\AND NOT EXISTS (SELECT 1 FROM _zebridge_outbox o WHERE o.tbl = _zbz_undo.tbl AND o.row_id = _zbz_undo.row_id AND o.other_incarnation = 0)
            \\AND NOT EXISTS (SELECT 1 FROM _zbz_undo u WHERE u.tbl = _zbz_undo.tbl AND u.row_id = _zbz_undo.row_id AND u.mode <> 'accepted')
        , &.{});
        if (self.baseline_active) _ = try self.st.query(a, "DELETE FROM _zbz_base WHERE NOT EXISTS (SELECT 1 FROM _zebridge_outbox o WHERE o.tbl=_zbz_base.tbl AND o.row_id=_zbz_base.row_id AND o.other_incarnation = 0) AND NOT EXISTS (SELECT 1 FROM _zbz_undo u WHERE u.tbl=_zbz_base.tbl AND u.row_id=_zbz_base.row_id)", &.{});
    }

    /// Settle a write for retransmission (`accepted`, `stale`). An accepted one stays as
    /// rollback history while another write on its row is pending or owed; either way the
    /// row's history goes once nothing else is left on it. `accepted` records are not owed
    /// undos and never count as work left to do. Every check is bound to the row's key: a
    /// form correlated per history row cost O(depth) per verdict (1 ms at 5,000 stacked).
    fn settleAccepted(self: *SyncClient, a: std.mem.Allocator, mid: []const u8, keep: bool) !void {
        const Ctx = struct {
            a: std.mem.Allocator,
            mid: []const u8,
            keep: bool,
            bases: bool,
            fn apply(cx: @This(), s: *storage.Storage) !void {
                const ob = try s.query(cx.a, "SELECT tbl, row_id FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = cx.mid }});
                if (ob.len == 0) return; // another device's write: nothing of it is here
                const row: []const storage.Value = &.{ ob[0][0], ob[0][1] };
                const others = (try s.query(cx.a, "SELECT 1 FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0 AND msg_id <> ? LIMIT 1", &.{ row[0], row[1], .{ .text = cx.mid } })).len > 0;
                const owed = (try s.query(cx.a, "SELECT 1 FROM _zbz_undo WHERE tbl = ? AND row_id = ? AND mode <> 'accepted' LIMIT 1", row)).len > 0;
                if (cx.keep and (others or owed)) _ = try s.query(cx.a,
                    \\INSERT INTO _zbz_undo (msg_id,tbl,row_id,tenant,payload,before,optimistic,created_at,authoritative,mode,since)
                    \\SELECT msg_id,tbl,row_id,tenant,payload,before,optimistic,created_at,authoritative,'accepted',?
                    \\FROM _zebridge_outbox WHERE msg_id = ? ON CONFLICT(msg_id) DO NOTHING
                , &.{ .{ .integer = nowMillis() }, .{ .text = cx.mid } });
                _ = try s.query(cx.a, "DELETE FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = cx.mid }});
                if (!others and !owed) {
                    _ = try s.query(cx.a, "DELETE FROM _zbz_undo WHERE tbl = ? AND row_id = ? AND mode = 'accepted'", row);
                    if (cx.bases) _ = try s.query(cx.a, "DELETE FROM _zbz_base WHERE tbl = ? AND row_id = ?", row);
                }
            }
        };
        // `baseline_active` is recomputed once per undo pass, not per verdict.
        try self.st.transaction(Ctx{ .a = a, .mid = mid, .keep = keep, .bases = self.baseline_active }, Ctx.apply);
    }

    /// `created_at` orders this client's writes, on one row and in the outbox: strictly
    /// increasing, so two writes in one millisecond keep their order (`undoRow` rebuilds a
    /// row from the oldest before-image forward). Never read as a wall-clock age.
    /// The floor is read once, in `ensureOutbox`, never inside a write's transaction.
    fn nextCreated(self: *SyncClient) i64 {
        self.last_created = @max(nowMillis(), self.last_created + 1);
        return self.last_created;
    }

    /// The undos still owed: a foreign key refused them while a dependent row was there.
    pub fn undoingCount(self: *SyncClient, a: std.mem.Allocator) usize {
        const r = self.st.query(a, "SELECT count(*) FROM _zbz_undo WHERE mode <> 'accepted'", &.{}) catch return 0;
        if (r.len == 0 or r[0][0] != .integer) return 0;
        return @intCast(r[0][0].integer);
    }

    /// Do the owed undos, one ROW at a time (`undoRow`), each in its own transaction. One a
    /// foreign key refuses (a refused parent whose child is still here, dependent_writes.py)
    /// rolls back and stays owed; passes repeat while one succeeds, so the child's own undo
    /// unblocks the parent's whichever verdict came first. Run after every refusal, after a
    /// poll pass that applied CDC or seeded, and every sync pass (a restart included); never
    /// fails the caller.
    pub fn runUndos(self: *SyncClient) void {
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const a = arena.allocator();
        self.pruneAccepted(a) catch return;
        var progress = true;
        while (progress) {
            progress = false;
            const rows = self.st.query(a, "SELECT tbl, row_id, min(msg_id), max(attempts) FROM _zbz_undo WHERE mode <> 'accepted' GROUP BY tbl, row_id ORDER BY min(since)", &.{}) catch return;
            for (rows) |r| {
                const table = if (r[0] == .text) r[0].text else continue;
                const row_id = if (r[1] == .text) r[1].text else continue;
                const mid = if (r[2] == .text) r[2].text else "?";
                const attempts: i64 = if (r[3] == .integer) r[3].integer else 0;
                var why: []const u8 = "";
                const res = self.undoRow(a, table, row_id, &why) catch |err| {
                    if (err == error.AcceptedReplayNeedsBaseline) self.requestUndoRecovery(a, table, row_id) catch |e| {
                        log.warn("{s}: could not persist undo recovery ({s}) — retried on the next pass", .{ table, @errorName(e) });
                    };
                    _ = self.st.query(a, "UPDATE _zbz_undo SET attempts = attempts + 1 WHERE tbl = ? AND row_id = ?", &.{ .{ .text = table }, .{ .text = row_id } }) catch {};
                    if (attempts == 0) log.warn("libzb: local undo of {s} on '{s}' is blocked ({s}: {s}) — kept, retried after the next verdict", .{ mid, table, @errorName(err), why });
                    continue;
                };
                switch (res) {
                    .waiting => {},
                    .done => {
                        progress = true;
                        if (attempts > 0) log.info("libzb: local undo of {s} on '{s}' done after {d} blocked attempt(s)", .{ mid, table, attempts });
                    },
                    .skipped => {
                        progress = true;
                        log.info("libzb: local undo of {s} on '{s}' skipped — the row has changed since; left as it is", .{ mid, table });
                    },
                }
            }
        }
        self.undo_owed = self.undoingCount(a) > 0;
        self.baseline_active = (self.st.query(a, "SELECT 1 FROM _zbz_base LIMIT 1", &.{}) catch {
            self.baseline_active = true;
            return;
        }).len > 0;
    }

    /// What one of this client's writes put on its row: its key, the data the optimistic apply
    /// used (the `optimistic` event: key, values and version stamp merged; the wire payload for
    /// an entry from before that column), and whether it removed the row.
    const OwnApplied = struct { key: Value, data: Value, removed: bool };
    fn appliedOf(self: *SyncClient, a: std.mem.Allocator, st: TableState, payload: storage.Value, optimistic: storage.Value) !OwnApplied {
        const env = if (payload == .text) parseStoredJson(a, payload.text) catch Value.null else Value.null;
        const opt = if (optimistic == .text) parseStoredJson(a, optimistic.text) catch env else env;
        const src = if (opt == .object) opt else env;
        const op = if (src == .object) (if (src.object.get("operation")) |v| (if (v == .string) v.string else "") else "") else "";
        var data = if (src == .object) src.object.get("data") orelse Value.null else Value.null;
        if (data == .object) try self.pgArrayFixup(a, st, &data);
        return .{
            .key = if (env == .object) env.object.get("key") orelse Value.null else Value.null,
            .data = data,
            .removed = std.mem.eql(u8, op, "DELETE") or (data == .object and tombstoned(st, data)),
        };
    }

    /// Whether the row still shows what `w` applied (absent, for a removal): nothing else has
    /// landed on it since (`core.planOwned`; the TS client's `rowShows`).
    fn rowShows(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, w: OwnApplied) !bool {
        if (w.removed) {
            const ex = (try core.planExists(a, table, st.pk, w.key)) orelse return false;
            return (try self.stepExec(a, ex)).len == 0;
        }
        const own = (try core.planOwned(a, table, st.pk, w.key, w.data)) orelse return false;
        return (try self.stepExec(a, own)).len > 0;
    }

    /// Whether the row a new write is about to cover is the SERVER's state, not one of this
    /// client's overlays: no earlier write of it is on the row, or the row no longer shows the
    /// latest one (CDC replaced it). Stored with the write (`authoritative`), it is where
    /// `undoRow` rebuilds from: a server value between two refused edits must survive them.
    fn beforeIsAuthoritative(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, row_id: []const u8) !bool {
        const ws = try self.st.query(a,
            \\SELECT payload, optimistic, created_at FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0
            \\UNION ALL SELECT payload, optimistic, created_at FROM _zbz_undo WHERE tbl = ? AND row_id = ?
            \\ORDER BY 3 DESC LIMIT 1
        , &.{ .{ .text = table }, .{ .text = row_id }, .{ .text = table }, .{ .text = row_id } });
        if (ws.len == 0) return true;
        return !(try self.rowShows(a, table, st, try self.appliedOf(a, st, ws[0][0], ws[0][1])));
    }

    /// An undo may delete its own row, never another row whose write is independently
    /// judged. Make referential actions wait as NO ACTION would, without changing DDL.
    /// The physical schema includes unfollowed children and compound/implicit FK keys.
    fn assertUndoDeleteSafe(self: *SyncClient, a: std.mem.Allocator, table: []const u8, st: TableState, key: Value, why: *[]const u8) !void {
        if (st.pk.len == 0 or key != .object) return error.IncompleteUndoKey;
        var where: std.ArrayList(u8) = .empty;
        var same: std.ArrayList(u8) = .empty;
        const params = try a.alloc(storage.Value, st.pk.len);
        for (st.pk, 0..) |col, i| {
            const value = key.object.get(col) orelse return error.IncompleteUndoKey;
            if (value == .null) return error.IncompleteUndoKey;
            params[i] = try jsonToStorage(a, value);
            const quoted = try std.mem.replaceOwned(u8, a, col, "\"", "\"\"");
            if (i > 0) {
                try where.appendSlice(a, " AND ");
                try same.appendSlice(a, " AND ");
            }
            try where.appendSlice(a, try std.fmt.allocPrint(a, "p.\"{s}\" = ?", .{quoted}));
            try same.appendSlice(a, try std.fmt.allocPrint(a, "c.\"{s}\" IS NOT DISTINCT FROM p.\"{s}\"", .{ quoted, quoted }));
        }
        // Prevent a new referencing INSERT between the probe and DELETE. SQLite's
        // BEGIN IMMEDIATE already excludes other writers; PostgreSQL needs this row lock.
        if (self.st.engine == .postgres) _ = try self.st.query(a, try std.fmt.allocPrint(a, "SELECT 1 FROM {s} p WHERE {s} FOR UPDATE", .{ table, where.items }), params);
        const refs = try self.st.undoDeleteReferences(a, table);
        for (refs) |r| {
            if (r.len != 5 or r[0] != .text or r[1] != .text or r[2] != .text or r[3] != .integer or r[3].integer != 0 or r[4] != .integer) {
                why.* = "local undo cannot verify referencing rows";
                return error.UndoWouldCascade;
            }
            const self_filter = if (r[4].integer == 1) try std.fmt.allocPrint(a, " AND NOT ({s})", .{same.items}) else "";
            const sql = try std.fmt.allocPrint(a, "SELECT 1 FROM {s} c JOIN {s} p ON {s} WHERE {s}{s} LIMIT 1", .{ r[0].text, r[2].text, r[1].text, where.items, self_filter });
            if ((try self.st.query(a, sql, params)).len > 0) {
                why.* = try std.fmt.allocPrint(a, "local undo would change dependent rows in {s} — waiting for their own verdicts or CDC", .{r[0].text});
                return error.UndoWouldCascade;
            }
        }
    }

    /// Settle every owed undo on one row. The row holds this client's writes on it in order:
    /// the pending ones (outbox) and the refused ones not yet undone (`_zbz_undo`). If it still
    /// shows what the LATEST of them applied, nothing has landed since: it is rebuilt from the
    /// server's last known state — the before-image of the latest write that covered an
    /// AUTHORITATIVE row (`beforeIsAuthoritative`; the oldest write's, for entries from before
    /// that mark) —, the pending writes from there are applied again in order over fresh
    /// before-images (as `reapplyPending` does after a seed), and the owed undos go. Otherwise a
    /// newer authoritative row stands, and they go without a change. Undoing one write alone
    /// was wrong (an INSERT A then UPDATE B, both refused, left A), and so was rebuilding from
    /// the oldest before-image (A, a CDC value, B, both refused, lost the CDC value).
    fn undoRow(self: *SyncClient, a: std.mem.Allocator, table: []const u8, row_id: []const u8, why: *[]const u8) !enum { done, skipped, waiting } {
        const st = self.states.get(table) orelse return .waiting; // not registered yet: a later pass
        const Ctx = struct {
            c: *SyncClient,
            a: std.mem.Allocator,
            table: []const u8,
            row_id: []const u8,
            st: TableState,
            owned: *bool,
            why: *[]const u8,
            fn step(cx: @This(), s: *storage.Storage, stp: ?Value) !void {
                const plan = stp orelse return;
                _ = cx.c.stepExec(cx.a, plan) catch |err| {
                    cx.why.* = cx.a.dupe(u8, s.errMsg()) catch "";
                    return err;
                };
            }
            fn apply(cx: @This(), s: *storage.Storage) !void {
                const pk = cx.st.pk;
                // msg_id, payload, before, optimistic, owed, mode, created_at, authoritative — oldest first.
                const ws = try s.query(cx.a,
                    \\SELECT msg_id, payload, before, optimistic, 0, '', created_at, authoritative FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0
                    \\UNION ALL SELECT msg_id, payload, before, optimistic, CASE WHEN mode = 'accepted' THEN 2 ELSE 1 END, mode, created_at, authoritative FROM _zbz_undo WHERE tbl = ? AND row_id = ?
                    \\ORDER BY 7, 1
                , &.{ .{ .text = cx.table }, .{ .text = cx.row_id }, .{ .text = cx.table }, .{ .text = cx.row_id } });
                if (ws.len == 0) return;
                const last = try cx.c.appliedOf(cx.a, cx.st, ws[ws.len - 1][1], ws[ws.len - 1][3]);
                cx.owned.* = try cx.c.rowShows(cx.a, cx.table, cx.st, last);
                if (cx.owned.*) {
                    var from: usize = 0;
                    for (ws, 0..) |w, i| if (w[7] == .integer and w[7].integer == 1) {
                        from = i;
                    };
                    // The base: the server's state before `from` — or no row, when the server
                    // said the row is gone (`row_deleted`).
                    var gone = false;
                    for (ws) |w| gone = gone or (w[4] == .integer and w[4].integer == 1 and w[5] == .text and std.mem.eql(u8, w[5].text, "delete"));
                    const bases = try s.query(cx.a, "SELECT \"at\",data FROM _zbz_base WHERE tbl=? AND row_id=?", &.{ .{ .text = cx.table }, .{ .text = cx.row_id } });
                    var stored_base = ws[from][2];
                    if (bases.len > 0 and bases[0][0] == .integer and ws[from][6] == .integer and bases[0][0].integer >= ws[from][6].integer) {
                        stored_base = bases[0][1];
                        from = ws.len;
                        for (ws, 0..) |w, i| {
                            if (w[6] == .integer and w[6].integer >= bases[0][0].integer) {
                                from = i;
                                break;
                            }
                        }
                    }
                    const base: ?Value = if (gone or stored_base != .text) null else try parseStoredJson(cx.a, stored_base.text);
                    if (base) |b| {
                        try step(cx, s, try core.planUpsert(cx.a, cx.table, pk, b));
                    } else {
                        try cx.c.assertUndoDeleteSafe(cx.a, cx.table, cx.st, last.key, cx.why);
                        try step(cx, s, try core.planDelete(cx.a, cx.table, pk, last.key));
                    }
                    var first = true;
                    for (ws[from..]) |w| {
                        if (w[4] != .integer or w[4].integer == 1) continue;
                        if (w[3] != .text) {
                            if (w[4].integer == 2) {
                                cx.why.* = "accepted write needs an authoritative baseline — undo remains owed";
                                return error.AcceptedReplayNeedsBaseline;
                            }
                            continue; // a legacy pending write still waits for its verdict or echo
                        }
                        const pw = try cx.c.appliedOf(cx.a, cx.st, w[1], .null);
                        const before = try cx.c.beforeImage(cx.a, cx.table, cx.st, pw.key);
                        const before_v: storage.Value = if (before) |b| .{ .text = try core.valueToString(cx.a, b) } else .null;
                        if (w[4].integer == 0) {
                            _ = try s.query(cx.a, "UPDATE _zebridge_outbox SET before = ?, authoritative = ? WHERE msg_id = ?", &.{ before_v, .{ .integer = @intFromBool(first) }, w[0] });
                            first = false;
                        }
                        const replay = try cx.c.appliedOf(cx.a, cx.st, w[1], w[3]);
                        const ev = try parseStoredJson(cx.a, w[3].text);
                        // A pending UPDATE cannot create a row during rollback. Accepted
                        // history is different: local absence says nothing about the server.
                        // Reconstruct a complete row or leave a durable undo obligation.
                        const op = if (ev.object.get("operation")) |o| (if (o == .string) o.string else "") else "";
                        if (before == null and !replay.removed and std.mem.eql(u8, op, "UPDATE")) {
                            if (w[4].integer == 0) continue;
                            const columns = try s.tableColumns(cx.a, cx.table);
                            var complete = columns.len > 0 and replay.data == .object;
                            for (columns) |col| {
                                if (replay.data != .object or replay.data.object.get(col) == null) complete = false;
                            }
                            if (!complete) {
                                cx.why.* = "accepted write needs an authoritative baseline — undo remains owed";
                                return error.AcceptedReplayNeedsBaseline;
                            }
                        }
                        if (replay.removed) try cx.c.assertUndoDeleteSafe(cx.a, cx.table, cx.st, replay.key, cx.why);
                        cx.c.applyOptimistic(cx.table, cx.st, ev) catch |err| {
                            cx.why.* = cx.a.dupe(u8, s.errMsg()) catch "";
                            return err;
                        };
                    }
                }
                _ = try s.query(cx.a, "DELETE FROM _zbz_undo WHERE tbl = ? AND row_id = ? AND mode <> 'accepted'", &.{ .{ .text = cx.table }, .{ .text = cx.row_id } });
                _ = try s.query(cx.a, "DELETE FROM _zbz_undo WHERE tbl = ? AND row_id = ? AND mode = 'accepted' AND NOT EXISTS (SELECT 1 FROM _zebridge_outbox WHERE tbl = ? AND row_id = ? AND other_incarnation = 0)", &.{ .{ .text = cx.table }, .{ .text = cx.row_id }, .{ .text = cx.table }, .{ .text = cx.row_id } });
                _ = try s.query(cx.a, "DELETE FROM _zbz_base WHERE tbl=? AND row_id=? AND NOT EXISTS (SELECT 1 FROM _zebridge_outbox WHERE tbl=? AND row_id=? AND other_incarnation = 0)", &.{ .{ .text = cx.table }, .{ .text = cx.row_id }, .{ .text = cx.table }, .{ .text = cx.row_id } });
            }
        };
        var owned = false;
        try self.st.transaction(Ctx{ .c = self, .a = a, .table = table, .row_id = row_id, .st = st, .owned = &owned, .why = why }, Ctx.apply);
        return if (owned) .done else .skipped;
    }

    /// Fleet observability (NOTES §10dc): once per `heartbeat_ms`, publish this client's
    /// applied position per CDC stream to `$KV.<live>.<tenant>.<principal>` (behind
    /// `$JS.<domain>.API.` when the deployment has a JetStream domain) — last value
    /// per key, TTL on the bucket, so a client that stops beating simply goes stale. The
    /// bridge reads the bucket on its own cadence and turns head − applied into lag.
    /// A report, never a request: a core publish, no PubAck awaited. A JetStream publish
    /// blocked the host's thread on the ack, and where no stream answered (through a
    /// leaf node, §10lj) nats.zig retried twice 250 ms apart — every poll, since a failed
    /// beat stayed due. A lost beat is replaced by the next; the bucket's TTL says stale.
    fn notePending(self: *SyncClient, stream: []const u8, n: u64) void {
        if (self.last_pending.getPtr(stream)) |p| {
            p.* = n;
            return;
        }
        const key = self.a.dupe(u8, stream) catch return;
        self.last_pending.put(self.a, key, n) catch self.a.free(key);
    }

    fn heartbeatIfDue(self: *SyncClient) !void {
        if (self.opts.heartbeat_ms == 0 or self.tenant.len == 0) return;
        const now = nowMillis();
        if (self.last_heartbeat_ms != 0 and now - self.last_heartbeat_ms < @as(i64, @intCast(self.opts.heartbeat_ms))) return;
        var ha = std.heap.ArenaAllocator.init(self.a);
        defer ha.deinit();
        const a = ha.allocator();
        const streams = try self.cdcStreams(a);
        const seqs = try a.alloc(u64, streams.len);
        for (streams, 0..) |s, i| seqs[i] = try self.storedSeq(s);
        const pending = try a.alloc(?u64, streams.len);
        for (streams, 0..) |s, i| pending[i] = self.last_pending.get(s);
        // §10fn: one beat per membership — the grant is `$KV.live.<tenant>.<principal>`
        // per tag, and each tenant's fleet view lists this client under its own key.
        const beats: []const []const u8 = if (self.tenants.len > 0) self.tenants else self.open_tenants;
        for (beats) |tenant| {
            const payload = try core.heartbeatPayload(a, self.opts.principal, tenant, now, streams, seqs, pending);
            // With a JetStream domain, a KV put goes through the domain's API: the hub maps
            // `$JS.<domain>.API.$KV.>` onto its buckets and never announces a bare `$KV.>`
            // to a leaf (§10lk). The same subject works on the hub itself.
            const subject = if (self.opts.js_domain) |d|
                try std.fmt.allocPrint(a, "$JS.{s}.API.$KV.{s}.{s}.{s}", .{ d, self.kv_live, tenant, self.opts.principal })
            else
                try std.fmt.allocPrint(a, "$KV.{s}.{s}.{s}", .{ self.kv_live, tenant, self.opts.principal });
            try self.t.publishCore(subject, payload);
        }
        self.last_heartbeat_ms = now;
    }

    fn stepExec(self: *SyncClient, a: std.mem.Allocator, stp: Value) ![]storage.Row {
        const params_v = stp.object.get("params").?.array;
        const params = try a.alloc(storage.Value, params_v.items.len);
        for (params_v.items, 0..) |v, i| params[i] = try jsonToStorage(a, v);
        return self.st.query(a, stp.object.get("sql").?.string, params);
    }

    // ── the index card (NOTES §10): query / mutate / sync / flush ────────────────

    /// The app's read: arbitrary SQL against the read-only connection, JSON params in,
    /// `{"columns":[…],"rows":[[…],…]}` out — allocated from `a`. A write through here
    /// fails in SQLite ("attempt to write a readonly database"), which is the point.
    pub fn query(self: *SyncClient, a: std.mem.Allocator, sql: []const u8, params_json: Value) !Value {
        const n: usize = if (params_json == .array) params_json.array.items.len else 0;
        const params = try a.alloc(storage.Value, n);
        if (params_json == .array) for (params_json.array.items, 0..) |v, i| {
            params[i] = try jsonToStorage(a, v);
        };
        const res = try self.ro.queryNamed(a, sql, params);
        var cols = std.json.Array.init(a);
        for (res.columns) |cn| try cols.append(.{ .string = cn });
        var rows = std.json.Array.init(a);
        for (res.rows) |r| {
            var row = std.json.Array.init(a);
            for (r) |cell| try row.append(try storageToJson(a, cell));
            try rows.append(.{ .array = row });
        }
        var out: std.json.ObjectMap = .empty;
        try out.put(a, "columns", .{ .array = cols });
        try out.put(a, "rows", .{ .array = rows });
        return .{ .object = out };
    }

    pub const SyncReport = struct { tenant: []const u8, tenants: []const []const u8, first: bool };

    /// One pass of the read side: the one-time steps (tenant, schemas, outbox table,
    /// the verdict channel) the first time, then seed-if-gapped and drain-to-tail every
    /// time. Idempotent by construction — a host calls it at boot and on a timer.
    pub fn syncOnce(self: *SyncClient) !SyncReport {
        self.beginPass();
        try self.refuseIfRevoked();
        const first = !self.schemas_synced;
        if (first) {
            try self.subscribeVerdicts();
            try self.t.conn.flush();
            self.resolveTenant() catch |err| {
                log.warn("Tenant resolution deferred: {s}", .{@errorName(err)});
                self.tenant = self.open_tenant;
                self.tenant_missing = true;
                self.membership_dirty = true;
            };
            self.startup.mark("tenant");
            try self.probeRevoked();
            self.startup.mark("revoked?");
            try self.ensureOutbox();
            self.startup.mark("outbox");
            self.startup.mark("verdicts");
            self.schemas_synced = true;
        }
        // Every pass, not only the first: `migrateTable` decides from the database and
        // is a no-op on an identical descriptor, so a schema change published while
        // this client runs lands on its next sync (§10v's alter/rebuild path).
        try self.syncSchemas();
        self.startup.mark("schemas");
        self.offer_deltas = !self.synced_once;
        defer self.offer_deltas = false;
        self.reconcile(null, null) catch |err| log.warn("reconcile: {s} — retried at the next pass", .{@errorName(err)});
        try self.gapAndSeed(null, null);
        self.startup.mark("seed");
        try self.drainCdc();
        self.startup.mark("cdc");
        // Undos still owed from before a restart, or blocked until CDC removed a dependent row.
        self.runUndos();
        // A host that syncs before it ever polls is a client too (PROTOCOL §11).
        self.heartbeatIfDue() catch |err| log.info("heartbeat: {s}", .{@errorName(err)});
        self.startup.mark("heartbeat");
        if (first) self.startup.report(self.opts.principal);
        self.synced_once = true;
        return .{ .tenant = self.tenant, .tenants = self.tenants, .first = first };
    }

    /// §10fn: follow one more tenant at runtime — subscribe to its stream and seed
    /// its chain for every tenant-scoped table, into the same local tables (every row
    /// carries its tenant). Whether the broker lets it happen is the JWT's decision:
    /// a `region` principal's wildcard grant covers any cell, a `client` principal
    /// needs the tenant among its tags — a join outside the grant fails at the
    /// consumer, loudly, and is retried at the next poll like any unseeded table.
    pub fn join(self: *SyncClient, tenant: []const u8) !void {
        if (tenant.len == 0 or std.mem.findAny(u8, tenant, ".*> ") != null) return error.TenantMalformed;
        self.beginPass();
        for (self.tenants) |t| if (std.mem.eql(u8, t, tenant)) return;
        // Ask the broker FIRST (§10fo): a tenant outside the JWT's tags, or one whose
        // stream does not exist yet, answers here and the membership is never taken.
        // Taken anyway, the denied tail wedged every later poll — the permitted
        // tenants' included (measured: a join of an unenrolled cell, then Timeout on
        // every poll).
        {
            var qa = std.heap.ArenaAllocator.init(self.a);
            defer qa.deinit();
            const route = try self.routeFor(qa.allocator(), tenant);
            var info = self.t.js.getStreamInfo(route) catch |err| {
                log.warn("tenant: join {s} refused — {s} is not readable with these credentials ({s}): not among the JWT's tenants, or its stream does not exist yet", .{ tenant, route, @errorName(err) });
                return error.JoinRefused;
            };
            info.deinit();
        }
        var list: std.ArrayList([]const u8) = .empty;
        try list.appendSlice(self.aa(), self.tenants);
        try list.append(self.aa(), try self.aa().dupe(u8, tenant));
        std.mem.sort([]const u8, list.items, {}, lessStr);
        self.tenants = list.items;
        self.tenant_missing = false;
        self.tenant = self.tenants[0];
        try self.syncJoinedTenant();
        log.info("tenant: joined {s} ({d} membership(s))", .{ tenant, self.tenants.len });
    }

    pub fn syncJoinedTenant(self: *SyncClient) !void {
        self.joint_restored = false;
        try self.refreshRoutes();
        // Tables skipped for want of a tenant get their descriptor applied now; then
        // the unseeded (table, tenant) pairs seed. The tail opens at the next poll.
        try self.syncSchemas();
        self.reseed_pending = false;
        try self.gapAndSeed(null, null);
    }

    /// §10fn: stop following a tenant — its rows leave the local tables, its
    /// watermarks and positions are forgotten, its tail is closed. A rejoin seeds it
    /// afresh. The client's own writes to it that are still in the outbox stay there:
    /// the verdict, not the membership, settles a write.
    pub fn leave(self: *SyncClient, tenant: []const u8) !void {
        var found = false;
        var list: std.ArrayList([]const u8) = .empty;
        for (self.tenants) |t| {
            if (std.mem.eql(u8, t, tenant)) {
                found = true;
            } else try list.append(self.aa(), t);
        }
        if (!found) return;
        self.tenants = list.items;
        self.tenant_missing = self.tenants.len == 0;
        self.tenant = if (self.tenants.len > 0) self.tenants[0] else self.open_tenant;
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const a = qa.allocator();
        const route = try self.routeFor(a, tenant);
        var it = self.states.iterator();
        while (it.next()) |e| {
            const st = e.value_ptr;
            const tc = st.tenant_col orelse continue;
            _ = try self.st.query(a, try std.fmt.allocPrint(a, "DELETE FROM {s} WHERE \"{s}\" = ?", .{ e.key_ptr.*, tc }), &.{.{ .text = tenant }});
            _ = try self.st.query(a, "DELETE FROM _zbz_generations WHERE tbl = ? AND tenant = ?", &.{ .{ .text = e.key_ptr.* }, .{ .text = tenant } });
            var k: usize = 0;
            while (k < st.anchors.items.len) {
                if (std.mem.eql(u8, st.anchors.items[k].stream, route)) {
                    _ = st.anchors.orderedRemove(k);
                } else k += 1;
            }
        }
        try self.refreshRoutes();
        // The stream is nobody's now: close its tail and forget its position.
        var k: usize = 0;
        while (k < self.tails.items.len) {
            if (std.mem.eql(u8, self.tails.items[k].stream, route)) {
                self.tails.items[k].sub.deinit();
                _ = self.tails.orderedRemove(k);
            } else k += 1;
        }
        _ = try self.st.query(a, "DELETE FROM _zbz_stream_seq WHERE stream = ?", &.{.{ .text = route }});
        try self.dropFrontiers(route);
        _ = self.dark.fetchOrderedRemove(route);
        log.info("tenant: left {s} ({d} membership(s) left)", .{ tenant, self.tenants.len });
    }

    /// The membership moved: every tenant-scoped table's routes follow it.
    fn refreshRoutes(self: *SyncClient) !void {
        var it = self.states.iterator();
        while (it.next()) |e| {
            const st = e.value_ptr;
            if (st.tenant_col == null) continue;
            st.routes = if (self.isOnDemand(e.key_ptr.*)) &.{} else try self.routesFor(st.tenant_col);
        }
    }

    pub const FlushReport = struct { sent: usize, settled: usize };

    pub const VerdictCounts = struct {
        accepted: usize = 0,
        stale: usize = 0,
        rejected: usize = 0,
        row_deleted: usize = 0,
        failed: usize = 0,
        /// §10fk: `failed` with reason `rate_limited` — counted here, not as failed.
        rate_limited: usize = 0,
        indeterminate: usize = 0,
        other: usize = 0,
        fn count(self: *VerdictCounts, status: []const u8) void {
            if (std.mem.eql(u8, status, "accepted")) self.accepted += 1 else if (std.mem.eql(u8, status, "stale")) self.stale += 1 else if (std.mem.eql(u8, status, "rejected")) self.rejected += 1 else if (std.mem.eql(u8, status, "row_deleted")) self.row_deleted += 1 else if (std.mem.eql(u8, status, "failed")) self.failed += 1 else if (std.mem.eql(u8, status, "indeterminate")) self.indeterminate += 1 else self.other += 1;
        }
    };

    /// The write side's pump: collect and replay the outbox (§7.1), then wait up to
    /// `wait_ms` for the first verdict and drain what follows.
    pub fn flush(self: *SyncClient, wait_ms: u64) !FlushReport {
        try self.refuseIfRevoked();
        const sent = try self.flushOutbox();
        const settled = try self.drainVerdicts(wait_ms);
        self.drainRebase();
        return .{ .sent = sent, .settled = settled };
    }

    pub fn count(self: *SyncClient, table: []const u8) i64 {
        var qa = std.heap.ArenaAllocator.init(self.a);
        defer qa.deinit();
        const sql = std.fmt.allocPrint(qa.allocator(), "SELECT count(*) FROM {s}", .{table}) catch return -1;
        const rows = self.st.query(qa.allocator(), sql, &.{}) catch return -1;
        return rows[0][0].integer;
    }
};

/// One handle serializes its calls. Reservations precede every network operation;
/// their positive retry_at survives errors and reopening until the row is settled.
fn reserveOutbox(st: *storage.Storage, a: std.mem.Allocator, now_ms: i64) ![]storage.Row {
    var rows: []storage.Row = &.{};
    const Ctx = struct {
        a: std.mem.Allocator,
        now: i64,
        rows: *[]storage.Row,
        fn apply(cx: @This(), db: *storage.Storage) !void {
            cx.rows.* = try reserveOutboxLocked(db, cx.a, cx.now);
        }
    };
    try st.transaction(Ctx{ .a = a, .now = now_ms, .rows = &rows }, Ctx.apply);
    return rows;
}

fn reserveOutboxLocked(st: *storage.Storage, a: std.mem.Allocator, now_ms: i64) ![]storage.Row {
    const active = try st.query(a, "SELECT count(*) FROM _zebridge_outbox WHERE retry_at > 0", &.{});
    const used: usize = @intCast(active[0][0].integer);
    const slots = outbox_window - @min(outbox_window, used);
    if (slots > 0) {
        _ = try st.query(a, "UPDATE _zebridge_outbox SET retry_at = 1 WHERE msg_id IN (SELECT msg_id FROM _zebridge_outbox WHERE retry_at = 0 ORDER BY attempts, created_at, msg_id LIMIT ?)", &.{.{ .integer = @intCast(slots) }});
    }
    // A backwards wall-clock adjustment cannot park a reservation indefinitely.
    _ = try st.query(a, "UPDATE _zebridge_outbox SET retry_at = ? WHERE retry_at > ?", &.{ .{ .integer = now_ms + 61_000 }, .{ .integer = now_ms + 61_000 } });
    // In the order they were made: a reconnection makes them all due at once, and a write sent before
    // the one it names waits in PostgreSQL, released one at a time. All of them fit in one pass.
    return try st.query(a, "SELECT msg_id, subject, payload, tbl, row_id, before, published, attempts FROM _zebridge_outbox WHERE retry_at > 0 AND retry_at <= ? ORDER BY retry_at, created_at, msg_id LIMIT " ++ outbox_window_text, &.{.{ .integer = now_ms }});
}

/// One required string from grammar.json, by path. The error names the key, because
/// "which name did the file forget" is the whole diagnostic.
fn grammarString(root: Value, path: []const []const u8) ![]const u8 {
    var cur = root;
    for (path) |key| {
        if (cur != .object) return grammarMissing(path);
        cur = cur.object.get(key) orelse return grammarMissing(path);
    }
    if (cur != .string or cur.string.len == 0) return grammarMissing(path);
    return cur.string;
}

fn grammarMissing(path: []const []const u8) error{GrammarKeyMissing} {
    // Not under test: the grammar test provokes this on purpose, and the build
    // runner reports any stderr from a test step as a failed command.
    if (!@import("builtin").is_test) {
        var buf: [256]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        for (path, 0..) |k, i| w.print("{s}{s}", .{ if (i > 0) "." else "", k }) catch break;
        log.err("grammar.json: required key missing or not a string: {s}", .{w.buffered()});
    }
    return error.GrammarKeyMissing;
}

/// `_zbz_inbox` — held child-before-parent events, durable (CLIENTS.md, §10de finding 1).
/// Same shape as the TS client's `_zebridge_inbox`; standalone on `Storage` so a test
/// needs no NATS and no client.
/// §10dg: the shape this replica BUILT each table with (core.keyShape/typeShape) —
/// the record a re-key or a re-type is detected against.
pub fn ensureShape(st: *storage.Storage) !void {
    try execDdl(st, "CREATE TABLE IF NOT EXISTS _zbz_shape (tbl TEXT PRIMARY KEY, key_shape TEXT NOT NULL, type_shape TEXT NOT NULL)");
}

pub fn ensureInbox(st: *storage.Storage) !void {
    try execDdl(st, "CREATE TABLE IF NOT EXISTS _zbz_inbox (id INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, lsn INTEGER NOT NULL, ev TEXT NOT NULL, reason TEXT NOT NULL, held_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0)");
    try execDdl(st, "CREATE INDEX IF NOT EXISTS _zbz_inbox_tbl ON _zbz_inbox (tbl, lsn)");
}

/// §10fd: the bookkeeping tables' DDL is written for SQLite; on PostgreSQL the
/// autoincrement key is a BIGSERIAL and every INTEGER a BIGINT (an LSN as a number
/// does not fit int4).
pub fn execDdl(st: *storage.Storage, sql: []const u8) !void {
    if (st.engine == .sqlite) return st.execSimple(sql);
    const a = std.heap.c_allocator;
    if (st.engine == .duckdb) {
        // §10fl: no serial — a sequence, created first when the inbox needs one.
        if (std.mem.find(u8, sql, "INTEGER PRIMARY KEY AUTOINCREMENT") != null) try st.execSimple("CREATE SEQUENCE IF NOT EXISTS _zbz_inbox_seq");
        const d1 = try std.mem.replaceOwned(u8, a, sql, "INTEGER PRIMARY KEY AUTOINCREMENT", "BIGINT PRIMARY KEY DEFAULT nextval('_zbz_inbox_seq')");
        defer a.free(d1);
        const d2 = try std.mem.replaceOwned(u8, a, d1, " INTEGER", " BIGINT");
        defer a.free(d2);
        return st.execSimple(d2);
    }
    const s1 = try std.mem.replaceOwned(u8, a, sql, "INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY");
    defer a.free(s1);
    const s2 = try std.mem.replaceOwned(u8, a, s1, " INTEGER", " BIGINT");
    defer a.free(s2);
    return st.execSimple(s2);
}

/// Capture every route's tail before persisting any reconciliation completion state.
fn reconciliationTargets(a: std.mem.Allocator, routes: []const u8, reader: anytype) ![]const u8 {
    var targets: std.ArrayList(u8) = .empty;
    var it = std.mem.splitScalar(u8, routes, ',');
    while (it.next()) |route| {
        if (route.len == 0) continue;
        const last = try reader.last(route);
        if (targets.items.len > 0) try targets.append(a, ',');
        try targets.appendSlice(a, try std.fmt.allocPrint(a, "{s}:{d}", .{ route, last }));
    }
    if (targets.items.len == 0) return error.ReconciliationRouteUnavailable;
    return targets.items;
}

test "reconciliation targets: a failed route never yields a partial completion proof" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const Reader = struct {
        fail: bool,
        fn last(r: @This(), route: []const u8) !u64 {
            if (std.mem.eql(u8, route, "CDC_b")) {
                if (r.fail) return error.Timeout;
                return 12;
            }
            return 0; // a verified empty stream is a real target too
        }
    };
    try std.testing.expectError(error.Timeout, reconciliationTargets(arena.allocator(), "CDC_a,CDC_b", Reader{ .fail = true }));
    try std.testing.expectError(error.ReconciliationRouteUnavailable, reconciliationTargets(arena.allocator(), "", Reader{ .fail = false }));
    try std.testing.expectEqualStrings("CDC_a:0,CDC_b:12", try reconciliationTargets(arena.allocator(), "CDC_a,CDC_b", Reader{ .fail = false }));
}

test "duckdbType: PostgreSQL's spellings as DuckDB's (§10fl)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("BLOB", try SyncClient.duckdbType(a, "bytea"));
    try std.testing.expectEqualStrings("BLOB", try SyncClient.duckdbType(a, "geometry(Point,4326)"));
    try std.testing.expectEqualStrings("FLOAT[3]", try SyncClient.duckdbType(a, "vector(3)"));
    try std.testing.expectEqualStrings("JSON", try SyncClient.duckdbType(a, "jsonb"));
    try std.testing.expectEqualStrings("DECIMAL(12,4)", try SyncClient.duckdbType(a, "numeric(12,4)"));
    try std.testing.expectEqualStrings("DECIMAL(38,10)", try SyncClient.duckdbType(a, "numeric"));
    try std.testing.expectEqualStrings("BIT", try SyncClient.duckdbType(a, "bit(8)"));
    try std.testing.expectEqualStrings("text[]", try SyncClient.duckdbType(a, "text[]"));
    try std.testing.expectEqualStrings("timestamp with time zone", try SyncClient.duckdbType(a, "timestamp with time zone"));
}

/// §10fd: a JSON array text (the wire's array form, §10ey) as PostgreSQL's array
/// literal; anything that is not one is returned as it came.
fn jsonArrayToLiteral(a: std.mem.Allocator, text: []const u8) ![]const u8 {
    if (text.len == 0 or text[0] != '[') return text;
    const parsed = std.json.parseFromSliceLeaky(Value, a, text, .{}) catch return text;
    if (parsed != .array) return text;
    return core.pgArrayLiteral(a, parsed.array);
}

/// Drop every held event of `table` whose key equals the deleted row's (§10dg).
pub fn pruneInboxKey(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, pk: []const []const u8, data: Value) !void {
    if (pk.len == 0 or data != .object) return;
    const rows = try st.query(a, "SELECT id, ev FROM _zbz_inbox WHERE tbl = ?", &.{.{ .text = table }});
    for (rows) |r| {
        const ev = std.json.parseFromSliceLeaky(Value, a, r[1].text, .{}) catch continue;
        const d = if (ev == .object) (ev.object.get("data") orelse continue) else continue;
        if (d != .object) continue;
        var same = true;
        for (pk) |col| {
            const x = data.object.get(col) orelse {
                same = false;
                break;
            };
            const y = d.object.get(col) orelse {
                same = false;
                break;
            };
            if (!valueEql(x, y)) {
                same = false;
                break;
            }
        }
        if (same) {
            _ = try st.query(a, "DELETE FROM _zbz_inbox WHERE id = ?", &.{r[0]});
            log.info("{s}: a held event for a row deleted upstream was discarded", .{table});
        }
    }
}

fn valueEql(x: Value, y: Value) bool {
    return switch (x) {
        .string => |s| y == .string and std.mem.eql(u8, s, y.string),
        .integer => |i| y == .integer and y.integer == i,
        .bool => |b| y == .bool and y.bool == b,
        else => false,
    };
}

pub fn holdEvent(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, ev: Value, reason: []const u8) !void {
    const lsn: i64 = if (ev == .object) (if (ev.object.get("lsn")) |v| (if (v == .integer) v.integer else 0) else 0) else 0;
    const json = try core.valueToString(a, ev);
    _ = try st.query(a, "INSERT INTO _zbz_inbox (tbl, lsn, ev, reason, held_at) VALUES (?, ?, ?, ?, ?)", &.{
        .{ .text = table }, .{ .integer = lsn }, .{ .text = json }, .{ .text = reason }, .{ .integer = nowMillis() },
    });
}

pub fn pruneInboxSeeded(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, watermark_lsn: i64) !void {
    _ = try st.query(a, "DELETE FROM _zbz_inbox WHERE tbl = ? AND lsn <= ?", &.{ .{ .text = table }, .{ .integer = watermark_lsn } });
}

pub fn pruneInboxDropped(st: *storage.Storage, a: std.mem.Allocator, table: []const u8) !void {
    const q = try st.query(a, "SELECT count(*) FROM _zbz_inbox WHERE tbl = ?", &.{.{ .text = table }});
    const k: i64 = if (q.len > 0 and q[0][0] == .integer) q[0][0].integer else 0;
    if (k > 0) log.warn("{s}: discarding {d} held event(s) — the table was dropped upstream", .{ table, k });
    _ = try st.query(a, "DELETE FROM _zbz_inbox WHERE tbl = ?", &.{.{ .text = table }});
}

/// Queued writes for a dropped or re-keyed table can never apply: the server would
/// answer `row_deleted` at best, and at worst land on an unrelated table that later
/// reuses the name. Discard them LOUDLY — a silent queue draining into a void is
/// exactly what an outbox exists to prevent. The TS client's `discardOutbox`; this
/// is the libzb half, which was missing (§10hs).
/// A table dropped, emptied or re-keyed: its unstamped (legacy) queued writes are discarded as
/// before; its stamped ones stay for the bridge to settle (a predecessor named by another
/// table's `after` must get a durable verdict), marked as another incarnation's so they never
/// touch the local rows (twin: zb-client-ts `discardOutbox`).
pub fn discardOutbox(st: *storage.Storage, a: std.mem.Allocator, table: []const u8, why: []const u8) !void {
    const q = try st.query(a, "SELECT count(*), sum(CASE WHEN incarnation IS NULL THEN 1 ELSE 0 END) FROM _zebridge_outbox WHERE tbl = ?", &.{.{ .text = table }});
    const k: i64 = if (q.len > 0 and q[0][0] == .integer) q[0][0].integer else 0;
    if (k == 0) return;
    const legacy: i64 = if (q[0][1] == .integer) q[0][1].integer else 0;
    _ = try st.query(a, "DELETE FROM _zebridge_outbox WHERE tbl = ? AND incarnation IS NULL", &.{.{ .text = table }});
    _ = try st.query(a, "UPDATE _zebridge_outbox SET other_incarnation = 1 WHERE tbl = ? AND incarnation IS NOT NULL", &.{.{ .text = table }});
    if (legacy > 0) log.info("{s}: {d} queued write(s) discarded — the table was {s} — surface this to the user", .{ table, legacy, why });
    if (k - legacy > 0) log.info("{s}: {d} stamped write(s) kept for the bridge to settle — the table was {s}", .{ table, k - legacy, why });
}

/// The scope's stamp, in the anchor's own transaction: the incarnation of the rows just seeded.
/// Writes queued against another incarnation are marked so: settled by the bridge, never
/// replayed or undone over these rows (twin: zb-client-ts `installStamp`).
fn installStamp(s: *storage.Storage, a: std.mem.Allocator, table: storage.Value, tenant: storage.Value, n: i64) !void {
    _ = try s.query(a, "INSERT INTO _zbz_stamp (tbl, tenant, incarnation) VALUES (?, ?, ?) ON CONFLICT(tbl, tenant) DO UPDATE SET incarnation = excluded.incarnation", &.{ table, tenant, .{ .integer = n } });
    _ = try s.query(a, "UPDATE _zebridge_outbox SET other_incarnation = 1 WHERE tbl = ? AND tenant = ? AND incarnation IS NOT NULL AND incarnation <> ?", &.{ table, tenant, .{ .integer = n } });
}

/// The words of a refused edit, the same as zb-client-ts's `refusalWords`.
fn refusalWords(a: std.mem.Allocator, table: []const u8, why: []const u8) ![]const u8 {
    if (std.mem.eql(u8, why, "TableNotWritable")) return std.fmt.allocPrint(a, "'{s}' does not accept writes (TableNotWritable)", .{table});
    if (std.mem.eql(u8, why, "IncarnationUnknown")) return std.fmt.allocPrint(a, "the bridge withholds writes on '{s}': its incarnation is unknown (IncarnationUnknown)", .{table});
    if (std.mem.eql(u8, why, "ReplacementIncomplete")) return std.fmt.allocPrint(a, "'{s}' is being replaced; edit it once its new rows are in (ReplacementIncomplete)", .{table});
    return why;
}

fn refusalError(why: []const u8) error{ TableNotWritable, IncarnationUnknown, ReplacementIncomplete } {
    if (std.mem.eql(u8, why, "TableNotWritable")) return error.TableNotWritable;
    if (std.mem.eql(u8, why, "ReplacementIncomplete")) return error.ReplacementIncomplete;
    return error.IncarnationUnknown;
}

test "measurement: isolated replay counts committed outcomes and excludes events past the target" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Only the storage/apply fields are used: no NATS connection or acknowledgments.
    var client: SyncClient = undefined;
    client.ledger_keys = .{};
    client.ledger_active = false;
    client.baseline_active = false;
    client.confirmed = .{};
    client.a = a;
    client.st = try storage.Storage.open(":memory:");
    defer client.st.close();
    client.states = .empty;
    client.rebase = .empty;
    client.gated = 0;
    try client.st.execSimple("CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    try client.st.execSimple("CREATE TABLE _zbz_stream_seq (stream TEXT PRIMARY KEY, last_seq INTEGER, last_id TEXT)");
    try ensureInbox(&client.st);
    const state: TableState = .{ .pk = &.{"id"}, .cols = &.{ "id", "value" }, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{"CDC_acme"} };
    try client.states.put(a, "item", state);
    var seeded = state;
    try seeded.anchors.append(a, .{ .stream = "CDC_acme", .seq = 5, .lsn = 0 });
    try client.states.put(a, "seeded", seeded);
    const first = (try std.json.parseFromSlice(Value, a,
        \\[{"table":"item","operation":"INSERT","data":{"id":1,"value":"ok"}},
        \\ {"table":"item","operation":"INSERT","data":{"id":2,"new_column":"wait"}},
        \\ {"table":"item","operation":"INSERT","data":{"id":3,"value":null}},
        \\ {"table":"seeded","operation":"INSERT","data":{"id":4,"value":"gated"}}]
    , .{})).value;
    const later = (try std.json.parseFromSlice(Value, a,
        \\{"table":"item","operation":"INSERT","data":{"id":6,"value":"live"}}
    , .{})).value;
    var raw: [2]@import("nats").Message = undefined;
    raw[0].data = try encodeMsgpack(a, first);
    raw[1].data = try encodeMsgpack(a, later);
    for (&raw) |*r| r.headers = .{}; // the apply reads the position's Nats-Msg-Id
    var messages = [_]@import("nats").JetStreamMessage{
        .{ .msg = &raw[0], .nc = undefined, .metadata = .{ .stream = "CDC_acme", .sequence = .{ .stream = 5 } } },
        .{ .msg = &raw[1], .nc = undefined, .metadata = .{ .stream = "CDC_acme", .sequence = .{ .stream = 6 } } },
    };
    var target: MeasureTarget = .{ .target = 5 };
    var counts: MeasureCounts = .{};
    var position: u64 = 0;
    var offered: usize = 0;
    try client.applyBatchIsolated(null, "CDC_acme", &.{ &messages[0], &messages[1] }, &position, null, &offered, &target, &counts);
    try std.testing.expectEqualDeep(MeasureCounts{ .messages = 1, .bytes = raw[0].data.len, .events = 4, .applied = 1, .gated = 1, .held = 1, .failed = 1 }, counts);
    try std.testing.expectEqual(@as(u64, 6), position);
    const rows = try client.st.query(a, "SELECT id FROM item ORDER BY id", &.{});
    try std.testing.expectEqual(@as(usize, 2), rows.len);
    try std.testing.expectEqual(@as(i64, 6), rows[1][0].integer);
    const held = try client.st.query(a, "SELECT count(*) FROM _zbz_inbox", &.{});
    try std.testing.expectEqual(@as(i64, 1), held[0][0].integer);
}

/// A client with storage and routes only, for the frontier tests: no NATS, no tails.
fn frontierClient(a: std.mem.Allocator) !SyncClient {
    var client: SyncClient = undefined;
    client.ledger_keys = .{};
    client.ledger_active = false;
    client.baseline_active = false;
    client.confirmed = .{};
    client.a = a;
    client.arena = std.heap.ArenaAllocator.init(a);
    client.st = try storage.Storage.open(":memory:");
    client.states = .empty;
    client.rebase = .empty;
    client.gated = 0;
    client.frontier_gated = 0;
    client.frontier_parked = .empty;
    client.joint_parked = .empty;
    client.joint_restored = false;
    client.opts.ondemand = &.{};
    client.followed = &.{};
    client.tenants = &.{"acme"};
    client.open_tenant = "_default";
    client.open_tenants = &.{"_default"};
    client.cdc_public = "CDC_PUBLIC";
    client.cdc_prefix = "CDC_";
    try client.st.execSimple("CREATE TABLE _zbz_stream_seq (stream TEXT PRIMARY KEY, last_seq INTEGER NOT NULL, created TEXT, last_id TEXT)");
    try client.ensureGenerations();
    return client;
}

fn tenantState(routes: []const []const u8, shared: ?[]const u8) TableState {
    return .{ .pk = &.{"id"}, .cols = &.{ "id", "value" }, .version_col = null, .tenant_col = "tenant_id", .tombstone_col = null, .routes = routes, .shared_route = shared };
}

test "applied frontier: a table that already holds the events skips them, one that does not applies them" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    // No version column on either: nothing but the frontier stands between a replayed
    // older image and the newer row it would overwrite.
    try client.st.execSimple("CREATE TABLE held (id INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    try client.st.execSimple("CREATE TABLE fenced (id INTEGER PRIMARY KEY, value TEXT NOT NULL)");
    try client.st.execSimple("INSERT INTO held VALUES (1, 'newer')");
    try client.st.execSimple("INSERT INTO fenced VALUES (1, 'newer')");
    try ensureInbox(&client.st);
    var held_state: TableState = .{ .pk = &.{"id"}, .cols = &.{ "id", "value" }, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{"CDC_acme"} };
    try held_state.frontiers.append(a, .{ .stream = "CDC_acme", .seq = 10 });
    // A frontier on ANOTHER route says nothing about this one.
    try held_state.frontiers.append(a, .{ .stream = "CDC_PUBLIC", .seq = 1000 });
    try client.states.put(a, "held", held_state);
    try client.states.put(a, "fenced", .{ .pk = &.{"id"}, .cols = &.{ "id", "value" }, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{"CDC_acme"} });
    // The stream replays from a rewound cursor: seq 9 and 10 carry an OLDER image of row 1,
    // seq 11 a newer one. `held` stood at 10 when the rewind began.
    const evs = [_][]const u8{
        \\{"table":"held","operation":"INSERT","data":{"id":1,"value":"older-9"}}
        ,
        \\{"table":"fenced","operation":"INSERT","data":{"id":1,"value":"older-9"}}
        ,
        \\{"table":"held","operation":"INSERT","data":{"id":1,"value":"older-10"}}
        ,
        \\{"table":"held","operation":"INSERT","data":{"id":1,"value":"live-11"}}
    };
    const seqs = [_]u64{ 9, 9, 10, 11 };
    var raw: [4]@import("nats").Message = undefined;
    var messages: [4]@import("nats").JetStreamMessage = undefined;
    var ptrs: [4]*@import("nats").JetStreamMessage = undefined;
    for (evs, 0..) |e, i| {
        raw[i].data = try encodeMsgpack(a, (try std.json.parseFromSlice(Value, a, e, .{})).value);
        raw[i].headers = .{}; // the apply reads the position's Nats-Msg-Id
        messages[i] = .{ .msg = &raw[i], .nc = undefined, .metadata = .{ .stream = "CDC_acme", .sequence = .{ .stream = seqs[i] } } };
        ptrs[i] = &messages[i];
    }
    var target: MeasureTarget = .{ .target = 1000 };
    var counts: MeasureCounts = .{};
    var position: u64 = 0;
    var offered: usize = 0;
    // The first three: the replay of the window the frontier covers.
    try client.applyBatchIsolated(null, "CDC_acme", ptrs[0..3], &position, null, &offered, &target, &counts);
    const held_rows = try client.st.query(a, "SELECT value FROM held", &.{});
    try std.testing.expectEqualStrings("newer", held_rows[0][0].text); // untouched: both replayed images skipped
    const fenced_rows = try client.st.query(a, "SELECT value FROM fenced", &.{});
    try std.testing.expectEqualStrings("older-9", fenced_rows[0][0].text); // the fenced table replays: no frontier
    try std.testing.expectEqual(@as(usize, 2), client.frontier_gated);
    // Past the frontier the table follows again.
    var counts2: MeasureCounts = .{};
    try client.applyBatchIsolated(null, "CDC_acme", ptrs[3..4], &position, null, &offered, &target, &counts2);
    const after = try client.st.query(a, "SELECT value FROM held", &.{});
    try std.testing.expectEqualStrings("live-11", after[0][0].text);
    try std.testing.expectEqual(@as(usize, 2), client.frontier_gated);
}

test "applied frontier: only the identity it was taken on counts, it survives a reopen, and the position spends it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    try client.states.put(a, "a", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.states.put(a, "b", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.st.execSimple("INSERT INTO _zbz_stream_seq (stream, last_seq, created) VALUES ('CDC_acme', 300, 'inc-2'), ('CDC_PUBLIC', 40, 'pub-1')");
    // a: taken on the stream's current identity (kept). b: on a previous one (dead).
    try client.st.execSimple("INSERT INTO _zbz_frontier VALUES ('a', 'CDC_acme', 'inc-2', 500), ('a', 'CDC_PUBLIC', 'pub-1', 90), ('b', 'CDC_acme', 'inc-1', 500)");
    try client.loadFrontiers(a, "a");
    try client.loadFrontiers(a, "b");
    try std.testing.expectEqual(@as(usize, 2), client.states.getPtr("a").?.frontiers.items.len);
    try std.testing.expectEqual(@as(usize, 0), client.states.getPtr("b").?.frontiers.items.len);
    const dead = try client.st.query(a, "SELECT count(*) FROM _zbz_frontier WHERE tbl = 'b'", &.{});
    try std.testing.expectEqual(@as(i64, 0), dead[0][0].integer); // deleted, not just ignored
    // The position moves, still below the frontier: it stays. Past it: spent, in memory and on disk.
    try client.persistSeq("CDC_acme", 499);
    try std.testing.expectEqual(@as(usize, 2), client.states.getPtr("a").?.frontiers.items.len);
    try client.persistSeq("CDC_acme", 500);
    try std.testing.expectEqual(@as(usize, 1), client.states.getPtr("a").?.frontiers.items.len);
    try std.testing.expectEqualStrings("CDC_PUBLIC", client.states.getPtr("a").?.frontiers.items[0].stream);
    const left = try client.st.query(a, "SELECT stream FROM _zbz_frontier ORDER BY stream", &.{});
    try std.testing.expectEqual(@as(usize, 1), left.len);
    try std.testing.expectEqualStrings("CDC_PUBLIC", left[0][0].text);
    // A stream that restarts or is recreated: nothing taken on it means anything now.
    try client.dropFrontiers("CDC_PUBLIC");
    try std.testing.expectEqual(@as(usize, 0), client.states.getPtr("a").?.frontiers.items.len);
    const none = try client.st.query(a, "SELECT count(*) FROM _zbz_frontier", &.{});
    try std.testing.expectEqual(@as(i64, 0), none[0][0].integer);
}

test "applied frontier: a failed read fails closed, and a parked route stays parked until the frontiers read back" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    try client.states.put(a, "a", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.st.execSimple("INSERT INTO _zbz_stream_seq (stream, last_seq, created) VALUES ('CDC_acme', 300, 'inc-1')");
    try client.st.execSimple("INSERT INTO _zbz_frontier VALUES ('a', 'CDC_acme', 'inc-1', 500)");
    try client.loadFrontiers(a, "a");
    try std.testing.expectEqual(@as(usize, 1), client.states.getPtr("a").?.frontiers.items.len);
    // The read fails: an error, and memory keeps the frontier — never "no frontier".
    try client.st.execSimple("ALTER TABLE _zbz_frontier RENAME TO _zbz_frontier_away");
    if (client.loadFrontiers(a, "a")) |_| return error.TestExpectedAnError else |_| {}
    try std.testing.expectEqual(@as(usize, 1), client.states.getPtr("a").?.frontiers.items.len);
    // A route a committed PREPARE left parked opens no tail, and stays parked while they cannot be read.
    try client.frontier_parked.put(a, "CDC_acme", {});
    try std.testing.expectError(error.FrontiersParked, client.tailFor("CDC_acme"));
    client.restoreParked();
    try std.testing.expectEqual(@as(usize, 1), client.frontier_parked.count());
    // Readable again: released, and the frontier is the replica's.
    try client.st.execSimple("ALTER TABLE _zbz_frontier_away RENAME TO _zbz_frontier");
    client.restoreParked();
    try std.testing.expectEqual(@as(usize, 0), client.frontier_parked.count());
    try std.testing.expectEqual(@as(usize, 1), client.states.getPtr("a").?.frontiers.items.len);
    // Dropping fails closed too: the rows go first, and an error leaves memory as it was.
    try client.st.execSimple("ALTER TABLE _zbz_frontier RENAME TO _zbz_frontier_away");
    if (client.dropFrontiers("CDC_acme")) |_| return error.TestExpectedAnError else |_| {}
    try std.testing.expectEqual(@as(usize, 1), client.states.getPtr("a").?.frontiers.items.len);
}

test "isoMs reads the producer's UTC timestamps" {
    try std.testing.expectEqual(@as(?i64, 1_761_462_010_000), SyncClient.isoMs("2025-10-26 07:00:10+00"));
    try std.testing.expectEqual(@as(?i64, 1_761_462_010_123), SyncClient.isoMs("2025-10-26T07:00:10.123456Z"));
    try std.testing.expectEqual(@as(?i64, 0), SyncClient.isoMs("1970-01-01 00:00:00+00"));
    try std.testing.expectEqual(@as(?i64, 951_782_400_000), SyncClient.isoMs("2000-02-29 00:00:00+00")); // a leap day
    try std.testing.expectEqual(@as(?i64, null), SyncClient.isoMs(""));
    try std.testing.expectEqual(@as(?i64, null), SyncClient.isoMs("not a timestamp at all"));
}

test "fence scope: other tables stay untouched when their coverage is known, and the rest are candidates for the joint fence" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    try client.states.put(a, "orders", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.states.put(a, "items", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.states.put(a, "memo", .{ .pk = &.{"id"}, .cols = &.{"id"}, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{"CDC_PUBLIC"} });
    client.followed = &.{ "orders", "items", "memo" };
    // Nothing is seeded: the other tables' coverage is unknown, so none can stay untouched. They are not refused here: they
    // come back as candidates for the joint fence (`resolveJoiners` asks the hub whether each can be replaced with this
    // one, and refuses in the old words if one cannot).
    var sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_acme"});
    try std.testing.expect(sc.refused == null);
    try std.testing.expectEqual(@as(usize, 0), sc.untouched.len);
    try std.testing.expectEqual(@as(usize, 1), sc.unseeded.len);
    try std.testing.expectEqualStrings("items", sc.unseeded[0].table);
    try std.testing.expectEqualStrings("acme", sc.unseeded[0].tenant);
    // Seeded: the own route's other table is untouched. A public table rides CDC_PUBLIC only.
    try client.st.execSimple("INSERT INTO _zbz_generations (tbl, tenant, watermark, seed_epoch) VALUES ('items', 'acme', 'w', 0), ('memo', '_default', 'w', 0)");
    sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_acme"});
    try std.testing.expect(sc.refused == null);
    try std.testing.expectEqual(@as(usize, 1), sc.untouched.len);
    try std.testing.expectEqual(@as(usize, 0), sc.unseeded.len);
    try std.testing.expectEqualStrings("items", sc.untouched[0].table);
    try std.testing.expectEqualStrings("CDC_acme", sc.untouched[0].stream);
    // The shared route carries every table's open-tenant rows: items AND memo.
    sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_PUBLIC"});
    try std.testing.expect(sc.refused == null);
    try std.testing.expectEqual(@as(usize, 2), sc.untouched.len);
    // A table alone on its streams has nothing to leave untouched.
    client.followed = &.{"orders"};
    sc = try client.fenceScope(a, "orders", "acme", &.{ "CDC_acme", "CDC_PUBLIC" });
    try std.testing.expect(sc.refused == null);
    try std.testing.expectEqual(@as(usize, 0), sc.untouched.len);
    // Another tenant of the SAME table shares the open-tenant rows the fence replaces.
    client.followed = &.{"orders"};
    client.tenants = &.{ "acme", "globex" };
    sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_PUBLIC"});
    try std.testing.expect(sc.refused != null);
    try std.testing.expect(std.mem.indexOf(u8, sc.refused.?, "another tenant of orders") != null);
    // …but not on a route only the fenced tenant rides.
    sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_acme"});
    try std.testing.expect(sc.refused == null);
    // An on-demand table rides no tail and does not count.
    client.tenants = &.{"acme"};
    client.followed = &.{ "orders", "items" };
    client.opts.ondemand = &.{"items"};
    sc = try client.fenceScope(a, "orders", "acme", &.{"CDC_acme"});
    try std.testing.expectEqual(@as(usize, 0), sc.untouched.len);
}

test "inbox: a held event survives closing the database, and a seed past it prunes it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa_ = arena.allocator();
    const path = "/tmp/zb-inbox-test.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    const ev = (try std.json.parseFromSlice(Value, aa_,
        \\{"table":"child","operation":"INSERT","lsn":10,"data":{"uid":"c1","parent_id":"p1"}}
    , .{})).value;
    {
        var st = try storage.Storage.open(path);
        defer st.close();
        try ensureInbox(&st);
        try holdEvent(&st, aa_, "child", ev, "missing-parent");
    }
    // The host died here. A fresh open still holds the row.
    var st = try storage.Storage.open(path);
    defer st.close();
    try ensureInbox(&st);
    var rows = try st.query(aa_, "SELECT tbl, lsn, reason FROM _zbz_inbox", &.{});
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("child", rows[0][0].text);
    try std.testing.expectEqual(@as(i64, 10), rows[0][1].integer);
    // A chain seeded short of it leaves it; one seeded past it supersedes it.
    try pruneInboxSeeded(&st, aa_, "child", 9);
    rows = try st.query(aa_, "SELECT id FROM _zbz_inbox", &.{});
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try pruneInboxSeeded(&st, aa_, "child", 10);
    rows = try st.query(aa_, "SELECT id FROM _zbz_inbox", &.{});
    try std.testing.expectEqual(@as(usize, 0), rows.len);
    // Dropped upstream: discarded.
    try holdEvent(&st, aa_, "child", ev, "missing-parent");
    try pruneInboxDropped(&st, aa_, "child");
    rows = try st.query(aa_, "SELECT id FROM _zbz_inbox", &.{});
    try std.testing.expectEqual(@as(usize, 0), rows.len);
}

test "spliceTransport: the answer keeps its shape, whatever it is" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // An ordinary answer: the marker goes first, the body follows intact.
    const got = try SyncClient.spliceTransport(a, "{\"count\":3}", "inline", 11, 7, 0);
    try std.testing.expectEqualStrings("{\"zb_transport\":{\"via\":\"inline\",\"bytes\":11,\"wire_ms\":7,\"fetch_ms\":0},\"count\":3}", got);
    // It must still parse, and both halves must be readable.
    const v = (try std.json.parseFromSlice(Value, a, got, .{})).value;
    try std.testing.expectEqual(@as(i64, 3), v.object.get("count").?.integer);
    try std.testing.expectEqualStrings("inline", v.object.get("zb_transport").?.object.get("via").?.string);
    // An empty object takes no comma.
    const e = try SyncClient.spliceTransport(a, "{}", "object", 900, 1, 24);
    try std.testing.expectEqualStrings("{\"zb_transport\":{\"via\":\"object\",\"bytes\":900,\"wire_ms\":1,\"fetch_ms\":24}}", e);
    _ = try std.json.parseFromSlice(Value, a, e, .{});
    // `{ }` — whitespace before the brace is still empty.
    const w = try SyncClient.spliceTransport(a, "{  }", "inline", 4, 0, 0);
    _ = try std.json.parseFromSlice(Value, a, w, .{});
    // Not an object: a service may answer with anything, and it travels UNCHANGED.
    try std.testing.expectEqualStrings("[1,2]", try SyncClient.spliceTransport(a, "[1,2]", "inline", 5, 0, 0));
    try std.testing.expectEqualStrings("\"hi\"", try SyncClient.spliceTransport(a, "\"hi\"", "inline", 4, 0, 0));
    try std.testing.expectEqualStrings("", try SyncClient.spliceTransport(a, "", "inline", 0, 0, 0));
}

test "outbox: a dropped or re-keyed table takes its queued writes with it" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa_ = arena.allocator();
    const path = "/tmp/zb-outbox-drop-test.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var st = try storage.Storage.open(path);
    defer st.close();
    try execDdl(&st,
        \\CREATE TABLE IF NOT EXISTS _zebridge_outbox (
        \\  msg_id TEXT PRIMARY KEY, subject TEXT NOT NULL, payload TEXT NOT NULL,
        \\  tbl TEXT NOT NULL, row_id TEXT NOT NULL, before TEXT,
        \\  created_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
        \\  incarnation INTEGER, other_incarnation INTEGER DEFAULT 0
        \\)
    );
    const ins = "INSERT INTO _zebridge_outbox (msg_id, subject, payload, tbl, row_id, created_at) VALUES (?, 'sub', '{}', ?, 'r1', 1)";
    _ = try st.query(aa_, ins, &.{ .{ .text = "m1" }, .{ .text = "gone" } });
    _ = try st.query(aa_, ins, &.{ .{ .text = "m2" }, .{ .text = "gone" } });
    _ = try st.query(aa_, ins, &.{ .{ .text = "m3" }, .{ .text = "stays" } });
    // The dropped table's writes go; another table's are untouched — a discard is
    // scoped to one table, never a queue-wide flush.
    try discardOutbox(&st, aa_, "gone", "dropped");
    const rows = try st.query(aa_, "SELECT msg_id, tbl FROM _zebridge_outbox", &.{});
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("stays", rows[0][1].text);
    // Idempotent: a second drop of the same table is silent, not an error.
    try discardOutbox(&st, aa_, "gone", "dropped");
    // A client that never wrote has no outbox at all; the caller's `catch {}` covers
    // it, and the function itself must not pretend the table exists.
    try execDdl(&st, "DROP TABLE _zebridge_outbox");
    try std.testing.expectError(error.StepFailed, discardOutbox(&st, aa_, "gone", "dropped"));
}

fn undoTestClient(a: std.mem.Allocator, path: [:0]const u8) !SyncClient {
    return undoTestClientOn(a, try storage.Storage.open(path));
}

fn undoTestClientOn(a: std.mem.Allocator, st: storage.Storage) !SyncClient {
    var client: SyncClient = undefined;
    client.ledger_keys = .{};
    client.ledger_active = false;
    client.baseline_active = false;
    client.a = a;
    client.st = st;
    client.states = .empty;
    client.outbox_ready = false;
    client.confirmed = .{};
    client.undo_owed = true;
    client.last_created = 0;
    client.outcomes = .empty; // settleVerdict reports into it
    client.verdict_counts = .{};
    client.rebase = .empty;
    client.seen_floor = ""; // feedFloor reads it once a table has a version column
    try client.ensureOutbox();
    try client.st.execSimple("CREATE TABLE IF NOT EXISTS p (id TEXT PRIMARY KEY, title TEXT)");
    try client.st.execSimple("CREATE TABLE IF NOT EXISTS c (id TEXT PRIMARY KEY, pid TEXT NOT NULL REFERENCES p(id))");
    const base: TableState = .{ .pk = &.{"id"}, .cols = &.{}, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{} };
    var ps = base;
    ps.cols = &.{ "id", "title" };
    var cs = base;
    cs.cols = &.{ "id", "pid" };
    try client.states.put(a, "p", ps);
    try client.states.put(a, "c", cs);
    return client;
}

/// A write as `mutate` leaves it: the before-image read, the optimistic event (key merged into
/// the data) applied, the outbox entry queued with the SPARSE wire data. `msg` names it.
fn undoTestWrite(cl: *SyncClient, a: std.mem.Allocator, msg: []const u8, table: []const u8, op: []const u8, id: []const u8, col: []const u8, val: []const u8) !void {
    const st = cl.states.get(table).?;
    const key = (try std.json.parseFromSlice(Value, a, try std.fmt.allocPrint(a, "{{\"id\":\"{s}\"}}", .{id}), .{})).value;
    const before = try cl.beforeImage(a, table, st, key);
    const authoritative = try cl.beforeIsAuthoritative(a, table, st, id);
    const opt_text = try std.fmt.allocPrint(a, "{{\"operation\":\"{s}\",\"data\":{{\"id\":\"{s}\",\"{s}\":\"{s}\"}}}}", .{ op, id, col, val });
    try cl.applyOptimistic(table, st, (try std.json.parseFromSlice(Value, a, opt_text, .{})).value);
    const payload = try std.fmt.allocPrint(a, "{{\"operation\":\"{s}\",\"key\":{{\"id\":\"{s}\"}},\"data\":{{\"{s}\":\"{s}\"}}}}", .{ op, id, col, val });
    const before_v: storage.Value = if (before) |b| .{ .text = try core.valueToString(a, b) } else .null;
    const created = cl.nextCreated();
    cl.ledger_keys.include(a, table, id);
    cl.ledger_active = true; // as `mutate`: no base copy until CDC brings one
    _ = try cl.st.query(a, "INSERT INTO _zebridge_outbox (msg_id, subject, payload, tbl, row_id, before, created_at, optimistic, authoritative) VALUES (?, 's', ?, ?, ?, ?, ?, ?, ?)", &.{
        .{ .text = msg },        .{ .text = payload },  .{ .text = table },                          .{ .text = id }, before_v,
        .{ .integer = created }, .{ .text = opt_text }, .{ .integer = @intFromBool(authoritative) },
    });
}

fn undoTestTitle(cl: *SyncClient, a: std.mem.Allocator, id: []const u8) !?[]const u8 {
    const r = try cl.st.query(a, "SELECT title FROM p WHERE id = ?", &.{.{ .text = id }});
    return if (r.len == 1 and r[0][0] == .text) r[0][0].text else null;
}

fn undoTestHas(cl: *SyncClient, a: std.mem.Allocator, table: []const u8, id: []const u8) !bool {
    return (try cl.st.query(a, try std.fmt.allocPrint(a, "SELECT 1 FROM {s} WHERE id = ?", .{table}), &.{.{ .text = id }})).len == 1;
}

fn undoTestReject(cl: *SyncClient, a: std.mem.Allocator, msg: []const u8) !void {
    try cl.oweUndo(a, msg, "restore");
    cl.runUndos();
}

test "undo: a refused parent's undo waits for its child's in either order, survives a restart, and spares a row that changed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-undo-test.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);

    // Parent first (dependent_writes.py): the foreign key refuses its undo while the child is
    // here; it stays owed, and the child's undo unblocks it in the same pass.
    try undoTestWrite(&cl, a, "p1", "p", "INSERT", "p1", "title", "refused");
    try undoTestWrite(&cl, a, "r1", "c", "INSERT", "r1", "pid", "p1");
    try undoTestReject(&cl, a, "p1");
    try std.testing.expect(try undoTestHas(&cl, a, "p", "p1"));
    try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
    try std.testing.expectEqual(@as(usize, 1), (try cl.st.query(a, "SELECT 1 FROM _zebridge_outbox", &.{})).len); // r1: still sending
    try undoTestReject(&cl, a, "r1");
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "p1"));
    try std.testing.expect(!try undoTestHas(&cl, a, "c", "r1"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    // Child first: nothing blocks. A duplicate verdict finds no outbox entry and owes nothing.
    try undoTestWrite(&cl, a, "p2", "p", "INSERT", "p2", "title", "refused");
    try undoTestWrite(&cl, a, "r2", "c", "INSERT", "r2", "pid", "p2");
    try undoTestReject(&cl, a, "r2");
    try undoTestReject(&cl, a, "p2");
    try undoTestReject(&cl, a, "p2");
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "p2"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    // A newer value lands before the retry (CDC): the late undo leaves the row alone.
    try undoTestWrite(&cl, a, "p3", "p", "INSERT", "p3", "title", "refused");
    try undoTestWrite(&cl, a, "r3", "c", "INSERT", "r3", "pid", "p3");
    try undoTestReject(&cl, a, "p3");
    _ = try cl.st.query(a, "UPDATE p SET title = 'newer' WHERE id = 'p3'", &.{});
    _ = try cl.st.query(a, "DELETE FROM c WHERE id = 'r3'", &.{});
    _ = try cl.st.query(a, "DELETE FROM _zebridge_outbox WHERE msg_id = 'r3'", &.{});
    cl.runUndos();
    try std.testing.expectEqualStrings("newer", (try undoTestTitle(&cl, a, "p3")).?);
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    // A restart while the undo is owed: it is still owed after reopening, and done once the
    // child is gone.
    try undoTestWrite(&cl, a, "p4", "p", "INSERT", "p4", "title", "refused");
    try undoTestWrite(&cl, a, "r4", "c", "INSERT", "r4", "pid", "p4");
    try undoTestReject(&cl, a, "p4");
    cl.st.close();
    var again = try undoTestClient(a, path);
    defer again.st.close();
    try std.testing.expectEqual(@as(usize, 1), again.undoingCount(a));
    _ = try again.st.query(a, "DELETE FROM c WHERE id = 'r4'", &.{});
    again.runUndos();
    try std.testing.expect(!try undoTestHas(&again, a, "p", "p4"));
    try std.testing.expectEqual(@as(usize, 0), again.undoingCount(a));
}

test "undo: two refused writes on one row leave no trace in either order; a sparse UPDATE is restored" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();

    // INSERT A then UPDATE B, A refused first: the base is no row, and B (still pending) has
    // nothing to update — upstream either — so no partial row is made from its sparse data…
    try undoTestWrite(&cl, a, "a1", "p", "INSERT", "x1", "title", "A");
    try undoTestWrite(&cl, a, "b1", "p", "UPDATE", "x1", "title", "B");
    try undoTestReject(&cl, a, "a1");
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "x1"));
    try std.testing.expectEqual(@as(usize, 1), (try cl.st.query(a, "SELECT 1 FROM _zebridge_outbox WHERE msg_id = 'b1'", &.{})).len);
    try undoTestReject(&cl, a, "b1"); // …then B refused: nothing of either stays.
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "x1"));

    // The other order: B refused first restores A (still pending), A refused then removes it.
    try undoTestWrite(&cl, a, "a2", "p", "INSERT", "x2", "title", "A");
    try undoTestWrite(&cl, a, "b2", "p", "UPDATE", "x2", "title", "B");
    try undoTestReject(&cl, a, "b2");
    try std.testing.expectEqualStrings("A", (try undoTestTitle(&cl, a, "x2")).?);
    try undoTestReject(&cl, a, "a2");
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "x2"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    // A sparse UPDATE (the wire data does not repeat the key) refused: the row is restored.
    _ = try cl.st.query(a, "INSERT INTO p (id, title) VALUES ('x3', 'old')", &.{});
    try undoTestWrite(&cl, a, "u3", "p", "UPDATE", "x3", "title", "new");
    try undoTestReject(&cl, a, "u3");
    try std.testing.expectEqualStrings("old", (try undoTestTitle(&cl, a, "x3")).?);
}

test "undo: a server value that landed between two refused edits survives both, in either order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    for ([_][2][]const u8{ .{ "ea", "eb" }, .{ "fb", "fa" } }, [_][]const u8{ "x1", "x2" }) |order, x| {
        _ = try cl.st.query(a, "INSERT INTO p (id, title) VALUES (?, 'original')", &.{.{ .text = x }});
        const ma = try std.fmt.allocPrint(a, "{s}a", .{x});
        const mb = try std.fmt.allocPrint(a, "{s}b", .{x});
        try undoTestWrite(&cl, a, ma, "p", "UPDATE", x, "title", "A");
        _ = try cl.st.query(a, "UPDATE p SET title = 'server' WHERE id = ?", &.{.{ .text = x }}); // CDC
        try undoTestWrite(&cl, a, mb, "p", "UPDATE", x, "title", "B");
        const first = if (order[0][1] == 'a') ma else mb;
        try undoTestReject(&cl, a, first);
        try undoTestReject(&cl, a, if (first.ptr == ma.ptr) mb else ma);
        try std.testing.expectEqualStrings("server", (try undoTestTitle(&cl, a, x)).?);
        try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    }
}

test "undo: a poll pass that applied CDC or seeded retries an owed undo; a quiet one does not" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    try undoTestWrite(&cl, a, "p1", "p", "INSERT", "p1", "title", "refused");
    try undoTestWrite(&cl, a, "r1", "c", "INSERT", "r1", "pid", "p1");
    try undoTestReject(&cl, a, "p1");
    // CDC removes the child (its write resolved without a refusal of its own).
    _ = try cl.st.query(a, "DELETE FROM _zebridge_outbox WHERE msg_id = 'r1'", &.{});
    _ = try cl.st.query(a, "DELETE FROM c WHERE id = 'r1'", &.{});
    cl.undoAfterPass(.{ .applied = 0, .settled = 0, .changed_tables = &.{}, .seeded = &.{} });
    try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
    cl.undoAfterPass(.{ .applied = 1, .settled = 0, .changed_tables = &.{"c"}, .seeded = &.{} });
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "p1"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    try std.testing.expect(!cl.undo_owed);
}

test "undo: a reseed settles the owed undos of the rows it replaced; a pending write then rolls back to the seeded row" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    _ = try cl.st.query(a, "INSERT INTO p (id, title) VALUES ('x', 'old')", &.{});
    try undoTestWrite(&cl, a, "ua", "p", "UPDATE", "x", "title", "a");
    try undoTestWrite(&cl, a, "ub", "p", "UPDATE", "x", "title", "b");
    try cl.oweUndo(a, "ua", "restore"); // refused; its undo not run yet
    // A full replaces the rows (the server holds 'srv'); the pending write is applied again.
    _ = try cl.st.query(a, "UPDATE p SET title = 'srv' WHERE id = 'x'", &.{});
    try cl.reapplyPending(a, "p", "", true);
    try std.testing.expectEqualStrings("b", (try undoTestTitle(&cl, a, "x")).?);
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    try undoTestReject(&cl, a, "ub");
    try std.testing.expectEqualStrings("srv", (try undoTestTitle(&cl, a, "x")).?);
}

test "grammar: a missing key fails naming its path, never a silent default" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ok = try std.json.parseFromSlice(Value, a,
        \\{"kv":{"schemas":"schemas"}}
    , .{});
    try std.testing.expectEqualStrings("schemas", try grammarString(ok.value, &.{ "kv", "schemas" }));
    try std.testing.expectError(error.GrammarKeyMissing, grammarString(ok.value, &.{ "kv", "tenants" }));
    try std.testing.expectError(error.GrammarKeyMissing, grammarString(ok.value, &.{"open_tenant"}));
    const empty = try std.json.parseFromSlice(Value, a,
        \\{"open_tenant":""}
    , .{});
    try std.testing.expectError(error.GrammarKeyMissing, grammarString(empty.value, &.{"open_tenant"}));
}

// ─── conversions ────────────────────────────────────────────────────────────

fn transportConsumerConfig() @import("nats").ConsumerConfig {
    // mem_storage: the position is the client's (D1), so the consumer's state is worth nothing
    // on disk, yet on a file stream the server rewrites it per device as it acknowledges: half
    // of NATS's CPU at 5,000 devices, and seconds of delay (OPERATIONS "Consumers per stream").
    // A NATS restart forgets the consumer; the next fetch answers NoResponders and the tail reopens.
    return .{ .ack_policy = .explicit, .max_ack_pending = 512, .mem_storage = true };
}

fn contains(list: []const []const u8, s: []const u8) bool {
    for (list) |x| if (std.mem.eql(u8, x, s)) return true;
    return false;
}

fn indexOf(list: []const []const u8, s: []const u8) ?usize {
    for (list, 0..) |x, i| if (std.mem.eql(u8, x, s)) return i;
    return null;
}

/// PROTOCOL §7.5 — the decision is core.tombstoned, fixture-pinned in both cores.
fn tombstoned(st: TableState, data: Value) bool {
    return core.tombstoned(st.tombstone_col, data);
}

fn sameStrings(x: []const []const u8, y: []const []const u8) bool {
    if (x.len != y.len) return false;
    for (x, y) |p, q| if (!std.mem.eql(u8, p, q)) return false;
    return true;
}

fn dupeStrings(a: std.mem.Allocator, src: []const []const u8) ![]const []const u8 {
    const out = try a.alloc([]const u8, src.len);
    for (src, 0..) |sv, i| out[i] = try a.dupe(u8, sv);
    return out;
}

fn jsonStrList(a: std.mem.Allocator, v: ?Value) ![]const []const u8 {
    const val = v orelse return &.{};
    if (val != .array) return &.{};
    var out = try a.alloc([]const u8, val.array.items.len);
    for (val.array.items, 0..) |x, i| out[i] = if (x == .string) x.string else "";
    return out;
}

/// Chain objects may be zstd frames (§10w) — sniffed by the standard 4-byte magic.
/// §10ip: one-shot zstd for the QUERY channel — a plain frame, like every chain object
/// (the per-era dictionary went on 2026-09-24, NOTES §10iy).
///
/// Returns the INPUT unchanged when compression does not pay, so a tiny answer is never
/// made bigger. The caller decides inline-or-object on what comes back, which is the
/// point: measured on this stack, answers compress about 4x, so a 621 KB answer becomes
/// 163 KB and travels INLINE instead of becoming an object — the whole write-object,
/// reply-envelope, fetch-object round trip disappears.
fn compressAnswer(a: std.mem.Allocator, b: []const u8) ![]const u8 {
    // Below a few hundred bytes a frame header is most of the result.
    if (b.len < 512) return b;
    const bound = C.ZSTD_compressBound(b.len);
    const buf = try a.alloc(u8, bound);
    const n = C.ZSTD_compress(buf.ptr, buf.len, b.ptr, b.len, 3);
    if (C.ZSTD_isError(n) != 0) return b; // never fail an answer over compression
    if (n >= b.len) return b; // incompressible: send it as it is
    return buf[0..n];
}

fn maybeZstd(a: std.mem.Allocator, b: []const u8) ![]const u8 {
    if (b.len < 4 or b[0] != 0x28 or b[1] != 0xb5 or b[2] != 0x2f or b[3] != 0xfd) return b;
    // §10ez: a frame that states its content size is inflated in one call — a 102 MB
    // full took 4.2 s through std.compress.zstd and a fraction of that here.
    // ZSTD_CONTENTSIZE_UNKNOWN/ERROR are (0ULL-1)/(0ULL-2): translate-c overflows on
    // the macros, so they are spelled out.
    const unknown: c_ulonglong = std.math.maxInt(c_ulonglong);
    const size = C.ZSTD_getFrameContentSize(b.ptr, b.len);
    if (size != unknown and size != unknown - 1) {
        const out = try a.alloc(u8, @intCast(size));
        const n = C.ZSTD_decompress(out.ptr, out.len, b.ptr, b.len);
        if (C.ZSTD_isError(n) != 0) return error.ZstdDecompressFailed;
        return out[0..n];
    }
    // §10gi: a frame without its size — the producer writes a full as a stream, and
    // the size is not known when the header goes out. libzstd's streaming decoder, the
    // output grown as it fills.
    const dctx = C.ZSTD_createDCtx() orelse return error.ZstdDecompressFailed;
    defer _ = C.ZSTD_freeDCtx(dctx);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.ensureTotalCapacity(a, @max(b.len * 4, 64 * 1024));
    var in: C.ZSTD_inBuffer = .{ .src = b.ptr, .size = b.len, .pos = 0 };
    while (true) {
        if (out.unusedCapacitySlice().len == 0) try out.ensureUnusedCapacity(a, out.capacity);
        const spare = out.unusedCapacitySlice();
        var ob: C.ZSTD_outBuffer = .{ .dst = spare.ptr, .size = spare.len, .pos = 0 };
        const r = C.ZSTD_decompressStream(dctx, &ob, &in);
        if (C.ZSTD_isError(r) != 0) return error.ZstdDecompressFailed;
        out.items.len += ob.pos;
        if (r == 0 and in.pos == in.size) break; // the frame is complete and flushed
        if (in.pos == in.size and ob.pos < spare.len) return error.ZstdDecompressFailed; // truncated
    }
    return try out.toOwnedSlice(a);
}

/// Stored JSON (an outbox payload or before-image) → the core's Value.
///
/// `.value` is arena-owned by the caller's allocator here, which is the client arena —
/// the same lifetime rule the rest of this file uses for parsed grammar and schemas.
/// §10do: a stale UPDATE kept aside for a rebase. `before` is the pre-write image
/// the outbox stored; null when the row was not here at write time (then every
/// column counts as changed by the winner, and the edit is dropped).
const Rebase = struct { table: []const u8, key: []const u8, values: []const u8, before: ?[]const u8, basis: ?[]const u8 = null, row_id: []const u8 = "", created_at: i64 = 0, version: []const u8, sent_version: []const u8 };

/// The outbox's `basis` column, added to an outbox from before it. The existing entries'
/// `before` is copied in at once, before any reseed of this session can rewrite it; an entry
/// with no `before` keeps an unknown basis, which a rebase treats as a conflict.
fn addOutboxBasis(st: *storage.Storage) !void {
    if (execDdl(st, "ALTER TABLE _zebridge_outbox ADD COLUMN basis TEXT")) |_| {
        try execDdl(st, "UPDATE _zebridge_outbox SET basis = before WHERE basis IS NULL");
    } else |_| {}
}

/// A bounded superset of (table, row_id) in the outbox and undo ledger. Moving a
/// write to undo preserves its key. Settled and rolled-back writes may leave extra
/// keys until the ledger empties. A hash collision only causes an extra SQL probe.
const LedgerKeys = struct {
    const limit = 1024;
    keys: std.AutoHashMapUnmanaged(u64, void) = .empty,
    complete: bool = false,

    fn reset(self: *LedgerKeys) void {
        self.keys.clearRetainingCapacity();
        self.complete = true;
    }

    fn fingerprint(table: []const u8, id: []const u8) u64 {
        return std.hash.Wyhash.hash(std.hash.Wyhash.hash(0, table), id);
    }

    fn include(self: *LedgerKeys, a: std.mem.Allocator, table: []const u8, id: []const u8) void {
        if (!self.complete) return;
        const hash = fingerprint(table, id);
        if (self.keys.count() >= limit) {
            if (!self.keys.contains(hash)) self.complete = false;
            return;
        }
        self.keys.put(a, hash, {}) catch {
            self.complete = false;
        };
    }

    fn mayContain(self: *const LedgerKeys, table: []const u8, id: []const u8) bool {
        return !self.complete or self.keys.contains(fingerprint(table, id));
    }

    fn load(self: *LedgerKeys, a: std.mem.Allocator, scratch: std.mem.Allocator, st: *storage.Storage) !void {
        const rows = try st.query(scratch, "SELECT tbl,row_id FROM _zebridge_outbox UNION ALL SELECT tbl,row_id FROM _zbz_undo LIMIT " ++ std.fmt.comptimePrint("{d}", .{limit + 1}), &.{});
        if (rows.len > limit) {
            self.complete = false;
            return;
        }
        for (rows) |row| {
            if (row[0] != .text or row[1] != .text) {
                self.complete = false;
                return;
            }
            self.include(a, row[0].text, row[1].text);
        }
    }
};

/// Per key (`table` NUL `row_id`): the confirmed row beneath my pending overlays and the
/// `created_at` of the edit it came from. Owned by the client's allocator.
const ConfirmedBases = struct {
    const Entry = struct { row: []const u8, at: i64 };
    map: std.StringHashMapUnmanaged(Entry) = .empty,

    fn key(a: std.mem.Allocator, table: []const u8, row_id: []const u8) ![]const u8 {
        return std.fmt.allocPrint(a, "{s}\x00{s}", .{ table, row_id });
    }
    fn get(self: *const ConfirmedBases, k: []const u8) ?Entry {
        return self.map.get(k);
    }
    fn put(self: *ConfirmedBases, gpa: std.mem.Allocator, k: []const u8, row: []const u8, at: i64) !void {
        const owned_row = try gpa.dupe(u8, row);
        errdefer gpa.free(owned_row);
        if (self.map.getPtr(k)) |e| {
            gpa.free(e.row);
            e.* = .{ .row = owned_row, .at = at };
            return;
        }
        const owned_key = try gpa.dupe(u8, k);
        errdefer gpa.free(owned_key);
        try self.map.put(gpa, owned_key, .{ .row = owned_row, .at = at });
    }
    fn remove(self: *ConfirmedBases, gpa: std.mem.Allocator, k: []const u8) void {
        if (self.map.fetchRemove(k)) |kv| {
            gpa.free(kv.key);
            gpa.free(kv.value.row);
        }
    }
    fn deinit(self: *ConfirmedBases, gpa: std.mem.Allocator) void {
        var it = self.map.iterator();
        while (it.next()) |e| {
            gpa.free(e.key_ptr.*);
            gpa.free(e.value_ptr.row);
        }
        self.map.deinit(gpa);
    }
};

const PendingBase = struct { before: ?Value, at: i64 };

/// The confirmed row beneath my pending overlays on a key: the oldest of the edit's own
/// `before`, the other pending edits' and the row kept after an earlier decision on the key.
fn oldestBase(a: std.mem.Allocator, own: ?Value, own_at: i64, pending: []const PendingBase, kept: ?ConfirmedBases.Entry) !struct { base: ?Value, at: i64 } {
    var base = own;
    var at = own_at;
    for (pending) |p| if (p.at < at) {
        at = p.at;
        base = p.before;
    };
    if (kept) |k| if (k.at < at) {
        at = k.at;
        base = try parseStoredJson(a, k.row);
    };
    return .{ .base = base, .at = at };
}

const RebaseDecision = union(enum) { wait, lost: []const []const u8, rebase };

/// A held stale UPDATE (§10do): wait for its winner, lose the columns the winner changed, or
/// re-send it onto the newer row. Judged against the AUTHORITATIVE winner, never against what
/// is displayed: right after a reseed re-applied the pending edit, `cur` is my own overlay (it
/// carries my version) and the winner is the seeded row under it, which `before` holds. Read
/// from the overlay, the edit looked unchanged and its winner never "arrived" (TS re-sent it:
/// shared_record, carol's stale rating overwrote alice's newer one). The winner is compared
/// with `basis`, the row as the user saw it when making the edit, which a reseed does not
/// rewrite; a column is lost when the winner changed it to something other than my value.
fn rebaseDecision(a: std.mem.Allocator, cur: Value, before: ?Value, basis: ?Value, values: Value, vcol: []const u8, version: []const u8, mine_versions: []const []const u8) !RebaseDecision {
    const verOf = struct {
        fn f(al: std.mem.Allocator, row: Value, col: []const u8) ![]const u8 {
            const v = row.object.get(col) orelse return "";
            return if (v == .string) try core.normalizeVersion(al, v.string) else "";
        }
    }.f;
    const cur_ver = try verOf(a, cur, vcol);
    var mine = std.mem.eql(u8, cur_ver, version);
    for (mine_versions) |v| mine = mine or std.mem.eql(u8, cur_ver, v);
    const overlaid = before != null and before.? == .object and mine;
    const winner: Value = if (overlaid) before.? else cur;
    if (std.mem.order(u8, try verOf(a, winner, vcol), version) != .gt) return .wait;
    var lost: std.ArrayList([]const u8) = .empty;
    for (values.object.keys()) |c| {
        if (std.mem.eql(u8, c, vcol)) continue;
        const changed = if (basis) |b|
            (b != .object or (!sameJson(a, winner.object.get(c), b.object.get(c)) and !sameJson(a, winner.object.get(c), values.object.get(c))))
        else
            true;
        if (changed) try lost.append(a, c);
    }
    return if (lost.items.len > 0) .{ .lost = lost.items } else .rebase;
}

fn sameJson(a: std.mem.Allocator, x: ?Value, y: ?Value) bool {
    const xs = core.valueToString(a, x orelse .null) catch return false;
    const ys = core.valueToString(a, y orelse .null) catch return false;
    return std.mem.eql(u8, xs, ys);
}

fn parseStoredJson(a: std.mem.Allocator, text: []const u8) !Value {
    const parsed = try std.json.parseFromSlice(Value, a, text, .{});
    return parsed.value;
}

/// std.json.Value → msgpack bytes: the inverse of decodeMsgpack, for the write path.
///
/// The wire is msgpack in both directions (§7 — a `table` field in the body would be
/// worth nothing, so the envelope carries only key/version/data and the SUBJECT
/// carries identity, table and operation).
/// ⚠️ The error set is spelled out: Zig cannot INFER one for a recursive function.
/// `mapPut`/`setArrElement` return the library's `Payload.Error`, named rather than
/// copied: 0.0.20 added IndexOutOfBounds to it, and a copied list stopped compiling.
fn jsonToMsgpack(a: std.mem.Allocator, v: Value) (error{OutOfMemory} || msgpack.Payload.Error)!msgpack.Payload {
    return switch (v) {
        .null => .{ .nil = {} },
        .bool => |b| .{ .bool = b },
        .integer => |i| .{ .int = i },
        .float => |f| .{ .float = f },
        .number_string => |x| try msgpack.Payload.strToPayload(x, a),
        .string => |x| try msgpack.Payload.strToPayload(x, a),
        .array => |arr| blk: {
            var pl = try msgpack.Payload.arrPayload(arr.items.len, a);
            for (arr.items, 0..) |item, i| try pl.setArrElement(i, try jsonToMsgpack(a, item));
            break :blk pl;
        },
        .object => |obj| blk: {
            // §10ex: the bytes marker is msgpack `bin` on the wire, never a map.
            if (try binOf(a, v)) |b| break :blk try msgpack.Payload.binToPayload(b, a);
            var pl = msgpack.Payload.mapPayload(a);
            var it = obj.iterator();
            while (it.next()) |e| try pl.mapPut(e.key_ptr.*, try jsonToMsgpack(a, e.value_ptr.*));
            break :blk pl;
        },
    };
}

/// ⚠️ A growing writer, not a fixed 1 MiB buffer. The fixed buffer was allocated per
/// publish from whatever arena the caller passed — and the caller passed the
/// client-lifetime arena, so every write pinned a megabyte until `deinit`. Virtual
/// and untouched, so RSS never showed it; only VSZ would have.
fn encodeMsgpack(a: std.mem.Allocator, v: Value) ![]const u8 {
    const payload = try jsonToMsgpack(a, v);
    var reader = std.Io.Reader.fixed(&[_]u8{});
    var out: std.Io.Writer.Allocating = .init(a);
    defer out.deinit();
    var packer = msgpack.PackerIO.init(&reader, &out.writer);
    try packer.write(payload);
    return try out.toOwnedSlice();
}

/// Deep copy of a Value into `a` — for the one case where a Value must outlive the
/// arena it was decoded into (an FK-held event, before the inbox made holds durable).
/// ⚠️ The error set is explicit because the function is recursive (as `jsonToMsgpack`).
fn cloneValue(a: std.mem.Allocator, v: Value) error{OutOfMemory}!Value {
    return switch (v) {
        .null, .bool, .integer, .float => v,
        .number_string => |s| .{ .number_string = try a.dupe(u8, s) },
        .string => |s| .{ .string = try a.dupe(u8, s) },
        .array => |arr| blk: {
            var out = try std.json.Array.initCapacity(a, arr.items.len);
            for (arr.items) |item| out.appendAssumeCapacity(try cloneValue(a, item));
            break :blk .{ .array = out };
        },
        .object => |obj| blk: {
            var out: std.json.ObjectMap = .empty;
            try out.ensureTotalCapacity(a, obj.count());
            var it = obj.iterator();
            while (it.next()) |e| {
                out.putAssumeCapacity(try a.dupe(u8, e.key_ptr.*), try cloneValue(a, e.value_ptr.*));
            }
            break :blk .{ .object = out };
        },
    };
}

/// A stored cell → the JSON the core speaks (for the before-image).
fn storageToJson(a: std.mem.Allocator, v: storage.Value) error{OutOfMemory}!Value {
    return switch (v) {
        .null => .null,
        .integer => |i| .{ .integer = i },
        .real => |f| .{ .float = f },
        .text => |t| .{ .string = t },
        .blob => |b| try binMarker(a, b),
        .boolean => |b| .{ .bool = b },
    };
}

/// ⚠️ Zig 0.16's `std.time` has NO timestamp functions — no `nanoTimestamp`, no
/// `milliTimestamp`. libc is linked here (SQLite needs it), so `clock_gettime` is the
/// one that exists, and REALTIME is required rather than MONOTONIC: this is a wall
/// clock stamp that another machine will compare against, not an interval.
/// Milliseconds of wall clock, for the seed's phase timers.
/// The process's peak resident set, in MB (getrusage; bytes on macOS, KB on Linux).
fn maxRssMb() u64 {
    var ru: std.c.rusage = undefined;
    if (std.c.getrusage(0, &ru) != 0) return 0;
    const raw: u64 = @intCast(ru.maxrss);
    // Darwin (macOS and iOS alike) reports bytes; Linux and Android kilobytes.
    return if (@import("builtin").os.tag.isDarwin()) raw / (1 << 20) else raw / 1024;
}

fn msNow() i64 {
    const ts = nowRealtime();
    return @as(i64, @intCast(ts.sec)) * 1000 + @divFloor(@as(i64, @intCast(ts.nsec)), 1_000_000);
}

fn nowRealtime() std.c.timespec {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.REALTIME, &ts);
    return ts;
}

fn nowMillis() i64 {
    const ts = nowRealtime();
    return @as(i64, ts.sec) * 1000 + @divTrunc(@as(i64, ts.nsec), 1_000_000);
}

/// Wall clock in the §7.2 wire format: UTC, six fractional digits, trailing Z.
fn nowWireIso(a: std.mem.Allocator) ![]const u8 {
    return nowWireIsoAt(a, 0);
}

/// Now as a wire version (RFC 3339 UTC, microseconds), `offset_ms` milliseconds ahead of
/// this device's clock — the bridge's time, when the offset is the estimated one.
fn nowWireIsoAt(a: std.mem.Allocator, offset_ms: i64) ![]const u8 {
    const ts = nowRealtime();
    const total_us: i64 = @as(i64, ts.sec) * 1_000_000 + @divTrunc(@as(i64, ts.nsec), 1000) + offset_ms * 1000;
    const secs: u64 = @intCast(@divFloor(total_us, 1_000_000));
    const micros: u64 = @intCast(@mod(total_us, 1_000_000));
    const es = std.time.epoch.EpochSeconds{ .secs = secs };
    const yd = es.getEpochDay().calculateYearDay();
    const md = yd.calculateMonthDay();
    const ds = es.getDaySeconds();
    return std.fmt.allocPrint(a, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>6}Z", .{
        yd.year,              md.month.numeric(),      @as(u32, md.day_index) + 1,
        ds.getHoursIntoDay(), ds.getMinutesIntoHour(), ds.getSecondsIntoMinute(),
        micros,
    });
}

/// ⚠️ A decoder with the container caps LIFTED. zig_msgpack's `PackerIO` refuses any
/// array or map over 1,000,000 entries (`ParseLimits`) — a defence against hostile
/// input. A chain full is one `rows` array holding the whole table, and `users` is
/// two million rows: the stock decoder answered `ArrayTooLarge` and seeding died on
/// the first object (measured 2026-08-29 — the soak never seeds, so nothing noticed).
/// Everything decoded here arrives on subjects the broker authorised, from the
/// bridge; the byte limits and the depth cap stay at their defaults.
const WideReaderCtx = struct {
    reader: *std.Io.Reader,
    fn read(self: WideReaderCtx, buf: []u8) std.Io.Reader.Error!usize {
        try self.reader.readSliceAll(buf);
        return buf.len;
    }
};
const WideWriterCtx = struct {
    writer: *std.Io.Writer,
    fn write(self: WideWriterCtx, bytes: []const u8) std.Io.Writer.Error!usize {
        try self.writer.writeAll(bytes);
        return bytes.len;
    }
};
const WidePack = msgpack.PackWithLimits(
    WideWriterCtx,
    WideReaderCtx,
    std.Io.Writer.Error,
    std.Io.Reader.Error,
    WideWriterCtx.write,
    WideReaderCtx.read,
    .{ .max_array_length = 1 << 31, .max_map_size = 1 << 31 },
);

/// §10fa: a cursor over msgpack bytes. The headers a chain document uses — maps,
/// arrays, strings — are read by hand so the walk can index rows without building
/// them; a whole value is read through the library at the cursor's offset.
const MpCursor = struct {
    bytes: []const u8,
    off: usize = 0,

    fn byte(self: *MpCursor) !u8 {
        if (self.off >= self.bytes.len) return error.ChainObjectMalformed;
        const b = self.bytes[self.off];
        self.off += 1;
        return b;
    }

    fn be(self: *MpCursor, comptime T: type) !T {
        const n = @sizeOf(T);
        if (self.off + n > self.bytes.len) return error.ChainObjectMalformed;
        const v = std.mem.readInt(T, self.bytes[self.off..][0..n], .big);
        self.off += n;
        return v;
    }

    fn readMapLen(self: *MpCursor) !usize {
        const b = try self.byte();
        if (b >= 0x80 and b <= 0x8f) return b & 0x0f;
        if (b == 0xde) return try self.be(u16);
        if (b == 0xdf) return try self.be(u32);
        return error.ChainObjectMalformed;
    }

    fn readArrayLen(self: *MpCursor) !usize {
        const b = try self.byte();
        if (b >= 0x90 and b <= 0x9f) return b & 0x0f;
        if (b == 0xdc) return try self.be(u16);
        if (b == 0xdd) return try self.be(u32);
        return error.ChainObjectMalformed;
    }

    /// A string's bytes, sliced from the document — or null when the next value is
    /// not a string (the cursor does not move then).
    fn peekStr(self: *MpCursor) ?[]const u8 {
        const save = self.off;
        const b = self.byte() catch return null;
        const n: usize = blk: {
            if (b >= 0xa0 and b <= 0xbf) break :blk b & 0x1f;
            if (b == 0xd9) break :blk self.be(u8) catch return null;
            if (b == 0xda) break :blk self.be(u16) catch return null;
            if (b == 0xdb) break :blk self.be(u32) catch return null;
            self.off = save;
            return null;
        };
        if (self.off + n > self.bytes.len) {
            self.off = save;
            return null;
        }
        const sl = self.bytes[self.off..][0..n];
        self.off += n;
        return sl;
    }

    fn readStr(self: *MpCursor) ![]const u8 {
        return self.peekStr() orelse error.ChainObjectMalformed;
    }

    /// One whole value through the library, from the cursor's offset; the cursor
    /// moves past it.
    fn readValue(self: *MpCursor, a: std.mem.Allocator) !msgpack.Payload {
        if (self.off > self.bytes.len) return error.ChainObjectMalformed;
        var reader = std.Io.Reader.fixed(self.bytes[self.off..]);
        var dummy: [0]u8 = .{};
        var writer = std.Io.Writer.fixed(&dummy);
        var packer = WidePack.init(.{ .writer = &writer }, .{ .reader = &reader });
        const v = try packer.read(a);
        self.off += reader.seek;
        return v;
    }

    /// Past one value, whatever it is (decoded into `a`, which should be a scratch).
    fn skipValue(self: *MpCursor, a: std.mem.Allocator) !void {
        _ = try self.readValue(a);
    }

    /// §10fh: skip one value and say how long it was — the streaming seed's row cut.
    fn skipValueLen(self: *MpCursor, a: std.mem.Allocator) !usize {
        const start = self.off;
        _ = try self.readValue(a);
        return self.off - start;
    }
};

/// §10fh: a chain object inflated as it is read from the object store (ObjectPull,
/// a batch of chunks at a time). Holds 128 KB of input, the zstd context, and a window of output
/// that grows to fit the largest value parsed from it. Plain objects (no zstd
/// magic — the producer writes zstd, but §10w keeps mixed chains legal) go through
/// the same window. `parse` runs a cursor operation on the unread part of the
/// window: when the operation runs out of bytes and the source has more, the window
/// is filled and the operation retried; when the source is exhausted, the failure
/// is the document's.
const StreamInflate = struct {
    res: *transport.ObjectPull,
    a: std.mem.Allocator,
    dctx: ?*C.ZSTD_DCtx = null,
    in_buf: []u8,
    in: C.ZSTD_inBuffer,
    sniffed: bool = false,
    plain: bool = false,
    window: std.ArrayList(u8) = .empty,
    consumed: usize = 0,
    src_eof: bool = false,
    eof: bool = false,

    const in_size: usize = 128 * 1024;
    const window_step: usize = 4 * 1024 * 1024;

    fn init(a: std.mem.Allocator, res: *transport.ObjectPull) !StreamInflate {
        const in_buf = try a.alloc(u8, in_size);
        return .{ .res = res, .a = a, .in_buf = in_buf, .in = .{ .src = in_buf.ptr, .size = 0, .pos = 0 } };
    }

    fn deinit(self: *StreamInflate) void {
        if (self.dctx) |d| _ = C.ZSTD_freeDCtx(d);
        self.window.deinit(self.a);
        self.a.free(self.in_buf);
    }

    fn avail(self: *StreamInflate) []const u8 {
        return self.window.items[self.consumed..];
    }

    /// More input from the store into `in_buf`; false when the source is exhausted.
    fn readInput(self: *StreamInflate) !bool {
        if (self.src_eof) return false;
        var n: usize = 0;
        while (n < self.in_buf.len) {
            const got = try self.res.read(self.in_buf[n..]);
            if (got == 0) {
                self.src_eof = true;
                break;
            }
            n += got;
        }
        self.in = .{ .src = self.in_buf.ptr, .size = n, .pos = 0 };
        return n > 0;
    }

    /// The window gains bytes, or `eof` is set. The consumed prefix is dropped first,
    /// so the window holds only what is still unparsed plus what this call adds.
    fn fill(self: *StreamInflate) !void {
        if (self.eof) return;
        if (self.consumed > 0) {
            const rest = self.window.items.len - self.consumed;
            std.mem.copyForwards(u8, self.window.items[0..rest], self.window.items[self.consumed..]);
            self.window.items.len = rest;
            self.consumed = 0;
        }
        if (!self.sniffed) {
            _ = try self.readInput();
            self.sniffed = true;
            const b = self.in_buf[0..self.in.size];
            self.plain = !(b.len >= 4 and b[0] == 0x28 and b[1] == 0xb5 and b[2] == 0x2f and b[3] == 0xfd);
            if (!self.plain) {
                const d = C.ZSTD_createDCtx() orelse return error.ZstdDecompressFailed;
                self.dctx = d;
            }
        }
        const before = self.window.items.len;
        while (self.window.items.len == before and !self.eof) {
            if (self.plain) {
                if (self.in.pos < self.in.size) {
                    try self.window.appendSlice(self.a, self.in_buf[self.in.pos..self.in.size]);
                    self.in.pos = self.in.size;
                } else if (!(try self.readInput())) {
                    self.eof = true;
                }
                continue;
            }
            if (self.in.pos >= self.in.size and !(try self.readInput())) {
                // the frame did not end and the source is dry: whatever is parsed
                // from here on fails as malformed, which it is (a truncated object).
                self.eof = true;
                break;
            }
            try self.window.ensureUnusedCapacity(self.a, window_step);
            var out: C.ZSTD_outBuffer = .{ .dst = self.window.items.ptr + self.window.items.len, .size = self.window.capacity - self.window.items.len, .pos = 0 };
            const r = C.ZSTD_decompressStream(self.dctx.?, &out, &self.in);
            if (C.ZSTD_isError(r) != 0) return error.ZstdDecompressFailed;
            self.window.items.len += out.pos;
            if (r == 0) self.eof = true; // the frame is complete
        }
    }

    /// One header operation (`readMapLen`, `readStr`, `readArrayLen`) over the unread
    /// window, retried with more bytes until it succeeds or the source is exhausted;
    /// on success the bytes are consumed.
    fn parse(self: *StreamInflate, scratch: *std.heap.ArenaAllocator, comptime op: anytype) !ReturnOf(op) {
        while (true) {
            _ = scratch.reset(.retain_capacity);
            var cur = MpCursor{ .bytes = self.avail() };
            if (op(&cur)) |v| {
                self.consumed += cur.off;
                return v;
            } else |err| {
                if (self.eof) return err;
                try self.fill();
            }
        }
    }

    /// The length of the next value (a row), which is NOT consumed: the caller copies
    /// `avail()[0..len]` out of the window first, then consumes.
    fn parseRowLen(self: *StreamInflate, scratch: *std.heap.ArenaAllocator) !usize {
        while (true) {
            _ = scratch.reset(.retain_capacity);
            var cur = MpCursor{ .bytes = self.avail() };
            if (cur.skipValueLen(scratch.allocator())) |len| {
                return len;
            } else |err| {
                if (self.eof) return err;
                try self.fill();
            }
        }
    }

    /// A whole value, read through the library, consumed.
    fn parseValue(self: *StreamInflate, scratch: *std.heap.ArenaAllocator) !msgpack.Payload {
        while (true) {
            _ = scratch.reset(.retain_capacity);
            var cur = MpCursor{ .bytes = self.avail() };
            if (cur.readValue(scratch.allocator())) |v| {
                self.consumed += cur.off;
                return v;
            } else |err| {
                if (self.eof) return err;
                try self.fill();
            }
        }
    }

    fn ReturnOf(comptime op: anytype) type {
        const ret = @typeInfo(@TypeOf(op)).@"fn".return_type.?;
        return @typeInfo(ret).error_union.payload;
    }
};

test "MpCursor: headers by hand, values through the library, offsets exact (§10fa)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // {"columns":["uid","n"],"rows":[["b",2],["a",1]],"kind":"full"}
    const doc = [_]u8{ 0x83, 0xa7, 'c', 'o', 'l', 'u', 'm', 'n', 's', 0x92, 0xa3, 'u', 'i', 'd', 0xa1, 'n', 0xa4, 'r', 'o', 'w', 's', 0x92, 0x92, 0xa1, 'b', 0x02, 0x92, 0xa1, 'a', 0x01, 0xa4, 'k', 'i', 'n', 'd', 0xa4, 'f', 'u', 'l', 'l' };
    var cur = MpCursor{ .bytes = &doc };
    try std.testing.expectEqual(@as(usize, 3), try cur.readMapLen());
    try std.testing.expectEqualStrings("columns", try cur.readStr());
    const cols = try cur.readValue(a);
    try std.testing.expectEqual(@as(usize, 2), try cols.getArrLen());
    try std.testing.expectEqualStrings("rows", try cur.readStr());
    try std.testing.expectEqual(@as(usize, 2), try cur.readArrayLen());
    const off0 = cur.off;
    var peek = cur;
    try std.testing.expectEqual(@as(usize, 2), try peek.readArrayLen());
    try std.testing.expectEqualStrings("b", peek.peekStr().?);
    try cur.skipValue(a);
    const off1 = cur.off;
    try std.testing.expect(off1 == off0 + 4);
    try cur.skipValue(a);
    try std.testing.expectEqualStrings("kind", try cur.readStr());
    const kind = try cur.readValue(a);
    try std.testing.expectEqualStrings("full", kind.str.value());
    try std.testing.expectEqual(doc.len, cur.off);
}

/// msgpack bytes → std.json.Value (the shape core.zig speaks).
fn decodeMsgpack(a: std.mem.Allocator, bytes: []const u8) !Value {
    var reader = std.Io.Reader.fixed(bytes);
    var dummy: [0]u8 = .{};
    var writer = std.Io.Writer.fixed(&dummy);
    var packer = WidePack.init(.{ .writer = &writer }, .{ .reader = &reader });
    const payload = try packer.read(a);
    return mpToJson(a, payload);
}

fn decodeMaybeMsgpackString(a: std.mem.Allocator, bytes: []const u8) ![]const u8 {
    const v = decodeMsgpack(a, bytes) catch return bytes;
    return if (v == .string) v.string else bytes;
}

/// §10ex: bytes inside the JSON the core speaks. `std.json.Value` has no binary, and
/// a JSON text with raw bytes in a string is not valid JSON (the outbox stores
/// payloads as JSON text) — so bytes travel as `{"$bin": "<base64>"}` everywhere
/// JSON is the shape: the CDC value on its way to a bind, a chain cell, the
/// before-image, a query result handed to the host, a host's write. The host sees
/// and sends the same marker.
pub const BIN_KEY = "$bin";

fn binMarker(a: std.mem.Allocator, bytes: []const u8) error{OutOfMemory}!Value {
    const enc = std.base64.standard.Encoder;
    const buf = try a.alloc(u8, enc.calcSize(bytes.len));
    _ = enc.encode(buf, bytes);
    var obj: std.json.ObjectMap = .empty;
    try obj.put(a, BIN_KEY, .{ .string = buf });
    return .{ .object = obj };
}

/// The bytes of a `{"$bin": …}` marker, or null when `v` is anything else.
/// §10fg: a pgvector/bit column as the descriptor names it, with a bit(n)'s length.
pub const VecCol = struct { name: []const u8, kind: core.VecKind, bits: u32 };
/// The same, by column index in a chain step.
pub const VecIdx = struct { i: usize, kind: core.VecKind, bits: u32 };

fn binOf(a: std.mem.Allocator, v: Value) error{OutOfMemory}!?[]u8 {
    if (v != .object or v.object.count() != 1) return null;
    const s = v.object.get(BIN_KEY) orelse return null;
    if (s != .string) return null;
    const dec = std.base64.standard.Decoder;
    const n = dec.calcSizeForSlice(s.string) catch return null;
    const out = try a.alloc(u8, n);
    dec.decode(out, s.string) catch return null;
    return out;
}

fn mpToJson(a: std.mem.Allocator, p: msgpack.Payload) error{OutOfMemory}!Value {
    return switch (p) {
        .nil => .null,
        .bool => |b| .{ .bool = b },
        .int => |i| .{ .integer = i },
        .uint => |u| if (u <= std.math.maxInt(i64)) Value{ .integer = @intCast(u) } else Value{ .float = @floatFromInt(u) },
        .float => |f| .{ .float = f },
        .str => |s| .{ .string = s.value() },
        .bin => |b| try binMarker(a, b.value()),
        .arr => |items| blk: {
            var arr = std.json.Array.init(a);
            for (items) |item| try arr.append(try mpToJson(a, item));
            break :blk .{ .array = arr };
        },
        .map => |m| blk: {
            var obj: std.json.ObjectMap = .empty;
            var it = m.map.iterator();
            while (it.next()) |e| {
                const k = e.key_ptr.*;
                if (k != .str) continue;
                try obj.put(a, k.str.value(), try mpToJson(a, e.value_ptr.*));
            }
            break :blk .{ .object = obj };
        },
        else => .null,
    };
}

/// A core-built SQL param (json.Value) → a storage bind value.
fn jsonToStorage(a: std.mem.Allocator, v: Value) !storage.Value {
    return switch (v) {
        .null => .null,
        .bool => |b| .{ .boolean = b },
        .integer => |i| .{ .integer = i },
        .float => |f| .{ .real = f },
        .string => |s| .{ .text = s },
        else => if (try binOf(a, v)) |b| .{ .blob = b } else .{ .text = try core.valueToString(a, v) },
    };
}

/// A chain-row cell (json.Value from msgpack) → a storage bind value,
/// mirroring core.chainRowParams: structured → JSON text, strings → wire ts.
fn chainCellToStorage(a: std.mem.Allocator, v: Value) !storage.Value {
    return switch (v) {
        .string => |s| .{ .text = try core.pgTsToWire(a, s) },
        .object, .array => if (try binOf(a, v)) |b| .{ .blob = b } else .{ .text = try core.valueToString(a, v) },
        else => jsonToStorage(a, v),
    };
}

test "bytes round the JSON world as a base64 marker and bind as a blob (§10ex)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw = [_]u8{ 0, 0xff, 0xfe, 'A' };
    // the wire's bin → the core's JSON → a BLOB bind
    const pl = try msgpack.Payload.binToPayload(&raw, a);
    const j = try mpToJson(a, pl);
    try std.testing.expect(j == .object);
    try std.testing.expectEqualStrings("AP/+QQ==", j.object.get(BIN_KEY).?.string);
    const cell = try chainCellToStorage(a, j);
    try std.testing.expect(cell == .blob);
    try std.testing.expectEqualSlices(u8, &raw, cell.blob);
    const bound = try jsonToStorage(a, j);
    try std.testing.expect(bound == .blob);
    // a stored blob → the host's JSON → the outbox's msgpack bin
    const back = try storageToJson(a, .{ .blob = &raw });
    const mp = try jsonToMsgpack(a, back);
    try std.testing.expect(mp == .bin);
    try std.testing.expectEqualSlices(u8, &raw, mp.bin.value());
    // a plain object is still JSON text
    var plain: std.json.ObjectMap = .empty;
    try plain.put(a, "k", .{ .integer = 1 });
    const t = try jsonToStorage(a, .{ .object = plain });
    try std.testing.expect(t == .text);
}

// ─── ownership tests ────────────────────────────────────────────────────────
//
// `std.testing.allocator` fails a test that leaks, which is what makes these
// meaningful: they assert that a FAILED init frees everything it acquired. Before the
// errdefer chain was made exact, the first of these leaked the struct and the second
// leaked an open SQLite handle — neither showed up as a test failure anywhere, because
// nothing was calling init on a path that fails.

test "cloneValue: a held event survives the arena it was decoded into" {
    var keep = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer keep.deinit();
    var copy: Value = undefined;
    {
        var batch = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer batch.deinit();
        const src = try std.json.parseFromSlice(Value, batch.allocator(),
            \\{"table":"salaries","data":{"id":7,"tags":["a","b"],"amt":1.5,"gone":null}}
        , .{});
        copy = try cloneValue(keep.allocator(), src.value);
    } // the batch arena is gone; every byte the copy points at must be in `keep`
    try std.testing.expectEqualStrings("salaries", copy.object.get("table").?.string);
    const data = copy.object.get("data").?.object;
    try std.testing.expectEqual(@as(i64, 7), data.get("id").?.integer);
    try std.testing.expectEqualStrings("b", data.get("tags").?.array.items[1].string);
    try std.testing.expect(data.get("gone").? == .null);
}

test "msgpack encode/decode roundtrip allocates only what it writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const src = try std.json.parseFromSlice(Value, a,
        \\{"key":{"uid":"u1"},"version":"2026-01-01T00:00:00.000000Z","n":[1,2,3]}
    , .{});
    const bytes = try encodeMsgpack(a, src.value);
    // The old fixed buffer was 1 MiB per call; the envelope is well under 100 bytes.
    try std.testing.expect(bytes.len < 128);
    const back = try decodeMsgpack(a, bytes);
    try std.testing.expectEqualStrings("u1", back.object.get("key").?.object.get("uid").?.string);
    try std.testing.expectEqual(@as(i64, 3), back.object.get("n").?.array.items[2].integer);
}

test "init that cannot open the database leaks nothing" {
    const bad = "/nonexistent-directory-for-zb-tests/replica.sqlite3";
    const r = SyncClient.init(std.testing.allocator, .{
        .url = "nats://127.0.0.1:1",
        .creds_path = "/nonexistent.creds",
        .db_path = bad,
        .principal = "t",
        .tables = &.{},
    });
    try std.testing.expectError(storage.Error.OpenFailed, r);
}

test "a second owner of one replica is refused before it touches the file, and the lock is released on deinit" {
    const path = "zbz-test-lock.sqlite3";
    const opts = Options{ .url = "nats://127.0.0.1:1", .creds_path = "/nonexistent.creds", .db_path = path, .principal = "t", .tables = &.{} };
    defer for ([_][*:0]const u8{ path, path ++ "-wal", path ++ "-shm", path ++ ".lock" }) |f| {
        _ = std.c.unlink(f);
    };
    // No broker is needed: the lock is taken before the transport dials, so a first owner that gets
    // that far fails at the dial (its lock then released), and a held one is told apart by its error.
    var held = (try storage.ReplicaLock.acquire(path)).?;
    try std.testing.expectError(storage.Error.ReplicaAlreadyInUse, SyncClient.init(std.testing.allocator, opts));
    try std.testing.expectError(storage.Error.ReplicaAlreadyInUse, storage.ReplicaLock.acquire(path));
    held.release();
    // Free again: init now gets past the lock and fails on the unreachable broker, not on the lock.
    if (SyncClient.init(std.testing.allocator, opts)) |cl| cl.deinit() else |err| try std.testing.expect(err != storage.Error.ReplicaAlreadyInUse);
    var again = (try storage.ReplicaLock.acquire(path)).?;
    again.release();
}

test "a replica with no file has no owner to exclude" {
    try std.testing.expect((try storage.ReplicaLock.acquire(":memory:")) == null);
    try std.testing.expect((try storage.ReplicaLock.acquire("")) == null);
}

test "init with another protocol's grammar hash refuses, and leaks nothing — including the open database" {
    // The database DOES open here, so this is the case that used to leave a live
    // SQLite handle behind: errdefer destroyed the struct and closed nothing.
    const r = SyncClient.init(std.testing.allocator, .{
        .url = "nats://127.0.0.1:1",
        .creds_path = "/nonexistent.creds",
        .grammar_hash = "0000000000000000000000000000000000000000000000000000000000000000",
        .db_path = "zbz-test-ownership.sqlite3",
        .principal = "t",
        .tables = &.{},
    });
    try std.testing.expectError(error.GrammarMismatch, r);
    _ = std.c.unlink("zbz-test-ownership.sqlite3");
    _ = std.c.unlink("zbz-test-ownership.sqlite3.lock");
}

test "the embedded grammar parses and its hash is the bridge's form" {
    const g = try std.json.parseFromSlice(Value, std.testing.allocator, grammar_json, .{});
    defer g.deinit();
    try std.testing.expect(g.value == .object);
    try std.testing.expect(g.value.object.get("streams") != null);
    var buf: [64]u8 = undefined;
    const h = grammarHashHex(&buf);
    try std.testing.expectEqual(@as(usize, 64), h.len);
    for (h) |c| try std.testing.expect(std.ascii.isHex(c));
}

test "migrateTable: create, ALTER add/remove, rename hint, FK change rebuilds — the row survives each" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa_ = arena.allocator();
    const path = "/tmp/zb-migrate-test.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var st = try storage.Storage.open(path);
    defer st.close();

    const desc = struct {
        fn make(al: std.mem.Allocator, json: []const u8) !Value {
            return (try std.json.parseFromSlice(Value, al, json, .{})).value;
        }
    };
    // 1. first sight: created (with an index)
    const d1 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"TEXT"},{"name":"a","type":"INTEGER"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[],"indexes":[{"name":"t_a","columns":["a"]}]}
    );
    try std.testing.expectEqual(SyncClient.Migration.created, try SyncClient.migrateTable(&st, aa_, "t", d1));
    _ = try st.query(aa_, "INSERT INTO t (uid, a, updated_at) VALUES ('u1', 7, 'v1')", &.{});
    try std.testing.expectEqual(SyncClient.Migration.unchanged, try SyncClient.migrateTable(&st, aa_, "t", d1));

    // 2. add b, remove a — ALTER; the index on a goes with it; the view exists
    const d2 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"TEXT"},{"name":"b","type":"TEXT"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[],"indexes":[]}
    );
    try std.testing.expectEqual(SyncClient.Migration.altered, try SyncClient.migrateTable(&st, aa_, "t", d2));
    var rows = try st.query(aa_, "SELECT uid, b FROM t", &.{});
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expectEqualStrings("u1", rows[0][0].text);
    try std.testing.expectEqual(0, (try st.query(aa_, "SELECT name FROM sqlite_master WHERE type='index' AND name='t_a'", &.{})).len);
    try std.testing.expectEqual(1, (try st.query(aa_, "SELECT name FROM sqlite_master WHERE type='view' AND name='t_view'", &.{})).len);

    // 3. a rename hint: b → c keeps the value (§1.2: without the hint it would be lost)
    _ = try st.query(aa_, "UPDATE t SET b = 'kept'", &.{});
    const d3 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"TEXT"},{"name":"c","type":"TEXT"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[],"indexes":[],"renamed":{"c":"b"}}
    );
    try std.testing.expectEqual(SyncClient.Migration.altered, try SyncClient.migrateTable(&st, aa_, "t", d3));
    rows = try st.query(aa_, "SELECT c FROM t", &.{});
    try std.testing.expectEqualStrings("kept", rows[0][0].text);

    // 4. an FK appears: SQLite cannot ALTER a constraint in — rebuild, row copied
    _ = try st.query(aa_, "CREATE TABLE p (uid TEXT PRIMARY KEY)", &.{});
    _ = try st.query(aa_, "INSERT INTO p VALUES ('u1')", &.{});
    const d4 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"TEXT"},{"name":"c","type":"TEXT"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[{"columns":["uid"],"references":"p","parent_columns":["uid"]}],"indexes":[{"name":"t_c","columns":["c"]}]}
    );
    try std.testing.expectEqual(SyncClient.Migration.rebuilt, try SyncClient.migrateTable(&st, aa_, "t", d4));
    rows = try st.query(aa_, "SELECT c FROM t", &.{});
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expectEqualStrings("kept", rows[0][0].text);
    try std.testing.expect(std.mem.find(u8, (try st.query(aa_, "SELECT sql FROM sqlite_master WHERE name='t'", &.{}))[0][0].text, "FOREIGN KEY") != null);
    try std.testing.expectEqual(1, (try st.query(aa_, "SELECT name FROM sqlite_master WHERE type='index' AND name='t_c'", &.{})).len);
    try std.testing.expectEqual(SyncClient.Migration.unchanged, try SyncClient.migrateTable(&st, aa_, "t", d4));
    // and the FK is live again after the surgery
    try std.testing.expectError(error.StepFailed, st.query(aa_, "INSERT INTO t (uid, c, updated_at) VALUES ('orphan', 'x', 'v')", &.{}));

    // 5. §10dg re-type: c TEXT → REAL, same names — invisible to diffColumns, caught by
    // the shape record; SQLite has no ALTER COLUMN TYPE, so a rebuild that keeps the row.
    const d5 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"TEXT"},{"name":"c","type":"REAL"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[{"columns":["uid"],"references":"p","parent_columns":["uid"]}],"indexes":[{"name":"t_c","columns":["c"]}]}
    );
    try std.testing.expectEqual(SyncClient.Migration.rebuilt, try SyncClient.migrateTable(&st, aa_, "t", d5));
    rows = try st.query(aa_, "SELECT c FROM t", &.{});
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expect(std.mem.find(u8, (try st.query(aa_, "SELECT sql FROM sqlite_master WHERE name='t'", &.{}))[0][0].text, "\"c\" REAL") != null);
    try std.testing.expectEqual(SyncClient.Migration.unchanged, try SyncClient.migrateTable(&st, aa_, "t", d5));

    // 6. §10dg re-key: the pk uid TEXT → INTEGER (the bigserial→uuid shape, mirrored).
    // Same names again — but a key cannot move in place: rebuilt EMPTY, the row is gone,
    // and the shape record now names the new key.
    const d6 = try desc.make(aa_,
        \\{"pk_columns":["uid"],"sqlite":{"columns":[{"name":"uid","type":"INTEGER"},{"name":"c","type":"REAL"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[],"indexes":[]}
    );
    try std.testing.expectEqual(SyncClient.Migration.rekeyed, try SyncClient.migrateTable(&st, aa_, "t", d6));
    try std.testing.expectEqual(0, (try st.query(aa_, "SELECT uid FROM t", &.{})).len);
    try std.testing.expect(std.mem.find(u8, (try st.query(aa_, "SELECT sql FROM sqlite_master WHERE name='t'", &.{}))[0][0].text, "\"uid\" INTEGER NOT NULL PRIMARY KEY") != null);
    try std.testing.expectEqualStrings("[[\"uid\",\"INTEGER\"]]", (try st.query(aa_, "SELECT key_shape FROM _zbz_shape WHERE tbl='t'", &.{}))[0][0].text);
    try std.testing.expectEqual(1, (try st.query(aa_, "SELECT name FROM sqlite_master WHERE type='view' AND name='t_view'", &.{})).len);
    try std.testing.expectEqual(SyncClient.Migration.unchanged, try SyncClient.migrateTable(&st, aa_, "t", d6));
    // 7. a composite key (uid, c) — the pk column SET moved: re-key again
    const d7 = try desc.make(aa_,
        \\{"pk_columns":["uid","c"],"sqlite":{"columns":[{"name":"uid","type":"INTEGER"},{"name":"c","type":"REAL"},{"name":"updated_at","type":"TEXT"}]},
        \\ "foreign_keys":[],"indexes":[]}
    );
    try std.testing.expectEqual(SyncClient.Migration.rekeyed, try SyncClient.migrateTable(&st, aa_, "t", d7));
    try std.testing.expect(std.mem.find(u8, (try st.query(aa_, "SELECT sql FROM sqlite_master WHERE name='t'", &.{}))[0][0].text, "PRIMARY KEY (\"uid\", \"c\")") != null);
}

test "migrateTable: a suspension descriptor is an error, never a panic" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const path = "/tmp/zb-migrate-susp.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var st = try storage.Storage.open(path);
    defer st.close();
    const susp = (try std.json.parseFromSlice(Value, arena.allocator(), "{\"table\":\"t\",\"suspended\":\"no_cdc_subject\",\"lsn\":1}", .{})).value;
    try std.testing.expectError(error.SchemaUnusable, SyncClient.migrateTable(&st, arena.allocator(), "t", susp));
    const junk = (try std.json.parseFromSlice(Value, arena.allocator(), "[1,2]", .{})).value;
    try std.testing.expectError(error.SchemaUnusable, SyncClient.migrateTable(&st, arena.allocator(), "t", junk));
}

test "maybeZstd: a frame without its content size inflates (§10gi)" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const doc = try aa.alloc(u8, 3 * 1024 * 1024 + 17);
    for (doc, 0..) |*b, i| b.* = "chain rows repeat, a little"[i % 27] ^ @as(u8, @truncate(i / 4096));
    {
        const cctx = C.ZSTD_createCCtx().?;
        defer _ = C.ZSTD_freeCCtx(cctx);
        // Streamed in small pieces, like the producer's full: no size in the header.
        var z: std.ArrayList(u8) = .empty;
        // (A first call with ZSTD_e_end and all the input would state the size.)
        var chunk: [4096]u8 = undefined;
        var fed: usize = 0;
        while (true) {
            const piece = @min(doc.len - fed, 64 * 1024);
            var in: C.ZSTD_inBuffer = .{ .src = doc[fed..].ptr, .size = piece, .pos = 0 };
            const end = fed + piece == doc.len;
            while (true) {
                var ob: C.ZSTD_outBuffer = .{ .dst = &chunk, .size = chunk.len, .pos = 0 };
                const r = C.ZSTD_compressStream2(cctx, &ob, &in, if (end) C.ZSTD_e_end else C.ZSTD_e_continue);
                try std.testing.expect(C.ZSTD_isError(r) == 0);
                try z.appendSlice(aa, chunk[0..ob.pos]);
                if (end and r == 0) break;
                if (!end and in.pos == in.size and ob.pos < chunk.len) break;
            }
            fed += piece;
            if (end) break;
        }
        const unknown: c_ulonglong = std.math.maxInt(c_ulonglong);
        try std.testing.expectEqual(unknown, C.ZSTD_getFrameContentSize(z.items.ptr, z.items.len));
        try std.testing.expectEqualSlices(u8, doc, try maybeZstd(aa, z.items));
        // Truncated: an error, never a short document.
        try std.testing.expectError(error.ZstdDecompressFailed, maybeZstd(aa, z.items[0 .. z.items.len - 9]));
    }
}

test "outbox window: reservations survive reopening and only definitive removal frees a slot" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-outbox-window.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var st = try storage.Storage.open(path);
    defer st.close();
    try execDdl(&st, "CREATE TABLE _zebridge_outbox (msg_id TEXT PRIMARY KEY, subject TEXT, payload TEXT, tbl TEXT, row_id TEXT, before TEXT, published INTEGER DEFAULT 1, attempts INTEGER DEFAULT 0, created_at INTEGER, retry_at INTEGER DEFAULT 0)");
    _ = try st.query(a, "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<" ++ std.fmt.comptimePrint("{d}", .{outbox_window * 2 + 43}) ++ ") INSERT INTO _zebridge_outbox(msg_id,subject,payload,tbl,row_id,created_at) SELECT 'id'||i,'s','{}','t',i,i FROM n", &.{});
    try std.testing.expectEqual(outbox_window, (try reserveOutbox(&st, a, 1000)).len);
    _ = try st.query(a, "UPDATE _zebridge_outbox SET retry_at=9000 WHERE retry_at>0", &.{});
    st.close();
    st = try storage.Storage.open(path);
    try std.testing.expectEqual(@as(usize, 0), (try reserveOutbox(&st, a, 1001)).len);
    _ = try st.query(a, "DELETE FROM _zebridge_outbox WHERE msg_id='id0'", &.{});
    const next = try reserveOutbox(&st, a, 1002);
    try std.testing.expectEqual(@as(usize, 1), next.len);
    try std.testing.expectEqualStrings("id" ++ outbox_window_text, next[0][0].text);
    _ = try st.query(a, "UPDATE _zebridge_outbox SET retry_at=1 WHERE msg_id='id7'", &.{});
    const retry = try reserveOutbox(&st, a, 1003);
    try std.testing.expectEqual(@as(usize, 2), retry.len); // id<window> is still reserved, unsent
    try std.testing.expectEqualStrings("id7", retry[0][0].text);
    // A reconnection: the older write was tried more often than the newer, and still goes first.
    _ = try st.query(a, "UPDATE _zebridge_outbox SET retry_at=1, attempts=CASE WHEN msg_id='id1' THEN 3 ELSE 0 END WHERE retry_at>0", &.{});
    const again = try reserveOutbox(&st, a, 1004);
    try std.testing.expectEqual(outbox_window, again.len);
    try std.testing.expectEqualStrings("id1", again[0][0].text);
    try std.testing.expectEqualStrings("id2", again[1][0].text);
}

test "floorMargin: the oldest waiting write against the GC floor, read again after 10 s, warned once an hour" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    client.floor_margin_ms = null;
    client.floor_margin_at_ms = 0;
    client.floor_warned_at_ms = 0;
    try client.st.execSimple("CREATE TABLE _zebridge_outbox (msg_id TEXT PRIMARY KEY, payload TEXT)");
    try client.st.execSimple("CREATE TABLE zebridge_gc_watermark (watermark TEXT)");
    try std.testing.expectEqual(@as(?i64, null), client.floorMargin(a)); // nothing waits
    try client.st.execSimple(
        \\INSERT INTO _zebridge_outbox VALUES ('a', '{"version":"2026-08-01T05:00:00.000000Z"}'),
        \\  ('b', '{"version":"2026-08-01T02:00:00.000000Z"}'), ('c', '{}')
    );
    client.floor_margin_at_ms = 0;
    try std.testing.expectEqual(@as(?i64, null), client.floorMargin(a)); // no floor received yet
    try client.st.execSimple("INSERT INTO zebridge_gc_watermark VALUES ('2026-08-01T00:00:00Z')");
    try std.testing.expectEqual(@as(?i64, null), client.floorMargin(a)); // within 10 s: the last reading
    client.floor_margin_at_ms = 0;
    try std.testing.expectEqual(@as(?i64, 7_200_000), client.floorMargin(a)); // b, two hours ahead
    const warned = client.floor_warned_at_ms;
    try std.testing.expect(warned > 0); // under a day: warned
    client.floor_margin_at_ms = 0;
    _ = client.floorMargin(a);
    try std.testing.expectEqual(warned, client.floor_warned_at_ms); // not again within the hour
}

test "joint fence: the group is the owed records — a restart parks the routes of the flagged ones, before anything opens" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    try client.states.put(a, "orders", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.states.put(a, "items", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.states.put(a, "memo", .{ .pk = &.{"id"}, .cols = &.{"id"}, .version_col = null, .tenant_col = null, .tombstone_col = null, .routes = &.{"CDC_PUBLIC"} });
    client.followed = &.{ "orders", "items", "memo" };
    // A plain owed record (an ordinary fence) is not a group: a restart parks nothing for it.
    try client.st.execSimple("INSERT INTO _zbz_fence (tbl, tenant) VALUES ('memo', '_default')");
    try client.ensureJointRestored();
    try std.testing.expectEqual(@as(usize, 0), client.joint_parked.count());
    // Two participants of a joint fence: their routes, own and shared, are parked again.
    client.joint_restored = false;
    try client.st.execSimple("INSERT INTO _zbz_fence (tbl, tenant, joint) VALUES ('orders', 'acme', 1), ('items', 'acme', 1)");
    try client.ensureJointRestored();
    try std.testing.expect(client.joint_parked.contains("CDC_acme"));
    try std.testing.expect(client.joint_parked.contains("CDC_PUBLIC"));
    try std.testing.expectEqual(@as(usize, 2), client.joint_parked.count());
    // The questions the commit asks of the replica.
    try std.testing.expect(try client.jointFlag(a, "orders", "acme"));
    try std.testing.expect(!(try client.jointFlag(a, "memo", "_default")));
    try std.testing.expectEqual(@as(usize, 1), try client.jointOwedOthers(a, "orders", "acme"));
    try client.st.execSimple("DELETE FROM _zbz_fence WHERE tbl = 'items'");
    try std.testing.expectEqual(@as(usize, 0), try client.jointOwedOthers(a, "orders", "acme"));
    // A tail may not open on a parked route.
    try std.testing.expectError(error.FrontiersParked, client.tailFor("CDC_acme"));
}

test "first private assignment carries an unfinished open fence onto the private chain" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    client.tenants = &.{ "_default", "acme" };
    try client.states.put(a, "orders", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.st.execSimple("INSERT INTO _zbz_fence (tbl,tenant,joint) VALUES ('orders','_default',1)");
    try client.ensureJointRestored();
    try std.testing.expect(try client.jointFlag(a, "orders", "acme"));
    try std.testing.expectEqual(@as(usize, 0), try client.jointOwedOthers(a, "orders", "acme"));
    try std.testing.expect(client.joint_parked.contains("CDC_acme"));
    try std.testing.expect(client.joint_parked.contains("CDC_PUBLIC"));
}

test "joint fence: a clean end opens the routes and a lapsed participant keeps them parked" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var client = try frontierClient(a);
    defer client.st.close();
    try client.states.put(a, "orders", tenantState(&.{"CDC_acme"}, "CDC_PUBLIC"));
    try client.joint_parked.put(a, "CDC_acme", {});
    try client.joint_parked.put(a, "CDC_PUBLIC", {});
    client.jointAfterCommit(.more, &.{});
    try std.testing.expectEqual(@as(usize, 2), client.joint_parked.count());
    client.jointAfterCommit(.lapsed, &.{.{ .table = "orders", .tenant = "acme", .stream = "CDC_acme", .cut = 300 }});
    try std.testing.expectEqual(@as(usize, 2), client.joint_parked.count());
    try std.testing.expect(client.reseed_pending);
    client.jointAfterCommit(.clean, &.{});
    try std.testing.expectEqual(@as(usize, 0), client.joint_parked.count());
}

test "rebaseDecision: judged against the authoritative winner and the edit's basis, not the displayed overlay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const j = struct {
        fn f(al: std.mem.Allocator, text: []const u8) !Value {
            return try parseStoredJson(al, text);
        }
    }.f;
    const vc = "2026-11-01T16:10:05.000000Z"; // carol's edit
    const edit = try j(a, "{\"id\":\"1\",\"rating\":2}");
    const saw = try j(a, "{\"id\":\"1\",\"rating\":null,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:01.000000Z\"}");
    // carol's pending edit re-applied over a reseed: the row shows her overlay, `before` alice's 5.
    const overlay = try j(a, "{\"id\":\"1\",\"rating\":2,\"notes\":\"n\",\"updated_at\":\"" ++ vc ++ "\"}");
    const alice = try j(a, "{\"id\":\"1\",\"rating\":5,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:30.000000Z\"}");
    const d1 = try rebaseDecision(a, overlay, alice, saw, edit, "updated_at", vc, &.{});
    try std.testing.expect(d1 == .lost);
    try std.testing.expectEqualStrings("rating", d1.lost[0]);
    // a disjoint winner (it changed notes only): still rebased.
    const overlay_w = try j(a, "{\"id\":\"1\",\"rating\":2,\"notes\":\"w\",\"updated_at\":\"" ++ vc ++ "\"}");
    const notes_winner = try j(a, "{\"id\":\"1\",\"rating\":null,\"notes\":\"w\",\"updated_at\":\"2026-11-01T16:10:30.000000Z\"}");
    try std.testing.expect(try rebaseDecision(a, overlay_w, notes_winner, saw, edit, "updated_at", vc, &.{}) == .rebase);
    // no reseed: the winner overwrote the overlay; the same loss, decided as before.
    try std.testing.expect(try rebaseDecision(a, alice, saw, saw, edit, "updated_at", vc, &.{}) == .lost);
    // the winner is not here yet: the overlay is all there is, nothing newer under it.
    const old_under = try j(a, "{\"id\":\"1\",\"rating\":null,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:01.000000Z\"}");
    try std.testing.expect(try rebaseDecision(a, overlay, old_under, saw, edit, "updated_at", vc, &.{}) == .wait);
}

test "rebaseDecision: two pending edits on one row — the later overlay is not the winner" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const vc = "2026-11-01T16:10:05.000000Z"; // the edit being rebased (rating 2)
    const v2 = "2026-11-01T16:10:07.000000Z"; // carol's later pending edit (notes), the overlay shown
    const edit = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":2}");
    const saw = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":null,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:01.000000Z\"}");
    const shown = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":2,\"notes\":\"x\",\"updated_at\":\"" ++ v2 ++ "\"}");
    const alice = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":5,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:30.000000Z\"}");
    const d = try rebaseDecision(a, shown, alice, saw, edit, "updated_at", vc, &.{v2});
    try std.testing.expect(d == .lost);
}

test "addOutboxBasis: an outbox from before the column keeps the basis it had; a later reseed cannot change it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var st = try storage.Storage.open(":memory:");
    defer st.close();
    try execDdl(&st, "CREATE TABLE _zebridge_outbox (msg_id TEXT PRIMARY KEY, before TEXT)");
    _ = try st.query(a, "INSERT INTO _zebridge_outbox VALUES ('m1', '{\"rating\":null}'), ('m2', NULL)", &.{});
    try addOutboxBasis(&st);
    try addOutboxBasis(&st); // again, as at every open: nothing changes
    _ = try st.query(a, "UPDATE _zebridge_outbox SET before = '{\"rating\":5}' WHERE msg_id = 'm1'", &.{}); // the reseed
    const r = try st.query(a, "SELECT basis FROM _zebridge_outbox ORDER BY msg_id", &.{});
    try std.testing.expect(r[0][0] == .text); // copied from `before` at the upgrade
    try std.testing.expectEqualStrings("{\"rating\":null}", r[0][0].text);
    try std.testing.expect(r[1][0] == .null); // unknown, judged as a conflict
}

test "two stale edits on one row both settle: the confirmed row outlives the first decision" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const v1 = "2026-11-01T16:10:05.000000Z"; // edit 1: rating 2
    const v2 = "2026-11-01T16:10:07.000000Z"; // edit 2: notes x, its overlay is what the row shows
    const saw = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":null,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:01.000000Z\"}");
    const seed = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":5,\"notes\":\"n\",\"updated_at\":\"2026-11-01T16:10:30.000000Z\"}");
    const over1 = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":2,\"notes\":\"n\",\"updated_at\":\"" ++ v1 ++ "\"}");
    const shown = try parseStoredJson(a, "{\"id\":\"1\",\"rating\":2,\"notes\":\"x\",\"updated_at\":\"" ++ v2 ++ "\"}");
    var kept: ConfirmedBases = .{};
    defer kept.deinit(std.testing.allocator);
    const k = try ConfirmedBases.key(a, "item", "1");
    // edit 1, edit 2 still pending: decided against the seed beneath both, and the seed is kept.
    const b1 = try oldestBase(a, seed, 0, &.{.{ .before = over1, .at = 1 }}, kept.get(k));
    try std.testing.expect(try rebaseDecision(a, shown, b1.base, saw, try parseStoredJson(a, "{\"rating\":2}"), "updated_at", v1, &.{v2}) == .lost);
    try kept.put(std.testing.allocator, k, try core.valueToString(a, b1.base.?), b1.at);
    // edit 2, edit 1 gone from the outbox: its own `before` is edit 1's overlay; the kept seed decides.
    const b2 = try oldestBase(a, over1, 1, &.{}, kept.get(k));
    try std.testing.expect(try rebaseDecision(a, shown, b2.base, saw, try parseStoredJson(a, "{\"notes\":\"x\"}"), "updated_at", v2, &.{v2}) == .rebase);
    // without the kept row, edit 2 would wait for a winner that never comes.
    const lone = try oldestBase(a, over1, 1, &.{}, null);
    try std.testing.expect(try rebaseDecision(a, shown, lone.base, saw, try parseStoredJson(a, "{\"notes\":\"x\"}"), "updated_at", v2, &.{v2}) == .wait);
}

test "undo: accepted middle writes survive surrounding refusals across restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-accepted-middle-test.sqlite3";
    for ([_]bool{ false, true }) |restart| {
        for ([_]bool{ false, true }) |reverse| {
            for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
            var cl = try undoTestClient(a, path);
            _ = try cl.st.query(a, "INSERT INTO p VALUES ('x','original')", &.{});
            try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
            _ = try cl.st.query(a, "UPDATE p SET title = 'server' WHERE id = 'x'", &.{});
            try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
            try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
            _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}"); // through the dispatch, as a verdict arrives
            try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
            if (restart) {
                cl.st.close();
                cl = try undoTestClient(a, path);
            }
            try undoTestReject(&cl, a, if (reverse) "c" else "a");
            try undoTestReject(&cl, a, if (reverse) "a" else "c");
            try std.testing.expectEqualStrings("B", (try undoTestTitle(&cl, a, "x")).?);
            try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
            const history = try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{});
            try std.testing.expectEqual(@as(i64, 0), history[0][0].integer);
            cl.st.close();
        }
    }
}

test "undo: CASCADE preserves independent descendants across restart and temporary rebuilds" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-undo-cascade.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);
    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("CREATE TABLE c(id TEXT PRIMARY KEY,pid TEXT REFERENCES p(id) ON DELETE CASCADE)");
    try cl.st.execSimple("CREATE TABLE g(id TEXT PRIMARY KEY,pid TEXT REFERENCES c(id) ON DELETE CASCADE)");
    try cl.states.put(a, "g", cl.states.get("c").?);
    try undoTestWrite(&cl, a, "p", "p", "INSERT", "p", "title", "refused");
    try undoTestWrite(&cl, a, "c", "c", "INSERT", "c", "pid", "p");
    try undoTestWrite(&cl, a, "g", "g", "INSERT", "g", "pid", "c");
    try undoTestReject(&cl, a, "p");
    try std.testing.expect(try undoTestHas(&cl, a, "p", "p"));
    try std.testing.expect(try undoTestHas(&cl, a, "c", "c"));
    try std.testing.expect(try undoTestHas(&cl, a, "g", "g"));
    try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
    cl.st.close();
    cl = try undoTestClient(a, path);
    defer cl.st.close();
    try cl.states.put(a, "g", cl.states.get("c").?);
    cl.runUndos();
    try undoTestReject(&cl, a, "c");
    try std.testing.expect(try undoTestHas(&cl, a, "g", "g"));
    try std.testing.expectEqual(@as(usize, 2), cl.undoingCount(a));
    try undoTestReject(&cl, a, "g");
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "p"));
    try std.testing.expect(!try undoTestHas(&cl, a, "c", "c"));
    try std.testing.expect(!try undoTestHas(&cl, a, "g", "g"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    // A row rebuild deletes then re-inserts the parent; the child must survive that too.
    try undoTestWrite(&cl, a, "a", "p", "INSERT", "p", "title", "A");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "p", "title", "B");
    try undoTestWrite(&cl, a, "child", "c", "INSERT", "child", "pid", "p");
    try undoTestReject(&cl, a, "a");
    try std.testing.expectEqualStrings("B", (try undoTestTitle(&cl, a, "p")).?);
    try std.testing.expect(try undoTestHas(&cl, a, "c", "child"));
    _ = cl.states.swapRemove("c"); // physical, unfollowed children still count
    try undoTestReject(&cl, a, "b");
    try std.testing.expect(try undoTestHas(&cl, a, "c", "child"));
    _ = try cl.st.query(a, "DELETE FROM c WHERE id = 'child'", &.{}); // CDC
    cl.runUndos();
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "p"));
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
}

fn undoCascadePhysicalKeys(a: std.mem.Allocator, pg_url: ?[*:0]const u8) !void {
    var cl = try undoTestClient(a, ":memory:");
    if (pg_url) |url| {
        cl.st.close();
        cl.st = try storage.Storage.openPostgres(url, false);
        cl.outbox_ready = false;
        try cl.ensureOutbox();
    }
    defer cl.st.close();
    try cl.st.execSimple("DROP TABLE IF EXISTS c");
    try cl.st.execSimple("DROP TABLE IF EXISTS p");
    try cl.st.execSimple("CREATE TABLE p(region TEXT,id TEXT,title TEXT,PRIMARY KEY(region,id))");
    try cl.st.execSimple("CREATE TABLE c(id TEXT PRIMARY KEY,region TEXT,pid TEXT,FOREIGN KEY(region,pid) REFERENCES p ON DELETE CASCADE)");
    var spec = cl.states.get("p").?;
    spec.pk = &.{ "region", "id" };
    spec.cols = &.{ "region", "id", "title" };
    try cl.states.put(a, "p", spec);
    _ = cl.states.swapRemove("c"); // the physical child is deliberately unfollowed
    try cl.st.execSimple("INSERT INTO p VALUES('other','p','other'),('own','p','refused')");
    try cl.st.execSimple("INSERT INTO c VALUES('other','other','p'),('own','own','p')");
    const payload = "{\"operation\":\"INSERT\",\"key\":{\"region\":\"own\",\"id\":\"p\"},\"data\":{\"region\":\"own\",\"id\":\"p\",\"title\":\"refused\"}}";
    _ = try cl.st.query(a, "INSERT INTO _zebridge_outbox(msg_id,subject,payload,tbl,row_id,created_at,optimistic,authoritative) VALUES('p','s',?,'p','own|p',?,?,1)", &.{ .{ .text = payload }, .{ .integer = cl.nextCreated() }, .{ .text = payload } });
    try undoTestReject(&cl, a, "p");
    try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
    const children = try cl.st.query(a, "SELECT count(*) FROM c", &.{});
    try std.testing.expectEqual(@as(i64, 2), children[0][0].integer);
    try cl.st.execSimple("DELETE FROM c WHERE id = 'own'");
    cl.runUndos();
    try std.testing.expectEqual(@as(usize, 0), (try cl.st.query(a, "SELECT 1 FROM p WHERE region = 'own'", &.{})).len);
    try std.testing.expectEqual(@as(usize, 1), (try cl.st.query(a, "SELECT 1 FROM c WHERE id = 'other'", &.{})).len);
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));

    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("DROP TABLE p");
    try cl.st.execSimple("CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,pid TEXT REFERENCES p(id) ON DELETE CASCADE)");
    spec.pk = &.{"id"};
    spec.cols = &.{ "id", "title", "pid" };
    try cl.states.put(a, "p", spec);
    try cl.st.execSimple("INSERT INTO p VALUES('self','refused','self')");
    const self_payload = "{\"operation\":\"INSERT\",\"key\":{\"id\":\"self\"},\"data\":{\"id\":\"self\",\"title\":\"refused\",\"pid\":\"self\"}}";
    _ = try cl.st.query(a, "INSERT INTO _zebridge_outbox(msg_id,subject,payload,tbl,row_id,created_at,optimistic,authoritative) VALUES('self','s',?,'p','self',?,?,1)", &.{ .{ .text = self_payload }, .{ .integer = cl.nextCreated() }, .{ .text = self_payload } });
    try undoTestReject(&cl, a, "self");
    try std.testing.expectEqual(@as(usize, 0), (try cl.st.query(a, "SELECT 1 FROM p", &.{})).len);
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
}

test "undo: physical CASCADE compound implicit keys and self references (optional PostgreSQL replica)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    try undoCascadePhysicalKeys(arena.allocator(), null);
    if (std.c.getenv("ZB_UNDO_CASCADE_PG_URL")) |url| try undoCascadePhysicalKeys(arena.allocator(), url);
}

test "undo: accepted history goes when the row's last write settles otherwise, and a deep stack stays cheap" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    _ = try cl.st.query(a, "INSERT INTO p VALUES ('x','original')", &.{});
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
    _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo WHERE mode = 'accepted'", &.{}))[0][0].integer);
    // `a` and `c` settle without a verdict that keeps history (stale, indeterminate…): the row is done.
    try cl.settleAccepted(a, "a", false);
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
    try cl.settleAccepted(a, "c", false);
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
    try std.testing.expectEqualStrings("C", (try undoTestTitle(&cl, a, "x")).?);
}

test "undo: a rebuild that replays a pending DELETE waits for a CASCADE child, then settles" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("CREATE TABLE c(id TEXT PRIMARY KEY,pid TEXT REFERENCES p(id) ON DELETE CASCADE)");
    _ = try cl.st.query(a, "INSERT INTO p VALUES ('x','original')", &.{});
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try undoTestWrite(&cl, a, "d", "p", "DELETE", "x", "title", "A");
    // A child the replica received with its keys off (a seed's bulk load): the parent is
    // absent locally (the pending DELETE), and the rebuild brings it back before replaying.
    try cl.st.execSimple("PRAGMA foreign_keys = OFF");
    try cl.st.execSimple("INSERT INTO c VALUES ('kid','x')");
    try cl.st.execSimple("PRAGMA foreign_keys = ON");
    try undoTestReject(&cl, a, "a");
    try std.testing.expect(try undoTestHas(&cl, a, "c", "kid")); // the replayed DELETE did not cascade
    try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
    _ = try cl.st.query(a, "DELETE FROM c WHERE id = 'kid'", &.{}); // CDC
    cl.runUndos();
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "x")); // the pending DELETE still shows
}

test "undo: a refused INSERT's rebuild does not replay a pending sparse UPDATE onto the absent row (NOT NULL column)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    // dependent_writes.py §5: the replay's upsert of {id, title} failed NOT NULL and blocked the undo.
    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("DROP TABLE p");
    try cl.st.execSimple("CREATE TABLE p (id TEXT PRIMARY KEY, title TEXT, tenant TEXT NOT NULL)");
    try undoTestWrite(&cl, a, "i", "p", "INSERT", "x", "tenant", "t1");
    try undoTestWrite(&cl, a, "u", "p", "UPDATE", "x", "title", "edited");
    try undoTestReject(&cl, a, "i");
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    try std.testing.expect(!try undoTestHas(&cl, a, "p", "x"));
    const pend = try cl.st.query(a, "SELECT before, authoritative FROM _zebridge_outbox WHERE msg_id = 'u'", &.{});
    try std.testing.expect(pend.len == 1 and pend[0][0] == .null and pend[0][1].integer == 1); // left for its own verdict
}

test "undo: history left by an indeterminate write goes at the next undo pass" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    _ = try cl.st.query(a, "INSERT INTO p VALUES ('x','original')", &.{});
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
    try cl.settleIndeterminate(a, "a", "x", null);
    cl.runUndos();
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
}

test "undo: accepted middle UPDATE survives an absent baseline across restart and refusal orders" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-absent-middle.sqlite3";
    for ([_]bool{ false, true }) |restart| {
        for ([_]bool{ false, true }) |reverse| {
            for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
            var cl = try undoTestClient(a, path);
            defer cl.st.close();
            try undoTestWrite(&cl, a, "a", "p", "INSERT", "x", "title", "A");
            try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
            try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
            _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
            if (restart) {
                cl.st.close();
                cl = try undoTestClient(a, path);
            }
            try undoTestReject(&cl, a, if (reverse) "c" else "a");
            try undoTestReject(&cl, a, if (reverse) "a" else "c");
            try std.testing.expect(try undoTestHas(&cl, a, "p", "x"));
            try std.testing.expectEqualStrings("B", (try undoTestTitle(&cl, a, "x")).?);
            try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
            try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zebridge_outbox", &.{}))[0][0].integer);
            try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
        }
    }
}

test "undo: sparse accepted history remains owed through restart until a seed provides the missing column" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-absent-sparse.sqlite3";
    for ([_]bool{ false, true }) |required| {
        for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
        var cl = try undoTestClient(a, path);
        defer cl.st.close();
        try cl.st.execSimple("DROP TABLE c");
        try cl.st.execSimple("DROP TABLE p");
        try cl.st.execSimple(if (required) "CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,tenant TEXT NOT NULL)" else "CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,tenant TEXT)");
        var spec = cl.states.get("p").?;
        spec.cols = &.{ "id", "title", "tenant" };
        try cl.states.put(a, "p", spec);
        try undoTestWrite(&cl, a, "a", "p", "INSERT", "x", "tenant", "local");
        try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
        try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
        _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
        try undoTestReject(&cl, a, "a");
        try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
        try std.testing.expectEqualStrings("C", (try undoTestTitle(&cl, a, "x")).?);
        try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo WHERE mode='accepted'", &.{}))[0][0].integer);
        cl.st.close();
        cl = try undoTestClient(a, path);
        try cl.states.put(a, "p", spec);
        cl.runUndos();
        try std.testing.expectEqual(@as(usize, 1), cl.undoingCount(a));
        _ = try cl.st.query(a, "UPDATE p SET title='server B',tenant='server' WHERE id='x'", &.{});
        try cl.reapplyPending(a, "p", "", true);
        try std.testing.expectEqualStrings("C", (try undoTestTitle(&cl, a, "x")).?);
        try undoTestReject(&cl, a, "c");
        try std.testing.expectEqualStrings("server B", (try undoTestTitle(&cl, a, "x")).?);
        try std.testing.expectEqualStrings("server", (try cl.st.query(a, "SELECT tenant FROM p WHERE id='x'", &.{}))[0][0].text);
        try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
        try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
        try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zebridge_outbox", &.{}))[0][0].integer);
    }
}

test "the bookkeeping tables and the baseline's statements are valid DuckDB (a reserved word broke the 0.3.0 airports responder)" {
    if (!@import("engines.zig").duckdb.load()) return error.SkipZigTest;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClientOn(a, try storage.Storage.openDuckdb(":memory:"));
    defer cl.st.close();
    // The baseline's statements as the client issues them (saveBase, its overlay read, ensureOutbox's max).
    try cl.st.execSimple("INSERT INTO p VALUES('x','server')");
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try cl.st.execSimple("UPDATE p SET title='new server' WHERE id='x'");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    try undoTestReject(&cl, a, "b");
    try std.testing.expectEqualStrings("new server", (try undoTestTitle(&cl, a, "x")).?);
}

test "undo: the confirmed baseline is the ledger's authoritative before-image, across overlays and reopen" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-confirmed-base.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);
    defer cl.st.close();
    try cl.st.execSimple("INSERT INTO p VALUES('x','server')");
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    try cl.st.execSimple("UPDATE p SET title='new server' WHERE id='x'");
    try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
    // Lazy: no copy is written for a write; c's authoritative before-image holds "new server".
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_base", &.{}))[0][0].integer);
    cl.st.close();
    cl = try undoTestClient(a, path);
    for ([_][]const u8{ "a", "b", "c" }) |mid| try undoTestReject(&cl, a, mid);
    try std.testing.expect(try undoTestHas(&cl, a, "p", "x"));
    try std.testing.expectEqualStrings("new server", (try undoTestTitle(&cl, a, "x")).?);
    cl.runUndos();
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_base", &.{}))[0][0].integer);
}

test "undo: missing accepted baseline requests durable recovery with no pending writes after restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-missing-base.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);
    defer cl.st.close();
    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("DROP TABLE p");
    try cl.st.execSimple("CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,tenant TEXT NOT NULL)");
    var spec = cl.states.get("p").?;
    spec.cols = &.{ "id", "title", "tenant" };
    try cl.states.put(a, "p", spec);
    try undoTestWrite(&cl, a, "a", "p", "INSERT", "x", "tenant", "local");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
    _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
    try undoTestReject(&cl, a, "a");
    try undoTestReject(&cl, a, "c");
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zebridge_outbox", &.{}))[0][0].integer);
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_reconcile WHERE reason='UndoNeedsBaseline' AND state='pending'", &.{}))[0][0].integer);
    cl.st.close();
    cl = try undoTestClient(a, path);
    try cl.states.put(a, "p", spec);
    cl.runUndos();
    try std.testing.expectEqual(@as(usize, 2), cl.undoingCount(a));
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_reconcile", &.{}))[0][0].integer);
}

test "undo: authoritative CDC identical to an overlay survives refusals and restart" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-cdc-base.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);
    defer cl.st.close();
    try cl.st.execSimple("INSERT INTO p VALUES('x','server')");
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "A");
    try undoTestWrite(&cl, a, "b", "p", "UPDATE", "x", "title", "B");
    try undoTestWrite(&cl, a, "c", "p", "UPDATE", "x", "title", "C");
    _ = try cl.settleVerdict(a, "b", "{\"status\":\"accepted\"}");
    const ev = try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\",\"title\":\"C\"}}");
    try cl.applyEvent("p", ev, "", 0);
    const saved = (try cl.st.query(a, "SELECT data FROM _zbz_base WHERE row_id='x'", &.{}))[0][0].text;
    try std.testing.expectEqualStrings("C", (try parseStoredJson(a, saved)).object.get("title").?.string);
    const saved_at = (try cl.st.query(a, "SELECT at FROM _zbz_base WHERE row_id='x'", &.{}))[0][0].integer;
    cl.st.close();
    cl = try undoTestClient(a, path);
    try std.testing.expect(cl.last_created >= saved_at);
    try undoTestReject(&cl, a, "a");
    try undoTestReject(&cl, a, "c");
    try std.testing.expect(try undoTestHas(&cl, a, "p", "x"));
    try std.testing.expectEqualStrings("C", (try undoTestTitle(&cl, a, "x")).?);
    try std.testing.expectEqual(@as(usize, 0), cl.undoingCount(a));
    try undoTestWrite(&cl, a, "d", "p", "UPDATE", "x", "title", "D");
    // A row omitting a column (an unchanged TOAST value) takes it from the trusted server
    // copy (d's authoritative before-image), never from the displayed overlay "D".
    const partial = try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\"}}");
    try cl.applyEvent("p", partial, "", 0);
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_reconcile", &.{}))[0][0].integer);
    const merged = (try cl.st.query(a, "SELECT data FROM _zbz_base WHERE row_id='x'", &.{}))[0][0].text;
    try std.testing.expectEqualStrings("C", (try parseStoredJson(a, merged)).object.get("title").?.string);
}

test "undo: an UPDATE omitting a column merges the trusted server copy; explicit NULL overwrites; no trusted copy recovers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-toast-merge.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var cl = try undoTestClient(a, path);
    defer cl.st.close();
    try cl.st.execSimple("DROP TABLE c");
    try cl.st.execSimple("DROP TABLE p");
    try cl.st.execSimple("CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,body TEXT)");
    var spec = cl.states.get("p").?;
    spec.cols = &.{ "id", "title", "body" };
    try cl.states.put(a, "p", spec);
    const base = struct {
        fn of(c: *SyncClient, al: std.mem.Allocator, id: []const u8) !?Value {
            const r = try c.st.query(al, "SELECT data FROM _zbz_base WHERE row_id=?", &.{.{ .text = id }});
            return if (r.len == 1 and r[0][0] == .text) try parseStoredJson(al, r[0][0].text) else null;
        }
    };
    // The server's row, then my pending edit of the title: no base copy yet (lazy).
    try cl.st.execSimple("INSERT INTO p VALUES('x','server','big')");
    try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "mine");
    try std.testing.expect((try base.of(&cl, a, "x")) == null);
    // Another writer's UPDATE of the title, `body` unchanged (omitted by pgoutput), across a restart.
    cl.st.close();
    cl = try undoTestClient(a, path);
    try cl.states.put(a, "p", spec);
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\",\"title\":\"theirs\"}}"), "", 0);
    const b1 = (try base.of(&cl, a, "x")).?;
    try std.testing.expectEqualStrings("theirs", b1.object.get("title").?.string);
    try std.testing.expectEqualStrings("big", b1.object.get("body").?.string);
    // A second omission merges over that newer copy; an explicit NULL overwrites.
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\",\"title\":null}}"), "", 0);
    const b2 = (try base.of(&cl, a, "x")).?;
    try std.testing.expect(b2.object.get("title").? == .null);
    try std.testing.expectEqualStrings("big", b2.object.get("body").?.string);
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_reconcile", &.{}))[0][0].integer);
    // My edit refused: the row rebuilds from the merged server copy.
    try undoTestReject(&cl, a, "a");
    try std.testing.expect((try undoTestTitle(&cl, a, "x")) == null);
    try std.testing.expectEqualStrings("big", (try cl.st.query(a, "SELECT body FROM p WHERE id='x'", &.{}))[0][0].text);

    // No trusted copy: a key with only a non-authoritative write (its before is an overlay).
    try undoTestWrite(&cl, a, "y1", "p", "INSERT", "y", "title", "one");
    try undoTestWrite(&cl, a, "y2", "p", "UPDATE", "y", "title", "two");
    _ = try cl.st.query(a, "DELETE FROM _zebridge_outbox WHERE msg_id='y1'", &.{});
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"y\",\"title\":\"s\"}}"), "", 0);
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_reconcile WHERE reason='UndoNeedsBaseline'", &.{}))[0][0].integer);
}

test "undo: no base copy for a write's own echo or for a key with no writes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    var spec = cl.states.get("p").?;
    spec.version_col = "v";
    spec.tiebreak_col = "origin";
    try cl.st.execSimple("ALTER TABLE p ADD COLUMN v TEXT");
    try cl.st.execSimple("ALTER TABLE p ADD COLUMN origin TEXT");
    spec.cols = &.{ "id", "title", "v", "origin" };
    try cl.states.put(a, "p", spec);
    _ = try cl.st.query(a, "INSERT INTO _zebridge_outbox (msg_id, subject, payload, tbl, row_id, created_at, authoritative) VALUES ('m','s','{\"operation\":\"INSERT\",\"key\":{\"id\":\"x\"},\"data\":{\"title\":\"t\"},\"version\":\"2026-11-09T10:00:00.000000Z\",\"client_id\":\"deviceA\"}','p','x',1,1)", &.{});
    cl.ledger_keys.include(a, "p", "x");
    cl.ledger_active = true; // as `mutate` sets it
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"INSERT\",\"data\":{\"id\":\"x\",\"title\":\"t\",\"v\":\"2026-11-09 10:00:00+00\",\"origin\":\"deviceA\"}}"), "", 0);
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"INSERT\",\"data\":{\"id\":\"z\",\"title\":\"t\",\"v\":\"2026-11-09 10:00:00+00\",\"origin\":\"deviceA\"}}"), "", 0);
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"INSERT\",\"data\":{\"id\":\"x\",\"title\":\"t\",\"v\":\"2026-11-09T10:00:00.000000Z\",\"origin\":\"deviceA\"}}"), "", 0);
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_base", &.{}))[0][0].integer);
    // Someone else's row on the same key (another stamp) is kept.
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\",\"title\":\"o\",\"v\":\"2026-11-09 11:00:00+00\",\"origin\":\"deviceB\"}}"), "", 0);
    try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_base", &.{}))[0][0].integer);
}

test "undo: equal-stamp peer CDC survives a rejection and restart; only pending entries may be echoes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-writer-proof.sqlite3";
    for ([_]bool{ false, true }) |restart| for (0..3) |mode| {
        for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
        var cl = try undoTestClient(a, path);
        defer cl.st.close();
        try cl.st.execSimple("DROP TABLE c");
        try cl.st.execSimple("DROP TABLE p");
        try cl.st.execSimple("CREATE TABLE p(id TEXT PRIMARY KEY,title TEXT,v TEXT,origin TEXT,body TEXT)");
        try cl.st.execSimple("INSERT INTO p VALUES('x','original','older','old writer','old body')");
        var spec = cl.states.get("p").?;
        spec.cols = &.{ "id", "title", "v", "origin", "body" };
        spec.version_col = "v";
        spec.tiebreak_col = if (mode == 2) null else "origin";
        try cl.states.put(a, "p", spec);
        try undoTestWrite(&cl, a, "a", "p", "UPDATE", "x", "title", "mine");
        _ = try cl.st.query(a, "UPDATE _zebridge_outbox SET payload=?,optimistic=? WHERE msg_id='a'", &.{ .{ .text = "{\"key\":{\"id\":\"x\"},\"data\":{\"title\":\"mine\"},\"version\":\"2026-11-09T10:00:00.000000Z\",\"client_id\":\"deviceA\"}" }, .{ .text = "{\"operation\":\"UPDATE\",\"data\":{\"id\":\"x\",\"title\":\"mine\",\"v\":\"2026-11-09T10:00:00.000000Z\"},\"optimistic\":true}" } });
        try cl.st.execSimple("UPDATE p SET v='2026-11-09T10:00:00.000000Z' WHERE id='x'");
        if (mode == 1) try cl.oweUndo(a, "a", "restore");
        const origin = if (mode == 1) "deviceA" else "deviceB";
        const ev = try parseStoredJson(a, try std.fmt.allocPrint(a, "{{\"operation\":\"UPDATE\",\"data\":{{\"id\":\"x\",\"title\":\"mine\",\"v\":\"2026-11-09T10:00:00.000000Z\",\"origin\":\"{s}\",\"body\":\"peer body\"}}}}", .{origin}));
        try cl.applyEvent("p", ev, "", 0);
        try std.testing.expectEqual(@as(i64, 1), (try cl.st.query(a, "SELECT count(*) FROM _zbz_base", &.{}))[0][0].integer);
        if (restart) {
            cl.st.close();
            cl = try undoTestClient(a, path);
            try cl.states.put(a, "p", spec);
        }
        if (mode == 1) cl.runUndos() else try undoTestReject(&cl, a, "a");
        const rows = try cl.st.query(a, "SELECT body FROM p WHERE id='x'", &.{});
        try std.testing.expectEqual(@as(usize, 1), rows.len);
        try std.testing.expectEqualStrings("peer body", rows[0][0].text);
    };
}

test "undo: a new write re-enables tracking after an empty poll; authoritative CDC is kept" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    cl.ledger_active = try cl.ledgerHasRows(a);
    try std.testing.expect(!cl.ledger_active);
    try undoTestWrite(&cl, a, "a", "p", "INSERT", "x", "title", "new");
    try std.testing.expect(cl.ledger_active);
    try cl.applyEvent("p", try parseStoredJson(a, "{\"operation\":\"INSERT\",\"data\":{\"id\":\"x\",\"title\":\"new\"}}"), "", 0);
    try undoTestReject(&cl, a, "a");
    try std.testing.expect(try undoTestHas(&cl, a, "p", "x"));
}

/// `undoTestClient` able to `mutate`: an unconnected NATS connection, so a write is queued in the
/// outbox and nothing is published. `p` speaks the ordered envelope, `c` does not.
fn orderTestClient(a: std.mem.Allocator, path: [:0]const u8, conn: *@import("nats").Connection, t: *transport.Transport) !SyncClient {
    var cl = try undoTestClient(a, path);
    try cl.ensureGenerations();
    t.* = .{ .allocator = a, .threaded = undefined, .conn = conn, .js = undefined };
    cl.t = t;
    cl.opts = .{ .url = "", .creds_path = "", .db_path = path, .principal = "omar", .tables = &.{}, .client_id = "c-1" };
    cl.subject_mutations_prefix = "mutation";
    cl.open_tenants = &.{"_open"};
    cl.last_version = "";
    cl.clock_offset_ms = 0;
    cl.hold_until_ms = 0;
    cl.outbox_next_check_ms = 0;
    cl.outbox_retry_on_reconnect = false;
    cl.outbox_reconnect_epoch = 0;
    cl.reopen_epoch = null;
    cl.reopen_after_ms = 0;
    cl.msg_check_off = false;
    cl.states.getPtr("p").?.ordering = 1;
    return cl;
}

fn orderTestMutate(cl: *SyncClient, a: std.mem.Allocator, table: []const u8, op: []const u8, id: []const u8) ![]const u8 {
    const key = try parseStoredJson(a, try std.fmt.allocPrint(a, "{{\"id\":\"{s}\"}}", .{id}));
    const values: ?Value = if (std.mem.eql(u8, table, "p")) try parseStoredJson(a, "{\"title\":\"t\"}") else try parseStoredJson(a, "{\"pid\":\"x\"}");
    return cl.mutate(a, table, op, key, values);
}

/// (ordered, predecessor) of an outbox entry, and the predecessor its sent payload carries.
fn orderTestLink(cl: *SyncClient, a: std.mem.Allocator, mid: []const u8) !struct { ordered: bool, column: ?[]const u8, payload: ?Value } {
    const r = try cl.st.query(a, "SELECT ordered, predecessor, payload FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = mid }});
    if (r.len != 1) return error.NoOutboxRow;
    const env = try parseStoredJson(a, r[0][2].text);
    return .{ .ordered = r[0][0] == .integer and r[0][0].integer == 1, .column = if (r[0][1] == .text) r[0][1].text else null, .payload = env.object.get("predecessor") };
}

test "CDC ledger filter skips unrelated keys and captures outbox and undo overlaps across reopen" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/r7.sqlite3", .{dir}, 0);
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    {
        var cl = try orderTestClient(a, path, &conn, &t);
        defer cl.st.close();
        _ = try orderTestMutate(&cl, a, "p", "INSERT", "pending");
        const owed = try orderTestMutate(&cl, a, "p", "INSERT", "owed");
        try cl.oweUndo(a, owed, "restore");
        try std.testing.expect(cl.ledger_keys.mayContain("p", "pending"));
        try std.testing.expect(cl.ledger_keys.mayContain("p", "owed"));
    }
    var cl = try orderTestClient(a, path, &conn, &t);
    defer cl.st.close();
    // Make an accidental SQL probe observable even though a successful miss would
    // also leave no baseline. The same row ID on another table is a miss too.
    try cl.st.execSimple("ALTER TABLE _zbz_undo RENAME TO hidden_undo");
    const other = try parseStoredJson(a, "{\"id\":\"other\"}");
    const owed = try parseStoredJson(a, "{\"id\":\"owed\",\"title\":\"peer\"}");
    try cl.recordAuthoritative(a, "p", cl.states.get("p").?, other, true);
    try cl.recordAuthoritative(a, "c", cl.states.get("c").?, owed, true);
    try cl.st.execSimple("ALTER TABLE hidden_undo RENAME TO _zbz_undo");
    try cl.recordAuthoritative(a, "p", cl.states.get("p").?, owed, false);
    const pending = try parseStoredJson(a, "{\"id\":\"pending\"}");
    try cl.recordAuthoritative(a, "p", cl.states.get("p").?, pending, true);
    const rows = try cl.st.query(a, "SELECT row_id,data FROM _zbz_base ORDER BY row_id", &.{});
    try std.testing.expectEqual(2, rows.len);
    try std.testing.expectEqualStrings("peer", (try parseStoredJson(a, rows[0][1].text)).object.get("title").?.string);
    try std.testing.expect(rows[1][1] == .null);
}

test "CDC ledger filter never trusts a truncated startup scan" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var cl = try undoTestClient(a, ":memory:");
    defer cl.st.close();
    // Repeated writes to one key fill the startup scan before it reaches undo.
    // The small number of distinct keys in the prefix cannot certify its misses.
    _ = try cl.st.query(a, "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < ?) INSERT INTO _zebridge_outbox(msg_id, subject, payload, tbl, row_id, created_at) SELECT 'm'||i,'s','{}','p','repeat',i FROM n", &.{.{ .integer = LedgerKeys.limit }});
    try cl.st.execSimple("INSERT INTO _zbz_undo(msg_id,tbl,row_id,payload,created_at,mode,since) VALUES ('z','p','owed','{}',1,'restore',1)");
    cl.outbox_ready = false;
    try cl.ensureOutbox();
    try cl.recordAuthoritative(a, "p", cl.states.get("p").?, try parseStoredJson(a, "{\"id\":\"owed\"}"), true);
    try std.testing.expectEqual(1, (try cl.st.query(a, "SELECT 1 FROM _zbz_base WHERE row_id='owed' AND data IS NULL", &.{})).len);
}

test "CDC ledger filter falls back to SQL at capacity and on allocation failure" {
    var keys: LedgerKeys = .{};
    defer keys.keys.deinit(std.testing.allocator);
    keys.reset();
    for (0..LedgerKeys.limit + 1) |i| {
        var buf: [24]u8 = undefined;
        keys.include(std.testing.allocator, "p", try std.fmt.bufPrint(&buf, "{d}", .{i}));
    }
    try std.testing.expect(keys.mayContain("p", "unseen"));
    keys.reset();
    try std.testing.expect(!keys.mayContain("p", "unseen"));
    var oom: LedgerKeys = .{};
    oom.reset();
    oom.include(std.testing.failing_allocator, "p", "new");
    try std.testing.expect(oom.mayContain("p", "new"));
}

test "ordering: each ordered write names the newest unsettled one, fixed at creation, across settlement and reopen" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-order-tail.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, path, &conn, &t);

    // The first ordered write has nothing before it: an explicit null, in the column and on the wire.
    const m1 = try orderTestMutate(&cl, a, "p", "INSERT", "x");
    var l = try orderTestLink(&cl, a, m1);
    try std.testing.expect(l.ordered and l.column == null and l.payload.? == .null);
    const m2 = try orderTestMutate(&cl, a, "p", "UPDATE", "x");
    l = try orderTestLink(&cl, a, m2);
    try std.testing.expectEqualStrings(m1, l.column.?);
    try std.testing.expectEqualStrings(m1, l.payload.?.string);
    // A table the bridge offers no ordering for: no field, and never a predecessor.
    const m3 = try orderTestMutate(&cl, a, "c", "INSERT", "k");
    l = try orderTestLink(&cl, a, m3);
    try std.testing.expect(!l.ordered and l.column == null and l.payload == null);
    const m4 = try orderTestMutate(&cl, a, "p", "UPDATE", "x");
    try std.testing.expectEqualStrings(m2, (try orderTestLink(&cl, a, m4)).column.?);

    // m4 settles (evaluated, so everything it named was too): the next write names m2, the
    // newest still unsettled, and m4's own link never changes.
    _ = try cl.settleVerdict(a, m4, "{\"status\":\"accepted\"}");
    const m5 = try orderTestMutate(&cl, a, "p", "UPDATE", "x");
    try std.testing.expectEqualStrings(m2, (try orderTestLink(&cl, a, m5)).column.?);
    try std.testing.expectEqualStrings(m1, (try orderTestLink(&cl, a, m2)).payload.?.string);

    // Reopen: the tail is the outbox itself, so the chain continues where it was.
    cl.st.close();
    var conn2 = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn2.deinit();
    var t2: transport.Transport = undefined;
    var again = try orderTestClient(a, path, &conn2, &t2);
    defer again.st.close();
    const m6 = try orderTestMutate(&again, a, "p", "UPDATE", "x");
    try std.testing.expectEqualStrings(m5, (try orderTestLink(&again, a, m6)).column.?);
    try std.testing.expectEqualStrings(m2, (try orderTestLink(&again, a, m5)).payload.?.string);
}

test "ordering: an outbox from before the ordered envelope stays unordered; the first ordered write names none" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-order-migrate.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    {
        var old = try storage.Storage.open(path);
        defer old.close();
        try execDdl(&old,
            \\CREATE TABLE _zebridge_outbox (msg_id TEXT PRIMARY KEY, subject TEXT NOT NULL, payload TEXT NOT NULL,
            \\  tbl TEXT NOT NULL, row_id TEXT NOT NULL, before TEXT, created_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
            \\  published INTEGER NOT NULL DEFAULT 1, retry_at INTEGER NOT NULL DEFAULT 0, tenant TEXT, optimistic TEXT)
        );
        try old.execSimple("INSERT INTO _zebridge_outbox (msg_id, subject, payload, tbl, row_id, created_at) VALUES ('old-1', 's', '{}', 'p', 'y', 1)");
    }
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, path, &conn, &t);
    defer cl.st.close();
    const old_row = try cl.st.query(a, "SELECT ordered, predecessor FROM _zebridge_outbox WHERE msg_id = 'old-1'", &.{});
    try std.testing.expect(old_row[0][0] == .integer and old_row[0][0].integer == 0 and old_row[0][1] == .null);
    const m1 = try orderTestMutate(&cl, a, "p", "INSERT", "x");
    const l = try orderTestLink(&cl, a, m1);
    try std.testing.expect(l.ordered and l.column == null and l.payload.? == .null);
}

test "ordering: held, as the poll loop routes it, moves only the replay deadline; at lease end the same message is replayed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-order-held.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, path, &conn, &t);
    defer cl.st.close();
    const m1 = try orderTestMutate(&cl, a, "p", "INSERT", "x");
    const sent = nowMillis() + 1000; // published: a replay deadline is set
    _ = try cl.st.query(a, "UPDATE _zebridge_outbox SET retry_at = ? WHERE msg_id = ?", &.{ .{ .integer = sent }, .{ .text = m1 } });
    const subject = try std.fmt.allocPrint(a, "mutation_ack.omar.{s}.held", .{m1});
    try std.testing.expectEqual(.held, try cl.routeVerdict(a, subject, "{\"status\":\"held\",\"lease_ms\":30000}"));
    const due = (try cl.st.query(a, "SELECT retry_at FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = m1 }}))[0][0].integer;
    try std.testing.expect(due >= sent + 28_000);
    try std.testing.expectEqual(@as(usize, 0), cl.outcomes.items.len);
    // A shorter lease never brings the replay forward; no lease is no change.
    _ = try cl.routeVerdict(a, subject, "{\"status\":\"held\",\"lease_ms\":10}");
    _ = try cl.routeVerdict(a, subject, "{\"status\":\"held\"}");
    try std.testing.expectEqual(due, (try cl.st.query(a, "SELECT retry_at FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = m1 }}))[0][0].integer);
    // The lease is the replay timer: not due before it ends; at its end the replay selects the
    // same entry, its stored ID and payload (predecessor included) unchanged, for the direct
    // get of its verdict and then the same message again.
    const stored = (try cl.st.query(a, "SELECT payload FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = m1 }}))[0][0].text;
    try std.testing.expectEqual(@as(usize, 0), (try reserveOutbox(&cl.st, a, due - 1)).len);
    const replay = try reserveOutbox(&cl.st, a, due);
    try std.testing.expectEqual(@as(usize, 1), replay.len);
    try std.testing.expectEqualStrings(m1, replay[0][0].text);
    try std.testing.expectEqualStrings(stored, replay[0][2].text);
    // Terminal first, then a delayed held: the outcome stands and nothing comes back.
    try std.testing.expectEqual(.settled, try cl.routeVerdict(a, try std.fmt.allocPrint(a, "mutation_ack.omar.{s}", .{m1}), "{\"status\":\"accepted\"}"));
    try std.testing.expectEqual(.held, try cl.routeVerdict(a, subject, "{\"status\":\"held\",\"lease_ms\":30000}"));
    try std.testing.expectEqual(@as(usize, 0), (try cl.st.query(a, "SELECT msg_id FROM _zebridge_outbox", &.{})).len);
}

test "ordering: a successor's ID is never dated before its predecessor's, after a clock step back and across reopen" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-order-clock.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, path, &conn, &t);
    const m1 = try orderTestMutate(&cl, a, "p", "INSERT", "x");
    const t1 = core.messageIdCreatedMs(m1).?;
    cl.clock_offset_ms = -3_600_000; // the bridge's clock re-estimated an hour back
    const m2 = try orderTestMutate(&cl, a, "p", "UPDATE", "x");
    try std.testing.expectEqual(t1, core.messageIdCreatedMs(m2).?); // equal, not earlier, not invented
    try std.testing.expectEqualStrings(m1, (try orderTestLink(&cl, a, m2)).payload.?.string);
    // An unordered write keeps its own clock: nothing to stay after.
    const u = try orderTestMutate(&cl, a, "c", "INSERT", "k");
    try std.testing.expect(core.messageIdCreatedMs(u).? < t1 - 3_000_000);
    cl.st.close();

    var conn2 = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn2.deinit();
    var t2: transport.Transport = undefined;
    var again = try orderTestClient(a, path, &conn2, &t2);
    defer again.st.close();
    again.clock_offset_ms = -7_200_000; // reopened with an offset two hours back
    const m3 = try orderTestMutate(&again, a, "p", "UPDATE", "x");
    try std.testing.expectEqual(t1, core.messageIdCreatedMs(m3).?);
    try std.testing.expectEqualStrings(m2, (try orderTestLink(&again, a, m3)).column.?);
    // What was queued is unchanged: the IDs (the outbox key) and the payloads' links.
    const rows = try again.st.query(a, "SELECT msg_id FROM _zebridge_outbox WHERE ordered = 1 ORDER BY created_at", &.{});
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings(m1, rows[0][0].text);
    try std.testing.expectEqualStrings(m2, rows[1][0].text);
    try std.testing.expect((try orderTestLink(&again, a, m1)).payload.? == .null);
    try std.testing.expectEqualStrings(m1, (try orderTestLink(&again, a, m2)).payload.?.string);
}

/// One write through `mutateWith`, with its own stamp, as the ordering-mode tests make them.
fn modesWrite(cl: *SyncClient, a: std.mem.Allocator, table: []const u8, op: []const u8, id: []const u8, version: []const u8, after: ?[]const u8, independent: bool) ![]const u8 {
    const key = try parseStoredJson(a, try std.fmt.allocPrint(a, "{{\"id\":\"{s}\"}}", .{id}));
    const values: ?Value = if (std.mem.eql(u8, op, "DELETE")) null else if (std.mem.eql(u8, table, "p")) try parseStoredJson(a, try std.fmt.allocPrint(a, "{{\"title\":\"{s}\"}}", .{version})) else try parseStoredJson(a, "{\"pid\":\"x\"}");
    return cl.mutateWith(a, table, op, key, values, .{ .stamp = version, .after = after, .independent = independent });
}

fn modesOutbox(cl: *SyncClient, a: std.mem.Allocator) !i64 {
    return (try cl.st.query(a, "SELECT count(*) FROM _zebridge_outbox", &.{}))[0][0].integer;
}

fn modesFloorRefusals(cl: *SyncClient) usize {
    var n: usize = 0;
    for (cl.outcomes.items) |o| {
        if (std.mem.indexOf(u8, o, "PredatesGcWatermark") != null) n += 1;
    }
    return n;
}

test "ordering modes: after names its predecessor, independent leaves the tail, across reopen (escaped client)" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = "/tmp/zb-order-modes.sqlite3";
    for ([_][]const u8{ path, path ++ "-wal", path ++ "-shm" }) |f| std.Io.Dir.cwd().deleteFile(std.testing.io, f) catch {};
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, path, &conn, &t);
    cl.opts.client_id = "phone-1.a";

    const wp = try modesWrite(&cl, a, "p", "INSERT", "x", "2026-11-09T10:00:00.000001Z", null, false);
    try std.testing.expect(std.mem.indexOf(u8, wp, "-phone~2D1~2Ea-") != null);
    const wb = try modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000002Z", wp, false);
    const wc = try modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000003Z", wp, false);
    try std.testing.expectEqualStrings(wp, (try orderTestLink(&cl, a, wb)).column.?);
    // wc names wp although wb was the tail when wc was made.
    const lc = try orderTestLink(&cl, a, wc);
    try std.testing.expectEqualStrings(wp, lc.column.?);
    try std.testing.expectEqualStrings(wp, lc.payload.?.string);
    try std.testing.expect(core.messageIdCreatedMs(wc).? >= core.messageIdCreatedMs(wp).?);
    const wi = try modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000004Z", null, true);
    const li = try orderTestLink(&cl, a, wi);
    try std.testing.expect(!li.ordered and li.column == null and li.payload == null);

    // Reopen with all four still queued: the links hold, and a default write follows wc, not wi.
    cl.st.close();
    var conn2 = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn2.deinit();
    var t2: transport.Transport = undefined;
    var again = try orderTestClient(a, path, &conn2, &t2);
    defer again.st.close();
    again.opts.client_id = "phone-1.a";
    try std.testing.expectEqualStrings(wp, (try orderTestLink(&again, a, wc)).column.?);
    const wd = try modesWrite(&again, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000005Z", null, false);
    try std.testing.expectEqualStrings(wc, (try orderTestLink(&again, a, wd)).column.?);
}

test "ordering modes: after a write already gone from the outbox is accepted and dated no earlier than it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    cl.opts.client_id = "phone-1.a";
    const wp = try modesWrite(&cl, a, "p", "INSERT", "x", "2026-11-09T10:00:00.000001Z", null, false);
    _ = try cl.settleVerdict(a, wp, "{\"status\":\"accepted\"}");
    cl.clock_offset_ms = -3_600_000; // the clock an hour behind P's time
    const wc = try modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000002Z", wp, false);
    try std.testing.expectEqualStrings(wp, (try orderTestLink(&cl, a, wc)).column.?);
    try std.testing.expectEqual(core.messageIdCreatedMs(wp), core.messageIdCreatedMs(wc)); // equal, not earlier
}

test "ordering modes: every misuse refuses before anything is written" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    cl.opts.client_id = "phone-1.a";
    const wp = try modesWrite(&cl, a, "p", "INSERT", "x", "2026-11-09T10:00:00.000001Z", null, false);
    const queued = try modesOutbox(&cl, a);
    const shown = (try cl.st.query(a, "SELECT title FROM p WHERE id = 'x'", &.{}))[0][0].text;
    try std.testing.expectError(error.AfterNeedsOrdering, modesWrite(&cl, a, "c", "INSERT", "k", "2026-11-09T10:00:00.000002Z", wp, false));
    try std.testing.expectError(error.AfterNotThisClient, modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000003Z", "legacy-id", false));
    const foreign = try core.messageId(a, nowMillis(), "phone-2", "p", "UPDATE", &.{"x"}, "v");
    try std.testing.expectError(error.AfterNotThisClient, modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000004Z", foreign, false));
    try std.testing.expectError(error.AfterWithIndependent, modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:00.000005Z", wp, true));
    // Self: wp's own version, operation and key, the clock behind wp: the built ID is wp's.
    cl.clock_offset_ms = -3_600_000;
    try std.testing.expectError(error.AfterSelf, modesWrite(&cl, a, "p", "INSERT", "x", "2026-11-09T10:00:00.000001Z", wp, false));
    try std.testing.expectEqual(queued, try modesOutbox(&cl, a));
    try std.testing.expectEqualStrings(shown, (try cl.st.query(a, "SELECT title FROM p WHERE id = 'x'", &.{}))[0][0].text);
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT attempts FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = wp }}))[0][0].integer);
}

test "ordering modes: the GC floor refuses at enqueue (no ID, one outcome) and still at send time" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    cl.opts.client_id = "phone-1.a";
    try cl.st.execSimple("CREATE TABLE zebridge_gc_watermark (watermark TEXT)");
    // Offline: a parent and its child queued; then the floor passes the parent's version only.
    const wp = try modesWrite(&cl, a, "p", "INSERT", "x", "2026-11-09T10:00:00.000001Z", null, false);
    const wc = try modesWrite(&cl, a, "p", "UPDATE", "x", "2026-11-09T10:00:05.000000Z", wp, false);
    try cl.st.execSimple("INSERT INTO zebridge_gc_watermark VALUES ('2026-11-09T10:00:02.000000Z')");
    // At enqueue: a write older than the floor yields no ID, is not applied, and is reported once.
    const queued = try modesOutbox(&cl, a);
    try std.testing.expectError(error.PredatesGcWatermark, modesWrite(&cl, a, "p", "UPDATE", "y", "2026-11-09T10:00:01.000000Z", null, false));
    try std.testing.expectEqual(queued, try modesOutbox(&cl, a));
    try std.testing.expectEqual(@as(usize, 0), (try cl.st.query(a, "SELECT 1 FROM p WHERE id = 'y'", &.{})).len);
    try std.testing.expectEqual(@as(usize, 1), modesFloorRefusals(&cl));
    // At send time (the flush on reconnect): wp, overtaken while offline, is refused once and
    // dropped; wc stays queued naming wp, the documented limit the bridge resolves.
    _ = cl.flushOutboxPass(false) catch {};
    try std.testing.expectEqual(@as(usize, 2), modesFloorRefusals(&cl));
    try std.testing.expectEqual(@as(usize, 0), (try cl.st.query(a, "SELECT 1 FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = wp }})).len);
    try std.testing.expectEqualStrings(wp, (try orderTestLink(&cl, a, wc)).column.?);
}

test "ordering modes: an empty version is refused before anything is queued" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    try std.testing.expectError(error.EmptyVersion, modesWrite(&cl, a, "p", "INSERT", "x", "", null, false));
    try std.testing.expectEqual(@as(i64, 0), try modesOutbox(&cl, a));
}

// ── A queued write belongs to its table incarnation (zb-client-ts's "incarnation: …" tests) ──

fn incTestClient(a: std.mem.Allocator, conn: *@import("nats").Connection, t: *transport.Transport) !SyncClient {
    var cl = try orderTestClient(a, ":memory:", conn, t);
    try cl.st.execSimple("CREATE TABLE IF NOT EXISTS _zbz_generations (tbl TEXT NOT NULL, tenant TEXT NOT NULL DEFAULT '', watermark TEXT, seed_epoch INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (tbl, tenant))");
    try cl.st.execSimple("CREATE TABLE IF NOT EXISTS _zbz_fence (tbl TEXT NOT NULL, tenant TEXT NOT NULL DEFAULT '', joint INTEGER DEFAULT 0, PRIMARY KEY (tbl, tenant))");
    try cl.st.execSimple("INSERT INTO p (id, title) VALUES ('x', 'orig')");
    cl.states.getPtr("p").?.ordering = 0;
    return cl;
}

fn incTestWrite(cl: *SyncClient, a: std.mem.Allocator, title: []const u8) ![]const u8 {
    const key = try parseStoredJson(a, "{\"id\":\"x\"}");
    const values = try parseStoredJson(a, try std.fmt.allocPrint(a, "{{\"title\":\"{s}\"}}", .{title}));
    return cl.mutate(a, "p", "UPDATE", key, values);
}

fn incTestTitle(cl: *SyncClient, a: std.mem.Allocator) ![]const u8 {
    const r = try cl.st.query(a, "SELECT title FROM p WHERE id = 'x'", &.{});
    return if (r.len == 1 and r[0][0] == .text) r[0][0].text else "";
}

fn incTestOutbox(cl: *SyncClient, a: std.mem.Allocator) ![]const []storage.Value {
    return cl.st.query(a, "SELECT msg_id, incarnation, other_incarnation, payload FROM _zebridge_outbox ORDER BY created_at", &.{});
}

test "incarnation: a withheld or unwritable descriptor refuses a new edit before anything is applied or queued; writable null refuses nothing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try incTestClient(a, &conn, &t);
    defer cl.st.close();
    const st = cl.states.getPtr("p").?;
    st.advertised = true;
    st.incarnation = null;
    st.writable = true;
    try std.testing.expectError(error.IncarnationUnknown, incTestWrite(&cl, a, "withheld"));
    st.advertised = false;
    st.writable = false;
    try std.testing.expectError(error.TableNotWritable, incTestWrite(&cl, a, "unwritable"));
    st.advertised = true;
    st.writable = null;
    try std.testing.expectError(error.IncarnationUnknown, incTestWrite(&cl, a, "withheld, writable null"));
    try std.testing.expectEqualStrings("orig", try incTestTitle(&cl, a));
    try std.testing.expectEqual(@as(usize, 0), (try incTestOutbox(&cl, a)).len);
    st.advertised = false;
    st.writable = null;
    _ = try incTestWrite(&cl, a, "legacy");
    try std.testing.expectEqualStrings("legacy", try incTestTitle(&cl, a));
    const ob = try incTestOutbox(&cl, a);
    try std.testing.expect(ob.len == 1 and ob[0][1] == .null);
    try std.testing.expect((try parseStoredJson(a, ob[0][3].text)).object.get("incarnation") == null);
}

test "incarnation: a stamped write carries the scope stamp; seeded before stamps adopts at the same epoch; a replacement in progress refuses" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try incTestClient(a, &conn, &t);
    defer cl.st.close();
    const st = cl.states.getPtr("p").?;
    st.advertised = true;
    st.incarnation = 5;
    st.writable = true;
    st.seed_epoch = 3;
    try std.testing.expectError(error.IncarnationUnknown, incTestWrite(&cl, a, "unknown"));
    try cl.st.execSimple("INSERT INTO _zbz_generations (tbl, tenant, watermark, seed_epoch) VALUES ('p', '_open', 'w', 3)");
    _ = try incTestWrite(&cl, a, "adopted");
    var ob = try incTestOutbox(&cl, a);
    try std.testing.expectEqual(@as(i64, 5), ob[0][1].integer);
    try std.testing.expectEqual(@as(i64, 5), (try parseStoredJson(a, ob[0][3].text)).object.get("incarnation").?.integer);
    try std.testing.expectEqual(@as(i64, 5), (try cl.st.query(a, "SELECT incarnation FROM _zbz_stamp WHERE tbl = 'p' AND tenant = '_open'", &.{}))[0][0].integer);
    try cl.st.execSimple("UPDATE _zbz_stamp SET incarnation = 4 WHERE tbl = 'p'");
    _ = try incTestWrite(&cl, a, "still the old rows");
    ob = try incTestOutbox(&cl, a);
    try std.testing.expectEqual(@as(i64, 4), ob[1][1].integer);
    try cl.st.execSimple("INSERT INTO _zbz_fence (tbl, tenant) VALUES ('p', '_open')");
    try std.testing.expectError(error.ReplacementIncomplete, incTestWrite(&cl, a, "mid-replacement"));
    st.advertised = false;
    try std.testing.expectError(error.ReplacementIncomplete, incTestWrite(&cl, a, "legacy during replacement"));
    try std.testing.expectEqual(@as(usize, 2), (try incTestOutbox(&cl, a)).len);
    try std.testing.expectEqualStrings("still the old rows", try incTestTitle(&cl, a));
}

test "incarnation: a new stamp marks older writes; they are never replayed, and their verdict settles them once without touching the new row" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try incTestClient(a, &conn, &t);
    defer cl.st.close();
    const st = cl.states.getPtr("p").?;
    st.advertised = true;
    st.incarnation = 4;
    st.writable = true;
    try cl.st.execSimple("INSERT INTO _zbz_stamp (tbl, tenant, incarnation) VALUES ('p', '_open', 4)");
    const old = try incTestWrite(&cl, a, "old edit");
    // The table was re-created; its seed installs incarnation 5 over a row of the same key.
    try installStamp(&cl.st, a, .{ .text = "p" }, .{ .text = "_open" }, 5);
    try std.testing.expectEqual(@as(i64, 1), (try incTestOutbox(&cl, a))[0][2].integer);
    try cl.st.execSimple("UPDATE p SET title = 'replacement' WHERE id = 'x'");
    try cl.reapplyPending(a, "p", "_open", true);
    try std.testing.expectEqualStrings("replacement", try incTestTitle(&cl, a));
    // The new row equal in key AND value to the old edit: a check of values alone would take
    // it for the old write's copy and revert it.
    try cl.st.execSimple("UPDATE p SET title = 'old edit' WHERE id = 'x'");
    try std.testing.expect(try cl.settleVerdict(a, old, "{\"status\":\"rejected\",\"reason\":\"TableIncarnationChanged\"}"));
    cl.runUndos();
    try std.testing.expectEqual(@as(usize, 0), (try incTestOutbox(&cl, a)).len);
    try std.testing.expectEqualStrings("old edit", try incTestTitle(&cl, a));
    try std.testing.expectEqual(@as(i64, 0), (try cl.st.query(a, "SELECT count(*) FROM _zbz_undo", &.{}))[0][0].integer);
    var reported: usize = 0;
    for (cl.outcomes.items) |o| if (std.mem.indexOf(u8, o, old) != null) {
        reported += 1;
        try std.testing.expect(std.mem.indexOf(u8, o, "TableIncarnationChanged") != null);
    };
    try std.testing.expectEqual(@as(usize, 1), reported);
}

test "incarnation: a dropped table keeps its stamped writes for the bridge to settle and discards unstamped ones" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try incTestClient(a, &conn, &t);
    defer cl.st.close();
    _ = try incTestWrite(&cl, a, "legacy");
    const st = cl.states.getPtr("p").?;
    st.advertised = true;
    st.incarnation = 4;
    st.writable = true;
    try cl.st.execSimple("INSERT INTO _zbz_stamp (tbl, tenant, incarnation) VALUES ('p', '_open', 4)");
    _ = try incTestWrite(&cl, a, "stamped");
    try discardOutbox(&cl.st, a, "p", "dropped");
    const ob = try incTestOutbox(&cl, a);
    try std.testing.expect(ob.len == 1 and ob[0][1].integer == 4 and ob[0][2].integer == 1);
}

test "enqueue fails closed when scope metadata cannot be read" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try incTestClient(a, &conn, &t);
    defer cl.st.close();
    const state = cl.states.getPtr("p").?;
    state.advertised = true;
    state.incarnation = 5;
    try cl.st.execSimple("INSERT INTO _zbz_stamp VALUES ('p', '_open', 5)");
    for ([_][]const u8{ "_zbz_fence", "_zbz_generations", "_zbz_stamp" }) |table| {
        try cl.st.execSimple(try std.fmt.allocPrintSentinel(a, "ALTER TABLE {s} RENAME TO unavailable", .{table}, 0));
        if (incTestWrite(&cl, a, "blocked")) |_| {
            return error.TestExpectedError;
        } else |err| switch (err) {
            // SQLite may recompile a cached statement at step time after the rename.
            error.PrepareFailed, error.StepFailed => {},
            else => return err,
        }
        try std.testing.expectEqualStrings("orig", try incTestTitle(&cl, a));
        try std.testing.expectEqual(@as(usize, 0), (try incTestOutbox(&cl, a)).len);
        try cl.st.execSimple(try std.fmt.allocPrintSentinel(a, "ALTER TABLE unavailable RENAME TO {s}", .{table}, 0));
    }
}

test "failed outbox insert rolls back stamp adoption and optimistic UPDATE across reopen" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/atomic.sqlite3", .{dir}, 0);
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    {
        var cl = try orderTestClient(a, path, &conn, &t);
        defer cl.st.close();
        const state = cl.states.getPtr("p").?;
        state.advertised = true;
        state.incarnation = 5;
        state.seed_epoch = 3;
        try cl.st.execSimple("INSERT INTO p VALUES ('x','orig')");
        try cl.st.execSimple("INSERT INTO _zbz_generations (tbl,tenant,watermark,seed_epoch) VALUES ('p','_open','w',3)");
        try cl.st.execSimple("CREATE TRIGGER refuse_insert BEFORE INSERT ON _zebridge_outbox BEGIN SELECT RAISE(ABORT,'injected refusal'); END");
        try std.testing.expectError(error.StepFailed, incTestWrite(&cl, a, "must roll back"));
    }
    var reopened = try orderTestClient(a, path, &conn, &t);
    defer reopened.st.close();
    try std.testing.expectEqualStrings("orig", try incTestTitle(&reopened, a));
    try std.testing.expectEqual(@as(usize, 0), (try incTestOutbox(&reopened, a)).len);
    try std.testing.expectEqual(@as(usize, 0), (try reopened.st.query(a, "SELECT * FROM _zbz_stamp", &.{})).len);
}

test "the user's own write is synced to disk, rows from the stream are not" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    // The setting in force while the outbox row is written, seen from inside its transaction.
    try cl.st.execSimple("CREATE TABLE seen (synchronous INTEGER)");
    try cl.st.execSimple("CREATE TRIGGER look AFTER INSERT ON _zebridge_outbox BEGIN INSERT INTO seen SELECT synchronous FROM pragma_synchronous; END");
    _ = try incTestWrite(&cl, a, "mine");
    const seen = try cl.st.query(a, "SELECT synchronous FROM seen", &.{});
    try std.testing.expectEqual(@as(usize, 1), seen.len);
    try std.testing.expectEqual(@as(i64, 2), seen[0][0].integer); // FULL
    const after = try cl.st.query(a, "SELECT synchronous FROM pragma_synchronous", &.{});
    try std.testing.expectEqual(@as(i64, 1), after[0][0].integer); // NORMAL
}

test "an idle check NATS leaves unanswered is asked again, twice, before the consumer counts as gone" {
    for ([_]anyerror{ error.ConsumerNotFound, error.StreamNotFound }) |e| try std.testing.expect(SyncClient.saysGone(e));
    for ([_]anyerror{ error.Timeout, error.NoResponders, error.ClusterNotAvail }) |e| try std.testing.expect(!SyncClient.saysGone(e));
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    var tl: SyncClient.Tail = .{ .stream = "CDC_acme", .sub = undefined };
    for (0..2) |_| {
        const wait = cl.afterSilence(&tl, 100_000).?;
        try std.testing.expect(wait >= SyncClient.silent_recheck_ms and wait < 2 * SyncClient.silent_recheck_ms);
        try std.testing.expectEqual(100_000 + wait, tl.watch_ms + SyncClient.tail_watch_ms);
    }
    try std.testing.expectEqual(null, cl.afterSilence(&tl, 100_000));
}

test "outbox: a send after a reconnection takes the older writes with it, and none is handed to a link that is down" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    const old = try orderTestMutate(&cl, a, "p", "INSERT", "x");
    _ = try cl.st.query(a, "UPDATE _zebridge_outbox SET retry_at = ?, attempts = 1", &.{.{ .integer = nowMillis() + 5_000 }}); // sent, then lost
    _ = try orderTestMutate(&cl, a, "p", "UPDATE", "x");
    conn.status = .reconnecting;
    defer conn.status = .initialized;
    _ = conn.reconnect_epoch.fetchAdd(1, .release); // the poll has not seen it
    try std.testing.expectError(error.NotConnected, cl.flushOutboxPass(false)); // what `mutate` calls
    try std.testing.expectEqual(@as(i64, 2), (try cl.st.query(a, "SELECT attempts FROM _zebridge_outbox WHERE msg_id = ?", &.{.{ .text = old }}))[0][0].integer);
    try std.testing.expectEqual(@as(usize, 0), conn.pending_buffer.getBytesAvailable()); // nats.zig sends what is kept there first
}

test "reconnect hold: consumers re-open after a random part of the spread, never on the first connection" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var conn = @import("nats").Connection.init(a, std.testing.io, .{});
    defer conn.deinit();
    var t: transport.Transport = undefined;
    var cl = try orderTestClient(a, ":memory:", &conn, &t);
    defer cl.st.close();
    try std.testing.expect(!cl.reconnectHold()); // the first connection: nothing to spread
    var held: usize = 0;
    for (0..20) |_| {
        _ = conn.reconnect_epoch.fetchAdd(1, .release);
        const before = @divTrunc(usMono(), 1000);
        if (cl.reconnectHold()) held += 1;
        try std.testing.expect(cl.reopen_after_ms < before + SyncClient.reconnect_spread_ms + 1_000);
    }
    try std.testing.expect(held >= 18); // a hold under 1 ms is possible, twice in 20 is not
    cl.reopen_after_ms = 0;
    try std.testing.expect(!cl.reconnectHold()); // the same epoch: no new hold
}
