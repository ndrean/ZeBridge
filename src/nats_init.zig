//! `bridge --init-nats`: the whole NATS identity stack, generated — no nsc (§10ch).
//!
//! The friction it removes: to run ZeBridge under operator mode you need an operator,
//! an account carrying three SCOPED signing keys (the client template with
//! `{{tag(tenant)}}` / `{{name()}}` substitutions, the responder template — a service
//! that answers queries and never writes, §10hk — and the service key), a bridge user
//! under the service scope, creds files, and a server conf with the resolver preload.
//! That was `nsc add operator` / `nsc add account` / a 90-line bootstrap script — a
//! wall for anyone who just wants to try the bridge.
//!
//! Two modes, and an update:
//!   dev              10 seconds flat: an OPEN server conf (JetStream on, no auth at
//!                    all) plus a matching .env.nats. No JWT in sight. Enrollment
//!                    stays off (no ZB_SIGNING_SEED) — the bridge already treats that
//!                    as "endpoint dark". Loudly marked dev-only.
//!   operator         the full stack, self-contained: every key generated here, the
//!                    operator and account JWTs minted by `jwt_mint.signClaims`, the
//!                    client template's subject list derived FROM THE TOPOLOGY —
//!                    grammar renames propagate instead of drifting from a shell
//!                    script — and .env.nats ready for enrollment (`ZB_SIGNING_SEED`
//!                    is the scoped client key, exactly what /enroll mints with).
//!                    Every seed also goes to operator.store (0600), which the bridge
//!                    never reads: the operator and account seeds live ONLY there.
//!   --update         after a grammar change: re-sign the account from operator.store
//!                    with the same keys, templates re-derived, revocations kept. Only
//!                    the account's preload line changes; issued creds stay valid.
//!   --rotate-client-key  the same re-signing with a NEW client signing key, for a leaked
//!                    ZB_SIGNING_SEED: after a reload NATS refuses every client JWT the old
//!                    key signed, forged or genuine, and genuine devices renew at once
//!                    (/renew proves the device key, not the old JWT). The responder and
//!                    service keys, the bridge's creds and the revocations stay as they are.
//!
//! ⚠️ Never overwrites: an existing target file aborts the run (--force to override).
//! Seeds are credentials; clobbering them silently would orphan a running system.
const std = @import("std");
const nats = @import("nats");
const leaf_scope = @import("leaf_scope.zig");
const jwt_mint = @import("jwt_mint.zig");
const topology_mod = @import("topology.zig");
const c = @import("c_imports.zig").c;

const out = std.debug.print;

const Mode = enum { dev, operator };

const KeyPair = struct {
    seed_buf: [nats.nkeys.seed_text_len]u8 = undefined,
    pub_buf: [nats.nkeys.public_key_text_len]u8 = undefined,
    seed_len: usize = 0,
    pub_len: usize = 0,

    fn seed(self: *const KeyPair) []const u8 {
        return self.seed_buf[0..self.seed_len];
    }
    fn public(self: *const KeyPair) []const u8 {
        return self.pub_buf[0..self.pub_len];
    }
};

/// Generate one nkey pair of the given type — the `--gen-nkey` recipe, typed.
fn genKey(io: std.Io, key_type: nats.nkeys.KeyType) !KeyPair {
    var kp = KeyPair{};
    const ed = std.crypto.sign.Ed25519.KeyPair.generate(io);
    const s = nats.nkeys.encodeSeed(key_type, &ed.secret_key.seed(), &kp.seed_buf);
    kp.seed_len = s.len;
    // Round-tripped, like --gen-nkey: derive the public text from the seed TEXT about
    // to be written, so an unreadable seed never leaves this function.
    var skp = try nats.nkeys.SeedKeyPair.fromSeed(kp.seed());
    defer skp.wipe();
    const p = skp.publicKeyText(&kp.pub_buf);
    kp.pub_len = p.len;
    return kp;
}

/// A key pair from its seed text — how `--update` gets back the keys `--init-nats` made.
fn keyFromSeed(seed_text: []const u8) !KeyPair {
    var kp = KeyPair{};
    if (seed_text.len > kp.seed_buf.len) return error.BadSeed;
    @memcpy(kp.seed_buf[0..seed_text.len], seed_text);
    kp.seed_len = seed_text.len;
    var skp = try nats.nkeys.SeedKeyPair.fromSeed(kp.seed());
    defer skp.wipe();
    kp.pub_len = skp.publicKeyText(&kp.pub_buf).len;
    return kp;
}

/// A file holding a seed: mode 0600, so another user on the host cannot read it.
fn writeSecret(io: std.Io, path: []const u8, bytes: []const u8, force: bool) !void {
    return writeFileMode(io, path, bytes, force, @fromBackingInt(@intCast(0o600)));
}

fn writeFile(io: std.Io, path: []const u8, bytes: []const u8, force: bool) !void {
    return writeFileMode(io, path, bytes, force, .default_file);
}

fn writeFileMode(io: std.Io, path: []const u8, bytes: []const u8, force: bool, permissions: std.Io.File.Permissions) !void {
    if (!force) {
        if (std.Io.Dir.cwd().openFile(io, path, .{})) |f| {
            var fv = f;
            fv.close(io);
            out("🔴 refusing to overwrite {s} (pass --force to allow) — seeds are credentials\n", .{path});
            return error.WouldOverwrite;
        } else |_| {}
    }
    return @import("atomic_file.zig").write(io, path, bytes, permissions);
}

/// The scoped CLIENT template's allow lists, from the topology — the single grant
/// block every principal inherits (jwt-bootstrap.sh's list, ported; see PROTOCOL §7.4b
/// for why mutation verdicts are DIRECT.GET and never a consumer).
/// The two edge roles (§10hk). They share the read side — the streams, the KV buckets,
/// the seed objects, the acks, the JetStream API replies on the inbox. A client adds its
/// write side: mutations under its own name, its heartbeat key, asking its tenant's
/// services. A responder adds the answering side — subscribing `query.<tenant>.<name>`
/// for its tenants and publishing replies to any inbox — and nothing of the write side:
/// a service that answers from a replica cannot write to PostgreSQL through the bridge.
const Role = enum { client, responder, archiver, sensor };

/// The account's scoped signing keys, by role. `archiver` and `sensor` (readings,
/// examples/16-archive) came later: `--update` adds them to an older store.
const SigningKeys = struct { client: []const u8, responder: []const u8, service: []const u8, archiver: []const u8, sensor: []const u8 };

/// The JetStream API prefix for a domain: none is the server's own `$JS.API.`; a name
/// is `$JS.<name>.API.` — what a client on a leaf node dials to reach the hub's
/// JetStream. The running bridge builds the same subjects from NATS_JS_DOMAIN
/// (`JetStreamOptions.domain`), and /enroll hands the name to every client.
fn jsApiPrefix(a: std.mem.Allocator, domain: ?[]const u8) ![]const u8 {
    const d = domain orelse return "$JS.API.";
    return std.fmt.allocPrint(a, "$JS.{s}.API.", .{d});
}

test "roleAllows names the API under the domain's prefix, or the plain one" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const plain = try roleAllows(aa, &owned.topology, .client, try jsApiPrefix(aa, null));
    try std.testing.expect(std.mem.find(u8, plain.pub_json, "\"$JS.API.INFO\"") != null);
    try std.testing.expect(std.mem.find(u8, plain.pub_json, "$JS.hub.") == null);
    const hub = try roleAllows(aa, &owned.topology, .responder, try jsApiPrefix(aa, "hub"));
    try std.testing.expect(std.mem.find(u8, hub.pub_json, "\"$JS.hub.API.INFO\"") != null);
    // roleAllows renders ONE prefix; roleAllowsFor adds the plain one beside a domain.
    try std.testing.expect(std.mem.find(u8, hub.pub_json, "$JS.API.") == null);
    // The ack subjects carry the domain too: both forms, of the role's own streams.
    try std.testing.expect(has(hub.pub_json, "$JS.ACK.*.*.CDC_{{tag(tenant)}}.>"));
    try std.testing.expect(has(hub.pub_json, "$JS.ACK.CDC_{{tag(tenant)}}.>"));
}

test "acks: a role acks only on streams it consumes, never another consumer's" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const mut = owned.topology.stream_mutations;
    var bridge_plain: [128]u8 = undefined;
    var bridge_domain: [128]u8 = undefined;
    const plain = try std.fmt.bufPrint(&bridge_plain, "$JS.ACK.{s}.bridge_mutations_worker.1.7.7.0.0", .{mut});
    const domain = try std.fmt.bufPrint(&bridge_domain, "$JS.ACK.hub.ABC.{s}.bridge_mutations_worker.1.7.7.0.0.x", .{mut});
    inline for (.{ Role.client, Role.responder, Role.archiver }) |role| {
        for ([_]?[]const u8{ null, "hub" }) |dom| {
            const g = try roleAllowsFor(aa, &owned.topology, role, dom);
            try std.testing.expect(!has(g.pub_json, "$JS.ACK.>"));
            try std.testing.expect(!allowedBy(g.pub_json, plain));
            try std.testing.expect(!allowedBy(g.pub_json, domain));
            try std.testing.expect(!allowedBy(g.pub_json, "$JS.ACK.CDC_other.zbz1.1.7.7.0.0"));
        }
    }
    // What each still needs: its own consumers' acks, plain and under a domain.
    const cl = try roleAllowsFor(aa, &owned.topology, .client, "hub");
    try std.testing.expect(allowedBy(cl.pub_json, "$JS.ACK.CDC_{{tag(tenant)}}.zbz1.1.7.7.0.0"));
    try std.testing.expect(allowedBy(cl.pub_json, "$JS.ACK.hub.ABC.OBJ_gen-{{tag(tenant)}}.zbz1.1.7.7.0.0.x"));
    try std.testing.expect(allowedBy(cl.pub_json, "$JS.ACK.CDC_PUBLIC.zbz1.1.7.7.0.0"));
    try std.testing.expect(allowedBy(cl.pub_json, "$JS.ACK.OBJ_res-_default.zbz1.1.7.7.0.0"));
    const ar = try roleAllowsFor(aa, &owned.topology, .archiver, null);
    try std.testing.expect(allowedBy(ar.pub_json, "$JS.ACK.READINGS_{{tag(tenant)}}.c.1.7.7.0.0"));
    try std.testing.expect(!allowedBy(ar.pub_json, "$JS.ACK.CDC_{{tag(tenant)}}.c.1.7.7.0.0"));
}

fn has(list: []const u8, item: []const u8) bool {
    var buf: [256]u8 = undefined;
    const quoted = std.fmt.bufPrint(&buf, "\"{s}\"", .{item}) catch return false;
    return std.mem.find(u8, list, quoted) != null;
}

test "readings: a responder reads its tenant's readings and manifest, and writes neither" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const r = try roleAllowsFor(aa, &owned.topology, .responder, null);
    for ([_][]const u8{
        "$JS.API.CONSUMER.CREATE.READINGS_{{tag(tenant)}}",
        "$JS.API.CONSUMER.CREATE.READINGS_{{tag(tenant)}}.>",
        "$JS.API.CONSUMER.MSG.NEXT.READINGS_{{tag(tenant)}}.>",
        "$JS.API.STREAM.INFO.READINGS_{{tag(tenant)}}",
        "$JS.API.DIRECT.GET.KV_time_manifests.$KV.time_manifests.{{tag(tenant)}}.>",
        // the open tenant's readings, as for CDC_PUBLIC
        "$JS.API.CONSUMER.CREATE.READINGS__default",
        "$JS.API.DIRECT.GET.KV_time_manifests.$KV.time_manifests._default.>",
        "$JS.FC.>",
    }) |want| if (!has(r.pub_json, want)) {
        std.debug.print("responder lacks {s}\n", .{want});
        return error.TestExpectedEqual;
    };
    // No write to a manifest, and no way to list every tenant's keys (§10jr).
    try std.testing.expect(std.mem.find(u8, r.pub_json, "\"$KV.time_manifests.") == null);
    try std.testing.expect(std.mem.find(u8, r.pub_json, "STREAM.INFO.KV_time_manifests") == null);
    try std.testing.expect(std.mem.find(u8, r.pub_json, "CONSUMER.CREATE.KV_time_manifests") == null);
    try std.testing.expect(std.mem.find(u8, r.pub_json, "STREAM.MSG.GET.KV_time_manifests") == null);
    // A client gets none of it: it asks a responder.
    const cl = try roleAllowsFor(aa, &owned.topology, .client, null);
    try std.testing.expect(std.mem.find(u8, cl.pub_json, "READINGS_") == null);
    try std.testing.expect(std.mem.find(u8, cl.pub_json, "time_manifests") == null);
}

test "readings: an archiver reads its tenant's stream and writes its manifest, nothing else" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const r = try roleAllowsFor(aa, &owned.topology, .archiver, "hub");
    for ([_][]const u8{
        "$JS.API.CONSUMER.CREATE.READINGS_{{tag(tenant)}}",
        "$JS.hub.API.CONSUMER.CREATE.READINGS_{{tag(tenant)}}",
        "$JS.API.STREAM.INFO.READINGS_{{tag(tenant)}}",
        "$JS.API.DIRECT.GET.KV_time_manifests.$KV.time_manifests.{{tag(tenant)}}.>",
        "$KV.time_manifests.{{tag(tenant)}}.>",
        "$JS.hub.API.$KV.time_manifests.{{tag(tenant)}}.>",
        "$JS.ACK.READINGS_{{tag(tenant)}}.>",
        "$JS.ACK.*.*.READINGS_{{tag(tenant)}}.>",
        "$JS.FC.>",
    }) |want| if (!has(r.pub_json, want)) {
        std.debug.print("archiver lacks {s}\n", .{want});
        return error.TestExpectedEqual;
    };
    // Its own tenant only: no open line, no CDC, no query, no write path, no stream admin.
    for ([_][]const u8{ "READINGS__default", "CDC_", "query.", "mutation.", "STREAM.CREATE", "STREAM.DELETE", "STREAM.UPDATE", "_default.>" }) |never| {
        if (std.mem.find(u8, r.pub_json, never) != null) {
            std.debug.print("archiver may {s}\n", .{never});
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expectEqualStrings("\"_INBOX.{{name()}}.>\"", r.sub_json);
}

test "readings: a sensor publishes its own readings and nothing else" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const r = try roleAllowsFor(aa, &owned.topology, .sensor, "hub");
    try std.testing.expectEqualStrings("\"sensors.{{tag(tenant)}}.{{name()}}.>\"", r.pub_json);
    try std.testing.expectEqualStrings("", r.sub_json);
}

test "readings: the account carries the archiver and the sensor keys; the sensor's is a bearer, MQTT or NATS" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const io = std.testing.io;
    const op = try genKey(io, .operator);
    const acct = try genKey(io, .account);
    const sk = try genKey(io, .account);
    var op_skp = try nats.nkeys.SeedKeyPair.fromSeed(op.seed());
    defer op_skp.wipe();
    const jwt = try accountJwt(aa, &owned.topology, null, 1, &op_skp, op.public(), acct.public(), .{ .client = sk.public(), .responder = sk.public(), .service = sk.public(), .archiver = sk.public(), .sensor = sk.public() }, "");
    const claims = jwtClaims(aa, jwt).?;
    try std.testing.expect(std.mem.find(u8, claims, "\"role\":\"archiver\"") != null);
    const sensor = claims[std.mem.find(u8, claims, "\"role\":\"sensor\"").?..];
    try std.testing.expect(std.mem.find(u8, sensor, "\"bearer_token\":true") != null);
    // An EMPTY sub permission is no limit at all: measured, a sensor read every tenant's
    // CDC, queries and inboxes. Subscribing must be denied outright.
    try std.testing.expect(std.mem.startsWith(u8, sensor[std.mem.find(u8, sensor, "\"sub\":").?..], "\"sub\":{\"deny\":[\"\\u003e\"]}"));
    try std.testing.expect(std.mem.find(u8, sensor, "\"allowed_connection_types\":[\"STANDARD\",\"MQTT\"]") != null);
}

test "readings: a leaf carries its sensors' readings to the hub" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const l = try scopedLeafAllows(aa, &owned.topology, "hub", false, "edge1", &.{"acme"});
    try std.testing.expect(has(l.pub_json, "sensors.acme.>"));
    try std.testing.expect(!allowedBy(l.pub_json, "sensors.other.device.reading"));
}

test "readings: --update gives an older store the archiver and sensor keys, and keeps the others" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const old = "OPERATOR_SEED=SOAAA\nSK_CLIENT_SEED=SAAAA\nSK_RESPONDER_SEED=SABBB\nSK_SERVICE_SEED=SACCC\n";
    const r = try addMissingKeys(aa, std.testing.io, old);
    try std.testing.expectEqual(@as(usize, 2), r.added);
    try std.testing.expectEqualStrings("SABBB", storeValue(r.store, "SK_RESPONDER_SEED").?);
    try std.testing.expect(std.mem.startsWith(u8, storeValue(r.store, "SK_ARCHIVER_SEED").?, "SA"));
    try std.testing.expect(std.mem.startsWith(u8, storeValue(r.store, "SK_SENSOR_SEED").?, "SA"));
    const again = try addMissingKeys(aa, std.testing.io, r.store);
    try std.testing.expectEqual(@as(usize, 0), again.added);
    try std.testing.expectEqualStrings(r.store, again.store);
}

/// `js_api` is the JetStream API prefix the grants name — `$JS.API.` or, with a
/// domain, `$JS.<domain>.API.` (see `jsApiPrefix`): a client reaches JetStream only
/// through subjects under it, so the grants and the deployment must agree.
fn roleAllows(
    a: std.mem.Allocator,
    topo: *const topology_mod.Topology,
    role: Role,
    js_api: []const u8,
) !struct {
    pub_json: []u8,
    sub_json: []u8,
} {
    const cdc_pre = topo.cdc_stream_prefix; // "CDC_"
    const cdc_pub = topo.cdc_stream_public; // "CDC_PUBLIC"
    const kv_schemas = topo.kv_schemas;
    const kv_gens = topo.kv_generations;
    const kv_tenants = topo.kv_tenants;
    const kv_live = topo.kv_live;
    const obj_pre = topo.generation_bucket_prefix; // "gen-"
    const open = topo.open_tenant; // "_default"
    const subj_cdc = topo.subject_cdc_prefix; // "cdc"
    const subj_mut = topo.subject_mutations_prefix; // "mutation"
    const subj_ack = topo.mutation_ack_prefix; // "mutation_ack"
    const verdicts = topo.stream_verdicts; // "VERDICTS"
    const subj_query = topo.query_prefix; // "query" (§10hj: a service answers, a client asks)
    const res_pre = topo.results_bucket_prefix; // "res-" (§10hq: answers too large for one message)

    var pubs: std.ArrayList([]u8) = .empty;
    var subs: std.ArrayList([]u8) = .empty;
    if (role == .archiver or role == .sensor) {
        const r = try readingsRoleAllows(a, topo, role, js_api);
        return .{ .pub_json = r.pub_json, .sub_json = r.sub_json };
    }
    const P = struct {
        fn add(
            list: *std.ArrayList([]u8),
            alloc: std.mem.Allocator,
            comptime fmt: []const u8,
            args: anytype,
        ) !void {
            try list.append(
                alloc,
                try std.fmt.allocPrint(alloc, fmt, args),
            );
        }
    };

    if (role == .client) try P.add(&pubs, a, "{s}.{{{{name()}}}}.>", .{subj_mut});

    try P.add(&pubs, a, "{s}INFO", .{js_api});

    inline for (.{ "CONSUMER.CREATE", "CONSUMER.INFO", "CONSUMER.MSG.NEXT" }) |op| {
        // tenant stream, public stream, the schemas KV — CREATE also bare (no filter).
        // NOT the generations KV (§10jr): a consumer reads the whole stream, so it let a
        // client list and watch every tenant's manifests; clients read theirs by DIRECT
        // GET of an exact, tenant-scoped key, which is all they need.
        if (std.mem.eql(u8, op, "CONSUMER.CREATE")) {
            try P.add(&pubs, a, "{s}{s}.{s}{{{{tag(tenant)}}}}", .{ js_api, op, cdc_pre });
            try P.add(&pubs, a, "{s}{s}.{s}", .{ js_api, op, cdc_pub });
            try P.add(&pubs, a, "{s}{s}.KV_{s}", .{ js_api, op, kv_schemas });
            try P.add(&pubs, a, "{s}{s}.OBJ_{s}{{{{tag(tenant)}}}}", .{ js_api, op, obj_pre });
            try P.add(&pubs, a, "{s}{s}.OBJ_{s}{s}", .{ js_api, op, obj_pre, open });
        }
        try P.add(&pubs, a, "{s}{s}.{s}{{{{tag(tenant)}}}}.>", .{ js_api, op, cdc_pre });
        try P.add(&pubs, a, "{s}{s}.{s}.>", .{ js_api, op, cdc_pub });
        try P.add(&pubs, a, "{s}{s}.KV_{s}.>", .{ js_api, op, kv_schemas });
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{{{{tag(tenant)}}}}.>", .{ js_api, op, obj_pre });
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{s}.>", .{ js_api, op, obj_pre, open });
    }
    try P.add(&pubs, a, "{s}STREAM.INFO.{s}{{{{tag(tenant)}}}}", .{ js_api, cdc_pre });
    try P.add(&pubs, a, "{s}STREAM.INFO.{s}", .{ js_api, cdc_pub });
    try P.add(&pubs, a, "{s}STREAM.INFO.KV_{s}", .{ js_api, kv_schemas });
    // §10jr: NOT KV_generations / KV_tenants — STREAM.INFO's `subjects_filter` (in the
    // body, where no grant reaches) lists every key: every tenant's manifests, every
    // principal. Clients bind those buckets without asking (nats.zig kvBind, nats.js
    // Kvm.open) and read their exact keys by direct get.
    try P.add(&pubs, a, "{s}STREAM.INFO.OBJ_{s}{{{{tag(tenant)}}}}", .{ js_api, obj_pre });
    try P.add(&pubs, a, "{s}STREAM.INFO.OBJ_{s}{s}", .{ js_api, obj_pre, open });
    try P.add(&pubs, a, "{s}STREAM.MSG.GET.KV_{s}", .{ js_api, kv_schemas });
    try P.add(&pubs, a, "{s}STREAM.MSG.GET.OBJ_{s}{{{{tag(tenant)}}}}", .{ js_api, obj_pre });
    try P.add(&pubs, a, "{s}STREAM.MSG.GET.OBJ_{s}{s}", .{ js_api, obj_pre, open });
    try P.add(&pubs, a, "{s}DIRECT.GET.KV_{s}.>", .{ js_api, kv_schemas });
    try P.add(&pubs, a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{{{{tag(tenant)}}}}.>", .{ js_api, kv_gens, kv_gens });
    try P.add(&pubs, a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{s}.>", .{ js_api, kv_gens, kv_gens, open });
    try P.add(&pubs, a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{{{{name()}}}}", .{ js_api, kv_tenants, kv_tenants });
    try P.add(&pubs, a, "{s}DIRECT.GET.OBJ_{s}{{{{tag(tenant)}}}}.>", .{ js_api, obj_pre });
    try P.add(&pubs, a, "{s}DIRECT.GET.OBJ_{s}{s}.>", .{ js_api, obj_pre, open });
    // The message at the client's position, by sequence, at each reconnect: a stream NATS rewrote
    // after a power loss hands old sequence numbers to new messages. Nothing new is read: the
    // client's consumer already delivers every message of these two streams.
    try P.add(&pubs, a, "{s}DIRECT.GET.{s}{{{{tag(tenant)}}}}", .{ js_api, cdc_pre });
    try P.add(&pubs, a, "{s}DIRECT.GET.{s}", .{ js_api, cdc_pub });
    // §10hq: the ANSWER bucket of a tenant. A client READS it: an answer too large for
    // one message names an object, and the library fetches it so the host never sees the
    // difference. A responder also CREATES and WRITES it, below.
    inline for (.{ "STREAM.INFO", "DIRECT.GET", "CONSUMER.CREATE", "CONSUMER.INFO", "CONSUMER.MSG.NEXT", "STREAM.MSG.GET" }) |op| {
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{{{{tag(tenant)}}}}", .{ js_api, op, res_pre });
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{{{{tag(tenant)}}}}.>", .{ js_api, op, res_pre });
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{s}", .{ js_api, op, res_pre, open });
        try P.add(&pubs, a, "{s}{s}.OBJ_{s}{s}.>", .{ js_api, op, res_pre, open });
    }

    // Acks only on the streams this role may consume (`ackOn`): the CDC streams, the
    // schemas KV, the seed objects and the answer buckets.
    try ackOn(a, &pubs, "{s}{{{{tag(tenant)}}}}", .{cdc_pre});
    try ackOn(a, &pubs, "{s}", .{cdc_pub});
    try ackOn(a, &pubs, "KV_{s}", .{kv_schemas});
    inline for (.{ obj_pre, res_pre }) |bucket| {
        try ackOn(a, &pubs, "OBJ_{s}{{{{tag(tenant)}}}}", .{bucket});
        try ackOn(a, &pubs, "OBJ_{s}{s}", .{ bucket, open });
    }
    // Its own verdict marker, both roles: the revocation check at connect reads
    // `mutation_ack.<name>.revoked` (§10hl) — a responder is a principal too.
    try P.add(&pubs, a, "{s}DIRECT.GET.{s}.{s}.{{{{name()}}}}.>", .{ js_api, verdicts, subj_ack });
    switch (role) {
        .client => {
            // §10dc: the fleet heartbeat — a client may write ONLY its own key. With a
            // domain the put goes through `$JS.<domain>.API.$KV.` (§10lk): a leaf never
            // sees a bare `$KV.>`. roleAllowsFor merges this with the plain call's bare key.
            const kv_put: []const u8 = if (std.mem.eql(u8, js_api, "$JS.API.")) "" else js_api;
            try P.add(&pubs, a, "{s}$KV.{s}.{{{{tag(tenant)}}}}.{{{{name()}}}}", .{ kv_put, kv_live });
            try P.add(&pubs, a, "{s}$KV.{s}.{s}.{{{{name()}}}}", .{ kv_put, kv_live, open });
            // §10hj: a client may ASK its tenant's services (request/reply; the reply lands on
            // its own inbox, granted below).
            try P.add(&pubs, a, "{s}.{{{{tag(tenant)}}}}.>", .{subj_query});
            try P.add(&pubs, a, "{s}.{s}.>", .{ subj_query, open });
        },
        .responder => {
            // §10hk: a responder ANSWERS its tenants' queries — the reply goes to the
            // asker's inbox, whichever it is.
            try P.add(&pubs, a, "_INBOX.>", .{});
            // §10hq: and it WRITES the answers too large to send inline — creating the
            // tenant's answer bucket on first use, then publishing the object's chunks.
            try P.add(&pubs, a, "{s}STREAM.CREATE.OBJ_{s}{{{{tag(tenant)}}}}", .{ js_api, res_pre });
            try P.add(&pubs, a, "{s}STREAM.CREATE.OBJ_{s}{s}", .{ js_api, res_pre, open });
            try P.add(&pubs, a, "$O.{s}{{{{tag(tenant)}}}}.>", .{res_pre});
            try P.add(&pubs, a, "$O.{s}{s}.>", .{ res_pre, open });
            try P.add(&subs, a, "{s}.{{{{tag(tenant)}}}}.>", .{subj_query});
            try P.add(&subs, a, "{s}.{s}.>", .{ subj_query, open });
            // Readings (examples/16-archive): its tenants' streams and manifests, and the
            // open tenant's, read only. The manifest by DIRECT GET of its exact key: no
            // consumer and no STREAM.INFO on the bucket, which could list every tenant's
            // keys (§10jr).
            try readingsRead(a, &pubs, topo, js_api, "{{tag(tenant)}}");
            try readingsRead(a, &pubs, topo, js_api, open);
            try ackOn(a, &pubs, "{s}{{{{tag(tenant)}}}}", .{topo.readings_stream_prefix});
            try ackOn(a, &pubs, "{s}{s}", .{ topo.readings_stream_prefix, open });
            try P.add(&pubs, a, "$JS.FC.>", .{});
        },
        .archiver, .sensor => unreachable,
    }
    // Its own verdict subject, both roles: libzb subscribes it at connect, before it knows
    // whether it will ever write; a responder's never carries anything (§10hl).
    try P.add(&subs, a, "{s}.{{{{name()}}}}.>", .{subj_ack});
    try P.add(&subs, a, "{s}.{{{{tag(tenant)}}}}.>", .{subj_cdc});
    try P.add(&subs, a, "{s}.{s}.>", .{ subj_cdc, open });
    try P.add(&subs, a, "$KV.{s}.>", .{kv_schemas});
    // §10hm: its OWN inbox, not the shared one. JetStream delivers pulled messages,
    // KV answers and object chunks to the reader's inbox, so `_INBOX.>` let any
    // principal read what every other one received (measured, §10fs). Every client
    // here sets its inbox prefix to `_INBOX.<principal>` to stay inside this grant.
    try P.add(&subs, a, "_INBOX.{{{{name()}}}}.>", .{});

    return .{
        .pub_json = try joinJson(a, pubs.items),
        .sub_json = try joinJson(a, subs.items),
    };
}

/// The ack subjects of ONE stream, in both forms the server uses:
/// `$JS.ACK.<stream>.<consumer>.…` and `$JS.ACK.<domain>.<account>.<stream>.<consumer>.…`.
///
/// Never `$JS.ACK.>`. An ack subject needs no API grant and no right on the stream: a
/// publish to it acks, naks or terminates the named consumer's message, and `+NXT`
/// with a reply subject makes the server deliver that consumer's next messages to the
/// reply. With the wide grant, an `acme` client read `globex` writes off the bridge's
/// `bridge_mutations_worker` into its own inbox (measured on 2.15.4;
/// `scripts/scenarios/crosstenant.py`, probe E). The domain form cannot match a plain
/// subject: its stream token stands where a plain subject has the delivery count.
fn ackOn(a: std.mem.Allocator, pubs: *std.ArrayList([]u8), comptime stream_fmt: []const u8, args: anytype) !void {
    const stream = try std.fmt.allocPrint(a, stream_fmt, args);
    try pubs.append(a, try std.fmt.allocPrint(a, "$JS.ACK.{s}.>", .{stream}));
    try pubs.append(a, try std.fmt.allocPrint(a, "$JS.ACK.*.*.{s}.>", .{stream}));
}

/// Read one tenant's readings: its stream (`READINGS_<tenant>`, only that tenant's
/// subjects, so no grant needs a filter) and its manifests by exact key.
fn readingsRead(a: std.mem.Allocator, pubs: *std.ArrayList([]u8), topo: *const topology_mod.Topology, js_api: []const u8, tenant: []const u8) !void {
    const st = try std.fmt.allocPrint(a, "{s}{s}", .{ topo.readings_stream_prefix, tenant });
    try pubs.append(a, try std.fmt.allocPrint(a, "{s}CONSUMER.CREATE.{s}", .{ js_api, st }));
    inline for (.{ "CONSUMER.CREATE", "CONSUMER.INFO", "CONSUMER.MSG.NEXT", "CONSUMER.DELETE" }) |op|
        try pubs.append(a, try std.fmt.allocPrint(a, "{s}{s}.{s}.>", .{ js_api, op, st }));
    try pubs.append(a, try std.fmt.allocPrint(a, "{s}STREAM.INFO.{s}", .{ js_api, st }));
    try pubs.append(a, try std.fmt.allocPrint(a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{s}.>", .{ js_api, topo.kv_manifests, topo.kv_manifests, tenant }));
}

/// The two readings roles. An ARCHIVER reads its tenant's stream and writes its tenant's
/// manifests — no open tenant, no CDC, no queries, no stream admin. A SENSOR publishes
/// its own readings and nothing else: `sensors.<tenant>.<itself>.>`, so a sensor cannot
/// pose as another. (Its key is a bearer key: see accountJwt.)
fn readingsRoleAllows(a: std.mem.Allocator, topo: *const topology_mod.Topology, role: Role, js_api: []const u8) !struct { pub_json: []u8, sub_json: []u8 } {
    var pubs: std.ArrayList([]u8) = .empty;
    var subs: std.ArrayList([]u8) = .empty;
    switch (role) {
        .sensor => try pubs.append(a, try std.fmt.allocPrint(a, "{s}.{{{{tag(tenant)}}}}.{{{{name()}}}}.>", .{topo.subject_readings_prefix})),
        .archiver => {
            try pubs.append(a, try std.fmt.allocPrint(a, "{s}INFO", .{js_api}));
            try readingsRead(a, &pubs, topo, js_api, "{{tag(tenant)}}");
            // The manifest write is a publish on the KV subject; with a domain it goes
            // through `$JS.<domain>.API.$KV.` (as the client heartbeat, §10lk).
            const kv_put: []const u8 = if (std.mem.eql(u8, js_api, "$JS.API.")) "" else js_api;
            try pubs.append(a, try std.fmt.allocPrint(a, "{s}$KV.{s}.{{{{tag(tenant)}}}}.>", .{ kv_put, topo.kv_manifests }));
            try ackOn(a, &pubs, "{s}{{{{tag(tenant)}}}}", .{topo.readings_stream_prefix});
            try pubs.append(a, try std.fmt.allocPrint(a, "$JS.FC.>", .{}));
            try subs.append(a, try std.fmt.allocPrint(a, "_INBOX.{{{{name()}}}}.>", .{}));
        },
        else => unreachable,
    }
    return .{ .pub_json = try joinJson(a, pubs.items), .sub_json = try joinJson(a, subs.items) };
}

/// A role's grants: under `$JS.API.`, and with a domain under `$JS.<domain>.API.` too.
/// Both are needed, measured 2026-10-04 (NOTES §10lh): a client behind a leaf sends
/// `$JS.<domain>.API.…`, checked by the leaf before the link; a client connected to the
/// hub itself may send either, but the hub maps its own domain's prefix onto `$JS.API.`
/// and checks permissions on the result — silently: no violation is logged, the request
/// just never answers. So a domain-only grant served leaf clients and refused direct ones.
fn roleAllowsFor(
    a: std.mem.Allocator,
    topo: *const topology_mod.Topology,
    role: Role,
    js_domain: ?[]const u8,
) !struct { pub_json: []u8, sub_json: []u8 } {
    const own = try roleAllows(a, topo, role, try jsApiPrefix(a, js_domain));
    if (js_domain == null) return .{ .pub_json = own.pub_json, .sub_json = own.sub_json };
    const plain = try roleAllows(a, topo, role, try jsApiPrefix(a, null));
    var pubs = try mergeJsonLists(a, own.pub_json, plain.pub_json);
    if (role == .client or role == .responder) pubs = try mergeJsonLists(a, pubs, try seedAllows(a, topo));
    return .{
        .pub_json = pubs,
        .sub_json = try mergeJsonLists(a, own.sub_json, plain.sub_json),
    };
}

/// A seeding leaf: the reads of a seed — the tenant's manifests by direct get, its chain
/// objects through a pull consumer — in ANY JetStream domain (`$JS.*.API.`), so a device
/// seeds from the mirrors of the leaf it dials. Read-only and tenant-scoped like the
/// hub's; a leaf's JetStream holds only mirrors. Only with a domain: without one, no
/// leaf has a JetStream of its own.
fn seedAllows(a: std.mem.Allocator, topo: *const topology_mod.Topology) ![]u8 {
    const any = "$JS.*.API.";
    const kv_gens = topo.kv_generations;
    const obj_pre = topo.generation_bucket_prefix;
    const open = topo.open_tenant;
    var buf: std.ArrayList(u8) = .empty;
    const W = struct {
        fn add(b: *std.ArrayList(u8), alloc: std.mem.Allocator, comptime fmt: []const u8, args: anytype) !void {
            if (b.items.len > 0) try b.append(alloc, ',');
            try b.print(alloc, "\"" ++ fmt ++ "\"", args);
        }
    };
    try W.add(&buf, a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{{{{tag(tenant)}}}}.>", .{ any, kv_gens, kv_gens });
    try W.add(&buf, a, "{s}DIRECT.GET.KV_{s}.$KV.{s}.{s}.>", .{ any, kv_gens, kv_gens, open });
    try W.add(&buf, a, "{s}DIRECT.GET.OBJ_{s}{{{{tag(tenant)}}}}.>", .{ any, obj_pre });
    try W.add(&buf, a, "{s}DIRECT.GET.OBJ_{s}{s}.>", .{ any, obj_pre, open });
    inline for (.{ "CONSUMER.CREATE", "CONSUMER.INFO", "CONSUMER.MSG.NEXT" }) |op| {
        try W.add(&buf, a, "{s}{s}.OBJ_{s}{{{{tag(tenant)}}}}.>", .{ any, op, obj_pre });
        try W.add(&buf, a, "{s}{s}.OBJ_{s}{s}.>", .{ any, op, obj_pre, open });
    }
    try W.add(&buf, a, "{s}CONSUMER.CREATE.OBJ_{s}{{{{tag(tenant)}}}}", .{ any, obj_pre });
    try W.add(&buf, a, "{s}CONSUMER.CREATE.OBJ_{s}{s}", .{ any, obj_pre, open });
    return buf.toOwnedSlice(a);
}

test "a seeding leaf: a device may read its seed in any domain, and only its seed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const cl = try roleAllowsFor(aa, &owned.topology, .client, "hub");
    try std.testing.expect(has(cl.pub_json, "$JS.*.API.DIRECT.GET.KV_generations.$KV.generations.{{tag(tenant)}}.>"));
    try std.testing.expect(has(cl.pub_json, "$JS.hub.API.DIRECT.GET.CDC_{{tag(tenant)}}")); // the hub's stream only
    try std.testing.expect(has(cl.pub_json, "$JS.hub.API.DIRECT.GET.CDC_PUBLIC"));
    try std.testing.expect(has(cl.pub_json, "$JS.*.API.CONSUMER.CREATE.OBJ_gen-{{tag(tenant)}}.>"));
    try std.testing.expect(has(cl.pub_json, "$JS.*.API.DIRECT.GET.OBJ_gen-_default.>"));
    // nothing else with the any-domain prefix: no CDC, no schemas, no writes, no admin
    var it = std.mem.splitScalar(u8, cl.pub_json, ',');
    while (it.next()) |item| if (std.mem.find(u8, item, "$JS.*.API.") != null) {
        try std.testing.expect(std.mem.find(u8, item, "OBJ_gen-") != null or std.mem.find(u8, item, "KV_generations.$KV.generations.") != null);
        try std.testing.expect(std.mem.find(u8, item, "STREAM.") == null);
    };
    // without a domain there is no leaf JetStream, and no any-domain grant
    const plain = try roleAllowsFor(aa, &owned.topology, .client, null);
    try std.testing.expect(std.mem.find(u8, plain.pub_json, "$JS.*.") == null);
}

/// Two `"a","b"` lists as one, first-seen order, no duplicates (subjects hold no comma).
fn mergeJsonLists(a: std.mem.Allocator, x: []const u8, y: []const u8) ![]u8 {
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    var buf: std.ArrayList(u8) = .empty;
    for ([_][]const u8{ x, y }) |list| {
        var it = std.mem.splitScalar(u8, list, ',');
        while (it.next()) |item| {
            if (item.len == 0) continue;
            const gop = try seen.getOrPut(a, item);
            if (gop.found_existing) continue;
            if (buf.items.len > 0) try buf.append(a, ',');
            try buf.appendSlice(a, item);
        }
    }
    return buf.toOwnedSlice(a);
}

test "a domain grants both prefixes, once each" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const both = try roleAllowsFor(aa, &owned.topology, .client, "hub");
    try std.testing.expect(std.mem.find(u8, both.pub_json, "\"$JS.hub.API.INFO\"") != null);
    try std.testing.expect(std.mem.find(u8, both.pub_json, "\"$JS.API.INFO\"") != null);
    // the lines without a prefix (mutations, acks, inboxes) appear once
    const mut = "\"mutation.{{name()}}.>\"";
    const first = std.mem.find(u8, both.pub_json, mut).?;
    try std.testing.expect(std.mem.findPos(u8, both.pub_json, first + 1, mut) == null);
    // the heartbeat key: through the domain's API, and bare for a server without one
    try std.testing.expect(std.mem.find(u8, both.pub_json, "\"$JS.hub.API.$KV.live.{{tag(tenant)}}.{{name()}}\"") != null);
    try std.testing.expect(std.mem.find(u8, both.pub_json, "\"$KV.live.{{tag(tenant)}}.{{name()}}\"") != null);
    // without a domain: the plain prefix alone
    const plain = try roleAllowsFor(aa, &owned.topology, .client, null);
    try std.testing.expect(std.mem.find(u8, plain.pub_json, "$JS.hub.") == null);
    try std.testing.expect(std.mem.find(u8, plain.pub_json, "$JS.API.$KV.") == null);
}

fn joinJson(
    a: std.mem.Allocator,
    items: [][]u8,
) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    for (items, 0..) |it, i| {
        if (i > 0) try buf.append(a, ',');
        try buf.append(a, '"');
        try buf.appendSlice(a, it);
        try buf.append(a, '"');
    }
    return buf.toOwnedSlice(a);
}

fn credsFile(
    a: std.mem.Allocator,
    jwt: []const u8,
    seed: []const u8,
) ![]u8 {
    return std.fmt.allocPrint(
        a,
        \\-----BEGIN NATS USER JWT-----
        \\{s}
        \\------END NATS USER JWT------
        \\
        \\************************* IMPORTANT *************************
        \\NKEY Seed printed below can be used to sign and prove identity.
        \\NKEYs are sensitive and should be treated as secrets.
        \\
        \\-----BEGIN USER NKEY SEED-----
        \\{s}
        \\------END USER NKEY SEED------
        \\
        \\*************************************************************
        \\
    ,
        .{ jwt, seed },
    );
}

/// Entry point. Returns the process exit code; prints everything it does.
pub fn run(
    io: std.Io,
    init: *const std.process.Init,
) u8 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // ── the mode word and --force are the core; directory, ports and the JetStream
    //    domain have flags, and everything else is the well-known defaults. The
    //    generated files are plain text and the deployment's to edit.
    var mode: Mode = .dev;
    var force = false;
    // `--js-domain NAME`: the deployment reaches JetStream across a leaf link. The
    // server conf declares the domain, the grants name `$JS.<NAME>.API.`, and
    // .env.nats carries NATS_JS_DOMAIN so the bridge and /enroll say the same.
    var js_domain: ?[]const u8 = null;
    // `--update [--store PATH]`: re-sign the account from the offline store (runUpdate).
    var update = false;
    // `--rotate-client-key`: the same re-signing, with a new client signing key.
    var rotate_client = false;
    // `--check`: are the account's grants this bridge's? Exit 0 yes, 3 stale (--update), 1 unreadable.
    var check = false;
    var store_path: ?[]const u8 = null;
    // `--dir DIR` (§10kd): where the files live on THEIR host — written there, and the
    // absolute paths inside them (JetStream's store_dir, NATS_CREDS) point there. Run
    // it on the host that will use the files: `--dir /etc/zebridge`.
    var dir: []const u8 = "zb-nats";
    // `--port`, `--http-port`, `--ws-port`: the server's client, monitoring and WebSocket
    // ports, written into the conf (and the client one into NATS_URL), so a second NATS
    // beside another needs no hand edit.
    var nats_port: u32 = 4222;
    var http_port: u32 = 8222;
    var ws_port: u32 = 8080;
    {
        var it = init.minimal.args.iterate();
        _ = it.next();
        while (it.next()) |arg| {
            if (std.mem.eql(u8, arg, "--init-nats")) continue;
            if (std.mem.eql(u8, arg, "--force")) {
                force = true;
            } else if (std.mem.eql(u8, arg, "--update")) {
                update = true;
            } else if (std.mem.eql(u8, arg, "--check")) {
                check = true;
            } else if (std.mem.eql(u8, arg, "--rotate-client-key")) {
                rotate_client = true;
            } else if (std.mem.eql(u8, arg, "--store")) {
                store_path = it.next() orelse return usageErr("--store needs a path");
            } else if (std.mem.eql(u8, arg, "--dir")) {
                dir = it.next() orelse return usageErr("--dir needs a path");
                if (dir.len == 0) return usageErr("--dir needs a path");
            } else if (std.mem.eql(u8, arg, "--port")) {
                nats_port = portArg(it.next()) orelse return usageErr("--port needs a port number (1-65535)");
            } else if (std.mem.eql(u8, arg, "--http-port")) {
                http_port = portArg(it.next()) orelse return usageErr("--http-port needs a port number (1-65535)");
            } else if (std.mem.eql(u8, arg, "--ws-port")) {
                ws_port = portArg(it.next()) orelse return usageErr("--ws-port needs a port number (1-65535)");
            } else if (std.mem.eql(u8, arg, "--js-domain")) {
                const v = it.next() orelse return usageErr("--js-domain needs a name");
                for (v) |ch| if (ch == '.' or ch == ' ' or ch == '*' or ch == '>') return usageErr("--js-domain must be one subject token (no '.', ' ', '*', '>')");
                if (v.len == 0) return usageErr("--js-domain needs a name");
                js_domain = v;
            } else if (std.meta.stringToEnum(Mode, arg)) |m| {
                mode = m;
            } else return usageErr("unknown argument");
        }
    }
    if (check) {
        const conf_path = std.Io.Dir.path.join(a, &.{ dir, "nats-server.conf" }) catch return 1;
        const conf = std.Io.Dir.cwd().readFileAlloc(io, conf_path, a, .limited(1 << 20)) catch {
            out("🔴 cannot read {s}\n", .{conf_path});
            return 1;
        };
        switch (grantsState(a, @import("account_trust.zig").withStored(a, io, conf))) {
            .current => out("✅ {s}: the account's grants are this bridge's\n", .{conf_path}),
            .stale => {
                out("🔴 {s}: the account's grants are older than this bridge — clients miss some reads; run bridge --init-nats --update --dir {s} --store <operator.store>, then reload nats-server\n", .{ conf_path, dir });
                return 3;
            },
            .unreadable => {
                out("🔴 {s}: no ZEBRIDGE account JWT could be read\n", .{conf_path});
                return 1;
            },
        }
        return 0;
    }
    if (rotate_client) {
        if (update) return usageErr("--rotate-client-key and --update are two runs: update first");
        if (js_domain != null) return usageErr("--rotate-client-key takes no --js-domain: add a domain with --update first");
        return runUpdate(io, dir, store_path, null, true, init.minimal.environ.getPosix("NATS_URL"), init.minimal.environ.getPosix("NATS_TLS_CA"));
    }
    if (update) {
        // `--js-domain` with `--update` ADDS a domain to a stack that has none (a leaf
        // joins a running deployment); changing one stays a new stack (runUpdate says so).
        return runUpdate(io, dir, store_path, js_domain, false, init.minimal.environ.getPosix("NATS_URL"), init.minimal.environ.getPosix("NATS_TLS_CA"));
    }
    if (store_path != null) return usageErr("--store goes with --update or --rotate-client-key");
    if (nats_port == http_port or nats_port == ws_port or http_port == ws_port)
        return usageErr("--port, --http-port and --ws-port must differ");

    std.Io.Dir.cwd().createDirPath(io, dir) catch |err| {
        out("🔴 could not create {s}: {}\n", .{ dir, err });
        return 1;
    };
    // store_dir must be ABSOLUTE — a relative path resolves against nats-server's CWD
    // at launch, which silently reuses stale JetStream state from wherever the server
    // happened to be started (the up.sh lesson, kept). realPath resolves the just-made
    // directory to its absolute form.
    const dir_abs = std.Io.Dir.cwd().realPathFileAlloc(io, dir, a) catch return 1;

    return switch (mode) {
        .dev => runDev(
            a,
            io,
            dir,
            dir_abs,
            force,
            nats_port,
            ws_port,
            http_port,
            js_domain,
        ),
        .operator => runOperator(
            a,
            io,
            dir,
            dir_abs,
            force,
            nats_port,
            ws_port,
            http_port,
            js_domain,
        ),
    };
}

fn usageErr(msg: []const u8) u8 {
    out("🔴 {s}\n  bridge --init-nats [dev|operator] [--dir DIR] [--port N] [--http-port N] [--ws-port N] [--js-domain NAME] [--force]\n  bridge --init-nats --update [--dir DIR] [--store PATH] [--js-domain NAME]\n  bridge --init-nats --check [--dir DIR]\n", .{msg});
    return 1;
}

fn portArg(v: ?[]const u8) ?u32 {
    const n = std.fmt.parseInt(u32, v orelse return null, 10) catch return null;
    return if (n >= 1 and n <= 65535) n else null;
}

/// What `--js-domain` renders: the conf's `domain:` line inside `jetstream {}`, and the
/// env's `NATS_JS_DOMAIN=` beside `NATS_URL`. Without the flag the conf line is empty and
/// the env carries the commented hint, so a generated stack reads the same either way.
const DomainLines = struct {
    conf: []const u8,
    env: []const u8,
};

fn domainLines(a: std.mem.Allocator, js_domain: ?[]const u8) !DomainLines {
    const d = js_domain orelse return .{
        .conf = "",
        .env = "# NATS_JS_DOMAIN=            # set when JetStream is reached across a leaf link (--js-domain)",
    };
    return .{
        .conf = try std.fmt.allocPrint(a, "  domain: {s}\n", .{d}),
        .env = try std.fmt.allocPrint(a, "NATS_JS_DOMAIN={s}", .{d}),
    };
}

fn runDev(
    a: std.mem.Allocator,
    io: std.Io,
    dir: []const u8,
    dir_abs: []const u8,
    force: bool,
    nats_port: u32,
    ws_port: u32,
    http_port: u32,
    js_domain: ?[]const u8,
) u8 {
    // The nkey is generated even though the open server ignores it: the SAME
    // .env.nats then survives the upgrade to operator mode with only the conf
    // swapped — the seed is already in place for the server to authorize.
    const bridge_kp = genKey(io, .user) catch return 1;
    const lines = domainLines(a, js_domain) catch return 1;
    const domain_line = lines.conf;
    const env_line = lines.env;

    const conf = std.fmt.allocPrint(
        a,
        \\# Generated by `bridge --init-nats dev` — DEV ONLY.
        \\#
        \\# ⚠️ This server is OPEN: no authorization block, anyone who can reach the port
        \\# owns every stream. That is the point — the whole stack in ten seconds, not a
        \\# JWT in sight — and exactly why this file must never reach production. The
        \\# production shape is `--init-nats --mode operator`.
        \\# If adding a cluster block, require cluster.no_advertise: true to retain enrolled client pools.
        \\port: {d}
        \\http_port: {d}
        \\websocket {{
        \\  port: {d}
        \\  no_tls: true
        \\}}
        \\jetstream {{
        \\  store_dir: "{s}/nats-data"
        \\  # Flush to disk every 5 s (nats-server's default is 2 min; it acknowledges before the flush).
        \\  # The bridge confirms a WAL position to PostgreSQL only once NATS acknowledged it
        \\  # CONFIRM_HOLD_MS (15 s) ago, so after a power loss the slot replays what NATS lost.
        \\  # Keep it below that hold.
        \\  sync_interval: "5s"
        \\  # Consumers per stream. Every device holds one on each stream it reads (the shared
        \\  # CDC_PUBLIC: one per device of every tenant), and a reconnect leaves the old one
        \\  # for two minutes. nats-server 2.15+ would cap it at 1000. The cap stays, against
        \\  # a consumer leak; raise it as the fleet grows (about 1 MB of server memory each).
        \\  limits {{
        \\    default_max_consumers: 20000
        \\  }}
        \\{s}}}
        \\
    ,
        .{ nats_port, http_port, ws_port, dir_abs, domain_line },
    ) catch return 1;

    const env = std.fmt.allocPrint(
        a,
        \\# Generated by `bridge --init-nats dev` — DEV ONLY (open NATS, no JWT).
        \\# NATS only. The bridge also loads the DBA's .env.bridge, which names the database
        \\# and the bridge's own settings: DATABASE_READER_URL, DATABASE_WRITER_URL,
        \\# BRIDGE_CDC_SLOT, BRIDGE_CDC_PUBLICATION, and GENERATIONS_ENABLED=1 (the snapshots
        \\# clients seed from). The two files share no setting: load them in any order.
        \\NATS_URL=nats://127.0.0.1:{d}
        \\{s}
        \\
        \\# The bridge's nkey identity — unused by the OPEN dev server, but generated now
        \\# so the upgrade to operator mode is a conf swap, not a credential migration.
        \\NATS_BRIDGE_NKEY_PUB={s}
        \\NATS_BRIDGE_NKEY_SEED={s}
        \\
        \\# ZB_SIGNING_SEED deliberately absent: enrollment (/enroll) stays dark in dev,
        \\# which is the bridge's documented behaviour for a missing seed. Operator mode
        \\# fills it in.
        \\
    ,
        .{ nats_port, env_line, bridge_kp.public(), bridge_kp.seed() },
    ) catch return 1;

    const conf_path = std.Io.Dir.path.join(a, &.{ dir, "nats-server.conf" }) catch return 1;
    const env_path = std.Io.Dir.path.join(a, &.{ dir, ".env.nats" }) catch return 1;
    writeFile(io, conf_path, conf, force) catch return 1;
    writeFile(io, env_path, env, force) catch return 1;

    out(
        \\✅ dev stack generated (OPEN server — dev only):
        \\   {s}/nats-server.conf     nats-server -c {s}/nats-server.conf
        \\   {s}/.env.nats            set -a; . {s}/.env.nats; . ./.env.bridge; set +a; ./bridge
        \\   .env.bridge is yours: the database URLs, the slot, the publication. No JWT anywhere.
        \\
    ,
        .{ dir, dir, dir, dir },
    );
    return 0;
}

/// The ZEBRIDGE account JWT: JetStream unlimited, and the three SCOPED signing keys, each
/// with its role template — the client and responder ones DERIVED from the topology
/// (grammar.json), so a grammar change is a `--update`, never a hand-edited list. Shared
/// by `operator` (new keys) and `--update` (the same keys, from the store).
fn accountJwt(
    a: std.mem.Allocator,
    topo: *const topology_mod.Topology,
    js_domain: ?[]const u8,
    now: i64,
    op_seed_kp: *nats.nkeys.SeedKeyPair,
    op_pub: []const u8,
    acct_pub: []const u8,
    keys: SigningKeys,
    revocations: []const u8,
) ![]const u8 {
    const claims = try accountClaims(a, topo, js_domain, now, op_pub, acct_pub, keys, revocations);
    return jwt_mint.signClaims(a, op_seed_kp, claims, "__JTI__");
}

/// The account's claims, unsigned: what `accountJwt` signs, and what `grantsState` compares a
/// conf's account with, which needs no store (public keys only).
fn accountClaims(
    a: std.mem.Allocator,
    topo: *const topology_mod.Topology,
    js_domain: ?[]const u8,
    now: i64,
    op_pub: []const u8,
    acct_pub: []const u8,
    keys: SigningKeys,
    revocations: []const u8,
) ![]const u8 {
    const allows = try roleAllowsFor(a, topo, .client, js_domain);
    const answers = try roleAllowsFor(a, topo, .responder, js_domain);
    const archives = try roleAllowsFor(a, topo, .archiver, js_domain);
    const senses = try roleAllowsFor(a, topo, .sensor, js_domain);
    return std.fmt.allocPrint(
        a,
        "{{\"jti\":\"__JTI__\",\"iat\":{d},\"iss\":\"{s}\",\"name\":\"ZEBRIDGE\",\"sub\":\"{s}\",\"nats\":{{" ++
            "\"limits\":{{\"subs\":-1,\"data\":-1,\"payload\":-1,\"imports\":-1,\"exports\":-1,\"wildcards\":true," ++
            "\"conn\":-1,\"leaf\":-1,\"mem_storage\":-1,\"disk_storage\":-1,\"streams\":-1,\"consumer\":-1," ++
            "\"max_ack_pending\":-1,\"mem_max_stream_bytes\":-1,\"disk_max_stream_bytes\":-1}}," ++
            "\"signing_keys\":[" ++
            "{{\"kind\":\"user_scope\",\"key\":\"{s}\",\"role\":\"client\",\"template\":{{" ++
            "\"pub\":{{\"allow\":[{s}]}},\"sub\":{{\"allow\":[{s}]}},\"subs\":-1,\"data\":-1,\"payload\":-1}},\"description\":\"\"}}," ++
            "{{\"kind\":\"user_scope\",\"key\":\"{s}\",\"role\":\"responder\",\"template\":{{" ++
            "\"pub\":{{\"allow\":[{s}]}},\"sub\":{{\"allow\":[{s}]}},\"subs\":-1,\"data\":-1,\"payload\":-1}},\"description\":\"\"}}," ++
            "{{\"kind\":\"user_scope\",\"key\":\"{s}\",\"role\":\"service\",\"template\":{{" ++
            "\"pub\":{{\"allow\":[\"\\u003e\"]}},\"sub\":{{\"allow\":[\"\\u003e\"]}},\"subs\":-1,\"data\":-1,\"payload\":-1}},\"description\":\"\"}}," ++
            "{{\"kind\":\"user_scope\",\"key\":\"{s}\",\"role\":\"archiver\",\"template\":{{" ++
            "\"pub\":{{\"allow\":[{s}]}},\"sub\":{{\"allow\":[{s}]}},\"subs\":-1,\"data\":-1,\"payload\":-1}},\"description\":\"\"}}," ++
            // A sensor cannot sign the server's nonce over MQTT: its JWT is its password,
            // accepted as a bearer token — which is why this key's template holds so little.
            "{{\"kind\":\"user_scope\",\"key\":\"{s}\",\"role\":\"sensor\",\"template\":{{" ++
            // `sub` DENIES everything: an empty section is no limit at all in NATS.
            "\"pub\":{{\"allow\":[{s}]}},\"sub\":{{\"deny\":[\"\\u003e\"]}},\"subs\":-1,\"data\":-1,\"payload\":-1," ++
            "\"bearer_token\":true,\"allowed_connection_types\":[\"STANDARD\",\"MQTT\"]}},\"description\":\"\"}}]," ++
            "\"default_permissions\":{{\"pub\":{{}},\"sub\":{{}}}},\"authorization\":{{}},{s}\"type\":\"account\",\"version\":2}}}}",
        .{ now, op_pub, acct_pub, keys.client, allows.pub_json, allows.sub_json, keys.responder, answers.pub_json, answers.sub_json, keys.service, keys.archiver, archives.pub_json, archives.sub_json, keys.sensor, senses.pub_json, revocations },
    );
}

pub const GrantsState = enum { current, stale, unreadable };

/// Are the grants of the ZEBRIDGE account in `conf` (a nats-server.conf) the ones this bridge
/// would sign? Stale after an upgrade whose grammar or roles changed: clients then miss a grant
/// (a read refused looks like a timeout to them), and `--init-nats --update` fixes it. Reads the
/// conf only: the signing keys' public halves, the domain and the revocations are all in it.
pub fn grantsState(a: std.mem.Allocator, conf: []const u8) GrantsState {
    // the account JWTs of the resolver preload: `A…: eyJ…`; ours is the one named ZEBRIDGE
    var i: usize = 0;
    const claims = while (std.mem.findPos(u8, conf, i, ": ey")) |at| {
        const start = at + 2;
        var end = start;
        while (end < conf.len and (std.ascii.isAlphanumeric(conf[end]) or conf[end] == '.' or conf[end] == '_' or conf[end] == '-')) end += 1;
        i = end;
        const cl = jwtClaims(a, conf[start..end]) orelse continue;
        if (std.mem.find(u8, cl, "\"name\":\"ZEBRIDGE\"") != null and std.mem.find(u8, cl, "\"type\":\"account\"") != null) break cl;
    } else return .unreadable;
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, claims, .{}) catch return .unreadable;
    if (parsed != .object) return .unreadable;
    const str = struct {
        fn of(o: std.json.ObjectMap, k: []const u8) ?[]const u8 {
            const v = o.get(k) orelse return null;
            return if (v == .string) v.string else null;
        }
    };
    const op_pub = str.of(parsed.object, "iss") orelse return .unreadable;
    const acct_pub = str.of(parsed.object, "sub") orelse return .unreadable;
    const nats_v = parsed.object.get("nats") orelse return .unreadable;
    if (nats_v != .object) return .unreadable;
    const sks = nats_v.object.get("signing_keys") orelse return .stale;
    if (sks != .array) return .unreadable;
    var keys: [5]?[]const u8 = @splat(null);
    const roles = [_][]const u8{ "client", "responder", "service", "archiver", "sensor" };
    for (sks.array.items) |sk| {
        if (sk != .object) continue;
        const role = str.of(sk.object, "role") orelse continue;
        for (roles, 0..) |r, n| if (std.mem.eql(u8, r, role)) {
            keys[n] = str.of(sk.object, "key");
        };
    }
    // a store from before a role: its account lacks the key, which only an update adds
    for (keys) |k| if (k == null) return .stale;
    const owned = topology_mod.loadEmbedded(a) catch return .unreadable;
    const want = accountClaims(a, &owned.topology, confDomain(conf), 0, op_pub, acct_pub, .{
        .client = keys[0].?,
        .responder = keys[1].?,
        .service = keys[2].?,
        .archiver = keys[3].?,
        .sensor = keys[4].?,
    }, revocationsOf(claims)) catch return .unreadable;
    return if (std.mem.eql(u8, grantsOf(claims), grantsOf(want))) .current else .stale;
}

/// The JetStream domain a conf names (`  domain: NAME` in its jetstream block), or null.
fn confDomain(conf: []const u8) ?[]const u8 {
    var lines = std.mem.splitScalar(u8, conf, '\n');
    while (lines.next()) |line| {
        const t = std.mem.trim(u8, line, " \t\r");
        if (!std.mem.startsWith(u8, t, "domain:")) continue;
        const v = std.mem.trim(u8, t["domain:".len..], " \t\"");
        if (v.len > 0) return v;
    }
    return null;
}

fn runOperator(
    a: std.mem.Allocator,
    io: std.Io,
    dir: []const u8,
    dir_abs: []const u8,
    force: bool,
    nats_port: u32,
    ws_port: u32,
    http_port: u32,
    js_domain: ?[]const u8,
) u8 {
    // ── the topology: BUILT IN (§10ci) — the grants and the running bridge mint
    //    from the same embedded grammar, so they cannot disagree, and this command
    //    needs no file present anywhere.
    const owned = topology_mod.loadEmbedded(a) catch return 1;
    const topo: topology_mod.Topology = owned.topology;
    const lines = domainLines(a, js_domain) catch return 1;
    const domain_line = lines.conf;
    const env_line = lines.env;

    // ── every key, generated here ───────────────────────────────────────────────
    const op_kp = genKey(io, .operator) catch return 1;
    const sys_kp = genKey(io, .account) catch return 1;
    const acct_kp = genKey(io, .account) catch return 1;
    const sk_client = genKey(io, .account) catch return 1; // signing keys are account-type
    const sk_service = genKey(io, .account) catch return 1;
    const sk_responder = genKey(io, .account) catch return 1; // §10hk: mints the services that answer
    const sk_archiver = genKey(io, .account) catch return 1; // readings: one tenant's archive
    const sk_sensor = genKey(io, .account) catch return 1; // readings: a device's bearer token
    const bridge_user = genKey(io, .user) catch return 1;

    var op_seed_kp = nats.nkeys.SeedKeyPair.fromSeed(op_kp.seed()) catch return 1;
    defer op_seed_kp.wipe();

    const now: i64 = @intCast(c.time(null));

    // ── operator JWT: self-signed, naming the system account. Not optional: the
    //    first live boot of a generated conf died with "Can't start JetStream: …
    //    system account not setup" — JetStream's internal subscriptions live on the
    //    system account, so operator mode without one is a server that cannot start.
    const op_claims = std.fmt.allocPrint(
        a,
        "{{\"jti\":\"__JTI__\",\"iat\":{d},\"iss\":\"{s}\",\"name\":\"ZeBridgeOp\",\"sub\":\"{s}\"," ++
            "\"nats\":{{\"system_account\":\"{s}\",\"type\":\"operator\",\"version\":2}}}}",
        .{
            now,
            op_kp.public(),
            op_kp.public(),
            sys_kp.public(),
        },
    ) catch return 1;
    const op_jwt = jwt_mint.signClaims(a, &op_seed_kp, op_claims, "__JTI__") catch return 1;

    // ── the SYS account: minimal, and deliberately WITHOUT JetStream limits — the
    //    system account may not use JetStream, and nothing ever connects to it here.
    const sys_claims = std.fmt.allocPrint(
        a,
        "{{\"jti\":\"__JTI__\",\"iat\":{d},\"iss\":\"{s}\",\"name\":\"SYS\",\"sub\":\"{s}\",\"nats\":{{" ++
            "\"limits\":{{\"subs\":-1,\"data\":-1,\"payload\":-1,\"imports\":-1,\"exports\":-1,\"wildcards\":true,\"conn\":-1,\"leaf\":-1}}," ++
            "\"default_permissions\":{{\"pub\":{{}},\"sub\":{{}}}},\"authorization\":{{}},\"type\":\"account\",\"version\":2}}}}",
        .{
            now,
            op_kp.public(),
            sys_kp.public(),
        },
    ) catch return 1;
    const sys_jwt = jwt_mint.signClaims(a, &op_seed_kp, sys_claims, "__JTI__") catch return 1;

    // ── account JWT: JetStream unlimited + the three SCOPED signing keys ────────
    const acct_jwt = accountJwt(a, &topo, js_domain, now, &op_seed_kp, op_kp.public(), acct_kp.public(), .{ .client = sk_client.public(), .responder = sk_responder.public(), .service = sk_service.public(), .archiver = sk_archiver.public(), .sensor = sk_sensor.public() }, "") catch return 1;

    // ── the bridge user: a scoped user under the SERVICE key ────────────────────
    // Ten years: the bridge's own credential rotates with a redeploy, not a TTL.
    const bridge_jwt = jwt_mint.mint(
        a,
        sk_service.seed(),
        acct_kp.public(),
        "bridge",
        &.{"service"},
        bridge_user.public(),
        10 * 365 * 24 * 3600,
        now,
    ) catch |err| {
        out("🔴 bridge user mint failed: {}\n", .{err});
        return 1;
    };
    const bridge_creds = credsFile(
        a,
        bridge_jwt,
        bridge_user.seed(),
    ) catch return 1;

    // ── files ───────────────────────────────────────────────────────────────────
    const conf = std.fmt.allocPrint(
        a,
        \\# Generated by `bridge --init-nats operator` — self-contained, no nsc.
        \\# Operator "ZeBridgeOp"
        \\operator: {s}
        \\
        \\system_account: {s}
        \\
        \\# A leaf copies these lines down to resolver_preload's end; this server's own resolver
        \\# is set again at the end (the last `resolver:` is the one that applies).
        \\resolver: MEMORY
        \\
        \\resolver_preload: {{
        \\  // Account "SYS"
        \\  {s}: {s}
        \\  // Account "ZEBRIDGE"
        \\  {s}: {s}
        \\}}
        \\
        \\# If adding a cluster block, require cluster.no_advertise: true to retain enrolled client pools.
        \\port: {d}
        \\http_port: {d}
        \\websocket {{
        \\  port: {d}
        \\  no_tls: true
        \\}}
        \\jetstream {{
        \\  store_dir: "{s}/nats-data"
        \\  # Flush to disk every 5 s (nats-server's default is 2 min; it acknowledges before the flush).
        \\  # The bridge confirms a WAL position to PostgreSQL only once NATS acknowledged it
        \\  # CONFIRM_HOLD_MS (15 s) ago, so after a power loss the slot replays what NATS lost.
        \\  # Keep it below that hold.
        \\  sync_interval: "5s"
        \\  # Consumers per stream. Every device holds one on each stream it reads (the shared
        \\  # CDC_PUBLIC: one per device of every tenant), and a reconnect leaves the old one
        \\  # for two minutes. nats-server 2.15+ would cap it at 1000. The cap stays, against
        \\  # a consumer leak; raise it as the fleet grows (about 1 MB of server memory each).
        \\  limits {{
        \\    default_max_consumers: 20000
        \\  }}
        \\{s}}}
        \\
        \\# Every server keeps the newest account JWT it has seen, and a cluster's members share it:
        \\# --revoke and --update send a new one to all of them ($SYS.REQ.CLAIMS.UPDATE), a member
        \\# that was down catches up within `interval`, and an older JWT is refused. The preload
        \\# above is the first copy; one stored since wins over it.
        \\resolver: {{ type: full, dir: "{s}/nats-data/jwt", allow_delete: false, interval: "2m" }}
        \\
    ,
        .{
            op_jwt,
            sys_kp.public(),
            sys_kp.public(),
            sys_jwt,
            acct_kp.public(),
            acct_jwt,
            nats_port,
            http_port,
            ws_port,
            dir_abs,
            domain_line,
            dir_abs,
        },
    ) catch return 1;

    const env = std.fmt.allocPrint(
        a,
        \\# Generated by `bridge --init-nats operator` — the full JWT stack.
        \\# NATS only. The bridge also loads the DBA's .env.bridge, which names the database
        \\# and the bridge's own settings: DATABASE_READER_URL, DATABASE_WRITER_URL,
        \\# BRIDGE_CDC_SLOT, BRIDGE_CDC_PUBLICATION, and GENERATIONS_ENABLED=1 (the snapshots
        \\# clients seed from). The two files share no setting: load them in any order.
        \\NATS_URL=nats://127.0.0.1:{d}
        \\NATS_CREDS={s}/creds/bridge.creds
        \\{s}
        \\
        \\# Enrollment: the bridge as online signer (GET /enroll). The seed below is the
        \\# account's SCOPED client signing key — it can mint client-role users and
        \\# nothing else; the permission template lives in the account JWT, not here.
        \\ZB_SIGNING_SEED={s}
        \\ZB_ACCOUNT_PUB={s}
        \\ENROLL_JWT_TTL_SECONDS=86400
        \\
        \\# Responders (§10hk): services that answer `query.<tenant>.<name>` from a replica.
        \\# Their signing seed is not here — the bridge never uses it. Mint one offline,
        \\# from the store:
        \\#   bridge --mint-responder --store operator.store --name pois --tenant kilo > pois.creds
        \\
        \\# The operator and account seeds are NOT here: they live in operator.store, which
        \\# the bridge never reads. Move it off this host; bring it back for `--update`.
        \\
    ,
        .{
            nats_port,
            dir_abs,
            env_line,
            sk_client.seed(),
            acct_kp.public(),
        },
    ) catch return 1;

    const creds_dir = std.Io.Dir.path.join(a, &.{ dir, "creds" }) catch return 1;
    std.Io.Dir.cwd().createDirPath(io, creds_dir) catch return 1;
    const conf_path = std.Io.Dir.path.join(a, &.{ dir, "nats-server.conf" }) catch return 1;
    const env_path = std.Io.Dir.path.join(a, &.{ dir, ".env.nats" }) catch return 1;
    const creds_path = std.Io.Dir.path.join(a, &.{ dir, "creds", "bridge.creds" }) catch return 1;
    // The store first: if it cannot be written, no conf may exist signed by keys
    // that nobody kept.
    const store = std.fmt.allocPrint(
        a,
        \\# Generated by `bridge --init-nats operator`. OFFLINE: every seed of the NATS
        \\# identity stack. The bridge never reads this file. `bridge --init-nats --update`
        \\# does: it re-signs the account with these same keys, so nothing issued breaks.
        \\OPERATOR_SEED={s}
        \\SYS_SEED={s}
        \\ACCOUNT_SEED={s}
        \\SK_CLIENT_SEED={s}
        \\SK_RESPONDER_SEED={s}
        \\SK_SERVICE_SEED={s}
        \\SK_ARCHIVER_SEED={s}
        \\SK_SENSOR_SEED={s}
        \\JS_DOMAIN={s}
        \\
    ,
        .{ op_kp.seed(), sys_kp.seed(), acct_kp.seed(), sk_client.seed(), sk_responder.seed(), sk_service.seed(), sk_archiver.seed(), sk_sensor.seed(), js_domain orelse "" },
    ) catch return 1;
    const store_path = std.Io.Dir.path.join(a, &.{ dir, "operator.store" }) catch return 1;
    writeSecret(io, store_path, store, force) catch return 1;
    writeFile(io, conf_path, conf, force) catch return 1;
    writeSecret(io, env_path, env, force) catch return 1;
    writeSecret(io, creds_path, bridge_creds, force) catch return 1;

    out(
        \\✅ operator stack generated — no nsc involved:
        \\   {s}/nats-server.conf   operator + ZEBRIDGE account (3 scoped signing keys: client, responder, service), resolver preload
        \\   {s}/creds/bridge.creds the bridge's identity (service scope)
        \\   {s}/.env.nats          NATS_URL, NATS_CREDS, ZB_SIGNING_SEED for /enroll — NATS only;
        \\                           the database and the bridge's settings stay in your .env.bridge
        \\   {s}/operator.store     every seed, 0600 — the bridge never reads it: move it OFF this host
        \\   Client onboarding is now ONLY the enrollment flow: invite row → GET /enroll →
        \\   creds. Nobody needs to understand accounts or claims.
        \\   Start:  nats-server -c {s}/nats-server.conf
        \\
    ,
        .{ dir, dir, dir, dir, dir },
    );
    return 0;
}

/// `bridge --init-nats --update`: the grammar changed (a table, a subject), so the role
/// templates must follow. It reads the offline store, re-derives the templates, and
/// re-signs the ZEBRIDGE account with the SAME keys — the operator, the account and the
/// signing keys keep their public keys, so every creds file and device JWT already
/// issued stays valid. Only the account's line in the conf's resolver_preload changes;
/// hand edits elsewhere in the conf survive. The revocations `bridge --revoke --full`
/// wrote into the account are carried over: an update never un-revokes a key.
/// The offline store: a file, or `-` for standard input — piped from a password manager, so
/// the seeds never touch this host's disk (`keepassxc-cli attachment-export … - | bridge …`).
fn readStore(io: std.Io, a: std.mem.Allocator, path: []const u8) ![]u8 {
    if (std.mem.eql(u8, path, "-")) {
        var buf: [4096]u8 = undefined;
        var r = std.Io.File.stdin().reader(io, &buf);
        return r.interface.allocRemaining(a, .limited(1 << 16));
    }
    return std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1 << 16));
}

fn runUpdate(io: std.Io, dir: []const u8, store_arg: ?[]const u8, add_domain: ?[]const u8, rotate_client: bool, nats_url: ?[]const u8, tls_ca: ?[]const u8) u8 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const store_path = store_arg orelse (std.Io.Dir.path.join(a, &.{ dir, "operator.store" }) catch return 1);
    const conf_path = std.Io.Dir.path.join(a, &.{ dir, "nats-server.conf" }) catch return 1;
    var store = readStore(io, a, store_path) catch {
        out("🔴 cannot read the store {s} (--store PATH if it lives elsewhere, - for standard input)\n", .{store_path});
        return 1;
    };
    var conf = std.Io.Dir.cwd().readFileAlloc(io, conf_path, a, .limited(1 << 20)) catch {
        out("🔴 cannot read {s}\n", .{conf_path});
        return 1;
    };

    const want = [_][]const u8{ "OPERATOR_SEED", "ACCOUNT_SEED", "SK_CLIENT_SEED", "SK_RESPONDER_SEED", "SK_SERVICE_SEED" };
    var keys: [want.len]KeyPair = undefined;
    for (want, 0..) |name, i| {
        const v = storeValue(store, name) orelse {
            out("🔴 {s} has no {s}\n", .{ store_path, name });
            return 1;
        };
        keys[i] = keyFromSeed(v) catch {
            out("🔴 {s} in {s} is not a valid seed\n", .{ name, store_path });
            return 1;
        };
    }
    const op_kp, const acct_kp, const old_client, const sk_responder, const sk_service = keys;
    // A store from before readings lacks the archiver and sensor keys: made here, once,
    // and written back with the account below. Every other seed stays as it was.
    const grown = addMissingKeys(a, io, store) catch return 1;
    if (grown.added > 0 and std.mem.eql(u8, store_path, "-")) {
        out("🔴 the store needs {d} new signing key(s) and was read from standard input: run --update on the store's file, so the new seeds are kept\n", .{grown.added});
        return 1;
    }
    store = grown.store;
    const sk_archiver = keyFromSeed(storeValue(store, "SK_ARCHIVER_SEED").?) catch return 1;
    const sk_sensor = keyFromSeed(storeValue(store, "SK_SENSOR_SEED").?) catch return 1;
    // A rotation swaps only the client key: the account drops the old one, so NATS refuses
    // every user it signed once the server reloads.
    const sk_client = if (rotate_client) genKey(io, .account) catch return 1 else old_client;
    var domain = storeValue(store, "JS_DOMAIN") orelse "";
    var env_line: ?[]const u8 = null; // NATS_JS_DOMAIN=… for .env.nats, when the domain is added

    // `--js-domain`: add a domain to a stack that has none (a leaf joins a running
    // deployment). The grants gain the domain's prefix beside the plain one
    // (roleAllowsFor), the conf names the domain, .env.nats carries it.
    if (add_domain) |d| {
        if (domain.len > 0 and !std.mem.eql(u8, domain, d)) {
            out("🔴 this stack's JetStream domain is {s}: changing it would cut off the devices behind its leaves — that is a new stack (--init-nats --js-domain)\n", .{domain});
            return 1;
        }
        if (domain.len == 0) {
            domain = d;
            store = setStoreValue(a, store, "JS_DOMAIN", d) catch return 1;
            conf = addConfDomain(a, conf, d) orelse {
                out("🔴 {s} has no `jetstream {{` block to name the domain in\n", .{conf_path});
                return 1;
            };
            env_line = std.fmt.allocPrint(a, "NATS_JS_DOMAIN={s}", .{d}) catch return 1;
        }
    }
    const js_domain: ?[]const u8 = if (domain.len == 0) null else domain;

    // ── the account's current JWT in the conf, and a check it is OURS ───────────
    const needle = std.fmt.allocPrint(a, "{s}: ey", .{acct_kp.public()}) catch return 1;
    const at = std.mem.find(u8, conf, needle) orelse {
        out("🔴 the store's account {s} is not in {s} — wrong store for this conf?\n", .{ acct_kp.public(), conf_path });
        return 1;
    };
    const jwt_start = at + needle.len - 2;
    var jwt_end = jwt_start;
    while (jwt_end < conf.len and (std.ascii.isAlphanumeric(conf[jwt_end]) or conf[jwt_end] == '.' or conf[jwt_end] == '_' or conf[jwt_end] == '-')) jwt_end += 1;
    // The account as this machine runs it: the full resolver's stored JWT when newer than the
    // preload (a revocation sent from another member), so nothing it carries is dropped.
    const current = @import("account_trust.zig").currentAccountJwt(a, io, conf, acct_kp.public()) catch conf[jwt_start..jwt_end];
    const old_claims = jwtClaims(a, current) orelse {
        out("🔴 the account JWT in {s} does not decode\n", .{conf_path});
        return 1;
    };
    const iss = std.fmt.allocPrint(a, "\"iss\":\"{s}\"", .{op_kp.public()}) catch return 1;
    if (std.mem.find(u8, old_claims, iss) == null) {
        out("🔴 the account JWT in {s} was not signed by the store's operator\n", .{conf_path});
        return 1;
    }
    const revocations = revocationsOf(old_claims);

    // ── re-derive and re-sign ────────────────────────────────────────────────────
    const owned = topology_mod.loadEmbedded(a) catch return 1;
    const topo: topology_mod.Topology = owned.topology;
    var op_seed_kp = nats.nkeys.SeedKeyPair.fromSeed(op_kp.seed()) catch return 1;
    defer op_seed_kp.wipe();
    const now = @import("account_trust.zig").freshIssuedAt(a, io, old_claims) catch |err| {
        out("🔴 cannot advance account revision: {}\n", .{err});
        return 1;
    };
    const new_jwt = accountJwt(a, &topo, js_domain, now, &op_seed_kp, op_kp.public(), acct_kp.public(), .{ .client = sk_client.public(), .responder = sk_responder.public(), .service = sk_service.public(), .archiver = sk_archiver.public(), .sensor = sk_sensor.public() }, revocations) catch return 1;

    const new_claims = jwtClaims(a, new_jwt) orelse return 1;
    if (!rotate_client and grown.added == 0 and std.mem.eql(u8, grantsOf(old_claims), grantsOf(new_claims))) {
        out("✅ {s} already matches the grammar — nothing to update\n", .{conf_path});
        return 0;
    }

    const new_conf = std.mem.concat(a, u8, &.{ conf[0..jwt_start], new_jwt, conf[jwt_end..] }) catch return 1;
    if (rotate_client) {
        const rc = finishRotation(io, a, dir, store_path, store, conf_path, new_conf, sk_client, revocations);
        if (rc != 0) return rc;
        return pushToMembers(a, io, nats_url, tls_ca, store, new_jwt, "the new client signing key");
    }
    // The store first, when it gained keys: a conf naming a key nobody kept would be
    // an account no one can re-sign.
    if (grown.added > 0) {
        writeSecret(io, store_path, store, true) catch return 1;
        out("   {s}: {d} new signing key(s) (archiver, sensor) — copy it back to where it is kept offline\n", .{ store_path, grown.added });
    }
    writeFile(io, conf_path, new_conf, true) catch return 1;
    if (env_line != null and grown.added == 0) {
        // From standard input there is no file to write back: say the line to add.
        if (std.mem.eql(u8, store_path, "-")) {
            out("⚠️  add `JS_DOMAIN={s}` to your copy of the store (it was read from standard input)\n", .{domain});
        } else writeFile(io, store_path, store, true) catch return 1;
    }
    if (env_line) |line| {
        const env_path = std.Io.Dir.path.join(a, &.{ dir, ".env.nats" }) catch return 1;
        const env = std.Io.Dir.cwd().readFileAlloc(io, env_path, a, .limited(1 << 16)) catch {
            out("⚠️  {s} not found: set {s} in the bridge's environment yourself\n", .{ env_path, line });
            return 0;
        };
        writeFile(io, env_path, setEnvDomain(a, env, line) catch return 1, true) catch return 1;
    }
    out(
        \\✅ ZEBRIDGE account re-signed with the same keys ({s})
        \\   templates re-derived from the grammar; revocations carried over: {s}
        \\   Issued creds and device JWTs stay valid.
        \\
    , .{ conf_path, if (revocations.len == 0) "none" else "yes" });
    if (env_line != null) {
        out(
            \\   JetStream domain {s} added: the conf names it, .env.nats carries NATS_JS_DOMAIN, and the
            \\   grants allow $JS.{s}.API. (clients behind a leaf) beside $JS.API. (clients on this server).
            \\   Devices enrolled before it keep working; their next renewal hands them js_domain.
            \\   Restart NATS (a JetStream setting: a reload does not apply it), then the bridge.
            \\
        , .{ domain, domain });
        return 0;
    }
    if (nats_url != null) return pushToMembers(a, io, nats_url, tls_ca, store, new_jwt, "account update");
    out("   Now reload the server:\n     nats-server --signal reload\n   In a cluster, set NATS_URL (every member) to send it to all of them instead.\n", .{});
    return 0;
}

/// The new account JWT to every member of a cluster (account_push.zig), signed for with the
/// store's SYS_SEED. No NATS_URL: this machine's conf only, and the operator is told.
fn pushToMembers(a: std.mem.Allocator, io: std.Io, nats_url: ?[]const u8, tls_ca: ?[]const u8, store: []const u8, new_jwt: []const u8, what: []const u8) u8 {
    const url = nats_url orelse {
        out("   ⚠️  {s}: this machine's conf only. In a cluster, set NATS_URL (every member) to send it to all of them, or reload each server.\n", .{what});
        return 0;
    };
    const sys_seed = storeValue(store, "SYS_SEED") orelse {
        out("🔴 the store has no SYS_SEED, which signs the request that reaches every member\n", .{});
        return 1;
    };
    const o = @import("account_push.zig").push(a, io, url, tls_ca, sys_seed, new_jwt) catch |err| {
        out("🔴 {s}: could not send it to NATS ({s}); the conf is written: reload each server, or run again once NATS answers\n", .{ what, @errorName(err) });
        return 1;
    };
    return if (@import("account_push.zig").report(o, what)) 0 else 1;
}

/// The rotation's files, the store first: a conf naming a key that nobody kept would
/// leave the bridge unable to mint, and the next rotation unable to find its own key.
/// The new seed goes to the store and to .env.nats; when either is not a file here (the
/// store read from standard input, .env.nats on another host), its line is printed on
/// standard output for the operator to put in place, and the messages stay on stderr.
fn finishRotation(
    io: std.Io,
    a: std.mem.Allocator,
    dir: []const u8,
    store_path: []const u8,
    store: []const u8,
    conf_path: []const u8,
    new_conf: []const u8,
    sk_client: KeyPair,
    revocations: []const u8,
) u8 {
    var stdout_buf: [512]u8 = undefined;
    var stdout = std.Io.File.stdout().writer(io, &stdout_buf);
    const from_stdin = std.mem.eql(u8, store_path, "-");
    if (from_stdin) {
        stdout.interface.print("SK_CLIENT_SEED={s}\n", .{sk_client.seed()}) catch return 1;
    } else {
        const new_store = setStoreValue(a, store, "SK_CLIENT_SEED", sk_client.seed()) catch return 1;
        writeSecret(io, store_path, new_store, true) catch return 1;
    }
    writeFile(io, conf_path, new_conf, true) catch return 1;

    const env_path = std.Io.Dir.path.join(a, &.{ dir, ".env.nats" }) catch return 1;
    var env_written = false;
    if (std.Io.Dir.cwd().readFileAlloc(io, env_path, a, .limited(1 << 16))) |env| {
        const new_env = setStoreValue(a, env, "ZB_SIGNING_SEED", sk_client.seed()) catch return 1;
        writeSecret(io, env_path, new_env, true) catch return 1;
        env_written = true;
    } else |_| {
        stdout.interface.print("ZB_SIGNING_SEED={s}\n", .{sk_client.seed()}) catch return 1;
    }
    stdout.interface.flush() catch return 1;

    out(
        \\✅ client signing key replaced ({s})
        \\   new key {s}; the responder and service keys, the bridge's creds and the revocations ({s}) are unchanged
        \\
    , .{ conf_path, sk_client.public(), if (revocations.len == 0) "none" else "kept" });
    if (from_stdin) out("   ⚠️  put the SK_CLIENT_SEED line printed above in your copy of the store\n", .{});
    if (env_written) {
        out("   {s}: ZB_SIGNING_SEED replaced\n", .{env_path});
    } else out("   ⚠️  {s} not found here: set the ZB_SIGNING_SEED line printed above in the bridge's environment\n", .{env_path});
    out(
        \\   Then, together: reload NATS (nats-server --signal reload) and restart the bridge.
        \\   From the reload, NATS refuses every client JWT the old key signed; devices renew at once.
        \\
    , .{});
    return 0;
}

/// The signing keys a store from before readings lacks, generated and appended. Existing
/// lines are never touched: re-running finds nothing to add.
fn addMissingKeys(a: std.mem.Allocator, io: std.Io, store: []const u8) !struct { store: []u8, added: usize } {
    var s = try a.dupe(u8, store);
    var added: usize = 0;
    for ([_][]const u8{ "SK_ARCHIVER_SEED", "SK_SENSOR_SEED" }) |name| {
        if (storeValue(s, name) != null) continue;
        const k = try genKey(io, .account);
        s = try setStoreValue(a, s, name, k.seed());
        added += 1;
    }
    return .{ .store = s, .added = added };
}

/// `NAME=value` set in the store's text: the line replaced, or appended.
fn setStoreValue(a: std.mem.Allocator, store: []const u8, name: []const u8, value: []const u8) ![]u8 {
    var out_buf: std.ArrayList(u8) = .empty;
    var found = false;
    var lines = std.mem.splitScalar(u8, store, '\n');
    var first = true;
    while (lines.next()) |raw| {
        if (!first) try out_buf.append(a, '\n');
        first = false;
        const line = std.mem.trim(u8, raw, " \t\r");
        const eq = std.mem.findScalar(u8, line, '=');
        if (line.len > 0 and line[0] != '#' and eq != null and std.mem.eql(u8, line[0..eq.?], name)) {
            try out_buf.print(a, "{s}={s}", .{ name, value });
            found = true;
        } else try out_buf.appendSlice(a, raw);
    }
    if (!found) {
        if (out_buf.items.len > 0 and out_buf.items[out_buf.items.len - 1] != '\n') try out_buf.append(a, '\n');
        try out_buf.print(a, "{s}={s}\n", .{ name, value });
    }
    return out_buf.toOwnedSlice(a);
}

/// The conf's `jetstream {` block gains `domain: <d>` (null when there is no such block).
fn addConfDomain(a: std.mem.Allocator, conf: []const u8, d: []const u8) ?[]u8 {
    const open = std.mem.find(u8, conf, "jetstream {") orelse return null;
    const eol = std.mem.findScalarPos(u8, conf, open, '\n') orelse return null;
    const line = std.fmt.allocPrint(a, "  domain: {s}\n", .{d}) catch return null;
    return std.mem.concat(a, u8, &.{ conf[0 .. eol + 1], line, conf[eol + 1 ..] }) catch null;
}

/// .env.nats with `NATS_JS_DOMAIN=…` in place of the commented hint (or a stale value).
fn setEnvDomain(a: std.mem.Allocator, env: []const u8, line: []const u8) ![]u8 {
    var out_buf: std.ArrayList(u8) = .empty;
    var found = false;
    var lines = std.mem.splitScalar(u8, env, '\n');
    var first = true;
    while (lines.next()) |raw| {
        if (!first) try out_buf.append(a, '\n');
        first = false;
        const t = std.mem.trim(u8, raw, " \t\r");
        if (std.mem.startsWith(u8, t, "NATS_JS_DOMAIN=") or std.mem.startsWith(u8, t, "# NATS_JS_DOMAIN=")) {
            try out_buf.appendSlice(a, line);
            found = true;
        } else try out_buf.appendSlice(a, raw);
    }
    if (!found) {
        if (out_buf.items.len > 0 and out_buf.items[out_buf.items.len - 1] != '\n') try out_buf.append(a, '\n');
        try out_buf.print(a, "{s}\n", .{line});
    }
    return out_buf.toOwnedSlice(a);
}

test "setStoreValue replaces a line or appends one" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const s1 = try setStoreValue(aa, "# seeds\nACCOUNT_SEED=SA\nJS_DOMAIN=\n", "JS_DOMAIN", "hub");
    try std.testing.expectEqualStrings("# seeds\nACCOUNT_SEED=SA\nJS_DOMAIN=hub\n", s1);
    const s2 = try setStoreValue(aa, s1, "NOTE", "1");
    try std.testing.expect(std.mem.endsWith(u8, s2, "JS_DOMAIN=hub\nNOTE=1\n"));
}

test "addConfDomain and setEnvDomain" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const conf = try std.testing.allocator.dupe(u8, "port: 4222\njetstream {\n  store_dir: \"/x\"\n}\n");
    defer std.testing.allocator.free(conf);
    try std.testing.expectEqualStrings("port: 4222\njetstream {\n  domain: hub\n  store_dir: \"/x\"\n}\n", addConfDomain(aa, conf, "hub").?);
    const env = try setEnvDomain(aa, "NATS_URL=tls://n:4222\n# NATS_JS_DOMAIN=            # set when…\n", "NATS_JS_DOMAIN=hub");
    try std.testing.expectEqualStrings("NATS_URL=tls://n:4222\nNATS_JS_DOMAIN=hub\n", env);
}

/// `NAME=value` from the store; comments and blank lines skipped.
fn storeValue(store: []const u8, name: []const u8) ?[]const u8 {
    var lines = std.mem.splitScalar(u8, store, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \t\r");
        if (line.len == 0 or line[0] == '#') continue;
        const eq = std.mem.findScalar(u8, line, '=') orelse continue;
        if (std.mem.eql(u8, line[0..eq], name)) return line[eq + 1 ..];
    }
    return null;
}

/// A JWT's claims segment, decoded.
fn jwtClaims(a: std.mem.Allocator, jwt: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, jwt, '.');
    _ = it.next();
    const b64 = it.next() orelse return null;
    const dec = std.base64.url_safe_no_pad.Decoder;
    const n = dec.calcSizeForSlice(b64) catch return null;
    const buf = a.alloc(u8, n) catch return null;
    dec.decode(buf, b64) catch return null;
    return buf;
}

/// `"revocations":{…},` as it stands in the claims — the map holds only
/// `"U…":seconds` pairs, so the first `}` closes it — or "" when there is none.
fn revocationsOf(claims: []const u8) []const u8 {
    const start = std.mem.find(u8, claims, "\"revocations\":{") orelse return "";
    const close = std.mem.findScalarPos(u8, claims, start, '}') orelse return "";
    var end = close + 1;
    if (end < claims.len and claims[end] == ',') end += 1;
    return claims[start..end];
}

/// What an update can change: the signing keys and their templates, up to the end of
/// the claims. jti and iat differ on every signing and are left out.
fn grantsOf(claims: []const u8) []const u8 {
    const start = std.mem.find(u8, claims, "\"signing_keys\"") orelse return claims;
    return claims[start..];
}

test "--check: current grants pass; a missing grant, a domain left out, a role's key missing are stale" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const io = std.testing.io;
    const op = try genKey(io, .operator);
    const acct = try genKey(io, .account);
    const sk = try genKey(io, .account);
    var op_skp = try nats.nkeys.SeedKeyPair.fromSeed(op.seed());
    defer op_skp.wipe();
    const keys: SigningKeys = .{ .client = sk.public(), .responder = sk.public(), .service = sk.public(), .archiver = sk.public(), .sensor = sk.public() };
    const revoked = "\"revocations\":{\"UABC\":1700000000},";
    const T = struct {
        fn conf(x: std.mem.Allocator, acct_pub: []const u8, jwt: []const u8, domain: []const u8) ![]const u8 {
            return std.fmt.allocPrint(x, "resolver_preload: {{\n  // Account \"ZEBRIDGE\"\n  {s}: {s}\n}}\njetstream {{\n  store_dir: \"x\"\n{s}}}\n", .{ acct_pub, jwt, domain });
        }
    };

    const now = try accountJwt(aa, &owned.topology, null, 1, &op_skp, op.public(), acct.public(), keys, revoked);
    try std.testing.expectEqual(GrantsState.current, grantsState(aa, try T.conf(aa, acct.public(), now, "")));
    const hub = try accountJwt(aa, &owned.topology, "hub", 1, &op_skp, op.public(), acct.public(), keys, "");
    try std.testing.expectEqual(GrantsState.current, grantsState(aa, try T.conf(aa, acct.public(), hub, "  domain: hub\n")));
    // the conf names a domain its grants were signed without
    try std.testing.expectEqual(GrantsState.stale, grantsState(aa, try T.conf(aa, acct.public(), now, "  domain: hub\n")));

    // an older bridge's grants: one client grant fewer
    const claims = try accountClaims(aa, &owned.topology, null, 1, op.public(), acct.public(), keys, revoked);
    const cut = std.mem.find(u8, claims, "\"$JS.API.DIRECT.GET.CDC_PUBLIC\",").?;
    const older = try std.mem.concat(aa, u8, &.{ claims[0..cut], claims[cut + "\"$JS.API.DIRECT.GET.CDC_PUBLIC\",".len ..] });
    const older_jwt = try jwt_mint.signClaims(aa, &op_skp, older, "__JTI__");
    try std.testing.expectEqual(GrantsState.stale, grantsState(aa, try T.conf(aa, acct.public(), older_jwt, "")));

    // an account from before the sensor role
    const no_sensor = try std.mem.replaceOwned(u8, aa, claims, "\"role\":\"sensor\"", "\"role\":\"retired\"");
    try std.testing.expectEqual(GrantsState.stale, grantsState(aa, try T.conf(aa, acct.public(), try jwt_mint.signClaims(aa, &op_skp, no_sensor, "__JTI__"), "")));

    try std.testing.expectEqual(GrantsState.unreadable, grantsState(aa, "port: 4222\n"));
}

test "an update keeps the store's keys and carries the revocations over" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const io = std.testing.io;
    const op = try genKey(io, .operator);
    const acct = try genKey(io, .account);
    const sk = try genKey(io, .account);
    // The store round trip: a key rebuilt from its seed has the same public key.
    const store = try std.fmt.allocPrint(aa, "# offline\nOPERATOR_SEED={s}\nJS_DOMAIN=\n", .{op.seed()});
    const back = try keyFromSeed(storeValue(store, "OPERATOR_SEED").?);
    try std.testing.expectEqualStrings(op.public(), back.public());
    try std.testing.expectEqualStrings("", storeValue(store, "JS_DOMAIN").?);

    var op_skp = try nats.nkeys.SeedKeyPair.fromSeed(op.seed());
    defer op_skp.wipe();
    const revoked = "\"revocations\":{\"UABC\":1700000000,\"UDEF\":1700000001},";
    const first = try accountJwt(aa, &owned.topology, null, 1, &op_skp, op.public(), acct.public(), .{ .client = sk.public(), .responder = sk.public(), .service = sk.public(), .archiver = sk.public(), .sensor = sk.public() }, revoked);
    const first_claims = jwtClaims(aa, first).?;
    try std.testing.expectEqualStrings(revoked, revocationsOf(first_claims));

    // Re-signed later with what it carried: the same grants, the same revocations.
    const again = try accountJwt(aa, &owned.topology, null, 2, &op_skp, op.public(), acct.public(), .{ .client = sk.public(), .responder = sk.public(), .service = sk.public(), .archiver = sk.public(), .sensor = sk.public() }, revocationsOf(first_claims));
    const again_claims = jwtClaims(aa, again).?;
    try std.testing.expectEqualStrings(grantsOf(first_claims), grantsOf(again_claims));
    // A domain change is a grants change.
    const hub = try accountJwt(aa, &owned.topology, "hub", 3, &op_skp, op.public(), acct.public(), .{ .client = sk.public(), .responder = sk.public(), .service = sk.public(), .archiver = sk.public(), .sensor = sk.public() }, "");
    try std.testing.expect(!std.mem.eql(u8, grantsOf(first_claims), grantsOf(jwtClaims(aa, hub).?)));
    try std.testing.expectEqualStrings("", revocationsOf(jwtClaims(aa, hub).?));
}

test "a client-key rotation swaps that key only, and keeps the revocations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const io = std.testing.io;
    const op = try genKey(io, .operator);
    const acct = try genKey(io, .account);
    const old_client = try genKey(io, .account);
    const new_client = try genKey(io, .account);
    const responder = try genKey(io, .account);
    const service = try genKey(io, .account);
    var op_skp = try nats.nkeys.SeedKeyPair.fromSeed(op.seed());
    defer op_skp.wipe();
    const revoked = "\"revocations\":{\"UABC\":1700000000},";

    const before = jwtClaims(aa, try accountJwt(aa, &owned.topology, null, 1, &op_skp, op.public(), acct.public(), .{ .client = old_client.public(), .responder = responder.public(), .service = service.public(), .archiver = service.public(), .sensor = service.public() }, revoked)).?;
    const after = jwtClaims(aa, try accountJwt(aa, &owned.topology, null, 2, &op_skp, op.public(), acct.public(), .{ .client = new_client.public(), .responder = responder.public(), .service = service.public(), .archiver = service.public(), .sensor = service.public() }, revocationsOf(before))).?;

    try std.testing.expect(std.mem.find(u8, after, old_client.public()) == null);
    try std.testing.expect(std.mem.find(u8, after, new_client.public()) != null);
    try std.testing.expect(std.mem.find(u8, after, responder.public()) != null);
    try std.testing.expect(std.mem.find(u8, after, service.public()) != null);
    try std.testing.expectEqualStrings(revoked, revocationsOf(after));
    // The store's line moves to the new seed; the rest of the store is left alone.
    const store = try std.fmt.allocPrint(aa, "OPERATOR_SEED={s}\nSK_CLIENT_SEED={s}\n", .{ op.seed(), old_client.seed() });
    const rotated = try setStoreValue(aa, store, "SK_CLIENT_SEED", new_client.seed());
    try std.testing.expectEqualStrings(new_client.seed(), storeValue(rotated, "SK_CLIENT_SEED").?);
    try std.testing.expectEqualStrings(op.seed(), storeValue(rotated, "OPERATOR_SEED").?);
}

/// `bridge --mint-responder --name N [--tenant T]… [--store PATH] [--ttl-days D]`
/// (§10kc): a responder's creds, printed on stdout. A responder is a service that
/// answers `query.<tenant>.<name>` from its replica; it reads like a client and never
/// writes. Its permissions are the responder signing key's TEMPLATE in the account
/// JWT — this names the user and tags its tenants, it cannot widen what the user may
/// do. The signing seed comes from the offline store, so this runs where the store
/// lives, never on the bridge host. One JWT implementation (`jwt_mint.mint`), and no
/// Python package to install (it replaced scripts/native/mint_responder.py).
pub fn mintResponder(io: std.Io, init: *const std.process.Init) u8 {
    return mintScoped(io, init, .responder);
}

/// `bridge --mint-archiver --name N [--tenant T]`: one tenant's archiver (readings to
/// Parquet, examples/16-archive). It reads that tenant's readings and writes its
/// manifests, nothing else. One tenant: the template has no open-tenant line.
pub fn mintArchiver(io: std.Io, init: *const std.process.Init) u8 {
    return mintScoped(io, init, .archiver);
}

/// `bridge --mint-sensor --name N [--tenant T]`: a device that publishes readings on
/// `sensors.<tenant>.<N>.>` and does nothing else. Its JWT is a bearer token: over MQTT
/// it is the password (any user name), since a sensor cannot sign the server's nonce.
pub fn mintSensor(io: std.Io, init: *const std.process.Init) u8 {
    return mintScoped(io, init, .sensor);
}

const MintKind = enum {
    responder,
    archiver,
    sensor,
    fn flag(k: MintKind) []const u8 {
        return switch (k) {
            .responder => "--mint-responder",
            .archiver => "--mint-archiver",
            .sensor => "--mint-sensor",
        };
    }
    fn storeKey(k: MintKind) []const u8 {
        return switch (k) {
            .responder => "SK_RESPONDER_SEED",
            .archiver => "SK_ARCHIVER_SEED",
            .sensor => "SK_SENSOR_SEED",
        };
    }
};

fn mintScoped(io: std.Io, init: *const std.process.Init, kind: MintKind) u8 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var store_path: []const u8 = "zb-nats/operator.store";
    var name: ?[]const u8 = null;
    var tenants: std.ArrayList([]const u8) = .empty;
    var ttl_days: i64 = 3650; // a service rotates with a redeploy, not a TTL
    {
        var it = init.minimal.args.iterate();
        _ = it.next();
        while (it.next()) |arg| {
            if (std.mem.eql(u8, arg, kind.flag())) continue;
            if (std.mem.eql(u8, arg, "--store")) {
                store_path = it.next() orelse return mintUsage(kind, "--store needs a path");
            } else if (std.mem.eql(u8, arg, "--name")) {
                name = it.next() orelse return mintUsage(kind, "--name needs a value");
            } else if (std.mem.eql(u8, arg, "--tenant")) {
                const t = it.next() orelse return mintUsage(kind, "--tenant needs a value");
                if (t.len == 0 or std.mem.findAny(u8, t, ".*> ") != null) return mintUsage(kind, "a tenant is one subject token (no '.', '*', '>', ' ')");
                tenants.append(a, t) catch return 1;
            } else if (std.mem.eql(u8, arg, "--ttl-days")) {
                const v = it.next() orelse return mintUsage(kind, "--ttl-days needs a number");
                ttl_days = std.fmt.parseInt(i64, v, 10) catch return mintUsage(kind, "--ttl-days needs a number");
                if (ttl_days < 1) return mintUsage(kind, "--ttl-days must be at least 1");
            } else return mintUsage(kind, "unknown argument");
        }
    }
    const who = name orelse return mintUsage(kind, "--name is required");
    // The principal alphabet invites use: a NATS subject token, a KV key and a
    // template expansion all accept it.
    const names = topology_mod.loadEmbedded(a) catch return 1;
    if (!leaf_scope.principalIn(names.topology.leaf_prefix, who)) {
        out("🔴 --name: one name not starting with '{s}', or <leaf id>.<device> where the leaf id starts with '{s}' (letters, digits, underscore, hyphen)\n", .{ names.topology.leaf_prefix, names.topology.leaf_prefix });
        return 1;
    }
    // An archiver or a sensor belongs to ONE tenant, and always carries the tag: a
    // template line whose tag is missing is dropped, not widened — a sensor minted
    // without one could publish nothing, and say so nowhere.
    if (kind != .responder) {
        if (tenants.items.len > 1) return mintUsage(kind, "one --tenant only: an archiver or a sensor belongs to one tenant");
        if (tenants.items.len == 0) tenants.append(a, "_default") catch return 1;
    }

    const store = readStore(io, a, store_path) catch {
        out("🔴 cannot read the store {s} (--store PATH, - for standard input)\n", .{store_path});
        return 1;
    };
    const sk_text = storeValue(store, kind.storeKey()) orelse {
        out("🔴 {s} has no {s} — an operator.store from before this role? `bridge --init-nats --update` adds it\n", .{ store_path, kind.storeKey() });
        return 1;
    };
    const acct_text = storeValue(store, "ACCOUNT_SEED") orelse {
        out("🔴 {s} has no ACCOUNT_SEED — is it an operator.store?\n", .{store_path});
        return 1;
    };
    const sk = keyFromSeed(sk_text) catch {
        out("🔴 {s} in {s} is not a valid seed\n", .{ kind.storeKey(), store_path });
        return 1;
    };
    const acct = keyFromSeed(acct_text) catch {
        out("🔴 ACCOUNT_SEED in {s} is not a valid seed\n", .{store_path});
        return 1;
    };
    const user = genKey(io, .user) catch return 1;
    const now: i64 = @intCast(c.time(null));
    const jwt = jwt_mint.mint(a, sk.seed(), acct.public(), who, tenants.items, user.public(), ttl_days * 24 * 3600, now) catch |err| {
        out("🔴 mint failed: {}\n", .{err});
        return 1;
    };
    const creds = credsFile(a, jwt, user.seed()) catch return 1;
    std.Io.File.stdout().writeStreamingAll(io, creds) catch return 1;
    out("✅ {s} '{s}' minted ({d} tenant tag(s), {d} days) — keep the creds file like any secret\n", .{ @tagName(kind), who, tenants.items.len, ttl_days });
    if (kind != .responder and !std.mem.eql(u8, tenants.items[0], names.topology.open_tenant))
        out("   its readings are stored once the tenant has a readings stream: INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('zb_sensors', '{s}') ON CONFLICT DO NOTHING;\n", .{tenants.items[0]});
    if (kind == .sensor) out("   over MQTT: the JWT (the creds file's first block) is the password, any user name\n", .{});
    out("   user key {s} — file it with the creds: `bridge --revoke --key` revokes this identity\n", .{user.public()});
    return 0;
}

fn mintUsage(kind: MintKind, msg: []const u8) u8 {
    const tenant_arg: []const u8 = if (kind == .responder) "[--tenant T]..." else "[--tenant T]";
    out("🔴 {s}\n  bridge {s} --name NAME {s} [--store PATH] [--ttl-days D] > NAME.creds\n", .{ msg, kind.flag(), tenant_arg });
    return 1;
}

/// `bridge --mint-leaf --name N [--mirror] [--store PATH] [--ttl-days D]` (§10ll): the creds a leaf
/// node's remote presents to the hub. Not a scoped user: signed by the account key, its
/// permissions in its own JWT, bound to an explicit tenant list and the leaf
/// principal namespace `<leaf>.<device>`. The leaf carries its devices' traffic and
/// nothing else: no stream admin, no `cdc.*` or generation writes, which the bridge's
/// own creds (`>`) handed to a second machine. Runs where the store lives; a grammar
/// change means minting again, like a responder's.
///
/// `--mirror` adds replication traffic to a LEAFNODE-only link identity, never stream
/// administration. `--keeper` mints a different key for the local mirror manager:
/// STANDARD connections from loopback only. Its stream administration cannot be used
/// on the hub from a remote leaf, and it cannot authenticate as a leaf connection.
pub fn mintLeaf(io: std.Io, init: *const std.process.Init) u8 {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var store_path: []const u8 = "zb-nats/operator.store";
    var name: ?[]const u8 = null;
    var ttl_days: i64 = 3650; // a leaf rotates with a redeploy, not a TTL
    var mirror = false;
    var keeper = false;
    var tenants: std.ArrayList([]const u8) = .empty;
    {
        var it = init.minimal.args.iterate();
        _ = it.next();
        while (it.next()) |arg| {
            if (std.mem.eql(u8, arg, "--mint-leaf")) continue;
            if (std.mem.eql(u8, arg, "--mirror")) {
                mirror = true;
            } else if (std.mem.eql(u8, arg, "--keeper")) {
                keeper = true;
            } else if (std.mem.eql(u8, arg, "--tenant")) {
                const t = it.next() orelse return mintLeafUsage("--tenant needs a name");
                if (!leaf_scope.token(t)) return mintLeafUsage("--tenant: letters, digits, underscore and hyphen only");
                if (tenants.items.len >= 64) return mintLeafUsage("at most 64 tenants per leaf");
                tenants.append(a, t) catch return 1;
            } else if (std.mem.eql(u8, arg, "--store")) {
                store_path = it.next() orelse return mintLeafUsage("--store needs a path");
            } else if (std.mem.eql(u8, arg, "--name")) {
                name = it.next() orelse return mintLeafUsage("--name needs a value");
            } else if (std.mem.eql(u8, arg, "--ttl-days")) {
                const v = it.next() orelse return mintLeafUsage("--ttl-days needs a number");
                ttl_days = std.fmt.parseInt(i64, v, 10) catch return mintLeafUsage("--ttl-days needs a number");
                if (ttl_days < 1) return mintLeafUsage("--ttl-days must be at least 1");
            } else return mintLeafUsage("unknown argument");
        }
    }
    const who = name orelse return mintLeafUsage("--name is required");
    if (tenants.items.len == 0) return mintLeafUsage("an explicit --tenant list is required; an empty list never means all tenants");
    const names = topology_mod.loadEmbedded(a) catch return 1;
    if (!leaf_scope.leafId(names.topology.leaf_prefix, who)) {
        out("🔴 the leaf name is its id: it starts with '{s}', then letters, digits, underscores or hyphens, 64 in all (the prefix keeps it apart from every other principal)\n", .{names.topology.leaf_prefix});
        return 1;
    }
    if (keeper and mirror) return mintLeafUsage("--keeper and --mirror mint separate identities; choose one");
    for (who) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '-')) return mintLeafUsage("--name: letters, digits, '_' and '-' only");

    const store = readStore(io, a, store_path) catch {
        out("🔴 cannot read the store {s} (--store PATH, - for standard input)\n", .{store_path});
        return 1;
    };
    const acct_text = storeValue(store, "ACCOUNT_SEED") orelse {
        out("🔴 {s} has no ACCOUNT_SEED — is it an operator.store?\n", .{store_path});
        return 1;
    };
    const acct = keyFromSeed(acct_text) catch {
        out("🔴 ACCOUNT_SEED in {s} is not a valid seed\n", .{store_path});
        return 1;
    };
    const domain = storeValue(store, "JS_DOMAIN") orelse "";
    const js_domain: ?[]const u8 = if (domain.len == 0) null else domain;
    if ((mirror or keeper) and js_domain == null) {
        out("🔴 --mirror / --keeper needs the hub's JetStream domain, and {s} has none (--init-nats --update --js-domain NAME first)\n", .{store_path});
        return 1;
    }

    const owned = topology_mod.loadEmbedded(a) catch return 1;
    const allows = if (keeper)
        scopedKeeperAllows(a, js_domain.?, who, tenants.items) catch return 1
    else
        scopedLeafAllows(a, &owned.topology, js_domain, mirror, who, tenants.items) catch return 1;
    const user = genKey(io, .user) catch return 1;
    const now: i64 = @intCast(c.time(null));
    var tags: std.ArrayList([]const u8) = .empty;
    tags.append(a, "leaf-policy:1") catch return 1;
    tags.append(a, std.fmt.allocPrint(a, "leaf:{s}", .{who}) catch return 1) catch return 1;
    for (tenants.items) |t| tags.append(a, std.fmt.allocPrint(a, "tenant:{s}", .{t}) catch return 1) catch return 1;
    const tags_json = std.json.Stringify.valueAlloc(a, tags.items, .{}) catch return 1;
    const claims = std.fmt.allocPrint(
        a,
        "{{\"jti\":\"__JTI__\",\"iat\":{d},\"exp\":{d},\"iss\":\"{s}\",\"name\":\"{s}\",\"sub\":\"{s}\",\"nats\":{{" ++
            "{s}\"tags\":{s}," ++
            "\"pub\":{{\"allow\":[{s}]}},\"sub\":{{\"allow\":[{s}]}},\"subs\":-1,\"data\":-1,\"payload\":-1," ++
            "\"type\":\"user\",\"version\":2}}}}",
        .{ now, now + ttl_days * 24 * 3600, acct.public(), who, user.public(), leafConnectionLimits(keeper), tags_json, allows.pub_json, allows.sub_json },
    ) catch return 1;
    var acct_seed_kp = nats.nkeys.SeedKeyPair.fromSeed(acct.seed()) catch return 1;
    defer acct_seed_kp.wipe();
    const jwt = jwt_mint.signClaims(a, &acct_seed_kp, claims, "__JTI__") catch |err| {
        out("🔴 mint failed: {}\n", .{err});
        return 1;
    };
    const creds = credsFile(a, jwt, user.seed()) catch return 1;
    std.Io.File.stdout().writeStreamingAll(io, creds) catch return 1;
    out("✅ leaf '{s}' minted ({s}{s}, {d} days) — keep the creds file like any secret\n", .{ who, if (js_domain) |d| d else "no JetStream domain", if (mirror) ", mirrors" else "", ttl_days });
    out("   user key {s} — file it with the creds: `bridge --revoke --key` revokes this identity\n", .{user.public()});
    return 0;
}

fn mintLeafUsage(msg: []const u8) u8 {
    out("🔴 {s}\n  bridge --mint-leaf --name NAME --tenant T [--tenant T]... [--mirror | --keeper] [--store PATH] [--ttl-days D] > NAME.creds\n", .{msg});
    return 1;
}

const LeafAllows = struct { pub_json: []u8, sub_json: []u8 };

fn leafConnectionLimits(keeper: bool) []const u8 {
    // The link must never authenticate as an ordinary client on the hub. The keeper
    // is a different key, usable only on the leaf's loopback client connection.
    return if (keeper)
        "\"allowed_connection_types\":[\"STANDARD\"],\"src\":[\"127.0.0.1/32\",\"::1/128\"],"
    else
        "\"allowed_connection_types\":[\"LEAFNODE\"],";
}

/// Expand tenant tags to literal tokens, and names to this leaf's principal
/// namespace. Never widen a composite stream token (CDC_<tenant>) to '*'.
fn scopedList(a: std.mem.Allocator, list: []const u8, leaf: []const u8, tenants: []const []const u8) ![]u8 {
    var result: []u8 = try a.dupe(u8, "");
    const principal = try std.fmt.allocPrint(a, "{s}.*", .{leaf});
    for (tenants) |tenant| {
        const named = try std.mem.replaceOwned(u8, a, list, "{{name()}}", principal);
        const expanded = try std.mem.replaceOwned(u8, a, named, "{{tag(tenant)}}", tenant);
        result = try mergeJsonLists(a, result, expanded);
    }
    return pruneCovered(a, result);
}

fn scopedKeeperAllows(a: std.mem.Allocator, domain: []const u8, leaf: []const u8, tenants: []const []const u8) !LeafAllows {
    var pubs = try a.dupe(u8, "\"$JS.API.INFO\",\"$JS.API.STREAM.NAMES\",\"$JS.API.STREAM.INFO.*\",\"$JS.API.STREAM.CREATE.KV_generations\",\"$JS.API.STREAM.DELETE.KV_generations\"");
    for (tenants) |t| pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"$JS.API.STREAM.CREATE.OBJ_gen-{s}\",\"$JS.API.STREAM.DELETE.OBJ_gen-{s}\",\"$JS.{s}.API.STREAM.INFO.OBJ_gen-{s}\",\"$JS.{s}.API.STREAM.INFO.KV_generations_leaf_{s}\"", .{ t, t, domain, t, domain, t }));
    // Public data is shared by design. A restricted leaf always serves it too.
    pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"$JS.API.STREAM.CREATE.OBJ_gen-_default\",\"$JS.API.STREAM.DELETE.OBJ_gen-_default\",\"$JS.{s}.API.STREAM.INFO.OBJ_gen-_default\",\"$JS.{s}.API.STREAM.INFO.KV_generations_leaf__default\"", .{ domain, domain }));
    return .{ .pub_json = pubs, .sub_json = try std.fmt.allocPrint(a, "\"$ZB.KEEPER.{s}.>\"", .{leaf}) };
}

fn scopedLeafAllows(a: std.mem.Allocator, topo: *const topology_mod.Topology, domain: ?[]const u8, mirror: bool, leaf: []const u8, tenants: []const []const u8) !LeafAllows {
    const cl = try roleAllows(a, topo, .client, try jsApiPrefix(a, domain));
    const responder = try roleAllows(a, topo, .responder, try jsApiPrefix(a, domain));
    var pubs = try scopedList(a, try mergeJsonLists(a, cl.pub_json, responder.pub_json), leaf, tenants);
    var subs = try scopedList(a, try mergeJsonLists(a, cl.sub_json, responder.sub_json), leaf, tenants);
    // Replace the responder's unrestricted inbox grant at the leaf boundary.
    // Query replies below carry a literal authorized tenant; no dynamic override.
    var clean: std.ArrayList(u8) = .empty;
    var items = std.mem.splitScalar(u8, pubs, ',');
    while (items.next()) |item| {
        if (std.mem.eql(u8, item, "\"_INBOX.>\"")) continue;
        if (clean.items.len > 0) try clean.append(a, ',');
        try clean.appendSlice(a, item);
    }
    pubs = try clean.toOwnedSlice(a);
    // A literal scoped interest is required for propagation across a leaf link.
    pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"{s}.{s}.*.*.*\"", .{ topo.subject_mutations_prefix, leaf }));
    var served: std.ArrayList([]const u8) = .empty;
    try served.appendSlice(a, tenants);
    var has_open = false;
    for (tenants) |t| if (std.mem.eql(u8, t, topo.open_tenant)) {
        has_open = true;
    };
    if (!has_open) try served.append(a, topo.open_tenant);
    for (served.items) |t| {
        // Root and leaf-scoped principals have one and two name tokens. Query
        // reply addresses carry the tenant, so a responder cannot answer outside it.
        pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"_INBOX.*.query.{s}.>\",\"_INBOX.*.*.query.{s}.>\"", .{ t, t }));
        pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"{s}.{s}.>\"", .{ topo.subject_readings_prefix, t }));
        if (mirror) {
            const hub = try jsApiPrefix(a, domain);
            for ([_][]const u8{ try std.fmt.allocPrint(a, "OBJ_{s}{s}", .{ topo.generation_bucket_prefix, t }), try std.fmt.allocPrint(a, "KV_{s}_leaf_{s}", .{ topo.kv_generations, t }) }) |stream| {
                pubs = try mergeJsonLists(a, pubs, try std.fmt.allocPrint(a, "\"{s}CONSUMER.CREATE.{s}\",\"{s}CONSUMER.CREATE.{s}.>\",\"{s}STREAM.INFO.{s}\"", .{ hub, stream, hub, stream, hub, stream }));
                // NATS 2.15 qualifies mirror API replies by domain/account/stream. The domain is the
                // hub's up to 2.15.3 and the leaf's own from 2.15.4 (nats-server #8973), which the mint
                // does not know: any domain. The stream, which names the tenant, is the boundary.
                subs = try mergeJsonLists(a, subs, try std.fmt.allocPrint(a, "\"$JSC.R.*.*.{s}.>\"", .{stream}));
            }
        }
    }
    if (mirror) subs = try mergeJsonLists(a, subs, try std.fmt.allocPrint(a, "\"$ZB.MIRROR.{s}.>\",\"$ZB.KEEPER.{s}.>\"", .{ leaf, leaf }));
    return .{ .pub_json = try pruneCovered(a, pubs), .sub_json = try pruneCovered(a, subs) };
}

/// The list without the subjects a broader one already covers (`X.CDC_PUBLIC` under `X.*`):
/// the whole grant rides in the JWT, and every connect sends the JWT.
fn pruneCovered(a: std.mem.Allocator, list: []const u8) ![]u8 {
    var items: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |item| if (item.len >= 2) try items.append(a, item[1 .. item.len - 1]);
    var buf: std.ArrayList(u8) = .empty;
    for (items.items, 0..) |x, i| {
        const covered = for (items.items, 0..) |y, j| {
            if (i != j and !std.mem.eql(u8, x, y) and covers(y, x)) break true;
        } else false;
        if (covered) continue;
        if (buf.items.len > 0) try buf.append(a, ',');
        try buf.print(a, "\"{s}\"", .{x});
    }
    return buf.toOwnedSlice(a);
}

/// Whether some pattern of a `"a","b"` list covers `subject` (listed as written, or pruned
/// under a broader one by `pruneCovered`).
fn allowedBy(list: []const u8, subject: []const u8) bool {
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |item| if (item.len >= 2 and covers(item[1 .. item.len - 1], subject)) return true;
    return false;
}

/// Whether the pattern `y` matches every subject the pattern `x` matches (NATS tokens).
fn covers(y: []const u8, x: []const u8) bool {
    var yt = std.mem.splitScalar(u8, y, '.');
    var xt = std.mem.splitScalar(u8, x, '.');
    while (yt.next()) |ytok| {
        const xtok = xt.next() orelse return false;
        if (std.mem.eql(u8, ytok, ">")) return true;
        if (std.mem.eql(u8, xtok, ">")) return false;
        if (std.mem.eql(u8, ytok, "*") or std.mem.eql(u8, ytok, xtok)) continue;
        return false;
    }
    return xt.next() == null;
}

test "covers: NATS token rules" {
    try std.testing.expect(covers("a.*", "a.b"));
    try std.testing.expect(covers("a.>", "a.b.c"));
    try std.testing.expect(covers("a.*.>", "a.b.>"));
    try std.testing.expect(!covers("a.*.>", "a.>"));
    try std.testing.expect(!covers("a.*", "a.>"));
    try std.testing.expect(!covers("a.*", "a.b.c"));
    try std.testing.expect(!covers("a.b", "a.*"));
}

test "restricted leaf permissions bind tenants, principals, replies and mirror delivery" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const owned = try topology_mod.loadEmbedded(aa);
    const link = try scopedLeafAllows(aa, &owned.topology, "hub", true, "edge1", &.{"acme"});
    for ([_][]const u8{
        "$JS.hub.API.CONSUMER.CREATE.CDC_acme",                             "$JS.hub.API.CONSUMER.CREATE.OBJ_gen-acme",
        "$JS.hub.API.CONSUMER.CREATE.KV_generations_leaf_acme",             "mutation.edge1.*.*.*",
        "$JS.hub.API.DIRECT.GET.KV_generations.$KV.generations.acme.table", "$JS.hub.API.DIRECT.GET.VERDICTS.mutation_ack.edge1.alice.request",
        "$JS.hub.API.STREAM.CREATE.OBJ_res-acme",                           "query.acme.lookup",
    }) |subject| try std.testing.expect(allowedBy(link.pub_json, subject));
    for ([_][]const u8{
        "$JS.hub.API.CONSUMER.CREATE.CDC_other",                             "$JS.hub.API.CONSUMER.CREATE.OBJ_gen-other",
        "$JS.hub.API.CONSUMER.CREATE.KV_generations",                        "$JS.hub.API.STREAM.NAMES",
        "$JS.hub.API.DIRECT.GET.KV_generations.$KV.generations.other.table", "$JS.hub.API.DIRECT.GET.VERDICTS.mutation_ack.edge2.alice.request",
        "$JS.hub.API.STREAM.DELETE.OBJ_gen-acme",                            "$JS.API.STREAM.CREATE.OBJ_gen-acme",
        "mutation.alice.table.insert",                                       "mutation.edge2.alice.table.insert",
        "_INBOX.edge2.alice.reply",
    }) |subject| try std.testing.expect(!allowedBy(link.pub_json, subject));
    try std.testing.expect(allowedBy(link.sub_json, "_INBOX.edge1.alice.random"));
    try std.testing.expect(allowedBy(link.sub_json, "$ZB.MIRROR.edge1.M.random"));
    try std.testing.expect(!allowedBy(link.sub_json, "_INBOX.edge2.alice.random"));
    try std.testing.expect(!allowedBy(link.sub_json, "$ZB.MIRROR.edge2.M.random"));
    try std.testing.expect(!allowedBy(link.sub_json, "$JS.M.other"));
    try std.testing.expect(!allowedBy(link.sub_json, "mutation_ack.edge2.alice.random"));
    for ([_][]const u8{ "hub", "leaf" }) |d| { // the reply's domain before and from nats-server 2.15.4
        try std.testing.expect(allowedBy(link.sub_json, try std.fmt.allocPrint(aa, "$JSC.R.{s}.account.OBJ_gen-acme.consumer.random", .{d})));
        try std.testing.expect(!allowedBy(link.sub_json, try std.fmt.allocPrint(aa, "$JSC.R.{s}.account.OBJ_gen-other.consumer.random", .{d})));
    }
    const keeper = try scopedKeeperAllows(aa, "hub", "edge1", &.{"acme"});
    try std.testing.expect(allowedBy(keeper.pub_json, "$JS.API.STREAM.CREATE.OBJ_gen-acme"));
    try std.testing.expect(!allowedBy(keeper.pub_json, "$JS.API.STREAM.CREATE.OBJ_gen-other"));
    try std.testing.expect(!allowedBy(keeper.pub_json, "$JS.hub.API.STREAM.DELETE.OBJ_gen-acme"));
    try std.testing.expect(!allowedBy(keeper.pub_json, "$JS.hub.API.STREAM.NAMES"));
    try std.testing.expect(std.mem.find(u8, leafConnectionLimits(true), "127.0.0.1/32") != null);
    try std.testing.expect(std.mem.find(u8, leafConnectionLimits(true), "LEAFNODE") == null);
    try std.testing.expect(std.mem.find(u8, leafConnectionLimits(false), "STANDARD") == null);
}
