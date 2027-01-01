//! Wire names, read at **startup** from grammar.json.
//!
//! These used to be compile-time constants: `build.zig` `@embedFile`d grammar.json and
//! `addOptions` baked every stream, subject and bucket name into the binary. That bought
//! a real guarantee — a key missing from the file failed the *build*, which is what
//! stopped the bridge and `nats-init` drifting apart — and it cost more than it was
//! worth. `nats-init` reads the same file at container run time with `jq`, so a rename
//! reached the server on `docker compose up` while the bridge kept the names it was
//! compiled with, and logged them as though it had just read them. Renaming a stream was
//! a rebuild and a redeploy, not a restart.
//!
//! The guarantee is not lost, only moved: a missing or malformed key now fails at
//! **startup**, before a single thread exists, with the key named. That is the same place
//! `DATABASE_READER_URL` is enforced, and an operator error belongs there rather than in a
//! compiler.
//!
//! One file, three readers: the bridge (here), `nats-init` (jq, creating the streams),
//! and clients (`web-consumer` imports it directly). That is the whole point of it.

const std = @import("std");
const utils = @import("utils.zig");

pub const log = std.log.scoped(.topology);

/// The embedded grammar — the ONLY source (§10ci). grammar.json at the repo root is
/// the build-time input; there is no runtime file and no path to pass. Review's
/// argument, which retired the old read-at-startup doctrine: the grammar is a
/// PROTOCOL CONSTANT — client JWT grants are minted from these names, so a client
/// bound to creds is bound to the grammar, and a rename is a protocol fork whose
/// correct cost is a rebuild. The historical drift scar came from the MIXED model
/// (one component baked, one reading at runtime); with the runtime loader deleted,
/// that split can no longer exist. Clients never copy the file either: they receive
/// the grammar from /enroll or GET /grammar, hash-checked.
/// Plain @embedFile: grammar.json LIVES IN src/ — it is source (review: "we can move
/// grammar.json inside /src"), compiled into every binary that speaks the protocol.
pub const embedded_json: []const u8 = @embedFile("grammar.json");

pub const Error = error{
    MissingKey,
    NotAnObject,
    NotAString,
};

/// Where a parse or render failed, in words.
///
/// Zig errors carry no payload, and "MissingKey" without the key is a worse message than
/// none. `load` fills one of these and logs it; `parse` and `render` stay pure so a test
/// can exercise every failure path without the test runner treating their own diagnostics
/// as failures.
pub const Diagnostic = struct {
    /// e.g. `subjects`, or the pattern being rendered.
    context: []const u8 = "",
    detail: []const u8 = "",

    fn set(self: ?*Diagnostic, context: []const u8, detail: []const u8) void {
        if (self) |d| d.* = .{ .context = context, .detail = detail };
    }
};

/// Every name the bridge puts on the wire. Slices are owned by the `Owned` that produced
/// them and live as long as the process.
pub const Topology = struct {
    /// Held by a catalogue reload while it changes `tenants`, `public_tables` and the rule maps, and by every
    /// other thread while it copies what it needs of them: the reload frees the old values. Without it, the fleet
    /// monitor walked a freed tenant list while tenants were being added, and the bridge panicked (2027-01-01).
    /// A spin lock: never held across a request.
    pub var reload_lock: utils.SpinLock = .{};

    /// The tenant list, copied into `a`: for every thread but the replication thread, which alone replaces it.
    pub fn tenantsCopy(self: *const Topology, a: std.mem.Allocator) ![]const []const u8 {
        reload_lock.lock();
        defer reload_lock.unlock();
        const out = try a.alloc([]const u8, self.tenants.len);
        for (out, self.tenants) |*to, t| to.* = try a.dupe(u8, t);
        return out;
    }

    /// Point at a reload's lists. Once this returns, no other thread reads the old ones: the caller may free them.
    pub fn replaceLists(self: *Topology, publics: []const []const u8, tenants: []const []const u8) void {
        reload_lock.lock();
        defer reload_lock.unlock();
        self.public_tables = publics;
        self.tenants = tenants;
    }

    // ─── streams ────────────────────────────────────────────────────────────────
    stream_cdc: []const u8,
    stream_mutations: []const u8,
    /// Write verdicts (`mutation_ack.>`) and the revocation ban: kept apart from the
    /// writes so a burst of verdicts can never fill the stream incoming writes need.
    stream_verdicts: []const u8,

    // ─── per-tenant CDC streams (empty when the deployment is not tenant-routed) ──
    //
    // No longer read from the grammar file: tenants are DATA, and boot derives this
    // list from `zebridge_user_tenants` (src/catalogue.zig) before the stream
    // reconciliation that ensures every `<cdc_stream_prefix><TENANT>` stream exists.
    // A `tenants` key still present in the file merges in for compatibility.
    tenants: []const []const u8,
    cdc_stream_prefix: []const u8,
    cdc_stream_public: []const u8,

    /// Tables `CDC_PUBLIC`'s subject filter covers when they are *not* tenant-scoped.
    /// No longer read from the grammar file: boot fills this from the catalogue
    /// (`zebridge_catalogue.tenant_col IS NULL`) and the bridge reconciles the
    /// stream's subject filter itself. A table that is neither tenant-scoped nor in
    /// the catalogue as public has no destination for `cdc.<table>.<op>` at all —
    /// see `isCdcRoutable`.
    public_tables: []const []const u8,

    // ─── per-tenant INIT streams (same reasoning as CDC above) ────────────────────
    //
    // A JetStream consumer's `filter_subject` is reader-chosen and unchecked by any
    // subject permission — the stream name is the actual enforcement unit for a pull
    // consumer. One wide INIT stream with tenant only in the subject would let any
    // client with consumer-creation rights on it choose a different tenant's
    // `filter_subject` and read those chunks — the exact leak `crosstenant.py` proved
    // for CDC before that split (NOTES.md §1.12).

    // ─── subject prefixes ───────────────────────────────────────────────────────
    subject_cdc_prefix: []const u8,
    subject_mutations_prefix: []const u8,

    // ─── ingress ────────────────────────────────────────────────────────────────
    mutation_pattern: []const u8,
    mutation_error_prefix: []const u8,
    mutation_error_pattern: []const u8,
    /// Where a per-write verdict is published: `mutation_ack.<principal>.<msg_id>`.
    ///
    /// Keyed by the client's own `Nats-Msg-Id` rather than by table, because the client
    /// needs to match a verdict to *the entry in its queue*, and by principal because
    /// that makes `mutation_ack.alice.>` authorizable with the same allow-list that
    /// already governs `mutation.alice.>`.
    mutation_ack_prefix: []const u8,
    mutation_ack_pattern: []const u8,
    /// §10hj: the request/reply family a SERVICE answers on — `query.<tenant>.<name>`. The
    /// bridge neither publishes nor subscribes here; it renders the grant (a client may
    /// publish to its tenant's queries) and serves the name in the grammar.
    query_prefix: []const u8,
    /// §10hq: answers too large for one message. `results.bucket_prefix` + the tenant is
    /// the object store they go to; `inline_max_bytes` is the size above which an answer
    /// becomes an object instead of a reply body; `max_age_seconds` is how long it lives.
    results_bucket_prefix: []const u8,
    results_inline_max_bytes: u64,
    results_max_age_seconds: u64,
    query_pattern: []const u8,

    // ─── sensor readings (examples/16-archive) ─────────────────────────────────
    //
    // NOT in grammar.json: clients never read readings (they ask a responder), and the
    // grammar's hash is checked by every client at enrollment — a new block there would
    // turn every published client away from this bridge. Fixed names, bridge-side only.
    //
    // One stream per tenant, like CDC: `READINGS_<tenant>` on `sensors.<tenant>.>`. A
    // shared stream would leave the tenant only in a consumer's filter, which no grant
    // can see (the request body), and STREAM.INFO could list every tenant's sensors.
    readings_stream_prefix: []const u8 = "READINGS_",
    /// `sensors.<tenant>.<sensor>.<kind>` — what an MQTT topic `sensors/<tenant>/…` becomes.
    subject_readings_prefix: []const u8 = "sensors",
    /// The archive's manifests, `$KV.time_manifests.<tenant>.<table>`: written by that
    /// tenant's archiver, read by its responders.
    kv_manifests: []const u8 = "time_manifests",

    // ─── KV buckets ─────────────────────────────────────────────────────────────
    kv_schemas: []const u8,
    kv_tenants: []const u8,
    /// The fleet heartbeat bucket (§10dc): `$KV.<live>.<tenant>.<principal>`. Optional
    /// in the grammar — a deployment older than the feature has no key, and absent
    /// means the default the feature was built against.
    kv_live: []const u8,

    /// The tenant token tenant-agnostic tables live under (`"_default"` unless
    /// grammar.json says otherwise) — generation manifests.
    open_tenant: []const u8,
    /// Every restricted leaf's id starts with it, and no other principal may
    /// (`leaf_scope.principalIn`): `lf-canada.alice` cannot be shadowed by a principal
    /// named `lf-canada`, whose `<prefix>.<principal>.>` grants would cover it.
    leaf_prefix: []const u8,

    // ─── generations (NOTES.md §1.13) ───────────────────────────────────────────
    /// KV bucket holding the chain manifests, keyed `<tenant>.<table>` — tenant first,
    /// which is what makes per-tenant `DIRECT.GET` grants scopable at all.
    kv_generations: []const u8,
    /// Object-store bucket per tenant: `<prefix><tenant>`. A bucket IS a stream
    /// (`OBJ_<bucket>`), so the prefix is part of the ACL boundary, same as `CDC_`.
    generation_bucket_prefix: []const u8,

    // ─── derived, built once at load ────────────────────────────────────────────
    //
    // These were `++` concatenations when the names were comptime. Same values, computed
    // at startup instead — the alternative is rebuilding them at every call site, which
    // is how a "$KV.schemas.{s}" literal ended up hardcoded in four places before.

    /// Every mutation subject the ingress consumer filters on: `mutation.>`
    mutations_subject_wildcard: []const u8,
    /// JetStream exposes a KV bucket as `$KV.<bucket>.<key>`.
    kv_schemas_subject_pattern: []const u8,
    /// `$KV.tenants.{[principal]s}` — PROTOCOL.md "The Connection Flow", Step 0.
    kv_tenants_subject_pattern: []const u8,

    /// Whether `cdc.<table>.<op>` (untenanted) or `cdc.<tenant>.<table>.<op>` (any
    /// tenant) has *some* stream willing to accept it — not whether the table replicates
    /// correctly in every other respect, just whether the publish has anywhere to go.
    ///
    /// Tenant-scoped tables are always covered: `CDC_<TENANT>` exists for every declared
    /// tenant (preflight's own boot check enforces that), and `CDC_PUBLIC` additionally
    /// covers the open-tenant case — so tenant-rule membership alone is sufficient,
    /// with no need to special-case which tenant a row carries. `is_tenant_scoped` is the
    /// caller's own `tenant_rules.contains(table)`, not re-derived here, because
    /// `TransitionRules` lives in `config.zig`, which already imports this module —
    /// importing it back would be circular.
    ///
    /// An untenanted table is covered only if it is in `public_tables` — at boot the
    /// catalogue's public rows, exactly the set the bridge reconciled `CDC_PUBLIC`'s
    /// subject filter to — anything else was never added to any stream's subject
    /// filter, by construction, not by a bug.
    pub fn isCdcRoutable(self: *const Topology, table: []const u8, is_tenant_scoped: bool) bool {
        if (is_tenant_scoped) return true;
        for (self.public_tables) |t| {
            if (std.mem.eql(u8, t, table)) return true;
        }
        return false;
    }

    /// A fixed set of names for tests, so a unit test never needs a file on disk.
    /// **Not a fallback**: nothing in the running bridge reads this, because a default
    /// that silently substitutes for a missing file is exactly the drift this module
    /// exists to prevent.
    pub const for_tests = Topology{
        .stream_cdc = "CDC",
        .stream_mutations = "MUTATIONS",
        .stream_verdicts = "VERDICTS",
        .tenants = &.{},
        .public_tables = &.{},
        .cdc_stream_prefix = "CDC_",
        .cdc_stream_public = "CDC_PUBLIC",
        .subject_cdc_prefix = "cdc",
        .subject_mutations_prefix = "mutation",
        .mutation_pattern = "mutation.{[principal]s}.{[table]s}.{[operation]s}",
        .mutation_error_prefix = "mutation_error",
        .mutation_error_pattern = "mutation_error.{[table]s}",
        .mutation_ack_prefix = "mutation_ack",
        .mutation_ack_pattern = "mutation_ack.{[principal]s}.{[msg_id]s}",
        .query_prefix = "query",
        .results_bucket_prefix = "res-",
        .results_inline_max_bytes = 262_144,
        .results_max_age_seconds = 600,
        .query_pattern = "query.{[tenant]s}.{[name]s}",
        .kv_schemas = "schemas",
        .kv_tenants = "tenants",
        .kv_live = "live",
        .open_tenant = "_default",
        .leaf_prefix = "lf-",
        .kv_generations = "generations",
        .generation_bucket_prefix = "gen-",
        .mutations_subject_wildcard = "mutation.>",
        .kv_schemas_subject_pattern = "$KV.schemas.{[table]s}",
        .kv_tenants_subject_pattern = "$KV.tenants.{[principal]s}",
    };
};

/// A parsed topology plus the arena backing every string in it.
pub const Owned = struct {
    arena: std.heap.ArenaAllocator,
    topology: Topology,

    pub fn deinit(self: *Owned) void {
        self.arena.deinit();
    }
};

/// Read and parse `path`. Every string in the result is copied into the returned arena,
/// so the file's bytes are not retained.
pub fn loadEmbedded(allocator: std.mem.Allocator) !Owned {
    return parseBytes(allocator, embedded_json);
}

fn parseBytes(allocator: std.mem.Allocator, bytes: []const u8) !Owned {
    var diag: Diagnostic = .{};
    return parse(allocator, bytes, &diag) catch |err| {
        log.err("🔴 embedded grammar: {s} at \"{s}\".\"{s}\" — the build embedded a malformed grammar.json", .{ @errorName(err), diag.context, diag.detail });
        return err;
    };
}

/// Parse topology JSON. Separated from `load` so the whole thing is testable without a
/// filesystem.
pub fn parse(allocator: std.mem.Allocator, bytes: []const u8, diag: ?*Diagnostic) !Owned {
    var arena = std.heap.ArenaAllocator.init(allocator);
    errdefer arena.deinit();
    const a = arena.allocator();

    var parsed = std.json.parseFromSlice(std.json.Value, allocator, bytes, .{}) catch |err| {
        Diagnostic.set(diag, "(document)", "not valid JSON");
        return err;
    };
    defer parsed.deinit();

    const root = switch (parsed.value) {
        .object => |o| o,
        else => {
            Diagnostic.set(diag, "(document)", "must be a JSON object");
            return Error.NotAnObject;
        },
    };

    const streams = try section(root, "streams", diag);
    const subjects = try section(root, "subjects", diag);
    const kv = try section(root, "kv", diag);

    var t: Topology = undefined;

    t.stream_cdc = try str(a, streams, "streams", "cdc", diag);
    t.stream_mutations = try str(a, streams, "streams", "mutations", diag);
    t.stream_verdicts = try str(a, streams, "streams", "verdicts", diag);

    // Optional: a deployment with no `tenants` is not tenant-routed, and that is a valid
    // shape (the single wide CDC stream). Absent means an empty list, never an error.
    t.tenants = try optStrArray(a, root, "tenants");
    // Same optionality: absent means no untenanted table is CDC-routable, which is a
    // real (if unusual) shape rather than a mistake to reject.
    t.public_tables = try optStrArray(a, root, "public_tables");
    if (root.get("cdc_streams")) |cs| switch (cs) {
        .object => |o| {
            t.cdc_stream_prefix = if (o.get("tenant_prefix")) |v| (switch (v) {
                .string => |x| try a.dupe(u8, x),
                else => "CDC_",
            }) else "CDC_";
            t.cdc_stream_public = if (o.get("public")) |v| (switch (v) {
                .string => |x| try a.dupe(u8, x),
                else => "CDC_PUBLIC",
            }) else "CDC_PUBLIC";
        },
        else => {
            t.cdc_stream_prefix = "CDC_";
            t.cdc_stream_public = "CDC_PUBLIC";
        },
    } else {
        t.cdc_stream_prefix = "CDC_";
        t.cdc_stream_public = "CDC_PUBLIC";
    }

    // Same optionality as cdc_streams, same reasoning: absent means not tenant-routed.
    t.subject_cdc_prefix = try str(a, subjects, "subjects", "cdc_prefix", diag);
    t.subject_mutations_prefix = try str(a, subjects, "subjects", "mutations_prefix", diag);

    t.mutation_pattern = try str(a, subjects, "subjects", "mutation_pattern", diag);
    t.mutation_error_prefix = try str(a, subjects, "subjects", "mutation_error_prefix", diag);
    t.mutation_error_pattern = try str(a, subjects, "subjects", "mutation_error_pattern", diag);
    t.mutation_ack_prefix = try str(a, subjects, "subjects", "mutation_ack_prefix", diag);
    t.mutation_ack_pattern = try str(a, subjects, "subjects", "mutation_ack_pattern", diag);
    // Optional: a grammar from before §10hj has no query family and keeps the default.
    t.query_prefix = strOr(a, subjects, "query_prefix", "query") catch "query";
    // Readings: fixed, never from the file (see the field's comment).
    t.readings_stream_prefix = "READINGS_";
    t.subject_readings_prefix = "sensors";
    t.kv_manifests = "time_manifests";
    t.results_bucket_prefix = "res-";
    t.results_inline_max_bytes = 262_144;
    t.results_max_age_seconds = 600;
    // §10hq: optional — a grammar written before large answers has no `results` block,
    // and every value here has a default that matches the one shipped.
    if (root.get("results")) |rv| if (rv == .object) {
        t.results_bucket_prefix = strOr(a, rv.object, "bucket_prefix", "res-") catch "res-";
        if (rv.object.get("inline_max_bytes")) |v| if (v == .integer and v.integer > 0) {
            t.results_inline_max_bytes = @intCast(v.integer);
        };
        if (rv.object.get("max_age_seconds")) |v| if (v == .integer and v.integer >= 0) {
            t.results_max_age_seconds = @intCast(v.integer);
        };
    };
    t.query_pattern = strOr(a, subjects, "query_pattern", "query.{[tenant]s}.{[name]s}") catch "query.{[tenant]s}.{[name]s}";

    t.kv_schemas = try str(a, kv, "kv", "schemas", diag);
    t.kv_tenants = try str(a, kv, "kv", "tenants", diag);
    t.kv_live = if (kv.get("live")) |v| (switch (v) {
        .string => |x| try a.dupe(u8, x),
        else => "live",
    }) else "live";

    t.open_tenant = if (root.get("open_tenant")) |v| (switch (v) {
        .string => |x| try a.dupe(u8, x),
        else => "_default",
    }) else "_default";
    // Rendered into SQL regexes (init SQL) and matched in subjects: the principal
    // alphabet only, never empty.
    t.leaf_prefix = if (root.get("leaf_prefix")) |v| (switch (v) {
        .string => |x| try a.dupe(u8, x),
        else => "lf-",
    }) else "lf-";
    if (!@import("leaf_scope.zig").token(t.leaf_prefix)) return error.InvalidLeafPrefix;

    // Optional, like cdc_streams: a deployment that never sets GENERATION_RULES has no
    // reason to name these, and absent means the defaults the feature was built against.
    if (root.get("generations")) |gv| switch (gv) {
        .object => |o| {
            t.kv_generations = if (o.get("kv")) |v| (switch (v) {
                .string => |x| try a.dupe(u8, x),
                else => "generations",
            }) else "generations";
            t.generation_bucket_prefix = if (o.get("bucket_prefix")) |v| (switch (v) {
                .string => |x| try a.dupe(u8, x),
                else => "gen-",
            }) else "gen-";
        },
        else => {
            t.kv_generations = "generations";
            t.generation_bucket_prefix = "gen-";
        },
    } else {
        t.kv_generations = "generations";
        t.generation_bucket_prefix = "gen-";
    }

    // Derived. `$KV.` is not in grammar.json on purpose: it is JetStream's own subject
    // mapping for a bucket, not a name anyone is free to choose.
    t.mutations_subject_wildcard = try std.fmt.allocPrint(a, "{s}.>", .{t.subject_mutations_prefix});
    t.kv_schemas_subject_pattern = try std.fmt.allocPrint(a, "$KV.{s}.{{[table]s}}", .{t.kv_schemas});
    t.kv_tenants_subject_pattern = try std.fmt.allocPrint(a, "$KV.{s}.{{[principal]s}}", .{t.kv_tenants});

    return .{ .arena = arena, .topology = t };
}

/// An optional array of strings. Absent, wrong-typed, or containing a non-string element
/// all yield an **empty** slice rather than an error: these fields are optional by design,
/// and a deployment that omits `tenants` is choosing the untenanted shape, not making a
/// mistake. Every element is duped into the arena.
fn optStrArray(a: std.mem.Allocator, root: std.json.ObjectMap, key: []const u8) ![]const []const u8 {
    const v = root.get(key) orelse return &.{};
    const arr = switch (v) {
        .array => |x| x,
        else => return &.{},
    };
    var out: std.ArrayList([]const u8) = .empty;
    for (arr.items) |item| switch (item) {
        .string => |sv| try out.append(a, try a.dupe(u8, sv)),
        else => {},
    };
    return try out.toOwnedSlice(a);
}

fn section(root: std.json.ObjectMap, name: []const u8, diag: ?*Diagnostic) !std.json.ObjectMap {
    const v = root.get(name) orelse {
        Diagnostic.set(diag, name, "(whole section missing)");
        return Error.MissingKey;
    };
    return switch (v) {
        .object => |o| o,
        else => {
            Diagnostic.set(diag, name, "must be an object");
            return Error.NotAnObject;
        },
    };
}

/// Read one key, naming both the section and the key when it is absent — the message is
/// the whole reason this is not `orelse return error.MissingKey`.
/// A key that may be absent: the default then, duplicated like a present one.
fn strOr(a: std.mem.Allocator, obj: std.json.ObjectMap, key: []const u8, default: []const u8) ![]const u8 {
    const v = obj.get(key) orelse return try a.dupe(u8, default);
    return switch (v) {
        .string => |x| try a.dupe(u8, x),
        else => try a.dupe(u8, default),
    };
}

fn str(
    a: std.mem.Allocator,
    obj: std.json.ObjectMap,
    section_name: []const u8,
    key: []const u8,
    diag: ?*Diagnostic,
) ![]const u8 {
    const v = obj.get(key) orelse {
        Diagnostic.set(diag, section_name, key);
        return Error.MissingKey;
    };
    return switch (v) {
        .string => |s| try a.dupe(u8, s),
        else => {
            Diagnostic.set(diag, section_name, key);
            return Error.NotAString;
        },
    };
}

// ─── rendering ──────────────────────────────────────────────────────────────────

pub const RenderError = error{
    UnknownPlaceholder,
    UnusedArgument,
    MalformedPattern,
    OutOfMemory,
};

pub const Arg = struct {
    name: []const u8,
    value: []const u8,
};

/// The value of `$KV.tenants.<principal>`: the tenants as a JSON list, sorted. Two
/// writers use it — this file's replication path and `/enroll` (§10kt), which puts
/// the key before answering so a device's first read finds it — and the sort makes
/// their bytes identical whatever order each read the roster in.
pub fn tenantsValue(arena: std.mem.Allocator, tenants: []const []const u8) ![]u8 {
    const sorted = try arena.dupe([]const u8, tenants);
    std.mem.sort([]const u8, sorted, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    var value: std.ArrayList(u8) = .empty;
    try value.append(arena, '[');
    for (sorted, 0..) |t, i| {
        if (i > 0) try value.append(arena, ',');
        try value.append(arena, '"');
        try value.appendSlice(arena, t);
        try value.append(arena, '"');
    }
    try value.append(arena, ']');
    return value.items;
}


/// Substitute `{[name]s}` / `{[name]d}` placeholders in a pattern.
///
/// `std.fmt.allocPrint` needs a **comptime** format string, so the moment these patterns
/// came from a file at runtime it stopped being usable for them. The syntax is kept
/// exactly as it was so grammar.json does not change: a half-upgraded deployment cannot
/// end up publishing to a differently-shaped subject.
///
/// Both directions are checked. An unknown placeholder means the file asks for something
/// the call site cannot supply; an unused argument means the call site knows a name the
/// pattern no longer uses. Either way the subject would be wrong, and a wrong subject is
/// silent — the message is stored under a name nobody is listening on, or under none at
/// all if no stream captures it.
pub fn render(
    allocator: std.mem.Allocator,
    pattern: []const u8,
    args: []const Arg,
    diag: ?*Diagnostic,
) RenderError![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);

    // One bit per argument; every one must be consumed.
    var used: [8]bool = @splat(false);
    if (args.len > used.len) return RenderError.MalformedPattern;

    var i: usize = 0;
    while (i < pattern.len) {
        const c = pattern[i];

        // `}}` is an escaped closing brace, again as in std.fmt. A lone `}` is passed
        // through: it cannot appear in a NATS subject anyway, and rejecting it would turn
        // a harmless character into a startup failure.
        if (c == '}' and i + 1 < pattern.len and pattern[i + 1] == '}') {
            try out.append(allocator, '}');
            i += 2;
            continue;
        }

        if (c != '{') {
            try out.append(allocator, c);
            i += 1;
            continue;
        }

        // `{{` is a literal brace, as in std.fmt.
        if (i + 1 < pattern.len and pattern[i + 1] == '{') {
            try out.append(allocator, '{');
            i += 2;
            continue;
        }

        // Expect `{[name]x}`.
        if (i + 1 >= pattern.len or pattern[i + 1] != '[') return RenderError.MalformedPattern;
        const name_start = i + 2;
        const name_end = std.mem.findScalarPos(u8, pattern, name_start, ']') orelse
            return RenderError.MalformedPattern;
        const close = std.mem.findScalarPos(u8, pattern, name_end, '}') orelse
            return RenderError.MalformedPattern;

        const name = pattern[name_start..name_end];
        var found = false;
        for (args, 0..) |arg, idx| {
            if (std.mem.eql(u8, arg.name, name)) {
                try out.appendSlice(allocator, arg.value);
                used[idx] = true;
                found = true;
                break;
            }
        }
        if (!found) {
            Diagnostic.set(diag, pattern, name);
            return RenderError.UnknownPlaceholder;
        }

        i = close + 1;
    }

    for (args, 0..) |arg, idx| {
        if (!used[idx]) {
            Diagnostic.set(diag, pattern, arg.name);
            return RenderError.UnusedArgument;
        }
    }

    return out.toOwnedSlice(allocator);
}

// ─── tests ──────────────────────────────────────────────────────────────────────

const testing = std.testing;

test "tenantsCopy: a list replaced and freed by another thread is never read" {
    const a = testing.allocator;
    const Swapper = struct {
        fn list(n: usize) ![]const []const u8 {
            const out = try a.alloc([]const u8, n);
            for (out) |*t| t.* = try a.dupe(u8, "tenant-name");
            return out;
        }
        fn free(l: []const []const u8) void {
            for (l) |t| a.free(t);
            a.free(l);
        }
        fn go(t: *Topology, done: *std.atomic.Value(bool)) void {
            defer done.store(true, .release);
            for (0..400) |i| {
                const fresh = list(50 + i % 50) catch return;
                const old = t.tenants;
                t.replaceLists(&.{}, fresh);
                free(old);
            }
        }
    };
    var topo = Topology.for_tests;
    topo.tenants = try Swapper.list(50);
    var done = std.atomic.Value(bool).init(false);
    const th = try std.Thread.spawn(.{}, Swapper.go, .{ &topo, &done });
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var wrong: usize = 0;
    while (!done.load(.acquire)) {
        for (try topo.tenantsCopy(arena.allocator())) |t| {
            if (!std.mem.eql(u8, t, "tenant-name")) wrong += 1;
        }
        _ = arena.reset(.retain_capacity);
    }
    th.join();
    Swapper.free(topo.tenants);
    try testing.expectEqual(@as(usize, 0), wrong);
}

test "render: substitutes named placeholders in order" {
    const out = try render(testing.allocator, "cdc.{[tenant]s}.{[table]s}.{[op]s}", &.{
        .{ .name = "table", .value = "users" },
        .{ .name = "tenant", .value = "acme" },
        .{ .name = "op", .value = "insert" },
    }, null);
    defer testing.allocator.free(out);
    try testing.expectEqualStrings("cdc.acme.users.insert", out);
}

test "render: the type letter is ignored — everything arrives as text" {
    // `{[chunk]d}` is a Zig format spelling; at runtime the caller has already turned the
    // number into digits, and honouring `d` would mean re-parsing it to print it back.
    const out = try render(testing.allocator, "a.{[n]d}.b", &.{.{ .name = "n", .value = "42" }}, null);
    defer testing.allocator.free(out);
    try testing.expectEqualStrings("a.42.b", out);
}

test "render: a placeholder the call site cannot supply is an error, not an empty token" {
    // Silently substituting "" would publish to `cdc..users` — a subject that
    // still matches `cdc.>`, so a stream accepts it and no one ever notices.
    try testing.expectError(
        RenderError.UnknownPlaceholder,
        render(testing.allocator, "cdc.{[tabel]s}", &.{.{ .name = "table", .value = "users" }}, null),
    );
}

test "render: an argument the pattern never uses is an error too" {
    // The other direction: grammar.json dropped a placeholder, so the value silently
    // stops appearing in the subject and every table shares one.
    try testing.expectError(
        RenderError.UnusedArgument,
        render(testing.allocator, "cdc.{[table]s}", &.{
            .{ .name = "table", .value = "users" },
            .{ .name = "tenant", .value = "acme" },
        }, null),
    );
}

test "render: literal braces survive" {
    const out = try render(testing.allocator, "{{literal}} {[t]s}", &.{.{ .name = "t", .value = "x" }}, null);
    defer testing.allocator.free(out);
    try testing.expectEqualStrings("{literal} x", out);
}

test "render: malformed patterns are rejected rather than half-substituted" {
    try testing.expectError(
        RenderError.MalformedPattern,
        render(testing.allocator, "a.{table}", &.{.{ .name = "table", .value = "x" }}, null),
    );
    try testing.expectError(
        RenderError.MalformedPattern,
        render(testing.allocator, "a.{[table}", &.{.{ .name = "table", .value = "x" }}, null),
    );
}

test "parse: reads every name and derives the composites" {
    const json =
        \\{
        \\  "streams": {"cdc":"C","mutations":"M","verdicts":"V"},
        \\  "subjects": {
        \\    "cdc_prefix":"cdc","mutations_prefix":"mut",
        \\    "mutation_pattern":"mut.{[principal]s}.{[table]s}.{[operation]s}",
        \\    "mutation_error_prefix":"mut_err","mutation_error_pattern":"mut_err.{[table]s}",
        \\    "mutation_ack_prefix":"mut_ack","mutation_ack_pattern":"mut_ack.{[principal]s}.{[msg_id]s}"
        \\  },
        \\  "kv": {"schemas":"sch","tenants":"ten"}
        \\}
    ;
    var owned = try parse(testing.allocator, json, null);
    defer owned.deinit();
    const t = owned.topology;

    try testing.expectEqualStrings("C", t.stream_cdc);
    try testing.expectEqualStrings("mut", t.subject_mutations_prefix);

    // Derived from the parsed values, not from literals.
    try testing.expectEqualStrings("mut.>", t.mutations_subject_wildcard);
    try testing.expectEqualStrings("$KV.sch.{[table]s}", t.kv_schemas_subject_pattern);
    try testing.expectEqualStrings("$KV.ten.{[principal]s}", t.kv_tenants_subject_pattern);
}

test "parse: a missing key fails at load, naming it" {
    // This is the guarantee the compile-time version had. It moved; it did not go.
    const json =
        \\{"streams": {"cdc":"C"},
        \\ "subjects": {}, "kv": {}}
    ;
    try testing.expectError(Error.MissingKey, parse(testing.allocator, json, null));
}

test "parse: a missing section fails at load" {
    try testing.expectError(Error.MissingKey, parse(testing.allocator, "{\"streams\":{}}", null));
}

test "parse: a non-string name is rejected" {
    const json =
        \\{"streams": {"cdc":42,"mutations":"M","verdicts":"V"},
        \\ "subjects": {}, "kv": {}}
    ;
    try testing.expectError(Error.NotAString, parse(testing.allocator, json, null));
}

test "the test fixture matches the repository's own grammar.json" {
    // `Topology.for_tests` is a convenience, and a convenience that drifts from the
    // EMBEDDED grammar is worse than none: unit tests would pass against names the
    // bridge never uses. Since §10ci the comparison target is the compiled-in bytes —
    // no file read, no io, and the check runs wherever the test runs.
    const bytes = embedded_json;

    var owned = try parse(testing.allocator, bytes, null);
    defer owned.deinit();
    const real = owned.topology;
    const fixture = Topology.for_tests;

    const info = @typeInfo(Topology).@"struct";
    inline for (info.field_names, info.field_types) |name, ftype| {
        // `tenants` is the one field that is not a name or a pattern — it is data
        // (whichever tenants a deployment happens to declare), so it is `[]const
        // []const u8`, not `[]const u8`, and `expectEqualStrings` does not even
        // typecheck against it. It is also deliberately excluded from "matches the
        // repository's own grammar.json" on purpose: `for_tests` carries no tenants
        // so unit tests default to untenanted behaviour, while the real file declares
        // some for the multi-tenant scenarios — that difference is intentional, not
        // drift, and this test exists to catch drift in the *names*, not to assert the
        // fixture is a byte-for-byte copy of the file.
        if (comptime std.mem.eql(u8, name, "tenants")) continue;
        // Same reasoning as `tenants` — a data field, not a name, and `for_tests`
        // deliberately carries none so unit tests default to no untenanted table being
        // CDC-routable via `public_tables` either.
        if (comptime std.mem.eql(u8, name, "public_tables")) continue;
        // §10hq added a numeric field (the inline answer ceiling); a name compares as
        // a string, anything else as a value.
        if (comptime ftype == []const u8) {
            try testing.expectEqualStrings(@field(fixture, name), @field(real, name));
        } else {
            try testing.expectEqual(@field(fixture, name), @field(real, name));
        }
    }
}

test "tenantsValue: one sorted JSON list, whatever order the roster was read in" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("[\"acme\",\"globex\"]", try tenantsValue(a, &.{ "globex", "acme" }));
    try std.testing.expectEqualStrings("[\"acme\"]", try tenantsValue(a, &.{"acme"}));
    try std.testing.expectEqualStrings("[]", try tenantsValue(a, &.{}));
}
