//! Public account claims for leaf trust refresh. Root seeds never enter this path.
const std = @import("std");

pub fn accountJwt(conf: []const u8, account: []const u8) ![]const u8 {
    if (account.len != 56 or account[0] != 'A') return error.InvalidAccount;
    var needle: [57]u8 = undefined;
    @memcpy(needle[0..56], account);
    needle[56] = ':';
    const at = std.mem.find(u8, conf, &needle) orelse return error.AccountNotFound;
    const start = at + needle.len;
    const rest = std.mem.trimStart(u8, conf[start..], " \t\"");
    var end: usize = 0;
    while (end < rest.len and (std.ascii.isAlphanumeric(rest[end]) or rest[end] == '.' or rest[end] == '-' or rest[end] == '_')) end += 1;
    const jwt = rest[0..end];
    if (!std.mem.startsWith(u8, jwt, "ey") or std.mem.count(u8, jwt, ".") != 2) return error.InvalidAccountJwt;
    return jwt;
}

/// The directory of a full resolver (`resolver: { type: full, dir: "…", … }`), or null for a
/// conf with `resolver: MEMORY`. The last `resolver:` line counts, as in nats-server: the hub's
/// conf keeps MEMORY in the trust lines a leaf copies and sets its own resolver after them.
pub fn resolverDir(conf: []const u8) ?[]const u8 {
    var dir: ?[]const u8 = null;
    var lines = std.mem.splitScalar(u8, conf, '\n');
    while (lines.next()) |line| {
        const t = std.mem.trim(u8, line, " \t\r");
        if (!std.mem.startsWith(u8, t, "resolver:") and !std.mem.startsWith(u8, t, "resolver {")) continue;
        dir = null;
        if (std.mem.find(u8, t, "full") == null) continue;
        const at = std.mem.find(u8, t, "dir:") orelse continue;
        const rest = std.mem.trimStart(u8, t[at + 4 ..], " \t\"");
        const end = std.mem.findAny(u8, rest, "\",} \t") orelse rest.len;
        if (end > 0) dir = rest[0..end];
    }
    return dir;
}

fn issuedAt(a: std.mem.Allocator, jwt: []const u8) ?i64 {
    var it = std.mem.splitScalar(u8, jwt, '.');
    _ = it.next();
    const b64 = it.next() orelse return null;
    const dec = std.base64.url_safe_no_pad.Decoder;
    const buf = a.alloc(u8, dec.calcSizeForSlice(b64) catch return null) catch return null;
    dec.decode(buf, b64) catch return null;
    const v = std.json.parseFromSliceLeaky(std.json.Value, a, buf, .{}) catch return null;
    if (v != .object) return null;
    const iat = v.object.get("iat") orelse return null;
    return if (iat == .integer) iat.integer else null;
}

/// The conf as this server runs it: each preloaded account JWT (`A…: ey…`) replaced by the one
/// its full resolver stored (`<dir>/<account>.jwt`) when that is newer. The preload is only the
/// first copy: after a push from another member of a cluster, the stored one is what runs.
pub fn withStored(a: std.mem.Allocator, io: std.Io, conf: []const u8) []const u8 {
    const dir = resolverDir(conf) orelse return conf;
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    var from: usize = 0;
    while (std.mem.findPos(u8, conf, i, ": ey")) |at| {
        const start = at + 2;
        var end = start;
        while (end < conf.len and (std.ascii.isAlphanumeric(conf[end]) or conf[end] == '.' or conf[end] == '_' or conf[end] == '-')) end += 1;
        i = end;
        if (at < 56) continue;
        const key = conf[at - 56 .. at];
        if (key[0] != 'A') continue;
        const path = std.fmt.allocPrint(a, "{s}/{s}.jwt", .{ dir, key }) catch return conf;
        const raw = std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(1 << 20)) catch continue;
        const stored = std.mem.trim(u8, raw, " \t\r\n");
        const s_iat = issuedAt(a, stored) orelse continue;
        if (issuedAt(a, conf[start..end])) |p_iat| if (s_iat <= p_iat) continue;
        out.appendSlice(a, conf[from..start]) catch return conf;
        out.appendSlice(a, stored) catch return conf;
        from = end;
    }
    if (from == 0) return conf;
    out.appendSlice(a, conf[from..]) catch return conf;
    return out.items;
}

/// The account's current JWT on this machine (see withStored).
pub fn currentAccountJwt(a: std.mem.Allocator, io: std.Io, conf: []const u8, account: []const u8) ![]const u8 {
    return accountJwt(withStored(a, io, conf), account);
}

/// Distinct revisions need increasing iat: a receiver can then refuse signed but
/// older claims, including a replay that reinstates an old signing key.
pub fn freshIssuedAt(a: std.mem.Allocator, io: std.Io, claims: []const u8) !i64 {
    const parsed = try std.json.parseFromSlice(std.json.Value, a, claims, .{});
    defer parsed.deinit();
    const value = parsed.value.object.get("iat") orelse return error.MissingIssuedAt;
    if (value != .integer) return error.InvalidIssuedAt;
    var now = std.Io.Clock.real.now(io).toSeconds();
    if (value.integer > now) return error.AccountClockAhead;
    if (value.integer == now) {
        try std.Io.sleep(io, .fromSeconds(1), .awake);
        now = std.Io.Clock.real.now(io).toSeconds();
    }
    if (now <= value.integer) return error.AccountClockNotAdvanced;
    return now;
}

pub fn refreshIssuedAt(a: std.mem.Allocator, io: std.Io, claims: []const u8) ![]u8 {
    const now = try freshIssuedAt(a, io, claims);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, claims, .{});
    defer parsed.deinit();
    parsed.value.object.getPtr("iat").?.* = .{ .integer = now };
    return std.json.Stringify.valueAlloc(a, parsed.value, .{});
}

test "public account extraction selects one account and never another conf field" {
    const key: []const u8 = &@as([56]u8, @splat('A'));
    const jwt = "eyHeader.eyClaims.Signature";
    const conf = "operator: eyOperator.public.signature\nresolver_preload {\n" ++ key ++ ": \"" ++ jwt ++ "\"\n}\npassword: secret\n";
    try std.testing.expectEqualStrings(jwt, try accountJwt(conf, key));
    try std.testing.expectError(error.InvalidAccount, accountJwt(conf, "wrong"));
    try std.testing.expectError(error.AccountNotFound, accountJwt(conf, "ABABABABABABABABABABABABABABABABABABABABABABABABABABABAB"));
    try std.testing.expectError(error.InvalidAccountJwt, accountJwt(key ++ ": secret\n", key));
}

test "the resolver's directory, and the newer of the preload and the stored JWT" {
    try std.testing.expectEqualStrings("/etc/zebridge/nats-data/jwt", resolverDir("x: 1\nresolver: { type: full, dir: \"/etc/zebridge/nats-data/jwt\", allow_delete: false, interval: \"2m\" }\n").?);
    try std.testing.expect(resolverDir("resolver: MEMORY\n") == null);
    try std.testing.expectEqualStrings("/d/jwt", resolverDir("resolver: MEMORY\nresolver_preload: {\n}\nresolver: { type: full, dir: \"/d/jwt\" }\n").?);
    try std.testing.expect(resolverDir("resolver: { type: full, dir: \"/d/jwt\" }\nresolver: MEMORY\n") == null);
    try std.testing.expect(resolverDir("port: 4222\n") == null);

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    const key: []const u8 = &@as([56]u8, @splat('A'));
    const jwtAt = struct {
        fn f(x: std.mem.Allocator, iat: i64) ![]const u8 {
            const claims = try std.fmt.allocPrint(x, "{{\"iat\":{d}}}", .{iat});
            const enc = std.base64.url_safe_no_pad.Encoder;
            const buf = try x.alloc(u8, enc.calcSize(claims.len));
            return std.fmt.allocPrint(x, "eyH.{s}.sig", .{enc.encode(buf, claims)});
        }
    }.f;
    const old = try jwtAt(a, 100);
    const new = try jwtAt(a, 200);
    const conf = try std.fmt.allocPrint(a, "resolver: {{ type: full, dir: \"{s}\" }}\nresolver_preload: {{\n  {s}: {s}\n}}\n", .{ dir, key, old });
    // nothing stored yet: the preload
    try std.testing.expectEqualStrings(old, try currentAccountJwt(a, io, conf, key));
    // a newer one stored (a push from another member): it wins
    try tmp.dir.writeFile(io, .{ .sub_path = key ++ ".jwt", .data = new });
    try std.testing.expectEqualStrings(new, try currentAccountJwt(a, io, conf, key));
    // the preload amended later than the stored one: the preload
    const conf2 = try std.mem.replaceOwned(u8, a, conf, old, try jwtAt(a, 300));
    try std.testing.expectEqualStrings(try jwtAt(a, 300), try currentAccountJwt(a, io, conf2, key));
}

test "a future account revision fails without overflowing or waiting" {
    try std.testing.expectError(error.AccountClockAhead, freshIssuedAt(std.testing.allocator, std.testing.io, "{\"iat\":9223372036854775807}"));
    try std.testing.expectError(error.InvalidIssuedAt, freshIssuedAt(std.testing.allocator, std.testing.io, "{\"iat\":true}"));
}
