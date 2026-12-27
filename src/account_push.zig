//! Sends a new ZEBRIDGE account JWT to every server of a cluster (`--revoke`, `--update`,
//! `--rotate-client-key`). The conf's full resolver keeps the newest account JWT each server
//! has seen; a request on `$SYS.REQ.CLAIMS.UPDATE` reaches every member, and each answers
//! for itself, so the count of answers is the count of members holding the new account. A
//! member that was down catches up from the others within the resolver's `interval`, and an
//! older JWT is refused by the servers themselves (measured on nats-server 2.15.4).
//!
//! The request must come from the system account. Nothing running holds a system user: one is
//! made here from SYS_SEED (the operator store's), valid five minutes, held in memory only.
const std = @import("std");
const nats = @import("nats");
const Conf = @import("config.zig");
const jwt_mint = @import("jwt_mint.zig");
const nats_endpoint = @import("nats_endpoint.zig");

pub const Outcome = struct {
    /// Servers that stored the new JWT (code 200).
    applied: usize = 0,
    /// Servers that answered with an error; `refusal` is the first one's description.
    refused: usize = 0,
    refusal: ?[]const u8 = null,
    /// Members listed in NATS_URL: fewer answers than this means a member did not hear it.
    listed: usize = 0,
};

/// One server's answer: `{"data":{"code":200,…}}` or `{"error":{"description":…}}`.
fn classify(a: std.mem.Allocator, body: []const u8, out: *Outcome) void {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, a, body, .{}) catch {
        out.refused += 1;
        if (out.refusal == null) out.refusal = "an answer that is not JSON";
        return;
    };
    if (parsed == .object) {
        if (parsed.object.get("data")) |d| if (d == .object) if (d.object.get("code")) |code| if (code == .integer and code.integer == 200) {
            out.applied += 1;
            return;
        };
        if (parsed.object.get("error")) |e| if (e == .object) if (e.object.get("description")) |desc| if (desc == .string) {
            out.refused += 1;
            if (out.refusal == null) out.refusal = desc.string;
            return;
        };
    }
    out.refused += 1;
    if (out.refusal == null) out.refusal = "an answer with neither data nor error";
}

/// A system-account user for this one request: signed by the system account's key, five minutes.
fn systemUser(a: std.mem.Allocator, io: std.Io, sys_seed: []const u8, user_seed_buf: *[nats.nkeys.seed_text_len]u8) !struct { jwt: []const u8, seed: []const u8 } {
    var sys = try nats.nkeys.SeedKeyPair.fromSeed(sys_seed);
    defer sys.wipe();
    var sys_pub_buf: [nats.nkeys.public_key_text_len]u8 = undefined;
    const sys_pub = sys.publicKeyText(&sys_pub_buf);

    const ed = std.crypto.sign.Ed25519.KeyPair.generate(io);
    const user_seed = nats.nkeys.encodeSeed(.user, &ed.secret_key.seed(), user_seed_buf);
    var user = try nats.nkeys.SeedKeyPair.fromSeed(user_seed);
    defer user.wipe();
    var user_pub_buf: [nats.nkeys.public_key_text_len]u8 = undefined;
    const user_pub = user.publicKeyText(&user_pub_buf);

    const now = std.Io.Clock.real.now(io).toSeconds();
    const claims = try std.fmt.allocPrint(a, "{{\"jti\":\"__JTI__\",\"iat\":{d},\"exp\":{d},\"iss\":\"{s}\",\"name\":\"zb-account-push\",\"sub\":\"{s}\"," ++
        "\"nats\":{{\"pub\":{{}},\"sub\":{{}},\"subs\":-1,\"data\":-1,\"payload\":-1,\"type\":\"user\",\"version\":2}}}}", .{ now, now + 300, sys_pub, user_pub });
    return .{ .jwt = try jwt_mint.signClaims(a, &sys, claims, "__JTI__"), .seed = user_seed };
}

/// Sends `account_jwt` through the servers named in `url_list` (NATS_URL, comma-separated).
pub fn push(a: std.mem.Allocator, io: std.Io, url_list: []const u8, tls_ca: ?[]const u8, sys_seed: []const u8, account_jwt: []const u8) !Outcome {
    var ep = try Conf.Nats.Endpoint.parseUrl(url_list);
    ep.tls_ca = if (tls_ca) |t| (if (t.len == 0) null else t) else null;
    var out = Outcome{ .listed = 1 + if (ep.others.len == 0) 0 else std.mem.count(u8, ep.others, ",") + 1 };

    var seed_buf: [nats.nkeys.seed_text_len]u8 = undefined;
    defer std.crypto.secureZero(u8, &seed_buf);
    const user = try systemUser(a, io, sys_seed, &seed_buf);

    var conn = nats.Connection.init(a, io, .{
        .name = "zb-account-push",
        .user_jwt = user.jwt,
        .nkey_seed = user.seed,
        .tls = nats_endpoint.tlsOptions(ep),
        .reconnect = .{ .allow_reconnect = false },
    });
    defer conn.deinit();
    const url = try ep.dialUrl(a);
    try conn.connect(url);
    defer conn.close();

    // Members answer within milliseconds of each other; stop half a second after the last one.
    var replies = try conn.requestMany("$SYS.REQ.CLAIMS.UPDATE", account_jwt, .{ .duration = .{ .raw = .fromMilliseconds(3000), .clock = .awake } }, .{
        .stall = .{ .duration = .{ .raw = .fromMilliseconds(500), .clock = .awake } },
    });
    while (replies.pop()) |msg| {
        defer msg.deinit();
        classify(a, try a.dupe(u8, msg.data), &out);
    }
    return out;
}

/// The report the commands print, and whether it is a failure: a member that refused the JWT
/// still accepts what it revoked, so that is one. A member that did not answer is not: it
/// catches up from the others when it is back (the resolver's interval).
pub fn report(o: Outcome, what: []const u8) bool {
    const p = std.debug.print;
    if (o.refused > 0) {
        p("🔴 {s}: {d} server(s) refused the new account JWT ({s}); {d} stored it. A server that refused still runs the old one.\n", .{ what, o.refused, o.refusal orelse "?", o.applied });
        return false;
    }
    if (o.applied < o.listed) {
        p("⚠️  {s}: stored by {d} server(s), {d} listed in NATS_URL. A member that did not answer takes it from the others within 2 minutes of being back (the resolver's interval); check with bridge --init-nats --check on it.\n", .{ what, o.applied, o.listed });
        return true;
    }
    p("✅ {s}: stored by {d} server(s)\n", .{ what, o.applied });
    return true;
}

test "answers are counted by what each server said" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var o = Outcome{ .listed = 3 };
    classify(a, "{\"server\":{},\"data\":{\"account\":\"A\",\"code\":200,\"message\":\"jwt updated\"}}", &o);
    classify(a, "{\"server\":{},\"error\":{\"account\":\"A\",\"code\":500,\"description\":\"jwt is older than the stored jwt\"}}", &o);
    classify(a, "not json", &o);
    try std.testing.expectEqual(@as(usize, 1), o.applied);
    try std.testing.expectEqual(@as(usize, 2), o.refused);
    try std.testing.expectEqualStrings("jwt is older than the stored jwt", o.refusal.?);
}
