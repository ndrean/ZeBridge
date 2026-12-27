//! A file replaced whole or not at all: the conf, operator.store and .env.nats. Written in place,
//! a crash or a full disk between the truncation and the last byte left an empty or cut
//! nats-server.conf (no reload, no restart) or a store without its seeds. Here the bytes go to a
//! temporary file in the same directory, synced, renamed over the old one, and the directory
//! synced: a reader sees the old file or the new one.
//!
//! The new file keeps the old one's mode, owner and group (Ansible makes a conf root:nats 0640,
//! and nats-server must still read it); a file that did not exist gets `permissions`. When the
//! owner cannot be kept, nothing is replaced.
const std = @import("std");
const builtin = @import("builtin");

pub fn write(io: std.Io, path: []const u8, bytes: []const u8, permissions: std.Io.File.Permissions) !void {
    const dir_path = std.Io.Dir.path.dirname(path) orelse ".";
    const base = std.Io.Dir.path.basename(path);
    // iterate: on Linux a plain openDir is O_PATH, which fsync refuses (EBADF)
    var dir = try std.Io.Dir.cwd().openDir(io, dir_path, .{ .iterate = true });
    defer dir.close(io);

    var mode = permissions;
    var owner: ?Owner = null;
    if (dir.openFile(io, base, .{})) |old| {
        defer old.close(io);
        mode = (try old.stat(io)).permissions;
        owner = try ownerOf(old.handle);
    } else |err| if (err != error.FileNotFound) return err;

    var af = try dir.createFileAtomic(io, base, .{ .permissions = mode, .replace = true });
    defer af.deinit(io);
    // the creation mode is masked by the umask: set it again
    try af.file.setPermissions(io, mode);
    if (owner) |o| if (std.c.fchown(af.file.handle, o.uid, o.gid) != 0) return error.CannotKeepOwner;

    const half = bytes.len / 2;
    try af.file.writeStreamingAll(io, bytes[0..half]);
    crashHook(base);
    try af.file.writeStreamingAll(io, bytes[half..]);
    try af.file.sync(io);
    try af.replace(io);
    if (std.c.fsync(dir.handle) != 0) return error.CannotSyncDirectory;
}

/// Fault build only (-Dtest-faults=true): ZB_TEST_WRITE_CRASH=<file name> ends the process half
/// way through that file's bytes, as a crash would (scripts/scenarios/revoke_cluster.py).
const Owner = struct { uid: std.c.uid_t, gid: std.c.gid_t };

/// File.Stat has no owner. std.c.fstat is void on Linux (std reads files with statx there).
fn ownerOf(fd: std.c.fd_t) !Owner {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var sx: linux.Statx = undefined;
        if (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .UID = true, .GID = true }, &sx)) != .SUCCESS) return error.CannotReadOwner;
        return .{ .uid = sx.uid, .gid = sx.gid };
    }
    var st: std.c.Stat = undefined;
    if (std.c.fstat(fd, &st) != 0) return error.CannotReadOwner;
    return .{ .uid = st.uid, .gid = st.gid };
}

fn crashHook(base: []const u8) void {
    if (comptime !@import("build_options").test_faults) return;
    const want = std.c.getenv("ZB_TEST_WRITE_CRASH") orelse return;
    if (std.mem.eql(u8, std.mem.span(want), base)) std.process.exit(86);
}

test "a file is replaced whole, keeps its mode, and a new one gets the mode asked" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", std.testing.allocator);
    defer std.testing.allocator.free(dir);
    const path = try std.fmt.allocPrint(std.testing.allocator, "{s}/conf", .{dir});
    defer std.testing.allocator.free(path);

    try write(io, path, "first\n", .fromMode(0o600));
    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings("first\n", try tmp.dir.readFile(io, "conf", &buf));
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o600), (try tmp.dir.statFile(io, "conf", .{})).permissions.toMode() & 0o777);

    try tmp.dir.setFilePermissions(io, "conf", .fromMode(0o640), .{});
    try write(io, path, "second, longer\n", .fromMode(0o600));
    try std.testing.expectEqualStrings("second, longer\n", try tmp.dir.readFile(io, "conf", &buf));
    // the old file's mode, not the one asked
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o640), (try tmp.dir.statFile(io, "conf", .{})).permissions.toMode() & 0o777);
    // no temporary file left beside it
    var it = tmp.dir.iterate();
    var n: usize = 0;
    while (try it.next(io)) |_| n += 1;
    try std.testing.expectEqual(@as(usize, 1), n);
}
