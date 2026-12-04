//! Disk-backed graph traversal benchmark for the Zig LatticeDB API.
//!
//! Run against LatticeDB v0.19.0 (474aa800264bc73d5b116369807ec53a9db23574).

const std = @import("std");
const lattice = @import("lattice");

const Database = lattice.storage.database.Database;
const QueryResult = lattice.storage.database.QueryResult;
const node_count: usize = 10_000;
const smoke_node_count: usize = 8;
const repeats = 3;
const batch_size: usize = 1_000;

const one_hop = "MATCH (a)-[:NEXT]->(b) RETURN id(b) AS id";
const two_hop = "MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) RETURN id(c) AS id";
const anchored_one_hop = "MATCH (a)-[:NEXT]->(b) WHERE id(a) = 5000 RETURN id(b) AS id";
const anchored_two_hop = "MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) WHERE id(a) = 5000 RETURN id(c) AS id";
const anchored_one_hop_ordered = "MATCH (a)-[:NEXT]->(b) WHERE id(a) = 5000 RETURN id(b) AS id ORDER BY id(a), id(b)";
const anchored_two_hop_ordered = "MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) WHERE id(a) = 5000 RETURN id(c) AS id ORDER BY id(a), id(b), id(c)";

const QueryCase = struct {
    name: []const u8,
    query: []const u8,
    rows: usize,
    min_id: i64,
    max_id: i64,
};

pub fn main(init: std.process.Init.Minimal) !void {
    // ReleaseFast with smp_allocator measures database work, not debug cleanup timing.
    const allocator = std.heap.smp_allocator;

    var args = std.process.Args.Iterator.init(init.args);
    _ = args.next();
    const db_path = args.next() orelse return error.InvalidArguments;
    const count = if (args.next()) |arg|
        if (std.mem.eql(u8, arg, "--smoke") and args.next() == null) smoke_node_count else return error.InvalidArguments
    else
        node_count;

    try requireMissingPath(db_path);
    try createChain(allocator, db_path, count);

    var db = try Database.open(allocator, db_path, .{
        .config = .{ .enable_fts = false, .enable_vector = false, .new_database_id_keys = .big },
    });
    defer db.close();
    try verifyFormat5BigIdKeys(db);

    std.debug.print("nodes={d} persisted_path={s}\n", .{ count, db_path });
    const common_cases = [_]QueryCase{
        .{ .name = "one_hop", .query = one_hop, .rows = count - 1, .min_id = 2, .max_id = @intCast(count) },
        .{ .name = "two_hop", .query = two_hop, .rows = count - 2, .min_id = 3, .max_id = @intCast(count) },
    };
    for (common_cases) |query_case| try runCase(db, query_case);

    // The fixed anchor is part of the 10K comparison fixture, not the 8-node smoke test.
    if (count >= 5_002) {
        const anchored_cases = [_]QueryCase{
            .{ .name = "anchored_one_hop", .query = anchored_one_hop, .rows = 1, .min_id = 5_001, .max_id = 5_001 },
            .{ .name = "anchored_two_hop", .query = anchored_two_hop, .rows = 1, .min_id = 5_002, .max_id = 5_002 },
            .{ .name = "anchored_one_hop_ordered", .query = anchored_one_hop_ordered, .rows = 1, .min_id = 5_001, .max_id = 5_001 },
            .{ .name = "anchored_two_hop_ordered", .query = anchored_two_hop_ordered, .rows = 1, .min_id = 5_002, .max_id = 5_002 },
        };
        for (anchored_cases) |query_case| try runCase(db, query_case);
    }
}

fn createChain(allocator: std.mem.Allocator, db_path: []const u8, count: usize) !void {
    var db = try Database.open(allocator, db_path, .{
        .create = true,
        .config = .{ .enable_fts = false, .enable_vector = false, .new_database_id_keys = .big },
    });
    defer db.close();
    try verifyFormat5BigIdKeys(db);

    const ids = try allocator.alloc(u64, count);
    defer allocator.free(ids);

    var first: usize = 0;
    while (first < count) {
        const last = @min(first + batch_size, count);
        var txn = try db.beginTransaction(.read_write);
        var committed = false;
        errdefer if (!committed) db.abortTransaction(&txn) catch {};
        for (first..last) |index| {
            ids[index] = try db.createNode(&txn, &.{});
            if (index != 0) try db.createEdge(&txn, ids[index - 1], ids[index], "NEXT");
        }
        try db.commitTransaction(&txn);
        committed = true;
        first = last;
    }
    try db.sync();
}

fn runCase(db: *Database, query_case: QueryCase) !void {
    var warmup = try db.query(query_case.query);
    defer warmup.deinit();
    try verifyIds(&warmup, query_case);

    var elapsed: [repeats]u64 = undefined;
    for (&elapsed) |*entry| {
        {
            const start_ns = @import("compat").nanoTimestamp();
            var result = try db.query(query_case.query);
            entry.* = @intCast(@import("compat").nanoTimestamp() - start_ns);
            defer result.deinit();
            try verifyIds(&result, query_case);
        }
    }
    for (elapsed, 1..) |elapsed_ns, repeat_number| std.debug.print("GRAPH_DISK_V1 name={s} rows={d} repeat={d} elapsed_ns={d}\n", .{ query_case.name, query_case.rows, repeat_number, elapsed_ns });
}

fn verifyIds(result: *const QueryResult, query_case: QueryCase) !void {
    if (result.columnCount() != 1 or !std.mem.eql(u8, result.columns[0], "id")) return error.UnexpectedColumns;
    if (result.rowCount() != query_case.rows) return error.UnexpectedRowCount;

    var ids = std.AutoHashMap(i64, void).init(result.allocator);
    defer ids.deinit();
    for (result.rows) |row| {
        if (row.values.len != 1) return error.UnexpectedColumns;
        const id = switch (row.values[0]) {
            .int_val => |value| value,
            else => return error.UnexpectedIdType,
        };
        if (id < query_case.min_id or id > query_case.max_id) return error.UnexpectedIdRange;
        if (ids.contains(id)) return error.DuplicateId;
        try ids.put(id, {});
    }
    if (ids.count() != query_case.rows) return error.UnexpectedUniqueIdCount;
}

fn verifyFormat5BigIdKeys(db: *Database) !void {
    const header = db.page_manager.getHeader();
    if (header.format_version != 5 or header.idKeyOrder() != .big or db.id_key_order != .big) {
        return error.ExpectedFormat5BigIdKeys;
    }
}

fn requireMissingPath(path: []const u8) !void {
    @import("compat").fs.cwd().access(path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    return error.PathAlreadyExists;
}
