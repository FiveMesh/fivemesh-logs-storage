const assert = require("node:assert/strict");
const { test } = require("node:test");
const { DatabaseSync } = require("node:sqlite");
const { copyFileSync, mkdtempSync, rmSync, readFileSync } = require("node:fs");
const { join } = require("node:path");
const { tmpdir } = require("node:os");
const { performance } = require("node:perf_hooks");
const { randomBytes } = require("node:crypto");
const { LogsDatabase } = require("../database.cjs");
const protocol = require("../protocol.cjs");
const { StorageHost } = require("../host.cjs");

function fixture(t) {
  const directory = mkdtempSync(join(tmpdir(), "fivemesh-storage-test-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}

const at = Date.now() - 10_000;
const iso = (value) => new Date(value).toISOString();
const event = (index, extra) => ({
  event_id: "event-" + String(index).padStart(6, "0"), occurred_at: iso(at + index),
  message: "literal Café 100%_ quote \" and \0tail", level: "info", resource: "fixture",
  event_type: "test.record", target_player_id: "42", target_player_identifiers: { synthetic: "exact" },
  data: { details: ["body"] }, ...extra,
});
const batch = (events) => JSON.stringify(events);
const query = (filters = {}) => ({
  from: at - 24 * 3_600_000, to: at + 100_000, limit: 100, projection: "summary", ...filters,
});

test("validates normalized SDK events, query bounds and unknown fields", () => {
  const limits = protocol.settings({});
  assert.throws(() => protocol.settings({ dbPath: "elsewhere" }), { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.settings({ maxReaders: 5 }), { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.batch(batch([event(1, { data: [] })]), limits), { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.batch(batch([event(1, { data: { huge: "x".repeat(16_384) } })]), limits),
    { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.batch(batch([event(1, { event_id: "-1" })]), limits), { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.query(JSON.stringify({ from: iso(at), to: iso(at + 8 * 86400000),
    limit: 100, projection: "summary" })), { code: "INVALID_REQUEST" });
  assert.throws(() => protocol.query(JSON.stringify({ statement: "SELECT 1" })), { code: "INVALID_REQUEST" });
  assert.equal(protocol.batch(batch([event(1)]), limits)[0].occurred, at + 1);
});

test("commits atomically, enforces capacity, persists the eviction floor and expires in bounded chunks", (t) => {
  const dir = fixture(t);
  const path = join(dir, "test.sqlite3");
  const config = protocol.settings({ maxEvents: 100, expirationBatchSize: 100, retentionMinutes: 1 });
  const entries = (events) => protocol.batch(batch(events), config);
  let db = new LogsDatabase(path, config);
  try {
    assert.equal(db.insert(entries(Array.from({ length: 100 }, (_, i) => event(i)))).inserted, 100);
    const rejected = db.insert(entries([event(100, { occurred_at: iso(at - 60_000) })]));
    assert.equal(rejected.expired, 1);
    const overflow = db.insert(entries([event(100), event(101), event(99, { message: "duplicate" })]));
    assert.deepEqual(overflow, { inserted: 2, duplicates: 1, expired: 0, capacity: 0, evicted: 2 });
    assert.equal(db.coverage().physicallyRetainedEvents, 100);
    assert.equal(db.detail(event(0).event_id).event, null);
    assert.deepEqual(db.detail(event(99).event_id).event.data, { details: ["body"] });

    const page = db.query(query({ limit: 1 }), performance.now() + 1000);
    db.close();
    db = new LogsDatabase(path, config);
    assert.equal(db.coverage().capacityLossThrough, iso(at + 1));
    assert.equal(db.insert(entries([event(0)])).capacity, 1);
    assert.equal(db.query(query({ cursor: page.pagination.nextCursor }), performance.now() + 1000).events.length, 99);
    assert.equal(db.query(query({ identifier: { owner: "target", key: "synthetic", value: "exact" },
      message: " %_ " }), performance.now() + 1000).events.length, 0);
    assert.equal(db.query(query({ message: '100%_ quote "' }), performance.now() + 1000).events.length, 100);
    assert.equal(db.query(query({ message: "\0tail" }), performance.now() + 1000).events.length, 100);
    assert.throws(() => db.query(query(), performance.now() - 1), { code: "TIMEOUT" });
    db.cutoff = () => at + 102;
    assert.equal(db.query(query(), performance.now() + 1000).events.length, 0);
    db.maintain();
    assert.equal(db.coverage().physicallyRetainedEvents, 0);
    assert.equal(db.coverage().totals.expired, 100);
  } finally {
    db.close();
  }
});

test("rejects foreign and unsupported schemas without rewriting them", (t) => {
  const dir = fixture(t);
  for (const [filename, version, application] of [["foreign", 0, 0], ["future", 2, 0x464d4c47]]) {
    const path = join(dir, filename);
    const db = new DatabaseSync(path);
    db.exec(`PRAGMA user_version=${version}; PRAGMA application_id=${application}; CREATE TABLE fixture (id INTEGER)`);
    db.close();
    const before = readFileSync(path);
    assert.throws(() => new LogsDatabase(path, protocol.settings({})), { code: "SCHEMA_INCOMPATIBLE" });
    assert.deepEqual(readFileSync(path), before);
  }
});

test("disk pressure rejects a whole transaction and bounded maintenance can reclaim rows", (t) => {
  const dir = fixture(t);
  const config = protocol.settings({ maxDiskBytes: 8 * 1024 ** 2, expirationBatchSize: 100 });
  const db = new LogsDatabase(join(dir, "logs.sqlite3"), config);
  try {
    let count = 0;
    for (let index = 0; index < 2000; index += 50) {
      const events = Array.from({ length: 50 }, (_, i) => event(index + i, {
        message: randomBytes(1300).toString("base64"),
        data: { padding: randomBytes(9000).toString("base64") },
      }));
      try {
        count += db.insert(protocol.batch(batch(events), config)).inserted;
      } catch (error) {
        assert.equal(error.code, "STORAGE_CAPACITY");
        break;
      }
    }
    assert.ok(count > 0 && count < 2000);
    assert.equal(db.coverage().physicallyRetainedEvents, count);
    assert.ok(db.coverage().disk.totalBytes <= config.maxDiskBytes);
    db.maintain();
    assert.equal(db.coverage().physicallyRetainedEvents, count - 100);
  } finally {
    db.close();
  }
});

test("Worker host caps queued requests, bytes and readers, then drains before closing", async (t) => {
  const dir = fixture(t);
  const worker = join(dir, "fault-worker.cjs");
  copyFileSync(join(__dirname, "fault-worker.cjs"), worker);
  for (const file of ["database.cjs", "protocol.cjs", "worker.cjs"]) {
    copyFileSync(join(__dirname, "..", file), join(dir, file));
  }
  const host = new StorageHost(worker, dir);
  t.after(() => host.stop());
  const config = protocol.settings({ maxReaders: 2, maxRequests: 3, maxPendingBytes: 2 * 1024 ** 2,
    writeTimeoutMs: 200 });
  assert.equal(host.configure(JSON.stringify(config)).state, "starting");
  assert.equal(host.configure(JSON.stringify({ ...config, maxReaders: 1 })).code, "CONFIG_MISMATCH");
  for (let i = 0; i < 100 && host.state === "starting"; i++) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.equal(host.state, "ready");
  const write = host.request("ingest", batch([event(1, { event_id: "qa-timeout-01" })]));
  const large = batch(Array.from({ length: 100 }, (_, i) => event(i + 1000, { data: { pad: "t".repeat(15000) } })));
  const blocked = host.request("ingest", large);
  assert.equal((await host.request("ingest", large)).code, "STORAGE_BUSY");
  const reader = host.request("detail", "qa-timeout-01");
  assert.equal((await host.request("coverage")).code, "STORAGE_BUSY");
  assert.equal((await write).code, "TIMEOUT");
  assert.ok(host.inspect().metrics.pendingRequests >= 1);
  assert.equal((await blocked).code, "TIMEOUT");
  assert.equal((await reader).event.event_id, "qa-timeout-01");
  assert.equal(host.inspect().metrics.pendingRequests, 0);
  assert.ok(host.inspect().metrics.late >= 2);
  assert.equal((await host.shutdown()).success, true);
  assert.equal(host.inspect().state, "closed");
});
