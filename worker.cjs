const { parentPort, workerData, threadId } = require("node:worker_threads");
const { mkdirSync } = require("node:fs");
const { join } = require("node:path");
const { performance } = require("node:perf_hooks");
const protocol = require("./protocol.cjs");

const { directory, config, diagnostics } = workerData;
const port = parentPort;
let db;
try {
  const { LogsDatabase, SCHEMA_VERSION } = require("./database.cjs");
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  db = new LogsDatabase(join(directory, "logs.sqlite3"), config);
  port.postMessage({ ready: { schemaVersion: SCHEMA_VERSION, node: process.version,
    sqlite: process.versions.sqlite, journal: "wal", synchronous: "full",
    platform: process.platform, threadId } });
} catch (error) {
  const reason = error.code === "ERR_UNKNOWN_BUILTIN_MODULE" ? "NATIVE_SQLITE_UNAVAILABLE"
    : error.code?.startsWith("STORAGE_") || error.code === "SCHEMA_INCOMPATIBLE" ? error.code
    : "STORAGE_OPEN_FAILED";
  port.postMessage({ fatal: reason });
  port.close();
}

const operations = {
  ingest: { parse: (raw) => protocol.batch(raw, config), run: (entries) => db.insert(entries) },
  query: { parse: protocol.query, run: (filter, deadline) => db.query(filter, deadline) },
  detail: { parse: protocol.eventId, run: (id) => db.detail(id) },
  coverage: { run: () => db.coverage() },
  maintain: { run: () => {
    const result = db.maintain();
    if (diagnostics) {
      const { heapUsed, heapTotal, external } = process.memoryUsage();
      result.runtime = { heapUsed, heapTotal, external, threadCpuMicros: process.threadCpuUsage?.() ?? null };
    }
    return result;
  } },
  close: { run: () => db.close() },
};

if (db) port.on("message", ({ id, method, raw, deadline }) => {
  const started = performance.now();
  let dbMs = 0;
  let result;
  try {
    if (method !== "close" && started >= deadline) {
      throw protocol.failure("TIMEOUT", "SQLite request expired in the Worker queue.");
    }
    const { parse, run } = operations[method];
    const args = parse?.(raw);
    const dbStarted = performance.now();
    try { result = run(args, deadline); } finally { dbMs = performance.now() - dbStarted; }
    result = { success: true, ...result };
  } catch (error) {
    // SQLite error messages can include file paths and internal SQL.
    const expected = ["INVALID_REQUEST", "TIMEOUT", "STORAGE_CAPACITY", "INVALID_CURSOR"];
    result = { success: false, code: expected.includes(error.code) ? error.code : "STORAGE_IO",
      message: expected.includes(error.code) ? error.message : "SQLite operation failed." };
  }
  const elapsedMs = performance.now() - started;
  port.postMessage({ id, result, dbMs, elapsedMs, workerStarted: started });
  if (method === "close") port.close();
});
