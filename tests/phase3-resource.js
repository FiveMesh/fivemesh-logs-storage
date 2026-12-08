// Isolated FXServer driver with fresh SQLite and a loopback-only read fixture.
const assert = require("node:assert/strict");
const { writeFileSync } = require("node:fs");
const { join } = require("node:path");
const { performance } = require("node:perf_hooks");

const name = GetCurrentResourceName();
const output = GetResourcePath(name);
const cloud = GetConvar("fm_phase3_mock", "");
const sdk = () => exports["fivemesh-sdk"];
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const stats = async () => (await fetch(cloud + "/stats")).json();
const control = async (options) => {
  const res = await fetch(cloud + "/control", { method: "POST", body: JSON.stringify(options) });
  assert.ok(res.ok);
  await res.text();
};
const ok = (result) => {
  assert.equal(result?.success, true, JSON.stringify(result?.error ?? result?.code));
  return result;
};
const ids = (page) => page.events.map((row) => row.event_id);

async function waitReady() {
  for (let attempt = 0; attempt < 120; attempt++) {
    if (sdk().getLogsPersistenceStatusV1()?.state === "ready") return;
    await sleep(100);
  }
  assert.fail("Storage did not become ready.");
}

function summarize(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  const at = (p) => sorted[Math.ceil(sorted.length * p) - 1];
  return { count: sorted.length, p50: at(0.5), p95: at(0.95), p99: at(0.99), max: sorted.at(-1) };
}

async function run() {
  assert.equal(GetResourceState("fivemesh-logs"), "started");
  await waitReady();
  const t = Date.now();
  const hour = 3_600_000;
  const at = (offset) => new Date(t + offset).toISOString();
  const range = { from: at(-3 * hour), to: at(0), limit: 3 };
  const query = (options) => sdk().queryLogs({ ...range, projection: "summary", ...options });
  const write = (eventId, offset) => ok(sdk().logHybrid("info", eventId, {
    eventId, occurredAt: at(offset), eventType: "qa.phase3", resource: "fm-phase3-qa",
  }));
  const checks = {};
  const recentWrite = write("qa-local-newest", -1000);
  assert.equal(recentWrite.destinations.cloud.status, "rejected");
  assert.equal(recentWrite.destinations.local.status, "stored");
  write("qa-local-only", -2000);
  write("qa-local-too-old-for-hybrid", -2 * hour);
  ok(await sdk().flushLogsPersistenceV1());
  await control({ anchor: t });
  if (GetConvar("fm_phase3_manual", "0") === "1") {
    writeFileSync(join(output, "phase3.json"), JSON.stringify({ manual: true, seededEvents: 3 }));
    return;
  }
  assert.deepEqual(sdk().getLogsCapabilities().sources, ["hybrid", "local", "cloud"]);
  const sqliteQueries = () => sdk().getLogsDiagnosticsV1().metrics["storage.queryV1.sdkMs"]?.count ?? 0;

  const countsBefore = await stats();
  const recent = ok(await query({ from: at(-15 * 60_000) }));
  assert.deepEqual(ids(recent), ["qa-local-newest", "qa-local-only"]);
  assert.equal(recent.hybrid.historical, "outside_range");
  assert.equal((await stats()).requests, countsBefore.requests);
  const beforePast = sqliteQueries();
  const past = ok(await query({ from: at(-25 * hour), to: at(-24 * hour) }));
  assert.deepEqual(ids(past), ["qa-yesterday"]);
  assert.equal(sqliteQueries(), beforePast);
  checks.recentOnlyAndHistoricalOnlyRouting = true;

  const localMs = [], cloudMs = [], totalMs = [], transitionMs = [];
  const before = await stats();
  const beforeSqlite = sqliteQueries();
  let first, history;
  for (let i = 0; i < 24; i++) {
    const start = performance.now();
    first = ok(await query());
    const recentReady = performance.now();
    assert.deepEqual(ids(first), ["qa-local-newest", "qa-local-only"]);
    assert.equal(first.hybrid.historical, "pending");
    history = ok(await query({ cursor: first.pagination.nextCursor }));
    const historyReady = performance.now();
    assert.deepEqual(ids(history), ["qa-old-newest"]);
    const older = ok(await query({ cursor: history.pagination.nextCursor }));
    assert.deepEqual(ids(older), ["qa-cloud-only", "qa-old-last"]);
    assert.equal(older.pagination.nextCursor, null);
    localMs.push(recentReady - start);
    cloudMs.push(historyReady - recentReady);
    totalMs.push(historyReady - start);
    transitionMs.push(performance.now() - historyReady);
  }
  const after = await stats();
  assert.equal(after.requests - before.requests, 48);
  assert.equal(sqliteQueries() - beforeSqlite, 24);
  const benchmarks = {
    firstLocalExportMs: summarize(localMs),
    historicalFillExportMs: summarize(cloudMs),
    firstSearchThroughHistoricalFillMs: summarize(totalMs),
    nextHistoricalPageExportMs: summarize(transitionMs),
    cloudRequests: after.requests - before.requests,
    cloudBytes: after.bytes - before.bytes,
    sqliteQueries: sqliteQueries() - beforeSqlite,
  };
  assert.equal(history.hybrid.cutoff, first.hybrid.cutoff);
  assert.equal(Date.parse(history.hybrid.cloud.range.to), Date.parse(first.hybrid.cutoff) - 1);
  assert.deepEqual(ids(ok(await query({ cursor: first.hybrid.pageCursor }))), ids(first));
  checks.progressiveFillAndPagination = true;
  checks.fixedCutoffAndReplay = true;

  const full = ok(await query({ limit: 1 }));
  const lastLocal = ok(await query({ limit: 1, cursor: full.pagination.nextCursor }));
  assert.equal(lastLocal.hybrid.historical, "available");
  const nextAfterFull = ok(await query({ limit: 1, cursor: lastLocal.pagination.nextCursor }));
  assert.deepEqual(ids(nextAfterFull), ["qa-old-newest"]);
  checks.fullPagesUseManualBoundary = true;
  const week = ok(await query({ from: at(-7 * 24 * hour) }));
  assert.deepEqual(ids(week), ids(first));
  assert.equal(week.hybrid.historical, "pending");
  checks.sevenDaySearchStartsLocal = true;

  await control({ late: true, clip: true });
  const nextLive = ok(await query({ cursor: history.pagination.nextCursor }));
  assert.deepEqual(ids(nextLive), ["qa-cloud-only", "qa-old-last"]);
  const restartedHistory = ok(await query({ cursor: first.pagination.nextCursor }));
  assert.deepEqual(ids(restartedHistory), ["qa-late-visible"]);
  assert.equal(restartedHistory.hybrid.cloud.retentionClipped, true);
  checks.lateCloudVisibilityAndRetentionClipping = true;

  await control({ status: 504 });
  const failed = ok(await query({ cursor: first.pagination.nextCursor }));
  assert.equal(failed.hybrid.cloud.code, "LOGS_CLOUD_TIMEOUT");
  assert.equal(failed.events.length, 0);
  assert.deepEqual(ids(first), ["qa-local-newest", "qa-local-only"]);
  await control({ wrongServer: true });
  assert.equal(ok(await query({ cursor: first.pagination.nextCursor })).hybrid.cloud.code, "LOGS_CLOUD_INVALID_RESPONSE");
  await control({});
  checks.historicalFailureAndScopeIsolation = true;

  ExecuteCommand("stop fivemesh-logs-storage");
  await sleep(200);
  write("qa-pending-memory", -600);
  const interrupted = ok(await query({ limit: 1, cursor: full.pagination.nextCursor }));
  assert.equal(interrupted.local.persistence.continuationBlocked, true);
  assert.equal(interrupted.pagination.nextCursor, null);
  const fallback = ok(await query());
  assert.equal(fallback.local.persistence.state, "unavailable");
  assert.ok(ids(fallback).includes("qa-pending-memory"));
  ExecuteCommand("start fivemesh-logs-storage");
  await waitReady();
  ok(await sdk().flushLogsPersistenceV1());
  assert.deepEqual(ids(ok(await query({ message: "qa-pending-memory" }))), ["qa-pending-memory"]);
  checks.continuationStaysLocalDuringOutage = true;

  await control({ delay: 5000 });
  const beforePair = await stats();
  const a = query({ cursor: first.pagination.nextCursor, requestToken: "phase3-shared-first" });
  const b = query({ cursor: first.pagination.nextCursor, requestToken: "phase3-shared-second" });
  for (let i = 0; i < 80 && (await stats()).requests === beforePair.requests; i++) await sleep(25);
  const cancelAt = performance.now();
  assert.equal(sdk().cancelLocalLogsQuery("phase3-shared-first"), true);
  assert.equal((await a).error.code, "LOGS_QUERY_CANCELLED");
  assert.equal((await stats()).cancelled, beforePair.cancelled);
  assert.equal(sdk().cancelLocalLogsQuery("phase3-shared-second"), true);
  assert.equal((await b).error.code, "LOGS_QUERY_CANCELLED");
  const cancellationMs = performance.now() - cancelAt;
  for (let i = 0; i < 80 && (await stats()).cancelled === beforePair.cancelled; i++) await sleep(25);
  const afterPair = await stats();
  assert.equal(afterPair.cancelled, beforePair.cancelled + 1);
  assert.equal(afterPair.requests, beforePair.requests + 1);
  checks.coalescingAndCancellation = true;

  const diagnostics = sdk().getLogsDiagnosticsV1().metrics;
  ExecuteCommand("stop fivemesh-sdk");
  await sleep(200);
  ExecuteCommand("start fivemesh-sdk");
  await waitReady();
  assert.equal((await query({ cursor: first.pagination.nextCursor })).error.code, "LOGS_STALE_CURSOR");
  checks.sdkRestartInvalidatesHybridCursor = true;

  writeFileSync(join(output, "phase3.json"), JSON.stringify({
    runtime: { node: process.version, sqlite: process.versions.sqlite },
    benchmarks, checks, cancellationMs, clientConnected: GetNumPlayerIndices() > 0,
    coalescedRequests: diagnostics["sdk.hybridCoalescedReads"]?.count,
    cancelledCloudRequests: diagnostics["sdk.hybridCancelledCloudReads"]?.count,
    fxServerTickGapMs: diagnostics["fxserver.tickGapMs"],
    sqliteCallbackResidualMs: diagnostics["storage.queryV1.callbackResidualMs"],
  }));
}

setTimeout(() => {
  void run().catch((error) => writeFileSync(join(output, "failure.txt"), error.stack ?? String(error)));
}, 500);
