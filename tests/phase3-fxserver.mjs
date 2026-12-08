import { spawn } from "node:child_process";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";

const [buildRoot, output, artifact = process.env.FXSERVER_ARTIFACT,
  licenseFile = process.env.FXSERVER_LICENSE_CFG] = process.argv.slice(2);
if (!buildRoot || !output || !artifact || !licenseFile) {
  throw new Error("Usage: node tests/phase3-fxserver.mjs <built workspace> <report.json> <FXServer executable> <cfg with sv_licenseKey>. "
    + "The last two can also come from FXSERVER_ARTIFACT and FXSERVER_LICENSE_CFG.");
}
const manual = process.env.FM_PHASE3_MANUAL === "1";

const license = (await readFile(licenseFile, "utf8")).split(/\r?\n/)
  .find((line) => /^\s*(?:set\s+)?sv_licenseKey\s+/.test(line));
if (!license) throw new Error("A local development license entry is required.");
const stats = { requests: 0, bytes: 0, cancelled: 0 };
const HOUR = 3_600_000;
let delay = 60;
let status = 200;
let late = false;
let clip = false;
let wrongServer = false;
let anchor;
const mock = createServer(async (req, res) => {
  if (req.url === "/stats") return res.end(JSON.stringify(stats));
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const body = JSON.parse(Buffer.concat(chunks).toString() || "{}");
  if (req.url === "/control") {
    ({ delay = 60, status = 200, late = false, clip = false, wrongServer = false } = body);
    anchor = body.anchor ?? anchor;
    return res.end("{}");
  }
  if (req.url !== "/logs/query" || req.method !== "POST" ||
      req.headers.authorization !== "Bearer fm_phase3_query_synthetic" || body.serverId !== "phase3-qa") {
    res.writeHead(403);
    return res.end();
  }
  stats.requests++;
  res.once("close", () => { if (!res.writableFinished) stats.cancelled++; });
  await sleep(delay);
  if (res.destroyed) return;
  const row = (id, offset, message = id) => ({
    event_id: id, server_id: wrongServer ? "unrelated-source" : "phase3-qa",
    occurred_at: new Date((anchor ?? Date.parse(body.to)) + offset).toISOString(),
    ingested_at: body.to, event_type: "qa.phase3", level: "info", resource: "fm-phase3-qa", message,
    player_id: null, target_player_id: null, player_identifiers: null, target_player_identifiers: null,
    trace_id: null, environment: null, data: { fixture: "Basin-style synthetic row" },
  });
  const from = clip ? new Date((anchor ?? Date.parse(body.to)) - 2.5 * HOUR).toISOString() : body.from;
  const candidates = [
    row("qa-cloud-recent-only", -500),
    ...(late ? [row("qa-late-visible", -1.25 * HOUR)] : []),
    row("qa-old-newest", -1.5 * HOUR),
    row("qa-cloud-only", -2 * HOUR),
    row("qa-old-last", -2.25 * HOUR),
    ...(manual ? Array.from({ length: 10 }, (_, index) => row(`qa-old-page-${index}`, -2.5 * HOUR - index * 60_000)) : []),
    row("qa-yesterday", -24.5 * HOUR),
  ].filter((event) => event.occurred_at >= from && event.occurred_at <= body.to &&
    (!body.message || event.message.includes(body.message)));
  const boundary = body.cursor ? JSON.parse(Buffer.from(body.cursor, "base64url").toString()) : null;
  const tail = boundary ? candidates.filter((row) => row.occurred_at < boundary[0] ||
    (row.occurred_at === boundary[0] && row.event_id < boundary[1])) : candidates;
  const hasMore = tail.length > body.limit;
  const last = tail[body.limit - 1];
  const payload = JSON.stringify(status === 200 ? {
    success: true, range: { from, to: body.to },
    events: tail.slice(0, body.limit),
    pagination: { hasMore, nextCursor: hasMore
      ? Buffer.from(JSON.stringify([last.occurred_at, last.event_id])).toString("base64url") : null },
  } : { success: false, error: { code: "MOCK_STATUS", message: "Synthetic Cloud failure." } });
  stats.bytes += Buffer.byteLength(payload);
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(payload);
});

mock.listen(0, "127.0.0.1");
await once(mock, "listening");
const mockUrl = `http://127.0.0.1:${mock.address().port}`;
const profile = await mkdtemp(join(tmpdir(), "FiveMeshPhase3FX-"));
const resource = (name) => join(profile, "resources", name);
const runner = resource("fm-phase3-qa");
let child;
let childExit;
let consoleLines = "";
let hitchWarnings = 0;
const stopChild = () => child?.kill();
process.once("SIGINT", stopChild);
try {
  await mkdir(runner, { recursive: true });
  const storage = resource("fivemesh-logs-storage");
  await mkdir(storage);
  for (const file of ["fxmanifest.lua", "server.js", "worker.cjs", "database.cjs", "host.cjs", "protocol.cjs"]) {
    await cp(new URL(`../${file}`, import.meta.url), join(storage, file));
  }
  for (const [repo, name] of [["sdk", "fivemesh-sdk"], ["fivemesh-logs", "fivemesh-logs"]]) {
    await mkdir(resource(name));
    await cp(join(buildRoot, repo, "fxmanifest.lua"), join(resource(name), "fxmanifest.lua"));
    await cp(join(buildRoot, repo, "dist"), join(resource(name), "dist"), { recursive: true });
  }
  await cp(new URL("./phase3-resource.js", import.meta.url), join(runner, "server.js"));
  await writeFile(join(runner, "fxmanifest.lua"), [
    "fx_version 'cerulean'", "game 'gta5'", "node_version '22'", "server_only 'yes'", "server_script 'server.js'",
  ].join("\n"));
  await writeFile(join(resource("fivemesh-sdk"), "config.json"), JSON.stringify({
    apiUrl: mockUrl, serverId: "phase3-qa", versionCheck: false, logs: {
      mode: "hybrid", local: { maxReaders: 4, maxPageSize: 10 },
      persistence: { enabled: true, flushIntervalMs: 50 },
    },
  }));
  const port = Number(process.env.FM_PHASE3_FX_PORT ?? 30266);
  if (!Number.isInteger(port) || port < 1024 || port > 65535) throw new Error("Invalid isolated FXServer port.");
  const tcpProbe = createServer();
  tcpProbe.listen(port, "127.0.0.1");
  await once(tcpProbe, "listening");
  await new Promise((done) => tcpProbe.close(done));
  await writeFile(join(profile, "phase3.cfg"), [
    `endpoint_add_tcp "127.0.0.1:${port}"`, `endpoint_add_udp "127.0.0.1:${port}"`,
    'sv_hostname "FiveMesh Phase 3 isolated QA"', 'sv_master1 ""', "sv_lan 1", "sv_maxclients 1", license,
    "add_unsafe_worker_permission fivemesh-logs-storage",
    "add_ace resource.fivemesh-logs fivemesh.logs.query allow",
    "add_ace resource.fm-phase3-qa fivemesh.logs.persistence allow",
    "add_ace resource.fm-phase3-qa fivemesh.logs.diagnostics allow",
    "add_ace resource.fm-phase3-qa command.stop allow", "add_ace resource.fm-phase3-qa command.start allow",
    "set FIVEMESH_LOGS_QUERY_API_KEY fm_phase3_query_synthetic", `set fm_phase3_mock "${mockUrl}"`,
    ...(manual ? ["set fm_phase3_manual 1", "add_ace builtin.everyone fivemesh.logs.view allow", "ensure chat"] : []),
    "set fm_logs_diagnostics 1",
    "ensure fivemesh-logs-storage", "ensure fivemesh-sdk", "ensure fivemesh-logs", "ensure fm-phase3-qa",
  ].join("\n"));
  child = spawn(resolve(artifact), ["+exec", "phase3.cfg"], {
    cwd: profile, windowsHide: true, stdio: ["pipe", "pipe", "pipe"],
  });
  childExit = once(child, "exit").catch(() => undefined);
  child.on("error", (error) => { consoleLines += error.message; });
  for (const stream of [child.stdout, child.stderr]) {
    createInterface({ input: stream }).on("line", (line) => {
      if (/hitch warning/i.test(line)) hitchWarnings++;
      consoleLines = (consoleLines + line + "\n").slice(-16_384);
    });
  }
  const deadline = Date.now() + 135_000;
  while (Date.now() < deadline && child.exitCode === null) {
    const failure = await readFile(join(runner, "failure.txt"), "utf8").catch(() => undefined);
    if (failure) throw new Error(failure);
    const result = await readFile(join(runner, "phase3.json"), "utf8").catch(() => undefined);
    if (result) {
      const report = { ...JSON.parse(result), mock: stats, hitchWarnings };
      await writeFile(output, JSON.stringify(report, null, 2) + "\n");
      console.log(`Isolated FXServer evidence saved to ${output}`);
      if (manual) {
        console.log(`Manual smoke ready. FiveM console: connect 127.0.0.1:${port}`);
        console.log(`Mock controls: ${mockUrl}/control. Press Ctrl+C here to stop the isolated server.`);
        await childExit;
      }
      break;
    }
    await sleep(250);
  }
  if (!(await readFile(join(runner, "phase3.json"), "utf8").catch(() => undefined))) {
    throw new Error("Isolated FXServer did not complete the Phase 3 checks.");
  }
} catch (error) {
  console.error(consoleLines.split(/\r?\n/)
    .filter((line) => !/licenseKey|cfxk_/.test(line)).slice(-20).join("\n"));
  throw error;
} finally {
  if (child?.pid && child.exitCode === null) {
    child.kill();
    await childExit;
  }
  mock.closeAllConnections();
  mock.close();
  process.removeListener("SIGINT", stopChild);
  await rm(profile, { recursive: true, force: true });
}
