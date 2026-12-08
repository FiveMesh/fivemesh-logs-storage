# FiveMesh Logs SQLite storage

`fivemesh-logs-storage` is a standalone, optional FXServer resource for FiveMesh SDK 0.2.0 or newer. It owns a single native SQLite connection on a dedicated Node.js 22 Worker. The SDK keeps its in-memory Logs store, optional Cloud transport and Viewer API. Persistence starts with new events from successful SDK logging calls in `local` and `hybrid` mode.

## Install

Use local disk and a compatible FXServer artifact with Node.js 22, `node:sqlite`, WAL and the FTS5 trigram tokenizer. Download `fivemesh-logs-storage-v*.zip` from this repository's releases and extract it to `fivemesh-logs-storage`. Install the SDK release with the same version as `fivemesh-sdk`. The SDK and storage talk through a versioned export contract (`inspectV1`), and the SDK refuses an incompatible storage API. The storage archive contains these runtime files.

- `fxmanifest.lua` and `server.js`
- `host.cjs`, `worker.cjs`, `database.cjs` and `protocol.cjs`

Add the Worker grant before FXServer starts. Grant optional persistence and shutdown permissions only to a trusted server-side maintenance resource.

```cfg
add_unsafe_worker_permission fivemesh-logs-storage
add_ace resource.my-logs-validation fivemesh.logs.persistence allow
add_ace resource.my-logs-validation fivemesh.logs.persistence.admin allow
ensure fivemesh-logs-storage
ensure fivemesh-sdk
```

The SDK always uses this resource in `local` and `hybrid` mode; there is no switch to turn it on. This offline example allows an isolated test with no FiveMesh network requests.

```json
{
  "offline": true,
  "versionCheck": false,
  "logs": {
    "mode": "local"
  }
}
```

The SQLite database is created after the SDK handshake under the storage resource's private `data/logs.sqlite3` path. Keep that directory when reinstalling the same schema version. Restrict its OS permissions and check that the host provides enough disk space for WAL bursts. The database, WAL and temporary copies can contain player identifiers and event payloads in plaintext. Back up or move the file after successful graceful close. An SDK restart reuses the existing compatible Worker and disk history. To change Worker limits, restart the SDK with the updated configuration and then restart the storage resource to accept the new handshake.

## SDK configuration

All keys below belong under `logs.persistence`. Storage is used in `local` and `hybrid` mode and is inactive in `cloud` and `disabled` mode.

In `local` mode SQLite is the only history, so it keeps a full day by default. In `hybrid` mode it only covers the recent window and Cloud serves the rest. The store handles weeks of events, but long retention on a busy server costs disk and CPU, so raise `retentionMinutes` with care.

| Key | Default | Allowed range |
| --- | ---: | --- |
| `maxEvents` | 100,000 | 100–100,000 |
| `maxDiskBytes` | 268,435,456 | 8–512 MiB in bytes |
| `retentionMinutes` | 1,440 in `local`, `hybridRecentMinutes` (60) in `hybrid` | 1–10,080 |
| `batchSize` | 100 | 1–100 |
| `expirationBatchSize` | 250 | 100–250 |
| `maxReaders` | 4 | 1–4 |
| `maxRequests` | 16 | 2–64 |
| `maxPendingBytes` | 8,388,608 | 2–16 MiB in bytes |
| `queryTimeoutMs` | 2,000 | 50–5,000 ms |
| `writeTimeoutMs` | 5,000 | 100–10,000 ms |
| `flushIntervalMs` | 100 | 25–1,000 ms |
| `maxQueuedEvents` | 2,000 | 100–10,000 |
| `maxQueuedBytes` | 8,388,608 | 2–32 MiB in bytes |
| `maxAttempts` | 3 | 1–5 total attempts per batch |
| `maxQueueAgeMs` | 30,000 | 1,000–120,000 ms |

The write queue admits one batch at a time and measures serialized UTF-8 bytes. The Worker host bounds outstanding request payload bytes, request count and query/detail count. An event is limited to 16 KiB, a query to 100 rows over seven days, and full pages to the combined maximum of 100 stored event bodies. Those limits bound transport payloads. Runtime objects, SQLite native caches and intermediate query results use additional memory.

## Server exports

Call these exports on `fivemesh-sdk` from an authorized server resource. Async calls return an FXServer export promise to JavaScript callers.

| SDK export | Result |
| --- | --- |
| `getLogsPersistenceStatusV1()` | SDK queue status, session counters, last write receipt or error, and cached storage health. An authorized caller also gets `state: "disabled"` when persistence is off. |
| `flushLogsPersistenceV1()` | Waits for queued events accepted before the call to settle. Inspect `totals` and `lastWrite.counts` for the outcome. A settled event may have been dropped. The queue stays active after a flush deadline. |
| `queryLogsPersistenceV1(options)` | An explicit SQLite page with events, pagination, range and timing. Defaults to a summary page and the configured retention lookback. |
| `getLogsPersistenceEventV1(eventId)` | Full event with receipt time, or `event: null` when absent or expired. |
| `getLogsPersistenceCoverageV1()` | SQLite file sizes, retained bounds, expiration and capacity metrics, plus the SDK session's queue status. |
| `shutdownLogsPersistenceV1()` | Admin ACE. Pauses new SQLite queue admissions, settles the queue, drains the Worker, checkpoints and closes the database. Restart storage to resume. |

For a query, pass `from` and `to` or use `lookbackMinutes`. Supported filters are `level`, `eventType`, `resource`, `message`, `playerId`, `targetPlayerId`, and `identifier: { owner, key, value }` with owner `player` or `target`. A standalone `playerId` matches either role. When combined with `targetPlayerId`, the filters match actor and target respectively. Identifier values use exact, case-sensitive equality. Message search is case-folded literal substring matching. SQLite uses FTS5 candidates where applicable and verifies exact substrings. Short terms and queries with an identifier can use bounded scans. Set `projection: "full"` when the entire event body is needed.

For continuation pages, reuse the returned range and the same filters with `pagination.nextCursor`. Pages sort by occurrence time and event ID, newest first. The cursor holds a database-specific high-water mark that excludes later inserts, including backdated inserts. It remains usable across a reopen of the same database. Retention and capacity eviction can remove rows between pages. Coverage is observational, based on the rows SQLite saw. It cannot certify a complete time range or enumerate gaps across SDK restarts, outages or source systems. The Viewer uses the SDK's unified `queryLogs({ source: "local" })` and async detail export. Grant `fivemesh.logs.query` to `resource.fivemesh-logs` when installing both.

The storage resource also exposes `inspectV1`, `configureV1`, `ingestV1`, `queryV1`, `detailV1`, `coverageV1` and `shutdownV1` for the SDK bridge. They use bounded JSON strings and callbacks for async operations. Every export checks the native invoking resource before handling input. The DB path and caller identity are fixed on the resource side. There are no network events, client exports or arbitrary SQL operations. Worker permission expands this resource's native capabilities. Review the installed files and keep the grant limited to this resource in an isolated profile. [FXServer sandbox](https://docs.fivem.net/docs/developers/sandbox/) · [FXServer JavaScript threading](https://docs.fivem.net/docs/scripting-manual/runtimes/javascript/)

## Durability and failure handling

- Writes are acknowledged after a successful SQLite transaction. `inserted` and `duplicates` report transaction outcomes. `expired`, `capacity` and `evicted` describe retention losses. An inserted event can be evicted during the same commit when newer rows fill capacity. `log` and `flushLogs` keep their existing acknowledgement semantics.
- A response deadline can expire after a transaction commits. The host retains capacity accounting through a Worker reply or confirmed Worker exit. SDK retries replay the exact batch with the same event IDs. Duplicate callbacks are ignored, and retained IDs keep their original bodies. Timestamp and capacity floors prevent retries with the original occurrence time from reviving expired or evicted rows. Retry payloads must retain their original IDs and occurrence times.
- WAL and FULL synchronization are verified on open. The Worker checks the schema identity/version and runs `quick_check`. Unsupported databases stay in place with a failure status. Recovery after an unexpected Worker exit backs off from one to thirty seconds. A hard watchdog requests termination after 30 seconds; SQLite native calls may continue until they return. Resource teardown requests termination immediately. Use explicit shutdown to drain confirmed work before stopping.
- Retention removes rows in bounded batches by occurrence time. Readers hide expired rows even while physical cleanup is catching up. The disk target reserves one eighth for WAL, caps new main database page growth, checkpoints when the combined size reaches the target, and blocks writes if still over target. A transaction can temporarily overshoot the target in WAL. Deletes normally free reusable pages inside SQLite. Reducing the cap below the file's existing size can leave writes blocked until the operator prepares a smaller database outside the resource.
- If the Worker or storage resource is unavailable, the SDK buffers within its event, byte and age limits. The queue is volatile. Cloud transport and memory keep operating while SQLite recovers or drops events. SDK status reports admission losses, aborted batches, uncertain outcomes and retries within the current SDK session.

Node.js 22 marks `node:sqlite` as experimental and prints an `ExperimentalWarning` with a stack trace the first time it loads. The resource hides that one warning; every other warning still reaches the console. If an FXServer build still shows it, it is harmless.

## Logs plans and billing

SQLite storage is local to your server. Events that stay in `local` mode, in Memory or in SQLite never reach FiveMesh and do not count toward your plan's Log Events allowance. In `hybrid` mode the SDK also sends every event to FiveMesh Cloud, where it counts toward the allowance and any overage like any other Cloud event.

## Development

Run the unit tests with Node.js 22.13 or newer.

```sh
npm test
```

`tests/phase3-fxserver.mjs` runs the SDK, Viewer and storage in a disposable FXServer profile against a loopback Cloud fixture. Build the SDK and Viewer first, then pass the workspace root, a report path, the FXServer executable and a cfg file containing a development `sv_licenseKey` (or set `FXSERVER_ARTIFACT` and `FXSERVER_LICENSE_CFG`).

Releases are drafted manually by the **Draft release** workflow. Keep `version` in `package.json` and `fxmanifest.lua` equal to the SDK release it pairs with.
