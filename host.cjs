const { Worker } = require("node:worker_threads");
const { setTimeout: schedule, clearTimeout: cancel } = require("node:timers");
const { performance } = require("node:perf_hooks");
const { settings, parseWire, MAX_QUERY_BYTES } = require("./protocol.cjs");

const LIMITS = { ingest: 1_638_401, query: MAX_QUERY_BYTES, detail: 64, coverage: 0, maintain: 0, close: 0 };
const READS = new Set(["query", "detail"]);
const HARD_TIMEOUT_MS = 30_000;

function failed(code, message) {
  return { success: false, code, message };
}

class StorageHost {
  constructor(workerPath, directory, diagnostics = false) {
    this.workerPath = workerPath;
    this.directory = directory;
    this.diagnostics = diagnostics;
    this.pending = new Map();
    this.pendingBytes = 0;
    this.readers = 0;
    this.nextId = 0;
    this.state = "unconfigured";
    this.stopRequested = false;
    this.recoveryDelay = 1000;
    this.metrics = { admitted: 0, completed: 0, rejected: 0, failed: 0, timedOut: 0,
      late: 0, workerExits: 0, peakRequests: 0, peakBytes: 0 };
  }

  inspect() {
    return { success: true, version: 1, state: this.state, reason: this.reason ?? null,
      limits: this.config ?? null, worker: this.workerInfo ?? null,
      ...(this.diagnostics && { workerRuntime: this.workerRuntime ?? null }),
      metrics: { ...this.metrics, pendingRequests: this.pending.size,
        pendingBytes: this.pendingBytes, activeReaders: this.readers } };
  }

  configure(raw) {
    let next;
    try {
      next = settings(parseWire(raw, 4096));
    } catch (error) {
      return failed("INVALID_REQUEST", error.message);
    }
    if (this.stopRequested) return failed("STORAGE_CLOSED", "Storage is shutting down.");
    if (this.config && JSON.stringify(this.config) !== JSON.stringify(next)) {
      return failed("CONFIG_MISMATCH", "Restart storage to apply changed SDK persistence limits.");
    }
    if (!this.config) {
      this.config = next;
      this.startWorker();
    }
    return this.inspect();
  }

  startWorker() {
    this.state = "starting";
    this.workerInfo = undefined;
    let worker;
    try {
      worker = new Worker(this.workerPath, {
        workerData: { directory: this.directory, config: this.config, diagnostics: this.diagnostics },
        resourceLimits: { maxOldGenerationSizeMb: 128 },
      });
    } catch (error) {
      this.state = "failed";
      this.reason = error.code === "ERR_ACCESS_DENIED" ? "WORKER_PERMISSION" : "WORKER_START_FAILED";
      return;
    }
    this.worker = worker;
    this.startupTimer = schedule(() => this.terminateWorker("WORKER_START_TIMEOUT"), HARD_TIMEOUT_MS);
    worker.on("message", (msg) => {
      if (msg.ready && !this.stopRequested && this.state === "starting") {
        cancel(this.startupTimer);
        this.workerInfo = msg.ready;
        this.state = "ready";
        this.reason = null;
        this.scheduleMaintenance();
      } else if (msg.fatal) {
        this.reason = msg.fatal;
        this.state = "failed";
      } else if (msg.id !== undefined) {
        this.complete(msg);
      }
    });
    worker.once("error", () => {
      if (this.state === "starting") this.reason = "WORKER_START_FAILED";
      else if (!this.reason) this.reason = "WORKER_ERROR";
      if (!this.stopRequested) this.state = "recovering";
      // Outstanding requests remain accounted for until the exit event.
    });
    worker.once("exit", () => {
      cancel(this.startupTimer);
      cancel(this.maintenanceTimer);
      this.worker = undefined;
      this.metrics.workerExits++;
      for (const [id, entry] of this.pending) {
        this.remove(id, entry);
        entry.resolve(failed("WORKER_EXIT", "SQLite Worker exited before the response."));
      }
      if (this.stopRequested) {
        this.state = "closed";
      } else if (this.state !== "failed") {
        this.state = "recovering";
        this.reason ??= "WORKER_EXIT";
        this.recoveryTimer = schedule(() => this.startWorker(), this.recoveryDelay);
        this.recoveryDelay = Math.min(30_000, this.recoveryDelay * 2);
      }
    });
  }

  scheduleMaintenance() {
    this.maintenanceTimer = schedule(async () => {
      if (this.state !== "ready") return;
      const result = await this.request("maintain");
      if (result.success) {
        this.recoveryDelay = 1000;
        this.workerRuntime = result.runtime;
      }
      if (this.state === "ready") this.scheduleMaintenance();
    }, 1000);
  }

  remove(id, entry) {
    this.pending.delete(id);
    this.pendingBytes -= entry.bytes;
    if (entry.reader) this.readers--;
    cancel(entry.responseTimer);
    cancel(entry.watchdog);
  }

  complete({ id, result, dbMs, elapsedMs, workerStarted }) {
    const entry = this.pending.get(id);
    if (!entry) return; // A late duplicate can never complete a different request.
    const now = performance.now();
    this.remove(id, entry);
    this.metrics.completed++;
    if (!result.success) this.metrics.failed++;
    if (entry.timedOut) {
      this.metrics.late++;
      return;
    }
    if (now >= entry.deadline) {
      this.metrics.timedOut++;
      this.metrics.late++;
      entry.resolve(failed("TIMEOUT", "SQLite response exceeded its deadline."));
      return;
    }
    entry.resolve({ ...result, timing: { dbMs, workerMs: elapsedMs, hostMs: now - entry.started,
      workerQueueMs: workerStarted === undefined ? undefined : Math.max(0, workerStarted - entry.started) } });
  }

  request(method, raw = "") {
    if (method !== "close" && this.state !== "ready") {
      return Promise.resolve(failed("STORAGE_UNAVAILABLE", "SQLite storage is " + this.state + "."));
    }
    const max = LIMITS[method];
    if (typeof raw !== "string" || raw.length > max || !Object.hasOwn(LIMITS, method)) {
      return Promise.resolve(failed("INVALID_REQUEST", "Invalid request payload size."));
    }
    const bytes = Buffer.byteLength(raw);
    if (bytes > max) return Promise.resolve(failed("INVALID_REQUEST", "Invalid request payload size."));
    const reader = READS.has(method);
    if (method !== "close" && (this.pending.size >= this.config.maxRequests ||
        this.pendingBytes + bytes > this.config.maxPendingBytes ||
        (reader && this.readers >= this.config.maxReaders))) {
      this.metrics.rejected++;
      return Promise.resolve(failed("STORAGE_BUSY", "SQLite request limit reached."));
    }
    const id = ++this.nextId;
    const timeout = reader ? this.config.queryTimeoutMs : this.config.writeTimeoutMs;
    const started = performance.now();
    const deadline = started + timeout;
    return new Promise((resolve) => {
      const entry = { resolve, reader, bytes, started, deadline, timedOut: false,
        responseTimer: schedule(() => {
          entry.timedOut = true;
          this.metrics.timedOut++;
          resolve(failed("TIMEOUT", "SQLite response deadline exceeded."));
        }, timeout),
        watchdog: schedule(() => this.terminateWorker("WORKER_WATCHDOG"), HARD_TIMEOUT_MS),
      };
      this.pending.set(id, entry);
      this.pendingBytes += bytes;
      if (reader) this.readers++;
      this.metrics.admitted++;
      this.metrics.peakRequests = Math.max(this.metrics.peakRequests, this.pending.size);
      this.metrics.peakBytes = Math.max(this.metrics.peakBytes, this.pendingBytes);
      try {
        this.worker.postMessage({ id, method, raw, deadline });
      } catch {
        this.remove(id, entry);
        this.metrics.failed++;
        resolve(failed("WORKER_SEND_FAILED", "Could not dispatch the SQLite request."));
      }
    });
  }

  terminateWorker(reason) {
    if (!this.worker || this.terminating === this.worker) return;
    const worker = this.terminating = this.worker;
    if (!this.stopRequested && this.state !== "failed") this.state = "recovering";
    this.reason = reason;
    void worker.terminate().catch(() => {});
  }

  shutdown() {
    if (this.closing) return this.closing;
    this.stopRequested = true;
    cancel(this.recoveryTimer);
    cancel(this.maintenanceTimer);
    const worker = this.worker;
    if (!worker) {
      this.state = "closed";
      return Promise.resolve({ success: true });
    }
    const exited = new Promise((resolve) => worker.once("exit", resolve));
    this.state = "closing";
    this.closing = this.request("close").then(async (result) => {
      if (!result.success) {
        this.terminateWorker("SHUTDOWN_TIMEOUT");
        return result;
      }
      const fallback = schedule(() => this.terminateWorker("SHUTDOWN_TIMEOUT"), 1000);
      await exited;
      cancel(fallback);
      return result;
    });
    return this.closing;
  }

  stop() {
    this.stopRequested = true;
    cancel(this.recoveryTimer);
    cancel(this.maintenanceTimer);
    cancel(this.startupTimer);
    this.state = this.worker ? "closing" : "closed";
    this.terminateWorker("RESOURCE_STOPPED");
  }
}

module.exports = { StorageHost, failed };
