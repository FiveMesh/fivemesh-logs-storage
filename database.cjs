// Node 22 marks node:sqlite as experimental and prints a stack trace on first
// load, which FXServer shows as a red STDERR block. Hide only that warning.
const emitWarning = process.emitWarning;
process.emitWarning = function (warning, ...rest) {
  const type = typeof rest[0] === "string" ? rest[0] : rest[0]?.type;
  const message = typeof warning === "string" ? warning : warning?.message;
  if (type === "ExperimentalWarning" && /^SQLite is an experimental feature/.test(message ?? "")) return;
  return emitWarning.call(this, warning, ...rest);
};
const { DatabaseSync } = require("node:sqlite");
process.emitWarning = emitWarning;
const { randomUUID, createHash } = require("node:crypto");
const { statSync } = require("node:fs");
const { performance } = require("node:perf_hooks");
const { failure } = require("./protocol.cjs");

const APPLICATION_ID = 0x464d4c47;
const SCHEMA_VERSION = 1;
const FILTERS = {
  level: "level", eventType: "event_type", resource: "resource",
  playerId: "player_id", targetPlayerId: "target_player_id",
};
const EXPIRE = "DELETE FROM events WHERE seq IN (SELECT seq FROM events";
const TIME_ORDER = "ORDER BY occurred,event_id";
const iso = (value) => value === null ? null : new Date(value).toISOString();

class LogsDatabase {
  constructor(path, config) {
    this.path = path;
    this.config = config;
    this.statements = new Map();
    const db = this.db = new DatabaseSync(path, { enableDoubleQuotedStringLiterals: false });
    try {
      const { application_id: app } = this.stmt("PRAGMA application_id").get();
      const { user_version: version } = this.stmt("PRAGMA user_version").get();
      const fresh = app === 0 && version === 0 &&
        !this.stmt("SELECT 1 FROM sqlite_schema LIMIT 1").get();
      if (!fresh && (app !== APPLICATION_ID || version !== SCHEMA_VERSION)) {
        throw failure("SCHEMA_INCOMPATIBLE", "SQLite file belongs to another application or schema version.");
      }
      db.exec("PRAGMA foreign_keys=ON; PRAGMA busy_timeout=100; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-16384;");
      if (this.stmt("PRAGMA journal_mode=WAL").get().journal_mode !== "wal") {
        throw failure("STORAGE_OPEN_FAILED", "SQLite WAL is unavailable.");
      }
      const { page_size: pageSize } = this.stmt("PRAGMA page_size").get();
      const walReserve = Math.floor(config.maxDiskBytes / 8);
      db.exec(`PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=500;
        PRAGMA journal_size_limit=${walReserve};
        PRAGMA max_page_count=${Math.floor((config.maxDiskBytes - walReserve) / pageSize)};`);
      if (this.stmt("PRAGMA synchronous").get().synchronous !== 2) {
        throw failure("STORAGE_OPEN_FAILED", "SQLite FULL synchronization is unavailable.");
      }
      if (fresh) this.createSchema();
      if (this.stmt("PRAGMA quick_check(1)").get().quick_check !== "ok") {
        throw failure("STORAGE_CORRUPT", "SQLite quick check failed.");
      }
      this.db.function("within_deadline", () => {
        if (performance.now() >= this.queryDeadline) {
          this.deadlineReached = true;
          throw failure("TIMEOUT", "SQLite query deadline exceeded.");
        }
        return 1;
      });
      const { db_id: id } = this.stmt("SELECT db_id FROM coverage WHERE singleton=1").get();
      this.id = id;
      this.pressure = false;
      this.writeBlocked = false;
      this.maintain();
    } catch (error) {
      db.close();
      throw error;
    }
  }

  stmt(sql) {
    if (!this.statements.has(sql)) {
      if (this.statements.size >= 128) this.statements.delete(this.statements.keys().next().value);
      this.statements.set(sql, this.db.prepare(sql));
    }
    return this.statements.get(sql);
  }

  createSchema() {
    this.transaction(() => {
      this.db.exec(`
        PRAGMA application_id=${APPLICATION_ID}; PRAGMA user_version=${SCHEMA_VERSION};
        CREATE TABLE events (
          seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE NOT NULL, occurred INTEGER NOT NULL,
          received INTEGER NOT NULL, level TEXT NOT NULL, event_type TEXT NOT NULL, resource TEXT,
          player_id TEXT, target_player_id TEXT, message TEXT NOT NULL, message_fold TEXT NOT NULL,
          search_fold TEXT NOT NULL
        );
        CREATE TABLE event_body (
          event_id TEXT PRIMARY KEY NOT NULL REFERENCES events(event_id) ON DELETE CASCADE, body TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE INDEX event_time ON events(occurred,event_id);
        CREATE TABLE identifiers (
          owner INTEGER NOT NULL, kind TEXT NOT NULL, value TEXT NOT NULL, occurred INTEGER NOT NULL,
          event_id TEXT NOT NULL REFERENCES events(event_id) ON DELETE CASCADE,
          PRIMARY KEY(owner,kind,value,occurred,event_id)
        ) WITHOUT ROWID;
        CREATE INDEX identifier_delete ON identifiers(event_id);
        CREATE VIRTUAL TABLE event_fts USING fts5(search_fold,content='events',tokenize='trigram case_sensitive 1');
        CREATE TRIGGER event_fts_insert AFTER INSERT ON events BEGIN
          INSERT INTO event_fts(rowid,search_fold) VALUES(new.seq,new.search_fold);
        END;
        CREATE TRIGGER event_fts_delete AFTER DELETE ON events BEGIN
          INSERT INTO event_fts(event_fts,rowid,search_fold) VALUES('delete',old.seq,old.search_fold);
        END;
        CREATE TABLE coverage (
          singleton INTEGER PRIMARY KEY CHECK(singleton=1), db_id TEXT NOT NULL, created INTEGER NOT NULL,
          event_count INTEGER NOT NULL DEFAULT 0, inserted INTEGER NOT NULL DEFAULT 0,
          duplicates INTEGER NOT NULL DEFAULT 0, rejected_age INTEGER NOT NULL DEFAULT 0,
          rejected_capacity INTEGER NOT NULL DEFAULT 0, expired INTEGER NOT NULL DEFAULT 0,
          evicted INTEGER NOT NULL DEFAULT 0, floor_time INTEGER, floor_id TEXT
        );
      `);
      for (const column of Object.values(FILTERS)) {
        this.db.exec(`CREATE INDEX event_${column} ON events(${column},occurred,event_id)`);
      }
      this.stmt("INSERT INTO coverage(singleton,db_id,created) VALUES(1,?,?)").run(randomUUID(), Date.now());
    });
  }

  transaction(work) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = work();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      // SQLite can already have rolled back on SQLITE_FULL and other I/O errors.
      try { this.db.exec("ROLLBACK"); } catch {}
      throw error;
    }
  }

  disk() {
    const dbBytes = statSync(this.path).size;
    const walBytes = statSync(this.path + "-wal", { throwIfNoEntry: false })?.size ?? 0;
    return { dbBytes, walBytes, totalBytes: dbBytes + walBytes };
  }

  cutoff(now = Date.now()) {
    return now - this.config.retentionMinutes * 60_000;
  }

  state() {
    return this.stmt("SELECT * FROM coverage WHERE singleton=1").get();
  }

  pruneCapacity(limit) {
    if (limit <= 0) return 0;
    const { occurred, event_id } = this.stmt(
      `SELECT occurred,event_id FROM events ${TIME_ORDER} LIMIT 1 OFFSET ?`
    ).get(limit - 1);
    const { changes } = this.stmt(`${EXPIRE} ${TIME_ORDER} LIMIT ?)`).run(limit);
    this.stmt("UPDATE coverage SET event_count=event_count-?, evicted=evicted+? WHERE singleton=1")
      .run(changes, changes);
    this.stmt(`UPDATE coverage SET floor_time=?, floor_id=? WHERE singleton=1 AND
      (floor_time IS NULL OR (floor_time,floor_id)<(?,?))`).run(
      occurred, event_id, occurred, event_id,
    );
    return changes;
  }

  maintain() {
    const cutoff = this.cutoff();
    const { expirationBatchSize, maxEvents, maxDiskBytes } = this.config;
    const { event_count: count } = this.state();
    const expire = this.stmt(`SELECT 1 FROM events WHERE occurred<? LIMIT 1`).get(cutoff);
    if (expire || count > maxEvents || (this.pressure && count > 0)) {
      this.transaction(() => {
        const { changes: expired } = this.stmt(`${EXPIRE} WHERE occurred<? ${TIME_ORDER} LIMIT ?)`)
          .run(cutoff, expirationBatchSize);
        if (expired) {
          this.stmt("UPDATE coverage SET event_count=event_count-?, expired=expired+? WHERE singleton=1")
            .run(expired, expired);
        }
        const remaining = count - expired;
        const excess = this.pressure && !expired ? remaining : remaining - maxEvents;
        this.pruneCapacity(Math.min(remaining, expirationBatchSize - expired, excess));
      });
    }
    const checkpoint = this.stmt("PRAGMA wal_checkpoint(PASSIVE)").get();
    this.checkDisk();
    this.pressure = false;
    return { checkpoint };
  }

  checkDisk() {
    const target = this.config.maxDiskBytes;
    const size = this.disk();
    if (size.totalBytes >= target && size.walBytes > 0) {
      this.stmt("PRAGMA wal_checkpoint(TRUNCATE)").get();
    }
    this.writeBlocked = this.disk().totalBytes >= target;
  }

  insert(entries) {
    if (this.writeBlocked || this.pressure) throw failure("STORAGE_CAPACITY", "SQLite is at its disk target.");
    const now = Date.now();
    const cutoff = this.cutoff(now);
    let acknowledgement;
    try {
      acknowledgement = this.transaction(() => {
        const state = this.state();
        if (state.event_count > this.config.maxEvents) {
          throw failure("STORAGE_CAPACITY", "SQLite retention is reducing the event count.");
        }
        const exists = this.stmt("SELECT 1 FROM events WHERE event_id=?");
        const insert = this.stmt(`INSERT INTO events(event_id,occurred,received,level,event_type,resource,
          player_id,target_player_id,message,message_fold,search_fold) VALUES(?,?,?,?,?,?,?,?,?,?,?)`);
        const addBody = this.stmt("INSERT INTO event_body VALUES(?,?)");
        const addIdentifier = this.stmt("INSERT INTO identifiers VALUES(?,?,?,?,?)");
        const counts = { inserted: 0, duplicates: 0, expired: 0, capacity: 0, evicted: 0 };
        for (const { event, occurred, body } of entries) {
          const id = event.event_id;
          if (exists.get(id)) {
            counts.duplicates++;
          } else if (occurred < cutoff) {
            counts.expired++;
          } else if (state.floor_time !== null &&
            (occurred < state.floor_time || (occurred === state.floor_time && id <= state.floor_id))) {
            counts.capacity++;
          } else {
            const folded = event.message.toLowerCase();
            insert.run(id, occurred, now, event.level, event.event_type, event.resource ?? null,
              event.player_id ?? null, event.target_player_id ?? null, event.message, folded,
              folded.replaceAll("\0", " "));
            addBody.run(id, body);
            for (const [owner, identifiers] of [event.player_identifiers, event.target_player_identifiers].entries()) {
              for (const [kind, value] of Object.entries(identifiers ?? {})) {
                addIdentifier.run(owner, kind, value, occurred, id);
              }
            }
            counts.inserted++;
          }
        }
        const evict = state.event_count + counts.inserted - this.config.maxEvents;
        counts.evicted = this.pruneCapacity(evict);
        this.stmt(`UPDATE coverage SET event_count=event_count+?, inserted=inserted+?, duplicates=duplicates+?,
          rejected_age=rejected_age+?, rejected_capacity=rejected_capacity+? WHERE singleton=1`)
          .run(counts.inserted, counts.inserted, counts.duplicates, counts.expired, counts.capacity);
        return counts;
      });
    } catch (error) {
      if ((error.errcode & 255) !== 13) throw error; // SQLITE_FULL
      this.pressure = true;
      throw failure("STORAGE_CAPACITY", "SQLite page or filesystem capacity reached.");
    }
    // Preserve the committed outcome even if subsequent checkpoint monitoring fails.
    try { this.checkDisk(); } catch { this.writeBlocked = true; }
    return acknowledgement;
  }

  cursorKey(filter) {
    const { from, to, level, eventType, resource, message, playerId, targetPlayerId, identifier } = filter;
    return createHash("sha256").update(JSON.stringify([
      this.id, from, to, level, eventType, resource, message, playerId, targetPlayerId,
      identifier && [identifier.owner, identifier.key, identifier.value],
    ])).digest("base64url");
  }

  query(filter, deadline) {
    this.queryDeadline = deadline;
    this.deadlineReached = false;
    try {
      return this.selectPage(filter);
    } catch (error) {
      if (this.deadlineReached) throw failure("TIMEOUT", "SQLite query deadline exceeded.");
      throw error;
    }
  }

  selectPage(filter) {
    const merge = filter.merge;
    const fingerprint = merge ? null : this.cursorKey(filter);
    let highWater;
    let before;
    if (merge?.snapshot) {
      if (merge.snapshot[0] !== this.id) throw failure("INVALID_CURSOR", "The SQLite database has changed.");
      highWater = merge.snapshot[1];
    } else if (filter.cursor) {
      try {
        if (!/^[\w-]+$/.test(filter.cursor)) throw new Error();
        const cursor = JSON.parse(Buffer.from(filter.cursor, "base64url").toString("utf8"));
        if (!Array.isArray(cursor) || cursor.length !== 5 || cursor[0] !== 1 || cursor[1] !== fingerprint ||
            !Number.isSafeInteger(cursor[2]) || cursor[2] < 0 ||
            !Number.isSafeInteger(cursor[3]) || cursor[3] < filter.from || cursor[3] > filter.to ||
            typeof cursor[4] !== "string" || !/^[A-Za-z0-9:_-]{8,64}$/.test(cursor[4])) throw new Error();
        highWater = cursor[2];
        before = cursor.slice(3);
      } catch {
        throw failure("INVALID_CURSOR", "SQLite cursor does not match this database, range or filter.");
      }
    } else {
      highWater = this.stmt("SELECT coalesce(max(seq),0) AS seq FROM events").get().seq;
    }
    if (merge?.before) before = merge.before;
    const cutoff = this.cutoff();
    const identifier = filter.identifier;
    const sort = identifier ? "i" : "e";
    let source = identifier ? "identifiers i CROSS JOIN events e ON e.event_id=i.event_id" : "events e";
    const clauses = [];
    const params = [];
    const add = (sql, ...args) => { clauses.push(sql); params.push(...args); };
    if (identifier) {
      add("i.owner=? AND i.kind=? AND i.value=?", identifier.owner === "player" ? 0 : 1,
        identifier.key, identifier.value);
    }
    if (filter.message) {
      const text = filter.message.toLowerCase();
      if (!identifier && [...text].length >= 3 && !text.includes("\0")) {
        source = "event_fts CROSS JOIN events e ON e.seq=event_fts.rowid";
        add("event_fts MATCH ?", '"' + text.replaceAll('"', '""') + '"');
      }
      add("CASE WHEN within_deadline() THEN instr(e.message_fold,?)>0 ELSE 0 END", text);
    }
    for (const [key, column] of Object.entries(FILTERS)) {
      if (key === "playerId" && filter.playerId !== undefined && (merge || filter.targetPlayerId === undefined)) {
        add("(e.player_id=? OR e.target_player_id=?)", filter.playerId, filter.playerId);
      } else if (filter[key] !== undefined) {
        add(`e.${column}=?`, filter[key]);
      }
    }
    add(`${sort}.occurred BETWEEN ? AND ?`, Math.max(filter.from, cutoff), filter.to);
    add("e.seq<=?", highWater);
    if (before) add(`(${sort}.occurred,${sort}.event_id)<(?,?)`, ...before);
    add("within_deadline()");
    const projection = filter.projection === "full"
      ? "(SELECT body FROM event_body b WHERE b.event_id=e.event_id) AS body"
      : "e.level,e.event_type,e.resource,e.player_id,e.target_player_id,json_quote(e.message) AS messageJson";
    const rows = this.stmt(`SELECT e.event_id,e.occurred,e.received,${projection}
      FROM ${source} WHERE ${clauses.join(" AND ")}
      ORDER BY ${sort}.occurred DESC,${sort}.event_id DESC LIMIT ?`).all(...params, filter.limit + 1);
    const hasMore = rows.length > filter.limit;
    if (hasMore) rows.pop();
    const last = rows.at(-1);
    let mergeResult;
    if (merge) {
      const state = this.state();
      const byId = this.stmt("SELECT occurred FROM events WHERE event_id=? AND seq<=? AND occurred>=?");
      const conflicts = [];
      for (const [id, occurred] of merge.memory) {
        const persisted = byId.get(id, highWater, cutoff);
        if (persisted && persisted.occurred !== occurred) conflicts.push(id);
      }
      mergeResult = { snapshot: [this.id, highWater], conflicts, createdAt: iso(state.created),
        retentionCutoff: iso(cutoff), capacityLossThrough: iso(state.floor_time) };
    }
    return {
      events: rows.map(({ occurred, received, body, messageJson, ...metadata }) => ({
        ...(body === undefined
          ? { ...metadata, message: JSON.parse(messageJson), occurred_at: iso(occurred) }
          : JSON.parse(body)),
        received_at: iso(received),
      })),
      pagination: {
        hasMore,
        nextCursor: hasMore && !merge
          ? Buffer.from(JSON.stringify([1, fingerprint, highWater, last.occurred, last.event_id])).toString("base64url")
          : null,
      },
      range: { from: iso(filter.from), to: iso(filter.to) },
      ...(mergeResult && { merge: mergeResult }),
    };
  }

  detail(id) {
    const row = this.stmt(`SELECT b.body,e.received FROM events e JOIN event_body b USING(event_id)
      WHERE e.event_id=? AND e.occurred>=?`).get(id, this.cutoff());
    return { event: row ? { ...JSON.parse(row.body), received_at: iso(row.received) } : null };
  }

  coverage() {
    const state = this.state();
    const cutoff = this.cutoff();
    const visible = (order) => this.stmt(`SELECT occurred FROM events WHERE occurred>=?
      ORDER BY occurred ${order} LIMIT 1`).get(cutoff)?.occurred ?? null;
    return {
      databaseId: this.id, schemaVersion: SCHEMA_VERSION, coverage: "observed_only",
      createdAt: iso(state.created), observedAt: iso(Date.now()), retentionCutoff: iso(cutoff),
      oldestOccurredAt: iso(visible("ASC")), newestOccurredAt: iso(visible("DESC")),
      physicallyRetainedEvents: state.event_count, capacityLossThrough: iso(state.floor_time),
      totals: { inserted: state.inserted, duplicates: state.duplicates, expired: state.expired,
        evicted: state.evicted, rejectedAge: state.rejected_age, rejectedCapacity: state.rejected_capacity },
      disk: this.disk(), diskTargetBytes: this.config.maxDiskBytes, writeBlocked: this.writeBlocked || this.pressure,
    };
  }

  close() {
    try { this.stmt("PRAGMA wal_checkpoint(TRUNCATE)").get(); } finally { this.db.close(); }
  }
}

module.exports = { LogsDatabase, SCHEMA_VERSION };
