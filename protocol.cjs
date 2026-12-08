const MAX_EVENT_BYTES = 16_384;
const MAX_BATCH_BYTES = 1_638_401;
const MAX_QUERY_BYTES = 24 * 1024;
const HOUR = 3_600_000;
const LEVELS = new Set(["debug", "info", "warn", "error", "fatal"]);
const EVENT_ID = /^[A-Za-z0-9:_-]{8,64}$/;
const EVENT_TYPE = /^[a-z0-9][a-z0-9._:-]{0,95}$/;
const IDENTIFIER = /^[a-z][a-z0-9_]{0,31}$/;
const EVENT_FIELDS = new Set([
  "event_id", "level", "message", "occurred_at", "event_type", "resource", "player_id",
  "target_player_id", "player_identifiers", "target_player_identifiers", "data", "environment", "trace_id",
]);

const limits = Object.freeze({
  maxEvents: [100_000, 100, 100_000],
  maxDiskBytes: [256 * 1024 ** 2, 8 * 1024 ** 2, 512 * 1024 ** 2],
  retentionMinutes: [120, 1, 10_080],
  batchSize: [100, 1, 100],
  expirationBatchSize: [250, 100, 250],
  maxReaders: [4, 1, 4],
  maxRequests: [16, 2, 64],
  maxPendingBytes: [8 * 1024 ** 2, 2 * 1024 ** 2, 16 * 1024 ** 2],
  queryTimeoutMs: [2_000, 50, 5_000],
  writeTimeoutMs: [5_000, 100, 10_000],
});

function failure(code, message) {
  return Object.assign(new Error(message), { code });
}

function bad(message) {
  throw failure("INVALID_REQUEST", message);
}

function record(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function fields(value, allowed, name) {
  if (!record(value) || Object.keys(value).some((key) => !allowed.has(key))) {
    bad("Invalid " + name + " fields.");
  }
}

function string(value, max, name, pattern) {
  if (typeof value !== "string" || !value.length || value.length > max || (pattern && !pattern.test(value))) {
    bad("Invalid " + name + ".");
  }
}

function integer(value, min, max, name) {
  if (!Number.isInteger(value) || value < min || value > max) bad("Invalid " + name + ".");
}

function timestamp(value) {
  string(value, 24, "timestamp");
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed) || new Date(parsed).toISOString() !== value) bad("Invalid timestamp.");
  return parsed;
}

function parseWire(raw, maximum) {
  if (typeof raw !== "string" || raw.length > maximum || Buffer.byteLength(raw) > maximum) {
    bad("Invalid request payload size.");
  }
  try {
    return JSON.parse(raw);
  } catch {
    bad("Request payload must be JSON.");
  }
}

function settings(value) {
  fields(value, new Set(Object.keys(limits)), "settings");
  return Object.fromEntries(Object.entries(limits).map(([key, [fallback, min, max]]) => {
    const entry = Object.hasOwn(value, key) ? value[key] : fallback;
    integer(entry, min, max, key);
    return [key, entry];
  }));
}

function eventId(value) {
  string(value, 64, "event ID", EVENT_ID);
  return value;
}

function batch(raw, config) {
  const events = parseWire(raw, MAX_BATCH_BYTES);
  if (!Array.isArray(events) || !events.length || events.length > config.batchSize) bad("Invalid batch size.");
  const now = Date.now();
  return events.map((event) => {
    fields(event, EVENT_FIELDS, "event");
    eventId(event.event_id);
    string(event.event_type, 96, "event type", EVENT_TYPE);
    string(event.message, 2048, "message");
    if (!event.message.trim() || !LEVELS.has(event.level)) bad("Invalid message or level.");
    const occurred = timestamp(event.occurred_at);
    if (occurred < now - 7 * 24 * HOUR - 60_000 || occurred > now + 5 * 60_000) bad("Event timestamp is outside ingestion limits.");
    for (const [key, max] of Object.entries({
      resource: 96, player_id: 128, target_player_id: 128, environment: 64, trace_id: 128,
    })) {
      if (Object.hasOwn(event, key)) string(event[key], max, key);
    }
    for (const key of ["player_identifiers", "target_player_identifiers"]) {
      if (!Object.hasOwn(event, key)) continue;
      const ids = event[key];
      if (!record(ids) || Object.keys(ids).length > 16) bad("Invalid identifiers.");
      for (const [kind, value] of Object.entries(ids)) {
        string(kind, 32, "identifier key", IDENTIFIER);
        string(value, 256, "identifier value");
      }
    }
    if (Object.hasOwn(event, "data") && !record(event.data)) bad("Invalid event data.");
    let body;
    try {
      body = JSON.stringify(event);
    } catch {
      bad("Invalid JSON event depth.");
    }
    if (Buffer.byteLength(body) > MAX_EVENT_BYTES) bad("Event is larger than 16 KiB.");
    return { event, occurred, body };
  });
}

function query(raw) {
  const value = parseWire(raw, MAX_QUERY_BYTES);
  fields(value, new Set([
    "from", "to", "limit", "projection", "cursor", "level", "eventType", "resource",
    "message", "playerId", "targetPlayerId", "identifier", "merge",
  ]), "query");
  const from = timestamp(value.from);
  const to = timestamp(value.to);
  if (from > to || to - from > 7 * 24 * HOUR) bad("Invalid query time range.");
  integer(value.limit, 1, 100, "query limit");
  if (value.projection !== "summary" && value.projection !== "full") bad("Invalid projection.");
  if (Object.hasOwn(value, "level") && !LEVELS.has(value.level)) bad("Invalid query level.");
  for (const [key, max] of Object.entries({
    eventType: 256, resource: 256, message: 512, playerId: 128, targetPlayerId: 128, cursor: 512,
  })) {
    if (Object.hasOwn(value, key)) string(value[key], max, key);
  }
  if (Object.hasOwn(value, "merge")) {
    const { merge } = value;
    fields(merge, new Set(["snapshot", "before", "memory"]), "merge");
    if (value.cursor) bad("SQLite merge cannot use a standalone cursor.");
    if (merge.snapshot !== null) {
      if (!Array.isArray(merge.snapshot) || merge.snapshot.length !== 2) bad("Invalid SQLite snapshot.");
      string(merge.snapshot[0], 36, "database ID", /^[a-f0-9-]{36}$/);
      integer(merge.snapshot[1], 0, Number.MAX_SAFE_INTEGER, "snapshot sequence");
    }
    if (merge.before !== null) {
      if (!Array.isArray(merge.before) || merge.before.length !== 2) bad("Invalid SQLite page boundary.");
      integer(merge.before[0], from, to, "page timestamp");
      eventId(merge.before[1]);
    }
    if (!Array.isArray(merge.memory) || merge.memory.length > value.limit) bad("Invalid Memory page size.");
    for (const pair of merge.memory) {
      if (!Array.isArray(pair) || pair.length !== 2) bad("Invalid Memory event key.");
      eventId(pair[0]);
      integer(pair[1], from, to, "event timestamp");
    }
  }
  if (Object.hasOwn(value, "identifier")) {
    fields(value.identifier, new Set(["owner", "key", "value"]), "identifier filter");
    const { owner, key, value: id } = value.identifier;
    if (owner !== "player" && owner !== "target") bad("Invalid identifier owner.");
    string(key, 32, "identifier key", IDENTIFIER);
    string(id, 256, "identifier value");
  }
  return { ...value, from, to };
}

module.exports = { settings, parseWire, batch, query, eventId, failure, MAX_QUERY_BYTES };
