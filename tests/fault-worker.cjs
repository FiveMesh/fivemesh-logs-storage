// Installed only in the isolated fault profile, alongside the unmodified Worker.
const { performance } = require("node:perf_hooks");
const { LogsDatabase } = require("./database.cjs");
const insert = LogsDatabase.prototype.insert;
const query = LogsDatabase.prototype.query;
let delayed = false;

function stall(ms) {
  const end = performance.now() + ms;
  while (performance.now() < end) {}
}

LogsDatabase.prototype.insert = function (entries) {
  const id = entries[0].event.event_id;
  if (id === "qa-crash-01") {
    this.db.exec("BEGIN IMMEDIATE");
    this.db.exec("DELETE FROM events");
    process.exit(79);
  }
  if (id === "qa-timeout-01" && !delayed) {
    delayed = true;
    const committed = insert.call(this, entries);
    stall(620);
    return committed;
  }
  return insert.call(this, entries);
};

LogsDatabase.prototype.query = function (filter, deadline) {
  if (filter.message === "fault-slow-query") stall(450);
  return query.call(this, filter, deadline);
};

require("./worker.cjs");
