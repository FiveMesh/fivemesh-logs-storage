const { join, resolve } = require("node:path");
const resource = GetCurrentResourceName();
const root = resolve(GetResourcePath(resource));
const { StorageHost, failed } = require(join(root, "host.cjs"));
const host = new StorageHost(join(root, "worker.cjs"), join(root, "data"),
  GetConvar("fm_logs_diagnostics", "0") === "1");
const SDK = "fivemesh-sdk";

function sync(name, handler) {
  exports(name, (raw) => JSON.stringify(GetInvokingResource() === SDK
    ? handler(raw) : failed("FORBIDDEN", "Only the FiveMesh SDK may use storage.")));
}

function asyncExport(name, handler) {
  exports(name, (raw, reply) => {
    if (typeof reply !== "function") return false;
    if (GetInvokingResource() !== SDK) {
      reply(JSON.stringify(failed("FORBIDDEN", "Only the FiveMesh SDK may use storage.")));
      return false;
    }
    void handler(raw).then((result) => {
      // Worker replies arrive on libuv. CitizenFX function references need the game thread.
      setImmediate(() => {
        try { reply(JSON.stringify(result)); } catch {}
      });
    });
    return true;
  });
}

sync("inspectV1", () => host.inspect());
sync("configureV1", (raw) => host.configure(raw));
asyncExport("ingestV1", (raw) => host.request("ingest", raw));
asyncExport("queryV1", (raw) => host.request("query", raw));
asyncExport("detailV1", (raw) => host.request("detail", raw));
asyncExport("coverageV1", (raw) => host.request("coverage", raw));
asyncExport("shutdownV1", () => host.shutdown());

on("onResourceStop", (name) => {
  if (name === resource) host.stop();
});
