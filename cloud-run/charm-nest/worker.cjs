/*  cloud-run/charm-nest/worker.cjs — one warm process of one Netlify function for server.cjs: runs one invocation at a time, as a Lambda container does,
 *  and keeps its modules (and their caches) loaded for the next. FUNCTION_NAME (set by server.cjs to gcp-<name>) names it in Ops_Read_Meter.               */
"use strict";
const path = require("path");
const name = String(process.env.CHARM_NEST_WORKER_FN || ""), dir = String(process.env.CHARM_NEST_FN_DIR || "");
let handler = null;
function load() {
  if (handler) return handler;
  const mod = require(path.join(dir, name + ".js"));
  if (typeof mod.handler !== "function") throw new Error(`${name} has no exports.handler (only Netlify's classic functions are served)`);
  handler = mod.handler.length >= 3 ? (event, context) => new Promise((resolve, reject) => { const p = mod.handler(event, context, (e, r) => (e ? reject(e) : resolve(r))); if (p && typeof p.then === "function") p.then(resolve, reject); }) : mod.handler;
  return handler;
}
process.on("message", async m => {
  if (!m || m.type !== "invoke") return;
  const context = { functionName: name, awsRequestId: "gcp-" + m.id, callbackWaitsForEmptyEventLoop: true, getRemainingTimeInMillis: () => Math.max(0, m.deadline - Date.now()) };
  try {
    const res = await load()(m.event, context);
    process.send({ type: "done", id: m.id, res: res && typeof res === "object" ? { statusCode: res.statusCode, headers: res.headers, multiValueHeaders: res.multiValueHeaders, body: res.body, isBase64Encoded: !!res.isBase64Encoded } : { statusCode: 204 } });
  } catch (e) {
    console.error(`[cloud-run] ${name} failed:`, (e && e.stack) || e);
    process.send({ type: "done", id: m.id, error: String((e && e.message) || e).slice(0, 500) });
  }
});
/* (a promise nobody caught is logged, not fatal: the run it came from still answers; Lambda would fail the invocation, which helps nobody here) */
process.on("unhandledRejection", e => console.error(`[cloud-run] ${name}: a promise failed with nobody waiting:`, (e && e.stack) || e));
process.on("SIGTERM", () => process.exit(0));
