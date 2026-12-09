// node-fetch v2's call shape over Node's own fetch, for cloud-run-e2e.cjs when node_modules is not installed: fetch(url, { method, headers, body, timeout })
// → a Response (status, ok, text(), json()); timeout, as node-fetch's, limits the wait for the answer's headers. Uses the fetch Node had before any test replaced it.
'use strict';
const nativeFetch = globalThis.__e2eNativeFetch || globalThis.fetch;
function fetch(url, o = {}) {
  const { timeout, ...init } = o || {};
  if (timeout) {
    const ac = new AbortController(), t = setTimeout(() => ac.abort(new Error(`network timeout at: ${url}`)), timeout);
    return nativeFetch(url, Object.assign(init, { signal: ac.signal })).then(r => { clearTimeout(t); return r; }, e => { clearTimeout(t); throw (ac.signal.aborted ? Object.assign(new Error(`network timeout at: ${url}`), { type: 'request-timeout' }) : e); });
  }
  return nativeFetch(url, init);
}
module.exports = Object.assign(fetch, { default: fetch, Headers: globalThis.Headers, Request: globalThis.Request, Response: globalThis.Response });
