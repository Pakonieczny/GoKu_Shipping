// CLOUDRUN end to end, offline: the real Cloud Run server (the image's own copy, laid out by cloud-run/charm-nest/stage.cjs) in its own process, its worker
// processes running the real charm-nest functions, and a stand-in for Netlify in this process running the same functions; both reach ONE in-memory cloud
// (_cloudFakes.cjs, shared over 127.0.0.1 by _remoteCloud.cjs) and call each other over real HTTP through _charmNestCloudRoute.js, as in production.
// The driver's steps are stubs that note where each ran (E2E_Log); the lease, passes, dispatches, kicks, routes and fallbacks are the real code.
// Nothing reaches the network, Etsy or the live cloud (every other address throws, logged "E2E TRIPWIRE").
//   node tests/charm-nest/cloud-run-e2e.cjs            (about 2 minutes)
'use strict';
const path = require('path'), fs = require('fs'), os = require('os'), http = require('http'), net = require('net'), crypto = require('crypto'), Module = require('module');
const { spawn, execFileSync } = require('child_process');
const root = path.join(__dirname, '../..');
process.env.EDIT_PASSCODE = 'test-pass'; process.env.CN_NIGHT = 'off'; process.env.READ_METER = 'off';
for (const k of ['NETLIFY', 'AWS_LAMBDA_FUNCTION_NAME', 'K_SERVICE', 'CHARM_NEST_CLOUD_URL', 'CHARM_NEST_CLOUD_KEY', 'CHARM_NEST_CLOUD_FNS', 'URL', 'DEPLOY_PRIME_URL']) delete process.env[k];
const nativeFetch = globalThis.__e2eNativeFetch = globalThis.fetch;
const F = require('./_cloudFakes.cjs')({ clock: false, updateTimes: true });
const RC = require('./_remoteCloud.cjs');

/* ── this process's console is kept (the functions' logs on the "Netlify" side); the results go to stdout ── */
const tlog = [];
const fmt = a => a.map(x => (typeof x === 'string' ? x : (x && x.stack) || JSON.stringify(x))).join(' ');
for (const lvl of ['log', 'info', 'warn', 'error']) console[lvl] = (...a) => tlog.push(lvl + ' ' + fmt(a));
let failed = 0, passed = 0;
const ok = (name, cond, detail) => { process.stdout.write((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + (typeof detail === 'string' ? detail : JSON.stringify(detail)).slice(0, 1500)) + '\n'); if (cond) passed++; else failed++; };
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function waitFor(cond, ms = 30000, step = 100) { const end = Date.now() + ms; while (Date.now() < end) { try { if (await cond()) return true; } catch (_) { /* not yet */ } await sleep(step); } return false; }

/* ── the "Netlify" side: real node-fetch (127.0.0.1 only), the stub steps, the real library, cron and lease ── */
let STEPS = null;
const netSteps = { get steps() { return RC.stubSteps(STEPS, d => F.db.collection('E2E_Log').add(d), 'netlify').steps; }, passItems: [], shadow: undefined, named: {}, loaded: [] };
const realNodeFetch = (() => { try { return require(require.resolve('node-fetch', { paths: [path.join(root, 'netlify/functions')] })); } catch (_) { return require('./_nodeFetchShim.cjs'); } })();   // (node_modules not installed: node-fetch's call shape over Node's fetch)
const guardedNF = RC.guard(realNodeFetch, 'netlify node-fetch');
const fLoad = Module._load;
Module._load = function (req, parent, ...rest) {
  if (req === 'node-fetch') return guardedNF;
  if (req === './_charmNestSteps' || /[\\/]_charmNestSteps(\.js)?$/.test(req)) return netSteps;
  return fLoad.call(this, req, parent, ...rest);
};
globalThis.fetch = RC.guard(nativeFetch, 'netlify global fetch');
const Drive = F.load('_charmNestDrive.js'); STEPS = Drive.RUN_STEPS.slice();
const lib = F.load('charmNestLibrary.js'), cron = F.load('charmNestDriveCron.js'), worldCron = F.load('charmNestWorldCron.js'), Lease = F.load('_charmNestLease.js');
const LEASE = 'Charm_Nest_Drive/lease', KEY = 'e2e-' + crypto.randomBytes(16).toString('hex');

const netlify = { calls: [], inflight: new Set() };
function startNetlify() {
  const s = http.createServer((req, res) => {
    const ch = []; req.on('data', c => ch.push(c));
    req.on('end', () => {
      const m = /^\/\.netlify\/functions\/([\w-]+)/.exec(req.url), body = Buffer.concat(ch).toString('utf8');
      if (!m) { res.writeHead(404); return res.end(); }
      const name = m[1]; netlify.calls.push({ name, body, at: Date.now() });
      if (/^etsy|^listOpenOrders$|^imageProxy$/i.test(name)) { console.error('E2E TRIPWIRE netlify etsy function ' + name); res.writeHead(500); return res.end(); }
      let h; try { h = F.load(name + '.js').handler; } catch (e) { res.writeHead(404); return res.end('no such function'); }
      const ev = { httpMethod: req.method, headers: req.headers, body, path: req.url, queryStringParameters: {} };
      if (name.endsWith('-background')) {
        res.writeHead(202); res.end();
        const p = Promise.resolve().then(() => h(ev)).catch(e => console.error('[netlify] ' + name + ' failed: ' + (e && e.message))).finally(() => netlify.inflight.delete(p));
        netlify.inflight.add(p); return;
      }
      Promise.resolve().then(() => h(ev)).then(r => { res.writeHead((r && r.statusCode) || 200, (r && r.headers) || {}); res.end((r && r.body) || ''); }, e => { res.writeHead(500); res.end(String(e && e.message)); });
    });
  });
  return new Promise(r => s.listen(0, '127.0.0.1', () => r({ s, port: s.address().port })));
}

/* ── the Cloud Run side: the image's directory, and its server started as the image starts it ── */
const freePort = () => new Promise(r => { const s = net.createServer(); s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => r(p)); }); });
let stagedDir, serverJs, fnDirServed, preload, rpc, netBase;
const servers = new Set();
async function startCloud(o = {}) {
  const port = o.port || await freePort();
  const env = { PATH: process.env.PATH, HOME: process.env.HOME, PORT: String(port), CHARM_NEST_FN_DIR: fnDirServed, CHARM_NEST_FUNCTIONS: o.functions || 'charmNestDrive-background',
    CHARM_NEST_CLOUD_KEY: KEY, CHARM_NEST_CLOUD_URL: `http://127.0.0.1:${port}`, CHARM_NEST_CLOUD_FNS: o.fns || 'charmNestDrive-background', URL: netBase, CONTEXT: 'production',
    K_SERVICE: 'charm-nest-drive', CN_NIGHT: 'off', EDIT_PASSCODE: 'test-pass', READ_METER: 'off', E2E_RPC: `http://127.0.0.1:${rpc.port}`, E2E_STEPS: STEPS.join(','),
    E2E_UNIT_MS: String(o.unitMs || 0), NODE_OPTIONS: `--require ${preload}`, CHARM_NEST_WORKERS: String(o.workers || 3) };
  if (o.backgroundMs) env.CHARM_NEST_BACKGROUND_MS = String(o.backgroundMs);
  if (o.syncMs) env.CHARM_NEST_SYNC_MS = String(o.syncMs);
  if (o.pause) env.CHARM_NEST_CLOUD_PAUSE = '1';
  const child = spawn(process.execPath, [serverJs], { env, stdio: ['ignore', 'pipe', 'pipe'], detached: true });
  const logs = { out: '', err: '' }; child.stdout.on('data', d => { logs.out += d; }); child.stderr.on('data', d => { logs.err += d; });
  const exited = new Promise(r => child.on('exit', (code, sig) => r({ code, sig, at: Date.now() })));
  const s = { port, url: `http://127.0.0.1:${port}`, child, logs, exited, all: () => logs.out + logs.err,
    async stop() { try { process.kill(-child.pid, 'SIGKILL'); } catch (_) { /* gone */ } await Promise.race([exited, sleep(3000)]); servers.delete(s); } };
  servers.add(s);
  if (!(await waitFor(() => /listening on/.test(logs.out), 10000))) throw new Error('the Cloud Run server did not start: ' + s.all().slice(-800));
  return s;
}
function req(port, method, p, o = {}) {
  return new Promise(resolve => {
    const body = o.body == null ? null : Buffer.isBuffer(o.body) ? o.body : Buffer.from(String(o.body));
    const r = http.request({ hostname: '127.0.0.1', port, path: p, method, headers: Object.assign({}, body ? { 'content-length': body.length } : {}, o.headers || {}) }, res => { const ch = []; res.on('data', c => ch.push(c)); res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(ch).toString('utf8'), headers: res.headers })); });
    r.on('error', e => resolve({ status: 0, error: e.message })); if (body) r.write(body); r.end();
  });
}

/* ── the world each scenario starts from ── */
const today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Toronto' });
function fresh() { F.reset(); netlify.calls.length = 0; tlog.length = 0; lib._driveForget(); }
function seedDrive(mode = 'standby') { F.seed('Charm_Nest_Open/drive', { mode, runMode: 'auto', cloudSteps: STEPS.slice() }); lib._driveForget(); }
function seedRun(tag) {
  const id = `run-${today()}-${tag}`;
  F.seed('Charm_Nest_Runs/' + id, { runId: id, status: 'running', step: 'pull', mode: 'auto', day: today(), sheets: {}, holds: {}, errors: [], orders: [] });
  F.seed('Charm_Nest_Open/run', { runId: id, at: Date.now() });
  return id;
}
const clearLog = () => { for (const k of [...F.store.keys()]) if (k.startsWith('E2E_Log/')) F.store.delete(k); };
const units = () => F.list('E2E_Log').sort((a, b) => a.at - b.at);
const runOf = id => F.doc('Charm_Nest_Runs/' + id) || {};
const lease = () => F.doc(LEASE) || {};
const busy = () => { const l = lease(); return l.state === 'running' || l.state === 'dispatched' || netlify.inflight.size > 0; };
function setSwitch(on, o = {}) {
  if (!on) { delete process.env.CHARM_NEST_CLOUD_URL; delete process.env.CHARM_NEST_CLOUD_KEY; delete process.env.CHARM_NEST_CLOUD_FNS; return; }
  process.env.CHARM_NEST_CLOUD_URL = o.url; process.env.CHARM_NEST_CLOUD_KEY = o.key || KEY; process.env.CHARM_NEST_CLOUD_FNS = o.fns || 'charmNestDrive-background';
}
const passesIn = s => (s.all().match(/\[drive\] pass /g) || []).length;
const netDriverCalls = () => netlify.calls.filter(c => c.name === 'charmNestDrive-background').length;
const routeWarns = () => tlog.filter(l => l.includes('[cloud route]'));
const bad = text => (text.match(/E2E TRIPWIRE[^\n]*|ended badly[^\n]*|\] [\w-]+ failed:[^\n]*|a promise failed[^\n]*|pass failed:[^\n]*/g) || []);
const stepsOf = list => list.map(u => u.step);
const allIn = (list, where) => list.length > 0 && list.every(u => String(u.fn).startsWith(where));
async function settle(runId, ms = 45000) { const done = await waitFor(() => runOf(runId).status === 'complete' && !busy(), ms); await sleep(400); return done; }

(async () => {
  /* ── set up: the image's directory, the shared cloud, the stand-in Netlify ── */
  stagedDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cn-e2e-'));
  execFileSync(process.execPath, [path.join(root, 'cloud-run/charm-nest/stage.cjs'), stagedDir], { stdio: 'pipe' });
  if (fs.existsSync(path.join(root, 'node_modules'))) fs.symlinkSync(path.join(root, 'node_modules'), path.join(stagedDir, 'node_modules'));   // (the image runs npm install of the same versions: stage.cjs takes them from package.json)
  else { const d = path.join(stagedDir, 'node_modules/node-fetch'); fs.mkdirSync(d, { recursive: true }); fs.copyFileSync(path.join(__dirname, '_nodeFetchShim.cjs'), path.join(d, 'index.js')); fs.writeFileSync(path.join(d, 'package.json'), '{"name":"node-fetch","version":"2.6.1-e2e","main":"index.js"}'); }   // (no node_modules here: firebase-admin and the Google packages are the shared cloud's client; node-fetch is the shim)
  serverJs = path.join(stagedDir, 'cloud-run/charm-nest/server.cjs'); fnDirServed = path.join(stagedDir, 'netlify/functions');
  preload = path.join(stagedDir, 'e2e-preload.cjs'); fs.copyFileSync(path.join(__dirname, '_remoteCloud.cjs'), preload);
  rpc = await RC.serve(F); const nl = await startNetlify(); netBase = `http://127.0.0.1:${nl.port}`; process.env.URL = netBase;
  ok('setup: the image directory is laid out by stage.cjs, with the served functions and the server', fs.existsSync(serverJs) && fs.existsSync(path.join(fnDirServed, 'charmNestDrive-background.js')) && fs.existsSync(path.join(fnDirServed, '_charmNestCloudRoute.js')));

  /* E1 · the front door of the image's server */
  {
    const c = await startCloud({ functions: 'charmNestDrive-background' });
    const h = await req(c.port, 'GET', '/healthz'), nokey = await req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: '{}' });
    const wrong = await req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: '{}', headers: { 'x-charm-nest-key': KEY.slice(0, -1) + 'x' } });
    const other = await req(c.port, 'POST', '/.netlify/functions/charmNestLibrary', { body: '{}', headers: { 'x-charm-nest-key': KEY } });
    const big = await req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: Buffer.alloc(6 * 1024 * 1024 + 10, 32), headers: { 'x-charm-nest-key': KEY } });
    const quiet = await req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: '{}', headers: { 'x-charm-nest-key': KEY, 'content-type': 'application/json' } });
    await sleep(2500);
    ok('E1 · health 200; no key 401; a wrong key 401; a function not served 404; a body past 6 MB 413 (or cut off)', h.status === 200 && nokey.status === 401 && wrong.status === 401 && other.status === 404 && (big.status === 413 || big.status === 0), { h: h.status, nokey: nokey.status, wrong: wrong.status, other: other.status, big: big.status });
    ok('E1 · the real driver loads in a worker of the image (its modules, the shared cloud) and a call without a nonce ends quietly: 202, nothing bad logged', quiet.status === 202 && !bad(c.all()).length, bad(c.all()).concat(c.all().slice(-400)));
    await c.stop();
  }

  /* E2 · production with the switch on: the cron on Netlify dispatches, the pass runs on Cloud Run, end to end */
  {
    fresh(); const c = await startCloud(); setSwitch(true, { url: c.url });
    seedDrive(); const R = seedRun('e2e02');
    const t0 = Date.now(); const cr = await cron.handler(); const cronMs = Date.now() - t0;
    const done = await settle(R);
    const u = units();
    if (process.env.E2E_VERBOSE) process.stdout.write('  E2 cloud log:\n' + c.all().split('\n').filter(l => /\[drive\]|\[cloud-run\]/.test(l)).map(l => '    ' + l.slice(0, 260)).join('\n') + '\n  rpc calls: ' + JSON.stringify(rpc.calls.byOp) + '\n');
    ok('E2 · the cron answered at once (its kick went to Cloud Run: 202)', cr && cr.statusCode === 200 && cronMs < 3000, { cr, cronMs });
    ok('E2 · the run went through every step once, in order, and ended complete', done && JSON.stringify(stepsOf(u)) === JSON.stringify(STEPS), { status: runOf(R).status, steps: stepsOf(u), lease: lease() });
    ok('E2 · every unit ran on Cloud Run (a worker of the image), none on Netlify; Netlify was never asked for a pass', allIn(u, 'cloud:charmNestDrive-background') && netDriverCalls() === 0, { fns: [...new Set(u.map(x => x.fn))], netlify: netlify.calls.map(x => x.name) });
    ok('E2 · the run is carried by the cloud; the lease ended (not running, not dispatched)', (F.doc('Charm_Nest_Run_Carrier/' + R) || { carrier: {} }).carrier.dev === 'cloud' && !busy(), { carrier: F.doc('Charm_Nest_Run_Carrier/' + R), lease: lease() });
    ok('E2 · no route fell back, no tripwire, no failure on either side', !routeWarns().length && !bad(c.all()).length && !bad(tlog.join('\n')).length, { route: routeWarns(), cloud: bad(c.all()), netlify: bad(tlog.join('\n')) });

    /* E3 · a person's press on Netlify while the pass runs on Cloud Run: the pass is asked to go again, and the next pass is dispatched and kicked FROM Cloud Run, to Cloud Run */
    await c.stop(); fresh();
    const c3 = await startCloud({ unitMs: 400 }); setSwitch(true, { url: c3.url });
    seedDrive(); const R3 = seedRun('e2e03');
    await cron.handler();
    const midway = await waitFor(() => units().length >= 2, 15000);
    const press = await lib.driveSoon('e2e press');
    const again = lease().again === true;
    const done3 = await settle(R3);
    ok('E3 · the press while a pass ran was queued on the running lease (again), not a second pass', midway && press && press.queued === true && again, { press, lease: lease() });
    ok('E3 · the pass went again: at least two passes ran, all on Cloud Run (the second kicked by the first, through the route, to the same service)', done3 && passesIn(c3) >= 2 && netDriverCalls() === 0, { passes: passesIn(c3), netlify: netDriverCalls(), status: runOf(R3).status });
    ok('E3 · every unit still ran once, in order, on Cloud Run', JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && allIn(units(), 'cloud:'), stepsOf(units()));

    /* E4 · a press with no pass running (Library driveSoon on Netlify): the pass starts on Cloud Run at once, without the cron */
    clearLog(); const before = passesIn(c3);
    const R4 = seedRun('e2e04');
    const t4 = Date.now(); const p4 = await lib.driveSoon('e2e idle press'); const pressMs = Date.now() - t4;
    const done4 = await settle(R4);
    ok('E4 · driveSoon dispatched and the kick was taken by Cloud Run within its 1.5 s race', p4 && p4.dispatched === true && pressMs < 1500, { p4, pressMs });
    ok('E4 · the new run went through every step on Cloud Run; Netlify ran no pass', done4 && JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && allIn(units(), 'cloud:') && netDriverCalls() === 0 && passesIn(c3) > before, { status: runOf(R4).status, steps: stepsOf(units()) });
    ok('E3/E4 · nothing bad logged on either side', !routeWarns().length && !bad(c3.all()).length && !bad(tlog.join('\n')).length, { route: routeWarns(), cloud: bad(c3.all()), netlify: bad(tlog.join('\n')) });
    await c3.stop();
  }

  /* E5-E8 · a service that does not take the call: the route sends it to Netlify, the pass runs there, the line never waits */
  for (const [label, mk, expectWarn] of [
    ['E5 · paused (CHARM_NEST_CLOUD_PAUSE=1: 503)', async () => { const c = await startCloud({ pause: true }); return { c, url: c.url }; }, /Cloud Run answered 503/],
    ['E6 · a wrong key on Netlify (401)', async () => { const c = await startCloud(); return { c, url: c.url, key: 'not-the-key' }; }, /Cloud Run answered 401/],
    ['E7 · the service is down (nothing listening)', async () => ({ c: null, url: `http://127.0.0.1:${await freePort()}` }), /Cloud Run not reached/],
    ['E8 · the function is not served there (404)', async () => { const c = await startCloud({ functions: 'charmNestSolve-background' }); return { c, url: c.url }; }, /Cloud Run answered 404/]
  ]) {
    fresh(); const { c, url, key } = await mk(); setSwitch(true, { url, key });
    seedDrive(); const R = seedRun('e2e' + label.slice(1, 2).padStart(2, '0'));
    const t0 = Date.now(); await cron.handler(); const cronMs = Date.now() - t0;
    const done = await settle(R);
    ok(`${label}: the route logged it and sent the pass to Netlify; the run completed there, every unit once`, done && routeWarns().some(l => expectWarn.test(l)) && JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && allIn(units(), 'netlify') && netDriverCalls() >= 1, { status: runOf(R).status, route: routeWarns(), fns: [...new Set(units().map(x => x.fn))], netlify: netDriverCalls() });
    ok(`${label}: the cron was not held up (${cronMs} ms) and Cloud Run ran no pass`, cronMs < 3000 && (!c || passesIn(c) === 0), { cronMs, passes: c && passesIn(c) });
    if (c) await c.stop();
  }

  /* E9 · a service that hangs: after 10 s the pass goes to Netlify; the same call reaching Cloud Run late runs nothing (the nonce is single-use) */
  {
    fresh(); const c = await startCloud();
    const hang = http.createServer((rq, rs) => { const ch = []; rq.on('data', x => ch.push(x)); rq.on('end', () => { setTimeout(() => { req(c.port, rq.method, rq.url, { body: Buffer.concat(ch), headers: { 'content-type': 'application/json', 'x-charm-nest-key': rq.headers['x-charm-nest-key'] } }); }, 11500); }); });
    await new Promise(r => hang.listen(0, '127.0.0.1', r));
    setSwitch(true, { url: `http://127.0.0.1:${hang.address().port}` });
    seedDrive(); const R = seedRun('e2e09');
    const t0 = Date.now(); await cron.handler(); const cronMs = Date.now() - t0;
    const done = await settle(R, 60000);
    await waitFor(() => passesIn(c) >= 1 || /not this pass|lease/.test(c.all()), 8000); await sleep(1500);
    ok('E9 · the route gave up on the hanging service at 10 s and Netlify ran the pass; the run completed', done && routeWarns().some(l => /not reached/.test(l)) && cronMs >= 9500 && cronMs < 14000 && allIn(units(), 'netlify'), { cronMs, route: routeWarns(), status: runOf(R).status });
    ok('E9 · the late copy on Cloud Run began nothing: every unit ran exactly once, none on Cloud Run', JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && !units().some(x => String(x.fn).startsWith('cloud:')), { steps: stepsOf(units()), cloud: c.all().slice(-500) });
    hang.close(); await c.stop();
  }

  /* E10 · Cloud Run stops the instance mid-pass (SIGTERM): the server lets the pass run its 9 s, then goes; the next pass takes over at the cursor once the beat is stale */
  async function recover(label, R, cut) {
    const l = lease(); await F.db.doc(LEASE).update({ beatAt: Date.now() - 6 * 60000 });   // (5 minutes on, as the cron would find it)
    const c2 = await startCloud(); setSwitch(true, { url: c2.url });
    await cron.handler();
    const done = await settle(R);
    const counts = {}; for (const s of stepsOf(units())) counts[s] = (counts[s] || 0) + 1;
    const cutSteps = cut.map(u => u.step), last = cutSteps[cutSteps.length - 1];
    ok(`${label}: after the beat went stale the cron dispatched a new pass on Cloud Run, which took over at the cursor and finished the run`, done && STEPS.every(s => counts[s] >= 1) && allIn(units(), 'cloud:'), { status: runOf(R).status, counts, was: l.state });
    ok(`${label}: no unit ran twice except the one the stop cut short (${last})`, STEPS.every(s => counts[s] === 1 || (s === last && counts[s] === 2)), counts);
    ok(`${label}: nothing bad logged by the new instance`, !bad(c2.all()).length, bad(c2.all()));
    await c2.stop();
  }
  {
    fresh(); const c = await startCloud({ unitMs: 1500 }); setSwitch(true, { url: c.url });
    seedDrive(); const R = seedRun('e2e10');
    await cron.handler();
    await waitFor(() => units().length >= 3, 20000);
    const t0 = Date.now(); c.child.kill('SIGTERM');   // (Cloud Run signals the server only; its workers are its own children)
    const ex = await Promise.race([c.exited, sleep(15000).then(() => null)]);
    const cut = units(); await sleep(1500);
    const orphans = (() => { try { return execFileSync('ps', ['-eo', 'pid,command'], { encoding: 'utf8' }).split('\n').filter(l => l.includes(stagedDir) && l.includes('worker.cjs')).length; } catch (_) { return -1; } })();
    ok('E10 · on SIGTERM the server drained (the pass kept running) and exited by itself within 10 s', !!ex && ex.code === 0 && ex.at - t0 <= 10500 && cut.length > 3, { exit: ex, ms: ex && ex.at - t0, units: cut.length });
    ok('E10 · it left no worker process behind', orphans === 0, orphans);
    ok('E10 · the cut pass left the run unfinished and its lease running, nothing written after the stop', runOf(R).status !== 'complete' && lease().state === 'running' && units().length === cut.length, { status: runOf(R).status, lease: lease().state, after: units().length - cut.length });
    servers.delete(c);
    await recover('E10', R, cut);
  }

  /* E11 · a pass past the time limit (CHARM_NEST_BACKGROUND_MS, 15 min in production): its process is stopped, as Netlify stops a function; the next pass takes over */
  {
    fresh(); const c = await startCloud({ unitMs: 1000, backgroundMs: 3500 }); setSwitch(true, { url: c.url });
    seedDrive(); const R = seedRun('e2e11');
    await cron.handler();
    const killed = await waitFor(() => /ran past 4 s/.test(c.all()), 12000);
    const cut = units(); await sleep(2500);
    ok('E11 · the pass was stopped at its limit ("ran past"); nothing ran after; the run is unfinished and the lease running', killed && units().length === cut.length && runOf(R).status !== 'complete' && lease().state === 'running', { killed, units: cut.length, after: units().length - cut.length, lease: lease().state });
    const h = await req(c.port, 'GET', '/healthz');
    ok('E11 · the server itself carried on (health 200)', h.status === 200, h);
    await c.stop();
    await recover('E11', R, cut);
  }

  /* E12 · a burst: 40 calls with forged or used nonces and the one real one, all at once: every call answered 202 at once, one pass runs */
  {
    fresh(); const c = await startCloud({ workers: 3 }); setSwitch(true, { url: c.url });
    seedDrive(); const R = seedRun('e2e12');
    const got = await Lease.dispatch(F.db, F.db.doc(LEASE), 'e2e burst', { heartbeat: true });
    const bodies = Array.from({ length: 40 }, (_, i) => ({ nonce: crypto.randomBytes(12).toString('hex') + (i % 2 ? '' : 'x') })); bodies.splice(17, 0, { nonce: got.nonce });
    const t0 = Date.now();
    const rs = await Promise.all(bodies.map(b => req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: JSON.stringify(b), headers: { 'content-type': 'application/json', 'x-charm-nest-key': KEY } })));
    const ms = Date.now() - t0;
    const done = await settle(R, 60000);
    ok(`E12 · all ${rs.length} calls were answered 202 within ${ms} ms`, rs.every(r => r.status === 202) && ms < 3000, { statuses: [...new Set(rs.map(r => r.status))], ms });
    ok('E12 · exactly one pass did the run (every unit once, on Cloud Run); the rest found it was not their turn', done && JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && allIn(units(), 'cloud:'), { status: runOf(R).status, steps: stepsOf(units()) });
    ok('E12 · the server kept to its 3 processes (later calls waited for one) and stayed healthy', /waits for a free process/.test(c.all()) && (await req(c.port, 'GET', '/healthz')).status === 200 && !bad(c.all()).length, bad(c.all()));
    await c.stop();
  }

  /* E13 · phase 2: the world build on Cloud Run (the Netlify cron dispatches it, the route sends it, the build runs beside the database) */
  {
    const FNS = 'charmNestDrive-background,charmNestWorld-background';
    const runWorld = async on => {
      fresh(); let c = null;
      if (on) { c = await startCloud({ functions: FNS, fns: FNS }); setSwitch(true, { url: c.url, fns: FNS }); } else setSwitch(false);
      const r = await worldCron.handler();
      await waitFor(() => { const l = F.doc('Charm_World/lease') || {}; return l.state === 'done' || l.state === 'failed'; }, 60000);
      await waitFor(() => !netlify.inflight.size, 10000);
      const l = F.doc('Charm_World/lease') || {}, docs = [...F.store.keys()].filter(k => k.startsWith('Charm_World/') && k !== 'Charm_World/lease').sort();
      return { c, r, l, docs, net: netlify.calls.filter(x => x.name === 'charmNestWorld-background').length, logs: c ? c.all() : tlog.join('\n') };
    };
    const off = await runWorld(false), on = await runWorld(true);
    if (process.env.E2E_VERBOSE) process.stdout.write('  world on Netlify: ' + JSON.stringify({ result: off.l.result, docs: off.docs }).slice(0, 700) + '\n  world on Cloud Run: ' + JSON.stringify({ result: on.l.result, docs: on.docs }).slice(0, 700) + '\n');
    ok('E13 · on Netlify (as today) the world build ran and its lease ended', off.l.state === 'done' && off.net === 1, { state: off.l.state, error: off.l.error, net: off.net });
    ok('E13 · on Cloud Run the world build ran there, never on Netlify, and its lease ended "done"', on.l.state === 'done' && on.net === 0 && /\[world\] built/.test(on.logs), { state: on.l.state, error: on.l.error, net: on.net, logs: on.logs.slice(-600) });
    ok('E13 · it wrote the same world documents as the build on Netlify', JSON.stringify(on.docs) === JSON.stringify(off.docs), { netlify: off.docs, cloud: on.docs });
    ok('E13 · nothing bad logged on Cloud Run (Etsy is never reached: its calls are stubs that throw, as the world tests use)', !bad(on.logs).filter(l => !/TRIPWIRE etsy/.test(l)).length, bad(on.logs));
    if (on.c) await on.c.stop();
  }

  /* E14 · the driver's quick requests (a press's command, an engraving approval, a gap fill) arrive on Cloud Run with their bodies intact and run there */
  {
    fresh(); const c = await startCloud();
    const R = seedRun('e2e14');
    const send = b => req(c.port, 'POST', '/.netlify/functions/charmNestDrive-background', { body: JSON.stringify(b), headers: { 'content-type': 'application/json', 'x-charm-nest-key': KEY } });
    const a = await send({ cmd: 'c1', runId: R, key: 'k1' }), b = await send({ engrave: 'task-1', key: 'k2' }), d = await send({ fill: 'sheet-1', runId: R, key: 'k3' });
    await waitFor(() => /\[cmd now\]/.test(c.all()) && /\[engrave now\]/.test(c.all()) && /\[fill now\]/.test(c.all()), 15000);
    ok('E14 · CMDFAST, APPROVENOW and GAPFILL calls were taken (202) and each ran its unit on Cloud Run against the shared cloud', [a, b, d].every(r => r.status === 202) && /\[cmd now\]/.test(c.all()) && /\[engrave now\]/.test(c.all()) && /\[fill now\]/.test(c.all()), c.all().split('\n').filter(l => /now\]/.test(l)).slice(0, 6));
    ok('E14 · nothing bad logged', !bad(c.all()).length, bad(c.all()));
    await c.stop();
  }

  /* E15 · phase 3 entries load and answer on the image: the sheet writer, the solver (a job and a slot), and the library answering synchronously */
  {
    fresh(); const R = seedRun('e2e15');
    const c = await startCloud({ functions: 'charmNestSheet-background,charmNestSolve-background,charmNestLibrary', fns: 'charmNestSheet-background,charmNestSolve-background' });
    const H = { 'content-type': 'application/json', 'x-charm-nest-key': KEY };
    const s1 = await req(c.port, 'POST', '/.netlify/functions/charmNestSheet-background', { body: JSON.stringify({ sheetId: 'sheet-x', nonce: 'abc123' }), headers: H });
    const s2 = await req(c.port, 'POST', '/.netlify/functions/charmNestSolve-background', { body: JSON.stringify({ nonce: 'n1', jobId: 'job-x', slot: 0 }), headers: H });
    const s3 = await req(c.port, 'POST', '/.netlify/functions/charmNestSolve-background', { body: JSON.stringify({ id: 'bad' }), headers: H });
    const body = JSON.stringify({ op: 'runGet', runId: R });
    const viaCloud = await req(c.port, 'POST', '/.netlify/functions/charmNestLibrary', { body, headers: Object.assign({ 'x-edit-passcode': 'test-pass' }, H) });
    const local = await lib.handler({ httpMethod: 'POST', headers: { 'x-edit-passcode': 'test-pass', 'content-type': 'application/json' }, body });
    const nopass = await req(c.port, 'POST', '/.netlify/functions/charmNestLibrary', { body, headers: H });
    await sleep(3000);
    if (process.env.E2E_VERBOSE) process.stdout.write('  runGet via Cloud Run: ' + viaCloud.status + ' ' + viaCloud.body.slice(0, 300) + '\n  runGet on Netlify:    ' + local.statusCode + ' ' + String(local.body).slice(0, 300) + '\n  without passcode: ' + nopass.status + ' ' + nopass.body.slice(0, 120) + '\n');
    const strip = t => { try { const o = JSON.parse(t); delete o.serverNow; delete o.now; return JSON.stringify(o); } catch (_) { return t; } };
    ok('E15 · the sheet writer and the solver (job and slot) were taken (202) and ended quietly without their lease or job', s1.status === 202 && s2.status === 202 && s3.status === 202 && !bad(c.all()).length, { s1: s1.status, s2: s2.status, s3: s3.status, bad: bad(c.all()), tail: c.all().slice(-500) });
    ok('E15 · the library answers through Cloud Run as it does on Netlify (same status and body for runGet; a call without the passcode refused the same way)', viaCloud.status === local.statusCode && strip(viaCloud.body) === strip(local.body) && nopass.status >= 400, { cloud: [viaCloud.status, viaCloud.body.slice(0, 300)], netlify: [local.statusCode, String(local.body).slice(0, 300)], nopass: nopass.status });
    await c.stop();
  }

  /* E16 · production as deployed today: the switch is off, so every kick goes to Netlify and a running Cloud Run service is never called */
  {
    fresh(); const c = await startCloud(); setSwitch(false);
    seedDrive(); const R = seedRun('e2e16');
    await cron.handler(); const done = await settle(R);
    ok('E16 · with the switch off the pass ran on Netlify, every unit once; Cloud Run ran nothing; no route message', done && JSON.stringify(stepsOf(units())) === JSON.stringify(STEPS) && allIn(units(), 'netlify') && passesIn(c) === 0 && !routeWarns().length, { status: runOf(R).status, passes: passesIn(c), route: routeWarns() });
    await c.stop();
  }

  ok('all: no Etsy address, Etsy function or outside address was reached by the Netlify side', !tlog.some(l => /E2E TRIPWIRE (netlify|global)/.test(l)) && F.net.other.length === 0, tlog.filter(l => /TRIPWIRE/.test(l)).slice(0, 5));
})().catch(e => { ok('the e2e run itself', false, (e && e.stack) || String(e)); }).finally(async () => {
  for (const s of [...servers]) await s.stop();
  try { fs.rmSync(stagedDir, { recursive: true, force: true }); } catch (_) { /* tmp */ }
  process.stdout.write(`\n${passed} passed, ${failed} failed\n`);
  if (failed) process.stdout.write('--- netlify-side log tail ---\n' + tlog.slice(-40).join('\n') + '\n');
  process.exit(failed ? 1 : 0);
});
