// CLOUDRUN (8 Dec 2026): the charm-nest functions on Cloud Run (cloud-run/charm-nest/) and the switch that sends them there (_charmNestCloudRoute.js).
//   1. the route: Netlify by default and whenever the switch is incomplete; the service when switched; Netlify again when the service does not take a call.
//   2. the server, run for real on a free port against fixture functions: the key, the list, Netlify's event and answer, 202-then-run for a background
//      function, one warm process per run (module state kept), a run past its time stopped and the pool still serving, a failure answered 502, pause 503.
//   3. the real charmNestDrive-background.js served the same way, from the repository and from the directory stage.cjs lays out.
//   4. static: the image's packages and the secrets list cover what the served functions require and read.
//   node tests/charm-nest/cloud-run-adapter.cjs
'use strict';
const fs = require('fs'), os = require('os'), path = require('path'), http = require('http'), Module = require('module'), { spawn, execFileSync } = require('child_process');
const root = path.join(__dirname, '../..'), fnDir = path.join(root, 'netlify/functions'), serverJs = path.join(root, 'cloud-run/charm-nest/server.cjs');
let failed = 0; const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + JSON.stringify(detail))); if (!cond) failed++; };
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ── 1. the route ── */
const calls = []; let answer = () => ({ status: 202 });
const realLoad = Module._load;
Module._load = function (req, ...rest) { if (req === 'node-fetch') return async (url, init) => { calls.push({ url, init }); const a = answer(url, init); if (a instanceof Error) throw a; return a; }; return realLoad.call(this, req, ...rest); };
const Route = require(path.join(fnDir, '_charmNestCloudRoute.js'));
const ENV_KEYS = ['URL', 'DEPLOY_PRIME_URL', 'CHARM_NEST_CLOUD_URL', 'CHARM_NEST_CLOUD_KEY', 'CHARM_NEST_CLOUD_FNS'], saved = {};
for (const k of ENV_KEYS) { saved[k] = process.env[k]; delete process.env[k]; }
const setEnv = o => { for (const k of ENV_KEYS) delete process.env[k]; Object.assign(process.env, o); };

async function routeTests() {
  setEnv({ URL: 'https://site.example/' }); calls.length = 0;
  let r = await Route.post('charmNestDrive-background', { nonce: 'n1' });
  ok('route: no switch → the Netlify function, as before', calls.length === 1 && calls[0].url === 'https://site.example/.netlify/functions/charmNestDrive-background' && !calls[0].init.headers['x-charm-nest-key'] && calls[0].init.body === '{"nonce":"n1"}' && r.status === 202, calls);
  setEnv({}); calls.length = 0; await Route.post('charmNestDrive-background', {});
  ok('route: no URL at all → goldenspike.app, as before', calls[0].url === 'https://goldenspike.app/.netlify/functions/charmNestDrive-background', calls[0].url);

  const SW = { URL: 'https://site.example', CHARM_NEST_CLOUD_URL: 'https://run.example/', CHARM_NEST_CLOUD_KEY: 'k1', CHARM_NEST_CLOUD_FNS: 'charmNestDrive-background, charmNestSheet-background' };
  setEnv(SW); calls.length = 0; answer = () => ({ status: 202 });
  r = await Route.post('charmNestDrive-background', { nonce: 'n2' }, { headers: { 'X-Extra': 'x' } });
  ok('route: switched → the service, with the key and the caller\'s headers, and nothing to Netlify', calls.length === 1 && calls[0].url === 'https://run.example/.netlify/functions/charmNestDrive-background' && calls[0].init.headers['x-charm-nest-key'] === 'k1' && calls[0].init.headers['X-Extra'] === 'x' && r.status === 202, calls);
  ok('route: inCloud follows the list', Route.inCloud('charmNestSheet-background') && !Route.inCloud('charmNestWorld-background'));
  calls.length = 0; await Route.post('charmNestWorld-background', { nonce: 'w' });
  ok('route: a function not on the list → Netlify', calls.length === 1 && calls[0].url.startsWith('https://site.example/'), calls.map(c => c.url));
  for (const status of [401, 404, 429, 500, 503]) {
    calls.length = 0; answer = url => (url.startsWith('https://run.example') ? { status } : { status: 202 });
    r = await Route.post('charmNestDrive-background', { nonce: 'n3' });
    ok(`route: the service answers ${status} → sent to Netlify instead, without the key`, calls.length === 2 && calls[1].url.startsWith('https://site.example/') && !calls[1].init.headers['x-charm-nest-key'] && r.status === 202, calls.map(c => c.url));
  }
  calls.length = 0; answer = url => (url.startsWith('https://run.example') ? new Error('ECONNREFUSED') : { status: 202 });
  r = await Route.post('charmNestDrive-background', { nonce: 'n4' });
  ok('route: the service not reached → sent to Netlify instead', calls.length === 2 && r.status === 202 && calls[0].init.timeout === Route.TRY_CLOUD_MS);
  calls.length = 0; answer = url => (url.startsWith('https://run.example') ? { status: 400 } : { status: 202 });
  r = await Route.post('charmNestDrive-background', { bad: 1 });
  ok('route: a 400 is the request\'s own fault → returned, not sent twice', calls.length === 1 && r.status === 400);
  for (const missing of ['CHARM_NEST_CLOUD_URL', 'CHARM_NEST_CLOUD_KEY', 'CHARM_NEST_CLOUD_FNS']) {
    const e = Object.assign({}, SW); delete e[missing]; setEnv(e); calls.length = 0; answer = () => ({ status: 202 });
    await Route.post('charmNestDrive-background', {});
    ok(`route: without ${missing} the switch is off → Netlify`, calls.length === 1 && calls[0].url.startsWith('https://site.example/'));
  }
  calls.length = 0; setEnv({ URL: 'https://site.example' }); answer = () => new Error('down');
  let threw = false; try { await Route.post('charmNestDrive-background', {}); } catch (_) { threw = true; }
  ok('route: Netlify failing rejects as fetch did (callers keep their own catch and time limit)', threw);
  setEnv({}); for (const k of ENV_KEYS) if (saved[k] !== undefined) process.env[k] = saved[k];
}

/* ── 2. the server against fixture functions ── */
const fx = fs.mkdtempSync(path.join(os.tmpdir(), 'cn-run-fx-'));
const FIX = {
  'echo.js': `exports.handler = async (event, context) => ({ statusCode: 201, headers: { 'Content-Type': 'application/json', 'X-Fn': 'echo' }, body: JSON.stringify({ method: event.httpMethod, path: event.path, body: event.body, b64: event.isBase64Encoded, q: event.queryStringParameters, hasKey: 'x-charm-nest-key' in event.headers, ua: event.headers['user-agent'], fn: process.env.FUNCTION_NAME, left: context.getRemainingTimeInMillis() }) });`,
  'state.js': `let n = 0; exports.handler = async () => ({ statusCode: 200, body: JSON.stringify({ n: ++n, pid: process.pid }) });`,
  'slow-background.js': `const fs = require('fs'); exports.handler = async event => { await new Promise(r => setTimeout(r, 300)); fs.writeFileSync(${JSON.stringify(fx)} + '/mark-' + JSON.parse(event.body).id, event.body); return { statusCode: 200 }; };`,
  'hang-background.js': `exports.handler = () => new Promise(() => {});`,
  'boom.js': `exports.handler = async () => { throw new Error('boom'); };`,
  'cb.js': `exports.handler = (event, context, callback) => { setTimeout(() => callback(null, { statusCode: 200, body: 'called back' }), 10); };`,
  'bin.js': `exports.handler = async () => ({ statusCode: 200, headers: { 'Content-Type': 'image/png' }, body: Buffer.from([1, 2, 3]).toString('base64'), isBase64Encoded: true });`
};
for (const [f, src] of Object.entries(FIX)) fs.writeFileSync(path.join(fx, f), src);

function freePort() { return new Promise(res => { const s = http.createServer(); s.listen(0, () => { const p = s.address().port; s.close(() => res(p)); }); }); }
async function startServer(extraEnv, cwdServer = serverJs) {
  const port = await freePort(), logs = { out: '', err: '' };
  const child = spawn(process.execPath, [cwdServer], { env: Object.assign({}, process.env, { PORT: String(port), CHARM_NEST_CLOUD_KEY: 'sekret' }, extraEnv), stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.on('data', d => { logs.out += d; }); child.stderr.on('data', d => { logs.err += d; });
  for (let i = 0; i < 100 && !/listening on/.test(logs.out); i++) { if (child.exitCode !== null) break; await sleep(50); }
  return { port, child, logs, stop: () => new Promise(r => { if (child.exitCode !== null) return r(); child.once('exit', r); child.kill('SIGTERM'); }) };
}
function req(port, method, p, { headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    const t0 = Date.now(), r = http.request({ host: '127.0.0.1', port, method, path: p, headers }, res => { const chunks = []; res.on('data', c => chunks.push(c)); res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks), ms: Date.now() - t0 })); });
    r.on('error', reject); if (body !== undefined) r.write(body); r.end();
  });
}
const KEY = { 'x-charm-nest-key': 'sekret' };

async function serverTests() {
  const s = await startServer({ CHARM_NEST_FN_DIR: fx, CHARM_NEST_FUNCTIONS: 'echo,state,slow-background,hang-background,boom,cb,bin', CHARM_NEST_WORKERS: '2', CHARM_NEST_BACKGROUND_MS: '1500' });
  try {
    ok('server: starts and says what it serves', /listening on \d+; functions: echo,/.test(s.logs.out), s.logs);
    let r = await req(s.port, 'GET', '/healthz');
    ok('server: /healthz answers ok without the key', r.status === 200 && String(r.body) === 'ok');
    r = await req(s.port, 'POST', '/.netlify/functions/echo', { body: '{}' });
    ok('server: no key → 401', r.status === 401);
    r = await req(s.port, 'POST', '/.netlify/functions/echo', { headers: { 'x-charm-nest-key': 'sekreT' }, body: '{}' });
    ok('server: a wrong key → 401', r.status === 401);
    r = await req(s.port, 'POST', '/.netlify/functions/charmNestLibrary', { headers: KEY, body: '{}' });
    ok('server: a function not listed → 404', r.status === 404);
    r = await req(s.port, 'POST', '/.netlify/functions/../etc', { headers: KEY });
    ok('server: a path that is not a function name → 404', r.status === 404);
    r = await req(s.port, 'POST', '/.netlify/functions/echo?a=1&b=two', { headers: Object.assign({ 'Content-Type': 'application/json', 'User-Agent': 't/1' }, KEY), body: '{"x":1}' });
    const e = JSON.parse(String(r.body || '{}'));
    ok('server: Netlify\'s event in (method, path, body, query, headers without the key)', r.status === 201 && e.method === 'POST' && e.path === '/.netlify/functions/echo' && e.body === '{"x":1}' && e.b64 === false && e.q.a === '1' && e.q.b === 'two' && e.hasKey === false && e.ua === 't/1', e);
    ok('server: Netlify\'s answer out (status, headers), named gcp-<fn> for the read meter, with a deadline', r.headers['x-fn'] === 'echo' && /json/.test(r.headers['content-type']) && e.fn === 'gcp-echo' && e.left > 20000 && e.left <= 26000, { h: r.headers, e });
    r = await req(s.port, 'POST', '/.netlify/functions/echo', { headers: KEY, body: '{"no":"type"}' });
    ok('server: a body with no content type that reads as text arrives as text', JSON.parse(String(r.body)).b64 === false && JSON.parse(String(r.body)).body === '{"no":"type"}');
    r = await req(s.port, 'POST', '/.netlify/functions/echo', { headers: Object.assign({ 'Content-Type': 'application/octet-stream' }, KEY), body: Buffer.from([0, 255]) });
    ok('server: a binary body arrives base64, as on Netlify', JSON.parse(String(r.body)).b64 === true && JSON.parse(String(r.body)).body === Buffer.from([0, 255]).toString('base64'));
    const a = JSON.parse(String((await req(s.port, 'GET', '/.netlify/functions/state', { headers: KEY })).body)), b = JSON.parse(String((await req(s.port, 'GET', '/.netlify/functions/state', { headers: KEY })).body));
    ok('server: the process stays warm between runs (module state kept, as in a warm Lambda)', a.pid === b.pid && a.n === 1 && b.n === 2, { a, b });
    r = await req(s.port, 'POST', '/.netlify/functions/cb', { headers: KEY });
    ok('server: a callback-style handler is served', r.status === 200 && String(r.body) === 'called back');
    r = await req(s.port, 'GET', '/.netlify/functions/bin', { headers: KEY });
    ok('server: a base64 answer is sent as bytes', r.status === 200 && Buffer.compare(r.body, Buffer.from([1, 2, 3])) === 0);
    r = await req(s.port, 'POST', '/.netlify/functions/boom', { headers: KEY });
    ok('server: a function that throws → 502', r.status === 502);
    const r1 = req(s.port, 'POST', '/.netlify/functions/slow-background', { headers: KEY, body: '{"id":"one"}' }), r2 = req(s.port, 'POST', '/.netlify/functions/slow-background', { headers: KEY, body: '{"id":"two"}' });
    const [x1, x2] = await Promise.all([r1, r2]);
    ok('server: a background function is answered 202 at once, before it runs', x1.status === 202 && x2.status === 202 && x1.ms < 250 && x2.ms < 250 && !fs.existsSync(path.join(fx, 'mark-one')), { ms: [x1.ms, x2.ms] });
    await sleep(900);
    ok('server: …and then runs to its end (two at once, a process each)', fs.existsSync(path.join(fx, 'mark-one')) && fs.existsSync(path.join(fx, 'mark-two')));
    r = await req(s.port, 'POST', '/.netlify/functions/hang-background', { headers: KEY, body: '{}' });
    ok('server: a background run that never ends is answered 202', r.status === 202);
    await sleep(2000);
    ok('server: …and its process is stopped at its time limit, as Lambda does', /hang-background ran past 2 s: its process is stopped/.test(s.logs.err), s.logs.err.slice(-400));
    r = await req(s.port, 'POST', '/.netlify/functions/echo', { headers: KEY, body: '{}' });
    ok('server: the pool still serves after a stopped run', r.status === 201);
  } finally { await s.stop(); }

  const p = await startServer({ CHARM_NEST_FN_DIR: fx, CHARM_NEST_FUNCTIONS: 'echo', CHARM_NEST_CLOUD_PAUSE: '1' });
  try {
    const r = await req(p.port, 'POST', '/.netlify/functions/echo', { headers: KEY, body: '{}' }), h = await req(p.port, 'GET', '/healthz');
    ok('server: paused → every function 503 (callers go to Netlify), health still ok', r.status === 503 && h.status === 200);
  } finally { await p.stop(); }

  const n = await startServer({ CHARM_NEST_FN_DIR: fx, CHARM_NEST_FUNCTIONS: 'echo', CHARM_NEST_CLOUD_KEY: '' });
  await sleep(300);
  ok('server: refuses to start without a key (every function would be open)', n.child.exitCode === 1 && /refusing to start/.test(n.logs.err), { code: n.child.exitCode, err: n.logs.err });
  await n.stop();
}

/* ── 3. the real driver entry, from the repository and from the staged directory ── */
async function realTests() {
  for (const [label, dir, server] of [['repository', fnDir, serverJs]].concat(stagedDir ? [['staged directory', path.join(stagedDir, 'netlify/functions'), path.join(stagedDir, 'cloud-run/charm-nest/server.cjs')]] : [])) {
    const s = await startServer({ CHARM_NEST_FN_DIR: dir, CHARM_NEST_FUNCTIONS: 'charmNestDrive-background', FIREBASE_PRIVATE_KEY: '' }, server);
    try {
      const r = await req(s.port, 'POST', '/.netlify/functions/charmNestDrive-background', { headers: Object.assign({ 'Content-Type': 'application/json' }, KEY), body: '{}' });
      await sleep(1500);
      ok(`real (${label}): charmNestDrive-background is served: 202, and a call without a pass's nonce ends quietly, as on Netlify`, r.status === 202 && !/ended badly|failed/.test(s.logs.err), s.logs.err.slice(-600));
    } finally { await s.stop(); }
  }
}

/* ── 4. static: packages and secrets ── */
function graph(entries) {
  const seen = new Set(), pkgs = new Set(), envs = new Set(), builtin = new Set(Module.builtinModules);
  const walk = f => { if (seen.has(f)) return; seen.add(f); let t; try { t = fs.readFileSync(f, 'utf8'); } catch (_) { return; }
    for (const m of t.matchAll(/process\.env\.([A-Z_][A-Z0-9_]*)/g)) envs.add(m[1]);
    for (const m of t.matchAll(/require\(\s*["'`]([^"'`$]+)["'`]\s*\)/g)) { const s = m[1];
      if (s.startsWith('.')) { const p = path.resolve(path.dirname(f), s); const c = [p, p + '.js', p + '.cjs', path.join(p, 'index.js')].find(x => fs.existsSync(x) && fs.statSync(x).isFile()); if (c) walk(c); }
      else { const n = s.replace(/^node:/, ''); const top = n.startsWith('@') ? n.split('/').slice(0, 2).join('/') : n.split('/')[0]; if (!builtin.has(top) && /^(@[a-z0-9][\w.-]*\/)?[a-z0-9][\w.-]*$/.test(top)) pkgs.add(top); } } };   // (a package name, not a placeholder in a comment)
  for (const e of entries) walk(path.join(fnDir, e + '.js'));
  return { pkgs, envs };
}
function staticTests() {
  const SERVED = ['charmNestDrive-background', 'charmNestDriveCron', 'charmNestSheet-background', 'charmNestSolve-background', 'charmNestWorld-background', 'charmNestWorldCron', 'charmNestLibrary'];
  const { pkgs, envs } = graph(SERVED), { PACKAGES } = require(path.join(root, 'cloud-run/charm-nest/stage.cjs'));
  const missingPkgs = [...pkgs].filter(p => !PACKAGES.includes(p));
  ok(`static: the image's package.json (stage.cjs) has every package the served functions require (${[...pkgs].sort().join(', ')})`, !missingPkgs.length, missingPkgs);
  const common = fs.readFileSync(path.join(root, 'cloud-run/charm-nest/common.sh'), 'utf8');
  const listed = new Set((common.match(/(REQUIRED|OPTIONAL)_SECRETS=\(([^)]*)\)/g) || []).flatMap(s => s.replace(/^[A-Z_]+=\(|\)$/g, '').split(/\s+/)).filter(Boolean));
  const NOT_SECRETS = new Set(['AWS_LAMBDA_FUNCTION_NAME', 'NETLIFY', 'K_SERVICE', 'LAMBDA_TASK_ROOT', 'URL', 'DEPLOY_PRIME_URL', 'CONTEXT', 'CORS_SET', 'FUNCTION_NAME', 'CN_TEST_SEED_RUNS', 'CHARM_NEST_CLOUD_URL', 'CHARM_NEST_CLOUD_FNS']);
  const missingEnv = [...envs].filter(n => !listed.has(n) && !NOT_SECRETS.has(n));
  ok('static: common.sh lists every environment value the served functions read (or it is set by Cloud Run / deploy.sh)', !missingEnv.length, missingEnv);
  const route = fs.readFileSync(path.join(fnDir, '_charmNestCloudRoute.js'), 'utf8'), manifest = require(path.join(root, 'scripts/netlify-function-entries.json'));
  ok('static: the route module is classified for the Netlify build', manifest.modules.includes('_charmNestCloudRoute.js') && /module\.exports/.test(route));
  const direct = [];
  for (const f of fs.readdirSync(fnDir).filter(f => f.endsWith('.js'))) { const t = fs.readFileSync(path.join(fnDir, f), 'utf8'); if (/fetch\([^)]*\/\.netlify\/functions\/charmNest(Drive|Sheet|Solve|World)-background/.test(t)) direct.push(f); }
  ok('static: nothing posts to the driver, sheet writer, solver or world build except through the route', !direct.length, direct);
  const { KEEP, NEVER } = require(path.join(root, 'cloud-run/charm-nest/stage.cjs'));
  ok('static: stage.cjs never copies a secret', NEVER('netlify/functions/secrets/sa.json') && NEVER('Goku_PrivateKey.json') && NEVER('netlify/functions/.env') && !NEVER('netlify/functions/_charmNestDrive.js') && KEEP('charm-nest-pair.js') && !KEEP('assets/x.png') && KEEP('vendor/hb.wasm'));
}

let stagedDir = null;
(async () => {
  await routeTests();
  await serverTests();
  try { stagedDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cn-run-stage-')); execFileSync(process.execPath, [path.join(root, 'cloud-run/charm-nest/stage.cjs'), stagedDir], { stdio: 'pipe' }); }
  catch (e) { ok('stage: stage.cjs lays out the image directory', false, String(e.stderr || e.message).slice(0, 300)); stagedDir = null; }
  if (stagedDir) {
    const pkg = JSON.parse(fs.readFileSync(path.join(stagedDir, 'package.json'), 'utf8'));
    ok('stage: the image directory has the server, the Dockerfile, the functions and the shared root modules, and a slim package.json', ['Dockerfile', 'cloud-run/charm-nest/server.cjs', 'cloud-run/charm-nest/worker.cjs', 'netlify/functions/charmNestDrive-background.js', 'netlify/functions/_charmNestCloudRoute.js', 'charm-nest-pool-make.js', 'lib/qrcode.min.js'].every(f => fs.existsSync(path.join(stagedDir, f))) && pkg.dependencies['firebase-admin'] && !pkg.dependencies.sharp, Object.keys(pkg.dependencies));
  }
  await realTests();
  staticTests();
  fs.rmSync(fx, { recursive: true, force: true }); if (stagedDir) fs.rmSync(stagedDir, { recursive: true, force: true });
  console.log(failed ? `\n${failed} FAILED` : '\nall passed');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
