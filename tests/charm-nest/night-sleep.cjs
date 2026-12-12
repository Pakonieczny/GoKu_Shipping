// NIGHTSLEEP (Paul, 11 Dec 2026: "at night time we don't have to do much … the absolute minimum just to keep the system primed and ready and then at 6:30 am everything would
// return to typical usage"), offline. From 9 PM to 6:15 AM (Toronto) the cloud driver sleeps: its routine pass waits an hour, nothing routine wakes it between (a pass's "again",
// a world build's or a task's driveSoon, a nest's kickDriver), the sheet writers' look is hourly, and the world is built once an hour. A person's press is answered at once and
// keeps the driver awake for 30 minutes. The real tick, library, lease, nest kick, background pass and world cron run against the in-memory cloud of _cloudFakes.cjs with a fake
// clock: no network, nothing real.
//   node tests/charm-nest/night-sleep.cjs
'use strict';
process.env.EDIT_PASSCODE = 'test-pass';
const T0 = Date.UTC(2026, 11, 11, 7, 0, 0);   // (2 AM in Toronto)
const F = require('./_cloudFakes.cjs')({ now: T0 });
let failed = 0;
const ok = (name, cond, detail) => { console.log((cond ? 'OK   ' : 'FAIL ') + name + (cond || detail === undefined ? '' : ' :: ' + (typeof detail === 'string' ? detail : JSON.stringify(detail)).slice(0, 900))); if (!cond) failed++; };
const lib = F.load('charmNestLibrary.js'), Drive = F.load('_charmNestDrive.js'), Lease = F.load('_charmNestLease.js'), Nest = F.load('_charmNestNest.js');
const bg = F.load('charmNestDrive-background.js'), worldCron = F.load('charmNestWorldCron.js');
const LEASE = 'Charm_Nest_Drive/lease', MIN = 60000;
const leaseRef = () => F.db.collection('Charm_Nest_Drive').doc('lease');
function setDrive(mode) { F.seed('Charm_Nest_Open/drive', { mode, runMode: 'auto', cloudSteps: Drive.RUN_STEPS.slice() }); lib._driveForget(); }
function seedRun(id) {
  F.seed('Charm_Nest_Runs/' + id, { runId: id, status: 'running', step: 'pull', mode: 'auto', day: '2026-12-11', sheets: {}, holds: {}, errors: [], orders: [] });
  F.seed('Charm_Nest_Open/run', { runId: id, at: Date.now() });
  F.seed('Charm_Nest_Run_Carrier/' + id, { runId: id, carrier: { dev: 'cloud', by: 'Cloud', at: Date.now(), since: Date.now() } });
}
const endedLease = (ago, extra) => F.seed(LEASE, Object.assign({ nonce: 'n-old', state: 'done', at: Date.now() - ago, startedAt: Date.now() - ago, endedAt: Date.now() - ago + 1000, again: false, heartbeat: true }, extra || {}));
const tick = async () => { const nonces = []; const t = await Drive.tick({ db: F.db, kick: n => nonces.push(n) }); return { t, nonces }; };
const bgKicks = () => F.net.kicks.filter(k => k.name === 'charmNestDrive-background').length;
const fresh = () => { F.reset(); F.net.kicks.length = 0; F.clock.set(T0); };
const at = (y, mo, d, h, mi) => Date.UTC(y, mo, d, h, mi);   // (UTC: Toronto is UTC-5 in December, UTC-4 in July)

(async () => {
  /* ═══ A · the window: 7 PM (NIGHT7PM, 11 Dec 2026; it was 9 PM) to 6:15 AM in Toronto, standard and daylight time alike ═══ */
  {
    const cases = [[at(2026, 11, 11, 23, 59), false, '6:59 PM'], [at(2026, 11, 12, 0, 0), true, '7:00 PM'], [at(2026, 11, 11, 1, 59), true, '8:59 PM'], [at(2026, 11, 11, 2, 0), true, '9:00 PM'], [at(2026, 6, 11, 22, 59), false, '6:59 PM in July'], [at(2026, 6, 11, 23, 0), true, '7:00 PM in July'], [at(2026, 11, 11, 7, 0), true, '2:00 AM'], [at(2026, 11, 11, 11, 14), true, '6:14 AM'],
      [at(2026, 11, 11, 11, 15), false, '6:15 AM'], [at(2026, 11, 11, 11, 30), false, '6:30 AM'], [at(2026, 11, 11, 17, 0), false, 'noon'], [at(2026, 6, 11, 10, 14), true, '6:14 AM in July'], [at(2026, 6, 11, 10, 15), false, '6:15 AM in July']];
    const bad = cases.filter(([t, want]) => Drive.nightAt(t) !== want).map(c => c[2]);
    ok('A · night is 7:00 PM to 6:14 AM, day from 6:15 AM (EST and EDT)', !bad.length, bad);
    const was = process.env.CN_NIGHT;
    delete process.env.CN_NIGHT; ok('A · offline with no CN_NIGHT: never night (a test runs the same at any hour)', Drive.nightNow(at(2026, 11, 11, 7, 0)) === false);
    process.env.CN_NIGHT = 'off'; ok('A · CN_NIGHT=off: never night', Drive.nightNow(at(2026, 11, 11, 7, 0)) === false);
    process.env.CN_NIGHT = 'on'; ok('A · CN_NIGHT=on: night', Drive.nightNow(at(2026, 11, 11, 17, 0)) === true);
    if (was == null) delete process.env.CN_NIGHT; else process.env.CN_NIGHT = was;
  }
  process.env.CN_NIGHT = 'on';

  /* ═══ B · the lease: skipIf writes nothing and gives no nonce; person keeps personAt ═══ */
  {
    fresh(); endedLease(5 * MIN);
    const before = JSON.stringify(F.doc(LEASE));
    const r = await Lease.dispatch(F.db, leaseRef(), 'again', { heartbeat: true, skipIf: Drive.sleeping });
    ok('B · a routine dispatch while the driver sleeps: skipped, no nonce, the lease untouched', r && r.skipped && !r.nonce && JSON.stringify(F.doc(LEASE)) === before, { r, lease: F.doc(LEASE) });
    const p = await Lease.dispatch(F.db, leaseRef(), 'soon:runControl', { heartbeat: true, person: true });
    ok('B · a person\'s dispatch: a nonce, and personAt on the lease', p && p.nonce && F.doc(LEASE).personAt === Date.now(), { p, lease: F.doc(LEASE) });
    const q = await Lease.dispatch(F.db, leaseRef(), 'again', { heartbeat: true, skipIf: Drive.sleeping });
    ok('B · right after a press the driver is awake: the routine dispatch is queued as by day', q && q.queued && F.doc(LEASE).again === true, { q, lease: F.doc(LEASE) });
    const plain = await Lease.dispatch(F.db, F.db.collection('Charm_Test').doc('lease'), 'x', {});
    ok('B · a dispatch with neither option is as before (a nonce, no personAt)', plain && plain.nonce && !('personAt' in F.doc('Charm_Test/lease')), F.doc('Charm_Test/lease'));
  }

  /* ═══ C · the tick: a running run waits an hour at night; a press, a request or a person's recent press start a pass at once ═══ */
  {
    fresh(); setDrive('on'); const R = 'run-2026-12-11-night'; seedRun(R); endedLease(10 * MIN);
    let { t, nonces } = await tick();
    ok('C · night, the run running, the last pass 10 min ago: no pass (out.night)', t.night === true && !nonces.length && t.why.includes('running'), t);
    ok('C · the minute\'s look still keeps the cloud\'s carrier alive', t.kept === true, t);
    F.clock.advance(45 * MIN); ({ t, nonces } = await tick());
    ok('C · 55 min after the last pass: still none', t.night === true && !nonces.length, t);
    F.clock.advance(6 * MIN); ({ t, nonces } = await tick());
    ok('C · an hour after the last pass: the hour\'s pass starts', t.dispatched === true && nonces.length === 1 && !t.night, t);

    fresh(); setDrive('on'); seedRun(R); endedLease(10 * MIN, { again: true, againBy: 'cron' });
    ({ t, nonces } = await tick());
    ok('C · "asked again" by the cron alone does not wake it at night', t.night === true && !nonces.length && t.why.includes('asked again'), t);

    fresh(); setDrive('on'); seedRun(R); F.seed('Charm_Nest_Runs/' + R, Object.assign(F.doc('Charm_Nest_Runs/' + R), { control: { seq: 2, ack: 1 } })); endedLease(2 * MIN);
    ({ t, nonces } = await tick());
    ok('C · a press waits: a pass at once, night or not', t.dispatched === true && nonces.length === 1 && t.why.includes('a press waits'), t);

    fresh(); setDrive('on'); seedRun(R); endedLease(2 * MIN, { personAt: Date.now() - 20 * MIN });
    ({ t, nonces } = await tick());
    ok('C · a person pressed 20 min ago: awake, day rules (a pass at once)', t.dispatched === true && nonces.length === 1 && !t.night, t);
    fresh(); setDrive('on'); seedRun(R); endedLease(2 * MIN, { personAt: Date.now() - 31 * MIN });
    ({ t, nonces } = await tick());
    ok('C · a person pressed 31 min ago: asleep again', t.night === true && !nonces.length, t);

    process.env.CN_NIGHT = 'off'; fresh(); setDrive('on'); seedRun(R); endedLease(2 * MIN);
    ({ t, nonces } = await tick());
    ok('C · by day the same state starts a pass at once (unchanged)', t.dispatched === true && nonces.length === 1 && !t.night, t);
    process.env.CN_NIGHT = 'on';
  }

  /* ═══ D · driveSoon: a world build's, a task's and a gap fill's call do not wake it; a person's press does, and keeps it awake 30 minutes ═══ */
  {
    fresh(); setDrive('on'); endedLease(5 * MIN);
    const before = JSON.stringify(F.doc(LEASE));
    const rs = [await lib.driveSoon('world'), await lib.driveSoon('task'), await lib.driveSoon('fill waits')];
    ok('D · night: driveSoon("world" | "task" | "fill waits") skipped, the lease untouched, no pass kicked', rs.every(r => r && r.skipped && r.night) && JSON.stringify(F.doc(LEASE)) === before && bgKicks() === 0, { rs, kicks: bgKicks() });
    const p = await lib.driveSoon('runControl');
    ok('D · night: a person\'s press (runControl) kicks a pass at once and keeps personAt', p && p.dispatched && bgKicks() === 1 && F.doc(LEASE).personAt === Date.now(), { p, lease: F.doc(LEASE) });
    F.net.kicks.length = 0; F.seed(LEASE, Object.assign(F.doc(LEASE), { state: 'done', endedAt: Date.now() }));
    F.clock.advance(10 * MIN);
    const w = await lib.driveSoon('world');
    ok('D · 10 min after the press, a world build\'s call wakes it (awake: day rules)', w && w.dispatched && bgKicks() === 1, { w, kicks: bgKicks() });
    F.net.kicks.length = 0; F.seed(LEASE, Object.assign(F.doc(LEASE), { state: 'done', endedAt: Date.now() }));
    F.clock.advance(25 * MIN);
    const w2 = await lib.driveSoon('task');
    ok('D · 35 min after the press it sleeps again: a task\'s call is skipped', w2 && w2.skipped && bgKicks() === 0, { w2, kicks: bgKicks() });
    const e = await lib.driveSoon('engrave waits');
    ok('D · a person\'s engraving that waits for a pass (passFor) still kicks one', e && e.dispatched && bgKicks() === 1, e);
    process.env.CN_NIGHT = 'off'; F.net.kicks.length = 0; F.seed(LEASE, Object.assign(F.doc(LEASE), { state: 'done', endedAt: Date.now(), personAt: 0 })); lib._driveForget();
    const d = await lib.driveSoon('world');
    ok('D · by day driveSoon("world") kicks a pass (unchanged)', d && d.dispatched && bgKicks() === 1, d);
    process.env.CN_NIGHT = 'on';
  }

  /* ═══ E · a nest's end (kickDriver) does not wake a sleeping driver ═══ */
  {
    fresh(); setDrive('on'); endedLease(5 * MIN);
    const kicks = []; const r = await Nest.kickDriver(F.db, 'nest', { kick: n => kicks.push(n) });
    ok('E · night: kickDriver("nest") skipped, no kick', r && r.night && !kicks.length && F.doc(LEASE).state === 'done', { r, lease: F.doc(LEASE) });
    process.env.CN_NIGHT = 'off';
    const r2 = await Nest.kickDriver(F.db, 'nest', { kick: n => kicks.push(n) });
    ok('E · by day kickDriver("nest") kicks a pass (unchanged)', r2 && r2.dispatched && kicks.length === 1, r2);
    process.env.CN_NIGHT = 'on';
  }

  /* ═══ F · the background pass: one that asks again does not chain the next at night; by day it does ═══ */
  {
    const realPass = Drive.pass;
    try {
      Drive.pass = async () => ({ ok: true, again: true });
      fresh(); setDrive('on'); F.seed(LEASE, { nonce: 'n-run', state: 'running', at: Date.now() - MIN, startedAt: Date.now() - MIN, beatAt: Date.now(), heartbeat: true });
      // (the pass, stubbed, ends without touching the lease: its end is the pass's own; the lease is ended here as a pass would leave it)
      F.seed(LEASE, Object.assign(F.doc(LEASE), { state: 'done', endedAt: Date.now() }));
      await bg.handler({ httpMethod: 'POST', headers: {}, body: JSON.stringify({ nonce: 'n-run' }) });
      ok('F · night: a pass that asks again starts no next pass (no dispatch, no kick)', F.doc(LEASE).state === 'done' && F.doc(LEASE).nonce === 'n-run' && bgKicks() === 0, { lease: F.doc(LEASE), kicks: bgKicks() });
      process.env.CN_NIGHT = 'off';
      await bg.handler({ httpMethod: 'POST', headers: {}, body: JSON.stringify({ nonce: 'n-run' }) });
      ok('F · by day it starts the next pass at once (unchanged)', F.doc(LEASE).state === 'dispatched' && F.doc(LEASE).by === 'again' && bgKicks() === 1, { lease: F.doc(LEASE), kicks: bgKicks() });
      process.env.CN_NIGHT = 'on';
    } finally { Drive.pass = realPass; }
  }

  /* ═══ G · the world cron: once an hour at night (on the hour), every 2 minutes by day ═══ */
  {
    const asked = async t => { fresh(); F.clock.set(t); const r = await worldCron.handler(); return JSON.parse(r.body || '{}'); };
    const ats = []; for (const m of [0, 2, 16, 30, 46, 58]) ats.push([m, (await asked(at(2026, 11, 11, 7, m))).skipped === 'night']);
    ok('G · night: only the cron at :00 builds (:02 :16 :30 :46 :58 skipped)', ats.every(([m, s]) => s === (m !== 0)), ats);
    process.env.CN_NIGHT = 'off';
    const day = await asked(at(2026, 11, 11, 15, 16));
    ok('G · by day the cron at :16 is not held back', day.skipped !== 'night', day);
    process.env.CN_NIGHT = 'on';
  }

  delete process.env.CN_NIGHT;
  ok('no request left this process (all calls were the in-memory fakes)', !F.net.other.length && !F.net.tripwire.length, { other: F.net.other.slice(0, 3), tripwire: F.net.tripwire.slice(0, 3) });
  console.log(failed ? `\n${failed} FAILED` : '\nALL OK');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
