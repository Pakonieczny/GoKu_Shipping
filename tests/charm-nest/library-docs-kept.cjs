/* DOCSKEPT (9 Dec 2026): the Library's live read (laserStatus), its sheet list (listSheets) and the runs their readiness reads send a document again only when it was
   written since this function instance last read it (its update time). The real handler over the in-memory Firestore with masks honoured (st.strictMasks):
     1. the same sequence of reads and writes, run once with the documents kept and once with CHARM_NEST_DOCS_KEEP=0 (a child process: every document read whole each time),
        answers exactly the same at every step: a sheet changed, a set changed, a run's lines changed, a sheet deleted, a sheet added;
     2. a second full answer with nothing written sends a small fraction of the first one's bytes, and one written sheet costs about that sheet.
   Offline, no production record. */
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const S = 'Charm_Nest_Sheets', SET = 'Charm_Nest_Sets', RUN = 'Charm_Nest_Runs';

async function sequence() {
  const { start } = require('./bridge-server.cjs'), { seed } = require('./laser-workflow.cjs');
  const srv = await start({ receipts: [] }); const realNow = Date.now; Date.now = () => 1796800000000; try { seed(srv); } finally { Date.now = realNow; } const { st } = srv;   // (one seed time in both runs)
  const call = async b => { const r = await fetch(srv.sorterOrigin + '/.netlify/functions/charmNestLibrary', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }); return { status: r.status, ...await r.json() }; };
  const strip = a => JSON.parse(JSON.stringify(a, (k, v) => (k === 'checkedAt' ? undefined : typeof v === 'string' ? v.replace(/127\.0\.0\.1:\d+/g, 'HOST') : v)));   // (each run's servers have their own ports)
  // fat sheets, as production's are: their entries' fields (backPool, names, outputs) make most of the bytes the live read sends
  const fat = (id, n) => ({ names: Array.from({ length: n }, (_, i) => `${id} piece ${i} · order 37000${String(i).padStart(5, '0')} · a long display name for the label`), backPool: Array.from({ length: n }, (_, i) => ({ poolId: `${id}:p${i}`, approvedAt: 1790000000000 + i, approvedBy: 'Tester', geometry: { w: 21.3 + i, h: 18.5, angle: 90 } })) });
  const ids = ['cut-sheet', 'ready-sheet', 'pending-sheet'];
  for (const id of ids) st.put(S, id, fat(id, 120));
  st.strictMasks = true;
  const steps = [], bytes = [];
  // (the in-memory store gives a document its update time when it is first read, in read order: every document is given its own here, in one order, before a look,
  //  so both runs name the same document by the same time whichever order their reads take)
  const stampAll = async () => { const keys = [...st.docs.keys()].filter(k => k.split('/').length === 2).sort(); for (let i = 0; i < keys.length; i += 200) await st.db.getAll(...keys.slice(i, i + 200).map(k => st.db.collection(k.split('/')[0]).doc(k.split('/')[1]))); };
  const look = async label => {
    await stampAll(); st.readBytes = 0;
    const live = strip(await call({ op: 'laserStatus', sheetIds: ids.filter(id => st.docs.has(S + '/' + id)).concat(st.docs.has(S + '/extra-sheet') ? ['extra-sheet'] : []), setIds: ['set-fixture'], wantRevs: true }));
    const list = strip(await call({ op: 'listSheets', limit: 50 }));
    const current = strip(await call({ op: 'listSheets', excludeDone: true, limit: 50 }));
    steps.push({ label, live, list, current }); bytes.push([label, st.readBytes]);
  };
  await look('first');
  await look('settled');   // (the Current list's first read clears the fixture's stale flags: a write to those sheets, read again here)
  await look('nothing written');
  st.put(S, 'ready-sheet', { status: 'nested', previewAt: 1790000123456 }); await look('a sheet written');
  st.put(SET, 'set-fixture', { status: 'cut' }); await look('a set written');
  const run = st.docs.get(RUN + '/run-fixture'), lines = JSON.parse(JSON.stringify(run.lines)); const k = Object.keys(lines)[1]; lines[k].state = 'waiting';
  st.put(RUN, 'run-fixture', { lines }); await look('a run\'s lines written');
  st.put(RUN, 'run-fixture', { step: 'nest', counts: { n: 3 } }); await look('a run written, its lines not');
  st.docs.delete(S + '/pending-sheet'); await look('a sheet deleted');
  st.put(S, 'extra-sheet', { id: 'extra-sheet', runId: 'run-fixture', metal: 'gold', day: '2026-09-30', status: 'complete', placedCount: 1, charmCount: 1, poolIds: [], orders: [], ...fat('extra-sheet', 40) }); await look('a sheet added');
  await look('nothing written again');
  srv.close && srv.close();
  return { steps, bytes };
}

if (process.argv[2] === '--child') {
  sequence().then(r => { process.stdout.write(JSON.stringify(r), () => process.exit(0)); })   // (exit once the pipe has it all: a big answer is written in parts).catch(e => { console.error(e); process.exit(1); });
} else {
  (async () => {
    const kept = await sequence();
    const plain = spawnSync(process.execPath, [__filename, '--child'], { cwd: process.cwd(), env: { ...process.env, CHARM_NEST_DOCS_KEEP: '0' }, encoding: 'utf8', maxBuffer: 256 << 20 });
    assert.equal(plain.status, 0, 'the plain run (every document read whole) ran: ' + (plain.stderr || '').slice(-400));
    const whole = JSON.parse(plain.stdout);
    for (let i = 0; i < whole.steps.length; i++) {
      const a = kept.steps[i], b = whole.steps[i];
      assert.equal(a.label, b.label);
      assert.deepEqual(a.live, b.live, `laserStatus answers the same with the documents kept (${a.label})`);
      assert.deepEqual(a.list, b.list, `listSheets answers the same with the documents kept (${a.label})`);
      assert.deepEqual(a.current, b.current, `the Current list answers the same with the documents kept (${a.label})`);
    }
    // what each step changed is in its answer (the sequence is not vacuous)
    const live = l => kept.steps.find(s => s.label === l).live;
    assert.equal(live('a sheet written').sheets.find(s => s.id === 'ready-sheet').status, 'nested');
    assert.equal(live('a sheet deleted').sheets.some(s => s.id === 'pending-sheet'), false);
    assert(live('a sheet added').sheets.some(s => s.id === 'extra-sheet'));
    assert.notEqual(live('a run\'s lines written').revs['r:run-fixture'], live('a set written').revs['r:run-fixture'], 'a run written moves its revision');
    const by = Object.fromEntries(kept.bytes), byWhole = Object.fromEntries(whole.bytes);
    console.log('bytes read per step (kept / whole):', kept.bytes.map(([l, n]) => `${l} ${n}/${byWhole[l]}`).join('; '));
    assert(by['nothing written'] < by.first / 50, 'nothing written: a small fraction of the first answer\'s bytes');
    assert(by['nothing written again'] < byWhole['nothing written again'] / 50, 'the same against reading every document whole');
    assert(by['a sheet written'] < byWhole['a sheet written'] / 2, 'one sheet written costs about that sheet, not every sheet');
    assert(byWhole['nothing written'] > byWhole.first * 0.9, 'with CHARM_NEST_DOCS_KEEP=0 every answer reads every document whole, as before');
    console.log('Library documents kept OK: identical answers at every step, a document sent again only when written');
    process.exit(0);
  })().catch(e => { console.error(e); process.exit(1); });
}
