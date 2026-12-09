/* CHANGEFEED (9 Dec 2026; READMETER: cloud:runLinesPatch read the run's live parts whole, ~1 MB each, inside every transaction): a live part is named by its content, so a
   save (runLinesPatch, runLinesAdd) reads a part this instance holds the text of for one small field (still read in the transaction, so a part replaced meanwhile still makes
   it try again), and keeps the text of the parts it writes. The lines it saves are exactly what a whole read gives; a part written by someone else is read whole.
   The real handler over the in-memory Firestore with field masks honoured (st.strictMasks); offline, no production record. */
const assert = require('node:assert/strict'), crypto = require('node:crypto');
const { start } = require('./bridge-server.cjs');
const RUN = 'Charm_Nest_Runs', LIVE = 'Charm_Nest_Run_Live';
const line = (o, n) => ({ orderId: String(o), state: 'pooled', quantity: 1, poolIds: [o + '_1_1'], sku: 'SKU-' + n, listingId: String(1000000000 + n), title: 'A charm title that is about as long as a real listing title is, number ' + n });
const sha = t => crypto.createHash('sha256').update(t).digest('hex').slice(0, 40);
(async () => {
  const srv = await start({ receipts: [] }); const { st } = srv; st.strictMasks = true; st.getBytes = true;   // (getBytes: a single document read counts its bytes too)
  const call = async b => { const r = await fetch(srv.sorterOrigin + '/.netlify/functions/charmNestLibrary', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(b) }); return { status: r.status, ...await r.json() }; };
  const linesNow = () => { const run = st.doc(RUN, 'run-tx'), out = {}; for (const id of run.liveLines.ids) Object.assign(out, JSON.parse(st.doc(LIVE, id).json)); return out; };
  try {
    const lines = {}; for (let i = 0; i < 400; i++) lines[(3800000000 + i) + '_1'] = line(3800000000 + i, i);
    const text = JSON.stringify(Object.fromEntries(Object.keys(lines).sort().map(k => [k, lines[k]]))), id0 = 'run-tx~' + sha(text);
    st.put(LIVE, id0, { runId: 'run-tx', json: text, bytes: text.length, lines: 400, seq: 0 });
    st.put(RUN, 'run-tx', { runId: 'run-tx', status: 'running', liveLines: { ids: [id0] } });

    // 1. a part this instance has never read: read whole, as before
    st.readBytes = 0; let r = await call({ op: 'runLinesPatch', runId: 'run-tx', lines: { '3800000005_1': { state: 'held', reason: 'a person held it' } }, by: 'Ann' });
    const firstBytes = st.readBytes;
    assert.equal(r.status, 200, JSON.stringify(r)); assert.deepEqual(r.applied, ['3800000005_1']);
    let now = linesNow(); assert.equal(Object.keys(now).length, 400); assert.equal(now['3800000005_1'].state, 'held'); assert.equal(now['3800000006_1'].state, 'pooled');
    assert(firstBytes > text.length, `the first save reads the part whole (${firstBytes} bytes)`);

    // 2. the part that save wrote: read for one field, its text from what the save kept
    st.readBytes = 0; r = await call({ op: 'runLinesPatch', runId: 'run-tx', lines: { '3800000007_1': { state: 'held', reason: 'again' } }, by: 'Ann' });
    const secondBytes = st.readBytes;
    assert.equal(r.status, 200, JSON.stringify(r));
    now = linesNow(); assert.equal(Object.keys(now).length, 400); assert.equal(now['3800000005_1'].state, 'held', 'the first save is kept'); assert.equal(now['3800000007_1'].state, 'held');
    assert(secondBytes < text.length / 5, `the next save does not read the part's text (${secondBytes} bytes against ${firstBytes})`);

    // 3. lines added: the same
    st.readBytes = 0; r = await call({ op: 'runLinesAdd', runId: 'run-tx', lines: { '3900000001_1': line(3900000001, 1) }, by: 'Ann' });
    assert.equal(r.status, 200, JSON.stringify(r)); assert.deepEqual(r.added, ['3900000001_1']);
    assert(st.readBytes < text.length / 5, `an add does not read the part's text (${st.readBytes} bytes)`);
    now = linesNow(); assert.equal(Object.keys(now).length, 401); assert.equal(now['3800000007_1'].state, 'held');

    // 4. a part another instance wrote (a name this one never held): read whole, and its lines are what the save starts from
    const theirs = Object.assign({}, now, { '3800000009_1': Object.assign({}, now['3800000009_1'], { state: 'written' }) });
    const t2 = JSON.stringify(Object.fromEntries(Object.keys(theirs).sort().map(k => [k, theirs[k]]))), id2 = 'run-tx~' + sha(t2);
    st.put(LIVE, id2, { runId: 'run-tx', json: t2, bytes: t2.length, lines: 401, seq: 0 }); st.put(RUN, 'run-tx', { liveLines: { ids: [id2] } });
    st.readBytes = 0; r = await call({ op: 'runLinesPatch', runId: 'run-tx', lines: { '3800000010_1': { state: 'held' } }, by: 'Ann' });
    assert.equal(r.status, 200, JSON.stringify(r)); assert(st.readBytes > t2.length, 'a part not held is read whole');
    now = linesNow(); assert.equal(now['3800000009_1'].state, 'written', "the other instance's change is kept"); assert.equal(now['3800000010_1'].state, 'held'); assert.equal(now['3800000005_1'].state, 'held');
    console.log(`run-live-tx: PASS (a save reads ${firstBytes} bytes with the part not held, ${secondBytes} with it held)`);
  } finally { srv.close && srv.close(); }
  process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
