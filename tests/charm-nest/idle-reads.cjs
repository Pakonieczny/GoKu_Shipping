// IDLEREAD (Paul, 11 Dec 2026, the bill): a screen nobody is looking at holds its routine reads (world, sheet revisions, laser status, sheet list, set list) until someone comes back or
// its pass comes (every 3 minutes untouched, every 15 hidden); writes and every other read are never held. The page's own code (charm-nest-1.html), run in a small fake browser.
'use strict';
const assert = require('assert'), fs = require('fs'), path = require('path'), vm = require('vm');
const html = fs.readFileSync(path.join(__dirname, '../../charm-nest-1.html'), 'utf8');
const from = html.indexOf('const IdleReads = (() => {'), to = html.indexOf('window.CNIdleReads = IdleReads;');
assert.ok(from > 0 && to > from, 'the page has IdleReads');
let now = 1796800000000; const listeners = {}, docListeners = {}, timers = [];
const document = { hidden: false, addEventListener: (e, f) => { (docListeners[e] = docListeners[e] || []).push(f); } };
const ctx = { Date: { now: () => now }, document, addEventListener: (e, f) => { (listeners[e] = listeners[e] || []).push(f); }, setInterval: (f, ms) => timers.push(f), Promise, Set, String };
vm.createContext(ctx);
const IR = vm.runInContext(html.slice(from, to) + '; IdleReads', ctx);
const fire = e => (listeners[e] || []).forEach(f => f());
const vis = hidden => { document.hidden = hidden; (docListeners.visibilitychange || []).forEach(f => f()); };
const tick = () => timers.forEach(f => f());
const held = body => { const p = IR.wait(body); if (!p) return { held: false }; const s = { held: true, done: false }; p.then(() => { s.done = true; }); return s; };
const flush = () => new Promise(r => setImmediate(r));
let n = 0; const ok = m => console.log('OK  ', ++n, m);

(async () => {
  assert.equal(held({ op: 'worldGet' }).held, false); ok('someone is here: nothing held');
  now += 11 * 60000;   // (nobody touched it for 11 minutes)
  assert.equal(held({ op: 'worldGet' }).held, false, 'the first pass goes'); assert.equal(held({ op: 'laserStatus' }).held, false, 'and the reads of the same moment with it'); ok('untouched: a pass goes, with the reads of its moment');
  now += 30000; const w = held({ op: 'worldGet' }), l = held({ op: 'listSheets' });
  assert.ok(w.held && l.held, 'held after the pass'); ok('then the routine reads wait');
  for (const op of ['putSheet', 'poolPut', 'getSheet', 'driveGet', 'getChanges', 'computerReport']) assert.equal(held({ op }).held, false, op + ' is never held'); ok('writes and every other read are never held');
  assert.equal(held({ op: 'listSheets', cursor: { sheets: ['a'] } }).held, false); ok('a later part of a list already asked is never held');
  fire('pointermove'); await flush(); assert.ok(w.done && l.done, 'released'); assert.equal(held({ op: 'worldGet' }).held, false); ok('the mouse moves: every waiting read goes at once');
  now += 11 * 60000; held({ op: 'worldGet' }); now += 30000; const a = held({ op: 'worldGet' }); assert.ok(a.held);
  now += 2 * 60000; tick(); await flush(); assert.ok(!a.done, 'not before 3 minutes'); now += 31000; tick(); await flush(); assert.ok(a.done, 'its pass'); ok('untouched: a pass every 3 minutes');
  fire('keydown'); vis(true); now += 60000; assert.equal(held({ op: 'setList' }).held, false, 'hidden under 2 minutes: as before');
  now += 90000; const h = held({ op: 'setList' }); assert.ok(h.held, 'hidden over 2 minutes: held');
  now += 5 * 60000; tick(); await flush(); assert.ok(!h.done, 'hidden: not every 3 minutes'); now += 10 * 60000; tick(); await flush(); assert.ok(h.done, 'its pass, 15 minutes after the last'); ok('hidden: a pass every 15 minutes');
  now += 30000; const b = held({ op: 'sheetRevsGet' }); assert.ok(b.held); vis(false); await flush(); assert.ok(b.done, 'shown again: released'); ok('the tab shown again: every waiting read goes at once');
  console.log('idle-reads: PASS');
})().catch(e => { console.error('idle-reads: FAIL', e); process.exit(1); });
