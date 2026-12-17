// Run from the repository root. The real page reads and handler use only the fake cloud.
'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const read = name => fs.readFileSync(name, 'utf8');
process.env.EDIT_PASSCODE = 'fixture';
const F = require('../charm-nest/_cloudFakes.cjs')();
const library = F.load('charmNestLibrary.js');

async function sheets() {
  const html = read('charm-nest-1.html');
  const calls = [];
  let fail = false;
  const ctx = {
    FN: '/.netlify/functions', S: { passcode: 'fixture', cloud: {ok:true} },
    WORKSPACE_SANDBOX: false, setTimeout, Response, readBody: r => r.text(),
    fetch: async (_, {headers, body}) => {
      const request = JSON.parse(body);
      calls.push(request.op);
      if (fail && request.op === 'reads') return new Response('', {status:503});
      const res = await library.handler({httpMethod:'POST', headers, body});
      return new Response(res.body, {status:res.statusCode});
    }
  };
  ctx.window = ctx;
  const api = vm.runInNewContext(html.slice(html.indexOf('window.CNWipe ='), html.indexOf('async function apiAll(')) + '\napi', ctx);
  const ids = Array.from({length: 12}, (_, i) => 'sheet-' + i);
  for (const id of ids) F.seed('Charm_Nest_Sheets/' + id, {id, metal:'gold', orders:[], charms:[], placements:[]});
  const get = id => api('charmNestLibrary', {op:'getSheet', id});
  const rows = await Promise.all(ids.map(get));
  assert.deepEqual(rows.map(r => r.sheet.id), ids);
  assert.deepEqual(calls.splice(0), ['reads','reads']);
  const [same, gone] = await Promise.all([api('charmNestLibrary', {op:'getSheet', id:ids[0], ifRev:rows[0].rev}), get('missing')]);
  assert.equal(same.unchanged,true);
  assert.equal(gone.sheet,null);
  assert.deepEqual(calls.splice(0), ['reads']);
  fail = true;
  assert.deepEqual((await Promise.all(ids.slice(0,2).map(get))).map(r=>r.sheet.id), ids.slice(0,2));
  assert.deepEqual(calls.splice(0), ['reads','getSheet','getSheet']);
  fail = false;
  const mixed = await api('charmNestLibrary',{op:'reads',reads:[{op:'getSheet',id:ids[0]},{op:'deleteSheet',id:ids[0]}]});
  assert.deepEqual(Array.from(mixed.answers, x => x.status), [400,400]);
  assert.equal((await get(ids[0])).sheet.id,ids[0]);
  assert.deepEqual(calls.splice(0), ['reads','getSheet']);
  console.log('PASS 12 concurrent sheet reads in 2 requests, revisions, missing rows, isolated writes and fallback');
}

async function world() {
  let quiet = true, count = 0, follow;
  const ctx = {
    Date, document:{readyState:'loading', addEventListener(){}}, addEventListener(){},
    setTimeout(){}, setInterval(){}, CNSync:{follow(f){follow=f;}, quietSince:()=>quiet},
    CN:{api:async()=>({summary:{at:++count},lines:[]})}
  };
  vm.runInNewContext(read('charm-nest-cloud-world.js'),ctx);
  const w = ctx.CloudWorld;
  w.start(); await w.ready();
  for (let i=0;i<60;i++) { F.clock.advance(60000); await w.refresh('net'); }
  assert.equal(count,31);
  F.clock.advance(750);
  await follow.read(); assert.equal(count,32);
  F.clock.advance(59250); await w.refresh('net'); assert.equal(count,32);
  F.clock.advance(60000); await w.refresh('net'); assert.equal(count,33);
  quiet = false;
  await w.refresh('net'); assert.equal(count,34);
  console.log('PASS 30 checks per quiet hour, offset read, immediate feed notification and normal fallback');
}

async function missingAsset() {
  const assets = require('../../charm-nest-assets.js');
  const previous = global.fetch;
  let calls = 0;
  try {
    global.fetch = async () => { calls++; return new Response('', {status:403}); };
    await assert.rejects(assets.loadImage({}, 'https://firebasestorage.googleapis.com/v0/b/test/o/charmnest%2Fa.png?token=expired'), /403/);
    assert.equal(calls,1);
    console.log('PASS expired artwork link does not trigger a redundant range request');
  } finally { global.fetch = previous; }
}

async function inbox() {
  const html = read('etsy-mail-1.html');
  let tail = Promise.resolve(), n = 0;
  const storage = new Map();
  const ctx = {Date, AbortSignal, localStorage:{getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v)},
    navigator:{locks:{request:(_,opts,fn)=>tail=tail.then(fn)}}};
  const shared = vm.runInNewContext(html.slice(html.indexOf('async function emShared('),html.indexOf('const THREADS_COLL ='))+'\nemShared',ctx);
  const poll = force => shared('killswitch',25000,async()=>++n,force);
  assert.deepEqual(await Promise.all([poll(),poll(),poll()]), [1,1,1]);
  assert.equal(await poll(true),2);
  F.clock.advance(30000);
  assert.equal(await poll(),3);
  console.log('PASS three simultaneous inbox polls use one request, forced and expired reads still fetch');
}

(async()=>{ await sheets(); await world(); await missingAsset(); await inbox(); })().catch(e=>{console.error(e);process.exitCode=1;});
