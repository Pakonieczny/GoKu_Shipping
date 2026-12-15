// Exercise the actual manual pose, validation, preview and save logic with a clear grid.
// JSON round-trips separate each edit from the next visit to this sheet.
'use strict';
const assert = require('node:assert/strict');
const vm = require('node:vm');
const plan = require('../../charm-nest-nest-plan.js');
const src = require('node:fs').readFileSync(require.resolve('../../charm-nest-sheetwin.js'), 'utf8');
function part(start, end) {
  const a = src.indexOf(start), b = src.indexOf(end, a + start.length);
  assert(a >= 0 && b > a, start);
  return src.slice(a, b);
}
const api = vm.runInNewContext(`
  const window={}, MC_MIN=.8, MC_MAX=1.2, S={settings:{}}, MC={edits:new Map(),from:new Map()};
  const mcLine=()=>'', mcVariant=()=>({solid:{cx:0,cy:0,w:40,h:20},fine:{pm:{}}});
  ${part('  const drawScale = ', '  const mcChanged = ')}
  ${part('  function mcPoseOf(', '\n  }')}
  }
  ${part('  function mcCheck(', '\n  }')}
  }
  ${part('  const mcAsPut = ', '\n')}
  ${part('  const mcDraftOf = ', '\n')}
  ${part('  function mcShow(', '\n')}
  function save(sh, edits) {
    const undo=[], who='test', at=1;
    ${part('      const clr = +S.settings.clearancePt || 0, poses = {}, pins = {}, base = {};', '      delete sh._manualHold;')}
    return {poses,pins,base};
  }
  ({mcPoseOf,mcAsPut,mcDraftOf,mcShow,mcCheck,clampSize,save});
`, {CHARM_SCALE:plan.CHARM_SCALE});
function sheet(scale, other={}) {
  return {charms:[{id:'a',w:20,bits:[1],...other},{id:'b'}],
    placements:[{id:'a',cxPt:20,cyPt:30,angle:0,scale},{id:'b',scale:.971}]};
}
function edit(sh, delta, expected) {
  const x = {id:'a',c:sh.charms[0],p:sh.placements[0]};
  const q = api.mcPoseOf(sh,'a');
  assert.equal(q.size,api.mcDraftOf(x).size);
  const r = api.mcCheck({grid:{fits:()=>true}},x.c,{...q,...delta},0,false);
  assert(r.ok);
  const put = api.mcAsPut(r.pose);
  api.mcShow(x,put);
  assert.equal(x.p.scale,expected,'preview');
  const body = api.save(sh,[['a',put]]);
  assert.equal(body.poses.a.scale,expected,'saved patch');
  assert.equal(body.pins.a.pinned.size,body.pins.a.manual.size);
  const next = JSON.parse(JSON.stringify(sh));
  assert.equal(next.placements[0].scale,expected);
  assert.equal(plan.handLocks(next,next.charms)[0].scale,expected,'next nest');
  assert.deepEqual(next.charms[1],{id:'b'});
  assert.equal(next.placements[1].scale,.971);
  return next;
}
for(const scale of [.96614,.94672,.95643,.97096,.971]) {
  let sh=edit(sheet(scale),{cxPt:21},scale);
  sh=edit(sh,{angle:30},scale);
  sh=edit(sh,{size:api.clampSize(1.052)},1.01955);
  sh=edit(sh,{cyPt:35},1.01955);
  sh=edit(sh,{size:1},.971);
  assert.equal(sh.charms[0].manual.size,undefined);
}
const fit=edit(sheet(.95158,{manual:{size:.98,fit:'inplace'}}),{angle:45},.95158);
assert.equal(fit.charms[0].manual.fit,'inplace');
assert.equal(edit(fit,{size:1.1},1.0681).charms[0].manual.fit,undefined);
edit(sheet(1,{frozen:true}),{angle:45},1);
assert.equal(api.clampSize(.5),.8);
assert.equal(api.clampSize(1.5),1.2);
console.log('PASS manual-scale: fractional clearance, rotation, resize, reload, reset, sibling, frozen and hand locks');
