// Full handler, in memory. Invalid changes must not trigger a save or a feed refresh.
const assert = require('node:assert/strict');
const F = require('./_cloudFakes.cjs')({now:1797355000123});
const lib = F.load('charmNestLibrary.js');
const id = 'test-layout', key = 'Charm_Nest_Sheets/' + id;
const pose = {id:'protected', cxPt:20, cyPt:20, angle:0, scale:1};
const guard = {placements:[pose], lines:[[[1,2],[3,4]]]};
const base = {id, metal:'rose', placements:[pose, {...pose, id:'added', cxPt:50}], charms:[{id:'protected'}, {id:'added'}], roseProtectedJson:JSON.stringify(guard), layoutRev:4, contentRev:3};
async function save(patch) {
  const r = await lib.handler({httpMethod:'POST',headers:{},body:JSON.stringify({op:'putSheet', sheet:{id,...patch}})});
  return {status:r.statusCode,...JSON.parse(r.body)};
}
(async()=>{
  for(const metal of ['rose','gold10k','gold14k']){
    F.reset(); F.seed(key,{...base,metal});
    const before = F.doc(key);
    for(const patch of [{charms:[{id:'added'}]}, {placements:[]}, {placements:[{...pose,scale:1.1}]}, {placements:[pose,pose]}, {placements:null}]){
      const start = F.count(), r = await save(patch);
      assert.deepEqual(F.doc(key),before);
      assert.equal(r.status,409,JSON.stringify(r));
      assert.equal(r.refused,'protectedLayout');
      assert.match(r.error,/protected/);
      assert.equal(F.since(start).writes,0);
    }
    assert.equal((await save({charms:[]})).status,409);
    assert.deepEqual(F.doc(key),before);
    assert.equal((await save({metadataNote:'safe'})).status,200);
    assert.equal(F.doc(key).roseProtectedJson,base.roseProtectedJson);
    F.seed(key,{...before,roseCutAt:Date.now()});
    const cut = await save({placements:[]});
    assert.equal(cut.status,409); assert.match(cut.error,/already cut/);
    assert.deepEqual(F.doc(key).placements,before.placements);
  }
  assert.equal(F.net.other.length+F.net.tripwire.length,0);
  console.log('Protected layouts remain intact. Refused changes are conflicts with no extra writes.');
})().catch(e=>{console.error(e);process.exitCode=1;});
