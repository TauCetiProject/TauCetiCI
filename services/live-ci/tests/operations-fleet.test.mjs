import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { build } from 'esbuild';
const bundled = await build({stdin:{resolveDir:process.cwd(), contents:`
  export * from './src/operations-fleet';
  export {normalizeJob} from './src/model';`},bundle:true,platform:'node',format:'esm',write:false});
const {fleetSnapshot,mergeFleet,FLEET_REPO,normalizeJob} = await import('data:text/javascript;base64,'+Buffer.from(bundled.outputFiles[0].text).toString('base64'));
const H=3600, clock=100*H, ordinary='tauceti-fleet-pr', priority=ordinary+'-priority';
function fixture(t) {
  const db=new DatabaseSync(':memory:'); t.after(()=>db.close());
  db.exec(`CREATE TABLE runs(id TEXT,attempt INTEGER,data TEXT,PRIMARY KEY(id,attempt));
    CREATE TABLE jobs(id TEXT PRIMARY KEY,run TEXT,attempt INTEGER,active INTEGER,data TEXT);
    CREATE INDEX jobs_archive ON jobs(active,run,id);
    CREATE INDEX jobs_recent ON jobs(active,CAST(json_extract(data,'$.updated') AS REAL))
      WHERE json_extract(data,'$.estimated')=0;`);
  const sql={exec(q,...args){
    const plan=db.prepare('EXPLAIN QUERY PLAN '+q).all(...args).map(r=>r.detail).join(' ');
    assert.match(plan,/SEARCH j USING INDEX jobs_(recent|archive)/);
    if(q.includes('j.active=0')) assert.match(plan,/jobs_recent .*<expr>>/);
    return db.prepare(q).iterate(...args);
  }};
  let id=0;
  function add(job={},run={}) {
    const j=normalizeJob({id:++id,run_id:id,name:'pr-build / sandboxed-build',status:'queued',
      labels:['self-hosted',ordinary],created_at:clock-H,...job});
    db.prepare('INSERT INTO runs VALUES(?,?,?)').run(j.run,j.attempt,JSON.stringify({
      repo:FLEET_REPO,workflow:'.github/workflows/pr-build.yml',trigger:'pr',...run}));
    db.prepare('INSERT INTO jobs VALUES(?,?,?,?,?)').run(j.id,j.run,j.attempt,Number(j.status!=='completed'),JSON.stringify(j));
  }
  return {add,snapshot:()=>fleetSnapshot(sql,clock)};
}
test('Fleet separates requested labels, scope and attempts before display limits',t=>{
  const {add,snapshot}=fixture(t);
  for(let n=0;n<1102;n++) add();
  add({labels:[priority]}); add({labels:[]}); add({labels:[ordinary,priority]});
  add({labels:['ubuntu-latest']}); add({labels:['tauceti-fleet-main']});
  add({estimated:true}); add({name:'pick-runner'}); add({},{trigger:'bors_staging'});
  add({},{workflow:'other'}); add({},{repo:'another/repo'});
  add({run_id:'rerun',status:'in_progress',started_at:clock-600}); add({run_id:'rerun',run_attempt:2,labels:[priority]});
  const result=mergeFleet([snapshot()],clock,false);
  assert.equal(result.ordinary.waiting,1102);
  assert.equal(result.ordinary.running,0);
  assert.equal(result.ordinary.started_last_hour,1);
  assert.equal(result.priority.waiting,2);
  assert.equal(result.unknown.waiting,2);
  assert.equal(result.partial,false);
});
test('Fleet waits cross cumulative thresholds and stale hours without refreshing Facts',t=>{
  const {add,snapshot}=fixture(t);
  for(const age of [H-1,H,4*H,6*H,24*H,24*H+1]) add({created_at:clock-age});
  add({created_at:null});
  const source=snapshot(), first=mergeFleet([source],clock,false).ordinary;
  assert.deepEqual(first,{running:0,waiting:6,waiting_age_unknown:1,stale_waiting:1,
    waiting_1h:4,waiting_4h:3,waiting_6h:2,started_last_hour:0,
    oldest_waiting_at:new Date((clock-24*H)*1000).toISOString()});
  assert.equal(mergeFleet([source],clock+60,false).ordinary.waiting_1h,5);
  const later=mergeFleet([source],clock+H,false).ordinary;
  assert.equal(later.stale_waiting,2);
  assert.equal(later.oldest_waiting_at,new Date((clock-6*H)*1000).toISOString());
});
test('Fleet starts use complete minutes, assigned executions and retained completed jobs',t=>{
  const {add,snapshot}=fixture(t);
  add({status:'in_progress',started_at:clock-H});
  add({status:'in_progress',started_at:clock});
  add({started_at:clock-30});
  const finished={status:'completed',runner_id:1,completed_at:clock,started_at:clock-5};
  add(finished); add({...finished,conclusion:'skipped'}); add({...finished,runner_id:null});
  add({...finished,started_at:clock-H-1});
  const source=snapshot(), result=mergeFleet([source],clock,false).ordinary;
  assert.equal(result.running,2);
  assert.equal(result.waiting,1);
  assert.equal(result.started_last_hour,2);
  assert.equal(mergeFleet([source],clock+60,false).ordinary.started_last_hour,2);
  assert.equal(mergeFleet([source],clock+H+60,false).ordinary.started_last_hour,0);
  assert.equal(mergeFleet([source,undefined],clock,false).partial,true);
  assert.equal(mergeFleet([source],clock,true).partial,true);
  assert.equal(mergeFleet([],clock,false).partial,true);
});
