// Offline tests of shared Demo/Live date defaults, server clock, and editing.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const src = fs.readFileSync(__dirname+'/schedule_ui.js','utf8');
function boot(account, initial, server, record=null) {
  let ms = Date.parse(initial);
  const nodes = new Map();
  const get = id => {
    if (!nodes.has(id)) nodes.set(id, {
      value: id==='scheduleZone'?'0':'', hidden:id==='schedulePanel',
      selectionStart:0, dataset:{account},
      addEventListener(name,listener){this[name]=listener;},
      setSelectionRange(start,end){this.selectionStart=start;this.selectionEnd=end;}
    });
    return nodes.get(id);
  };
  class Clock extends Date {static now(){return ms;}}
  let response = {schedule:record,server_now:Date.parse(server||initial)/1000}, poll;
  vm.runInNewContext(src,{
    document:{getElementById:get},Date:Clock,Math,Number,String,
    fetch:async ()=>({ok:true,json:async()=>response}),setTimeout:fn=>{poll=fn;},confirm:()=>false
  });
  return {get, async tick(newServer) {
    if(newServer) {response={...response,server_now:Date.parse(newServer)/1000};ms=Date.parse(newServer);}
    await new Promise(resolve=>setImmediate(resolve));
    if(poll) await poll();
  }};
}
(async()=>{
  for(const account of ['demo','live']){
    const a=boot(account,'2026-12-23T13:00:00Z');
    const date=a.get('scheduleDate'), time=a.get('scheduleTime'),zone=a.get('scheduleZone');
    assert.equal(date.value,'2026-12-23');
    a.get('scheduleToggle').onclick();
    assert.equal(time.value,'13:01:00');
    date.value='2026-12-28';date.input();
    await a.tick('2026-12-24T01:00:00Z');
    assert.equal(date.value,'2026-12-28');
    zone.value='1';zone.change();
    assert.equal(date.value,'2026-12-28');
    a.get('scheduleToggle').onclick();
    a.get('scheduleToggle').onclick();
    assert.equal(date.value,'2026-12-28');
  }
  const b=boot('live','2026-12-23T23:59:30Z');
  const date=b.get('scheduleDate'),zone=b.get('scheduleZone');
  b.get('scheduleToggle').onclick();
  assert.equal(date.value,'2026-12-23');
  assert.equal(b.get('scheduleTime').value,''); // avoid a past time at midnight
  zone.value='1';zone.change();
  assert.equal(date.value,'2026-12-24');
  assert.equal(b.get('scheduleTime').value,'01:00:30');
  await b.tick('2026-12-24T23:00:00Z');
  assert.equal(date.value,'2026-12-25');
  const c=boot('demo','2026-12-22T23:59:00Z','2026-12-23T00:00:10Z');
  await c.tick();
  assert.equal(c.get('scheduleDate').value,'2026-12-23');
  c.get('scheduleToggle').onclick();
  assert.equal(c.get('scheduleTime').value,'00:01:10');
  const d=boot('demo','2026-12-23T09:00:00Z','2026-12-23T09:00:00Z',{
    id:'previous-job',status:'CANCELLED',due:Date.parse('2026-12-22T12:00:00Z')/1000,
    config:{instrument:'EURUSD',count:1,lot_mode:'normal',multiplier:1,sl:10,tp:15}
  });
  await d.tick();
  assert.equal(d.get('schedulePanel').hidden,false);
  assert.equal(d.get('scheduleDate').value,'2026-12-23');
  assert.equal(d.get('scheduleTime').value,'09:01:00');
  console.log('Schedule date tests passed (Demo/Live, WAT/UTC midnight, edits, server sync, auto-open).');
})().catch(err=>{console.error(err);process.exitCode=1;});
