// Offline test of the actual schedule input listener, no network or orders.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const nodes = new Map();
const get = id => {
  if (!nodes.has(id)) nodes.set(id, {
    value:id==='scheduleZone'?'0':'', selectionStart:0, dataset:{account:'demo'}, hidden:id==='schedulePanel',
    addEventListener(name,listener){this[name]=listener;},
    setSelectionRange(start,end){this.selectionStart=start; this.selectionEnd=end;}
  });
  return nodes.get(id);
};
vm.runInNewContext(fs.readFileSync(__dirname+'/schedule_ui.js','utf8'), {
  document:{getElementById:get}, fetch:async()=>({ok:false}), setTimeout:()=>{},
  Date, Math, Number, String, confirm:()=>false
});
const input=get('scheduleTime');
function edit(raw,caret=raw.length,kind='insertText') {
  input.value=raw; input.selectionStart=caret; input.input({inputType:kind});
  return input.value;
}
let expected=['1','13:','13:2','13:29:','13:29:3','13:29:30'];
for (const [index,digit] of Array.from('132930').entries()) {
  const cursor=input.selectionStart;
  const raw=input.value.slice(0,cursor)+digit+input.value.slice(cursor);
  assert.equal(edit(raw,cursor+1),expected[index]);
  assert.equal(input.selectionStart,input.value.length);
}
assert.equal(edit('132930',6,'insertFromPaste'),'13:29:30');
assert.equal(edit('08:05:09',8,'insertFromPaste'),'08:05:09');
assert.equal(edit('abc132930xyz',12,'insertFromPaste'),'13:29:30');
assert.equal(edit('13:29:',6,'deleteContentBackward'),'13:29');
assert.equal(edit('13:2',4,'deleteContentBackward'),'13:2');
assert.equal(edit('13',2,'deleteContentBackward'),'13');
assert.equal(edit('',0,'deleteContentBackward'),'');
assert.equal(edit('1329:30',2,'deleteContentBackward'),'13:29:30');
assert.equal(input.selectionStart,2);
assert.equal(edit('13:29:30',4,'insertText'),'13:29:30');
assert.equal(input.selectionStart,4);
console.log('Time input tests passed (automatic colons, paste, deletion, caret).');
