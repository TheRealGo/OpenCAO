// Deterministic transport and DOM double. Actual native selection lives in dashboard_delta.mjs.
import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import { createInterface } from "node:readline";
const sequence = process.argv[3] === "--sequence";
const replies = sequence && createInterface({input:process.stdin})[Symbol.asyncIterator]();
async function exchange(payload) {
  console.log(JSON.stringify(payload));
  const {value,done} = await replies.next();
  assert.ok(!done);
  return JSON.parse(value);
}
let live = sequence && await exchange({read:true});
const script = fs.readFileSync(process.argv[2] || "src/cao_control_plane/static/dashboard.js","utf8");
const elements = new Map(), streams = [], snapshots = [], reports = [], posts = [], warnings = [];
let selection = {isCollapsed:true};
class Node {
  constructor(name) {
    this.nodeName = name;
    this.nodeType = name === "#text" ? 3 : 1;
    this.childNodes = [];
    this.attrs = new Map();
  }
  get children(){return this.childNodes.filter(n=>n.nodeType===1);}
  get firstChild(){return this.childNodes[0] || null;}
  get nextSibling(){const list=this.parent.childNodes;return list[list.indexOf(this)+1] || null;}
  get isConnected(){return !!(this.id || this.parent?.isConnected);}
  get length(){return this.data?.length;}
  get textContent(){return this.data ?? this.childNodes.map(n=>n.textContent).join("");}
  set textContent(v){
    this.replaceChildren();
    if(v) {const n=new Node("#text"); n.data=String(v);this.append(n);}
  }
  set className(v){this.setAttribute("class",v);if(v==="warning")warnings.push(this.textContent);}
  get className(){return this.getAttribute("class") || "";}
  get classList(){return this.className.split(" ");}
  get attributes(){return [...this.attrs].map(([name,value])=>({name,value}));}
  getAttributeNames(){return [...this.attrs.keys()];}
  hasAttribute(k){return this.attrs.has(k);}
  setAttribute(k,v){this.attrs.set(k,v);}
  removeAttribute(k){this.attrs.delete(k);}
  getAttribute(k){return this.attrs.get(k);}
  append(...items){for(const n of items)this.insertBefore(n,null);}
  replaceChildren(...items){for(const n of [...this.childNodes]) n.remove();this.append(...items);}
  insertBefore(n,at){
    if(n.parent)n.remove();
    n.parent=this;
    this.childNodes.splice(at?this.childNodes.indexOf(at):this.childNodes.length,0,n);
  }
  remove(){
    this.parent.childNodes.splice(this.parent.childNodes.indexOf(this),1);
    this.parent=null;
    if(!document.activeElement?.isConnected)document.activeElement=null;
    if(!selection.anchorNode?.isConnected)Object.assign(selection,{isCollapsed:true,anchorNode:null,focusNode:null});
  }
  focus(){document.activeElement=this;}
  showModal(){this.open=true;}
  setCustomValidity(){}
  close(){this.open=false;this.onclose?.();}
}
function select(anchorNode,anchorOffset,focusNode,focusOffset){
  Object.assign(selection,{anchorNode,anchorOffset,focusNode,focusOffset,isCollapsed:false,setBaseAndExtent:select});
}
const get=id=>{
  if(!elements.has(id))elements.set(id,Object.assign(new Node("div"),{id}));
  return elements.get(id);
};
const document={body:get("body"),createElement:name=>new Node(name),createElementNS:(_,name)=>new Node(name),getElementById:get};
class ResizeObserver { observe(){} disconnect(){} }
const timers=new Map();
let now=0, token=0, aborts=0, history=0;
const window={location:{hash:""},getSelection:()=>selection,
  setTimeout(fn,ms){timers.set(++token,{fn,at:now+ms});return token;},
  clearTimeout(id){timers.delete(id);}};
const tick=()=>new Promise(r=>setImmediate(r));
async function advance(ms){
  now+=ms;
  for(const [id,t] of timers)if(t.at<=now){timers.delete(id);t.fn();}
  await tick();
}
class EventSource {
  constructor(url){this.url=url;streams.push(this);}
  addEventListener(name,fn){this[name]=fn;}
  close(){this.closed=true;}
}
const card=id=>({worker_label:id,display_ref:id,card_ref:id,purpose_text:"abcdef".repeat(60),
  current_work_items:[{history_reference:id,instruction_text:"fixed",latest_report_text:"initial"}]});
const a=card("a"),b=card("b"),c=card("c"),op={working:[a,b],ready:[],inactive_workers:[],cao_processing:[],user_confirmation:[],stopped_or_failed:[],recently_completed:[]};
let cursor=1,mode="",release,can_request=true;
const digest=n=>Number(n).toString(16).padStart(64,"0");
async function fetch(url,options){
  if(url.endsWith("/snapshot")){
    const kind=mode;
    if(mode!=="report") mode="";
    snapshots.push([cursor,kind]);
    const data=structuredClone(live || {format:"cao-dashboard-read-model/v1",cursor:String(cursor),snapshot_digest:digest(cursor),operator:op,can_request});
    const block=()=>new Promise((resolve,reject)=>{
      release=resolve;
      options.signal.addEventListener("abort",()=>{aborts++;reject(Error("aborted"));});
    });
    if(kind==="delay")await block();
    if(kind==="auth")return {ok:false,status:401};
    if(kind==="draw")data.operator.ready=[{...c,purpose_card:{conditions:"invalid"}}];
    if(kind==="digest")data.snapshot_digest="";
    return {ok:kind!=="fetch",async json(){if(kind==="body")await block();return data;}};
  }
  if(url.endsWith("/rendered")){
    const body=JSON.parse(options.body);
    reports.push([body.cursor,body.snapshot_digest===digest(body.cursor),get("working").textContent.includes(b.worker_label),mode]);
    const ok=mode!=="report";if(!ok)mode="";
    return {ok,status:ok?204:503};
  }
  if(url.endsWith("/requests")){
    posts.push(JSON.parse(options.body));
    if(sequence) live = await exchange({request:posts.at(-1)});
    return {status:202};
  }
  if(url.includes("/history?"))history++;
  return {ok:true,json:async()=>({items:[]})};
}
vm.runInNewContext(script,{window,document,ResizeObserver,fetch,EventSource,AbortController,URLSearchParams,Intl,Option:class extends Node{}});
await tick();
const sync=(id=++cursor)=>streams.at(-1)["dashboard-synced"]({lastEventId:String(id)});
const step=async()=>{sync();await tick();};
const find=(el,match)=>match(el)?el:el.children.map(n=>find(n,match)).find(Boolean);
if (sequence) {
  let recovered = 0;
  const goals=live.operator.shared_goals;
  const second=goals.findIndex(g=>g.nodes[0].links.some(l=>l.role==="verify")===false);
  assert.ok(second>=0);
  const shared=goals[second].nodes[0].links[0].worker===goals[1-second].nodes[0].links[0].worker;
  console.error("receipt member in B",shared);
  const dialog=get("request-dialog"), submit=get("request-send");
  const checks=()=>get("goal-candidates").children.map(row=>row.children[0]);
  const send=()=>get("request-form").onsubmit({preventDefault(){}});
  const openGoal=(index,target)=>{
    const panel=get("goal-list").children[index];
    find(panel,n=>n.className==="goal-finish").onclick({preventDefault(){},stopPropagation(){}});
    assert.ok(dialog.open);
    get("goal-clear").onclick();
    assert.ok(!checks()[target].disabled);
    checks()[target].checked=true;
    checks()[target].onchange();
  };
  get("goal-list").querySelector=()=>null;
  const observe=stage=>console.error(stage, get("goal-count").textContent,
    "disabled",submit.disabled,"locked rows",checks().map(c=>Number(c.disabled)).join(""),"posts",posts.length);
  openGoal(1-second,0);
  mode="delay";
  await Promise.all([send(),send()]);await tick();
  assert.equal(posts.length,1);
  openGoal(second,1);
  observe("B before receipt redraw");
  assert.ok(submit.disabled);
  await send();
  assert.equal(posts.length,1);
  for(let i=0;i<30;i++)sync();
  mode="delay";
  release();await tick();
  observe("B during burst");
  release();await tick();
  observe("B after burst");
  if (submit.disabled) {
    get("request-cancel").onclick();
    openGoal(second,1);
    observe("B reopened");
    recovered++;
  }
  assert.ok(!submit.disabled && checks()[0].disabled===shared && !checks()[0].checked && checks()[1].checked);
  mode="body";
  await Promise.all([send(),send()]);await tick();
  openGoal(second,2);
  observe("B next before body");
  assert.ok(submit.disabled && checks()[0].disabled===shared);
  release();await tick();
  observe("B next after body");
  if (submit.disabled) {
    get("request-cancel").onclick();
    openGoal(second,2);
    observe("B next reopened");
    recovered++;
  }
  assert.ok(!submit.disabled && checks()[1].disabled && checks()[2].checked);
  get("request-cancel").onclick();
  await send();
  assert.equal(posts.length,2);
  openGoal(second,2);
  await Promise.all([send(),send()]);await tick();
  assert.equal(posts.length,3);
  assert.equal(streams.length,1);
  console.error("single page, three accepted, snapshots", snapshots.length);
  console.error("required reopen count", recovered);
  process.exit(recovered ? 1 : 0);
}
const [row,other]=get("working").children;
const box=find(row,n=>n.type==="checkbox");
box.checked=true;box.onchange();box.focus();
const details=find(row,n=>n.nodeName==="details");
details.open=true;details.ontoggle();
const text=find(row,n=>n.className==="reading-text").firstChild;
select(text,10,text,3);
const delta={};
for(const [name,change] of Object.entries({
  same:()=>{},other:()=>b.worker_label="second",
  field:()=>{a.current_work_items[0].latest_report_text="updated";a.project_label="sample";},
  add:()=>op.working.push(c),move:()=>op.ready.push(op.working.shift()),delete:()=>op.working.pop()
})){
  change();await step();
  const live=get(op.ready.length?"ready":"working").children[0];
  delta[name]=[live===row,other.isConnected,text.isConnected,selection.anchorNode===text &&
    selection.anchorOffset===10 && selection.focusNode===text && selection.focusOffset===3,
    document.activeElement===box,details.open && box.checked,
    live.textContent.includes(a.current_work_items[0].latest_report_text),
    get("working").children.length===op.working.length];
}
const counts={};
async function measure(name,fn){
  const start=[snapshots.length,reports.length,warnings.length,aborts];
  await fn();
  counts[name]=[snapshots.length,reports.length,warnings.length,aborts].map((n,i)=>n-start[i]);
}
await measure("burst",async()=>{for(let i=0;i<100;i++)sync();await tick();});
await measure("idle",()=>advance(90000));
await measure("inflight",async()=>{
  mode="delay";await step();
  for(let i=0;i<15;i++)sync();
  release();await tick();
});
await measure("slow",async()=>{
  mode="delay";await step();await advance(12000);release();await tick();await advance(250);
});
await measure("hung",async()=>{
  mode="delay";await step();await advance(22000);await advance(250);
});
await measure("body",async()=>{
  mode="body";await step();await advance(22000);await advance(250);release();await tick();
});
const early={};
for(const kind of ["fetch","draw","report","digest"]){
  await measure(kind,async()=>{
    b.worker_label=kind;mode=kind;await step();
    early[kind]=[find(get("working"),n=>n.nodeName==="h4").textContent,reports.at(-1)[0]===String(cursor)];
    if(kind==="draw"){sync(cursor);await tick();}
    await advance(250);
  });
}
const open=()=>find(get("ready"),n=>n.className==="request-start").onclick();
const send=()=>get("request-form").onsubmit({preventDefault(){}});
open();a.card_ref="new";await step();await send();await tick();
open();await Promise.all([send(),send()]);await tick();await send();await tick();
open();can_request=false;await step();await send();await tick();
await measure("reconnect",async()=>{
  const old=streams.at(-1);cursor++;old.onerror();old.onerror();await tick();
  old["dashboard-synced"]({lastEventId:"stale"});await tick();
});
const recovered=streams.at(-1).url.endsWith("after="+cursor);
assert.deepEqual(posts.map(p=>p.cards),[["new"]]);

// Same row and goal panel, but different request versions. Drive the real
// snapshot queue and retain both ordinary selection and the reading range.
const goal={display_ref:"g",title:"Goal",root:1,status:"met",finish_ref:digest(501),
  influences:[],nodes:[{title:"One",inputs:[],rule:"observe",status:"met",
    links:[{worker:"a",role:"produce"},{worker:"b",role:"use"}]}]};
op.shared_goals=[goal];
const trigger=()=>find(get("goal-list"),n=>n.className==="goal-finish");
get("goal-list").querySelector=()=>trigger();
const startGoal=()=>trigger().onclick({preventDefault(){},stopPropagation(){}});
const inputs=()=>get("goal-candidates").children.map(label=>label.children[0]);
const cancel=()=>get("request-cancel").onclick();
const submit=get("request-send");
await step();
assert.ok(!trigger());
can_request=true;
await step();
const original=trigger();
assert.ok(original);
a.card_ref="fresh";
await step();
assert.equal(trigger(),original);
const normal=find(get("ready"),n=>n.type==="checkbox");
normal.checked=true;normal.onchange();
startGoal();
const [first,second]=inputs();
get("goal-clear").onclick();
assert.ok(submit.disabled && !first.checked && !second.checked);
get("goal-select-all").onclick();
assert.ok(!submit.disabled && first.checked && second.checked);
second.checked=false;second.onchange();second.focus();
get("request-note").value="keep";
select(text,10,text,3);
mode="delay";
a.current_work_items[0].latest_report_text="unrelated report";
await step();
assert.ok(submit.disabled);
await send();
assert.equal(posts.length,1);
release();await tick();
assert.equal(trigger(),original);
assert.equal(inputs()[0],first);
assert.equal(inputs()[1],second);
assert.equal(document.activeElement,second);
assert.ok(first.checked && !second.checked && !submit.disabled && normal.checked);
assert.equal(get("request-note").value,"keep");
assert.ok(text.isConnected && selection.anchorNode===text && selection.anchorOffset===10 &&
  selection.focusNode===text && selection.focusOffset===3);
submit.focus();
mode="delay";await step();
assert.ok(submit.disabled);
document.activeElement=document.body; // Simulate native blur while disabled.
release();await tick();
assert.equal(document.activeElement,submit);
mode="delay";await step();
get("request-note").focus();
release();await tick();
assert.equal(document.activeElement,get("request-note"));
assert.equal(get("request-note").value,"keep");
assert.ok(!submit.disabled && !second.checked);
console.log("Delayed refresh: submit focus restored after blur, intervening note focus respected.");
await Promise.all([send(),send()]);await tick();
assert.deepEqual(posts.slice(1),[{action:"finish",cards:["fresh"],comment:"keep",goal_finish_ref:digest(501)}]);
assert.equal(get("request-batch").disabled,false);
assert.ok(normal.checked);
startGoal();
assert.ok(inputs()[0].disabled && !inputs()[0].checked);
b.request_status="pending"; // A different, unanticipated pending card still invalidates.
await step();await send();
assert.ok(submit.disabled && inputs().every(n=>n.disabled));
cancel();
startGoal();
assert.ok(inputs()[0].disabled && !inputs()[0].checked);
cancel();
b.request_status="";a.card_ref="handled";
await step();
startGoal();
op.shared_goals.push({...goal,display_ref:"other",status:"unmet",title:"Other"});
goal.finish_ref=digest(502);
await step();await send();
assert.ok(submit.disabled);
cancel();
startGoal();
assert.ok(inputs().every(n=>!n.checked));
inputs()[1].checked=true;inputs()[1].onchange();
can_request=false;
await step();await send();
assert.ok(!trigger() && submit.disabled);
cancel();
can_request=true;
await step();
startGoal();
await measure("auth",async()=>{mode="auth";await step();await advance(60000);});
await send();
assert.ok(submit.disabled);
assert.equal(posts.length,2);
console.log("Reused panel: fresh card, unrelated delayed update, dialog and range retained, one finish. Pending, overlap, revocation and 401 blocked.");
console.log(JSON.stringify({delta,counts,early,warnings,history,posts,snapshots,reports,
  streams:streams.map(s=>s.url),remaining:timers.size}));
for(const [name,values] of Object.entries(delta))assert.ok(values.every(Boolean),name);
assert.deepEqual(counts,{burst:[1,1,0,0],idle:[0,0,0,0],inflight:[2,2,0,0],slow:[1,1,0,0],hung:[2,1,1,1],
  body:[2,1,1,1],fetch:[2,1,1,0],draw:[2,1,1,0],report:[1,2,1,0],digest:[2,1,1,0],reconnect:[1,1,1,0],auth:[1,0,1,0]});
assert.deepEqual(early,{fetch:["second",false],draw:["fetch",false],report:["report",true],digest:["report",false]});
assert.equal(history,1);
assert.ok(reports.every(r=>r[1] && r[2]));
assert.equal(timers.size,0);
assert.equal(streams.length,2);
assert.ok(recovered && streams.at(-1).closed);
