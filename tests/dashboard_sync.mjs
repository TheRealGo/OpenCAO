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
const historyCase = process.argv[3] === "--history" && JSON.parse(fs.readFileSync(0,"utf8"));
const visibility = process.argv[3] === "--visibility" && JSON.parse(fs.readFileSync(0, "utf8"));
let live = visibility ? visibility.snapshot : sequence && await exchange({read:true});
const script = fs.readFileSync(process.argv[2] || "src/cao_control_plane/static/dashboard.js","utf8");
const elements = new Map(), streams = [], snapshots = [], reports = [], posts = [], warnings = [];
let selection = {isCollapsed:true};
class Node {
  constructor(name) {
    this.nodeName = name;
    this.style = {};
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
  scrollIntoView(){document.scrolled=this;}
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
const pending=new Map();
const window={innerWidth:Number(process.argv[4]) || 1100,scrollTo({top}){this.scrollY=top;},location:{hash:visibility?.restore ? "#goal-history" : visibility ? "#project-board" : ""},history:{replaceState(value){this.state=value;},pushState(value,_,hash){this.state=value;window.location.hash=hash;}},
  addEventListener(event,fn){window[event]=fn;},getSelection:()=>selection,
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
let cursor=1,mode="",release,can_request=true,reply;
const digest=n=>Number(n).toString(16).padStart(64,"0");
let historyBatch=0;
const reads=[];
async function fetch(url,options){
  if(historyCase && url.includes("work-history?")){
    const params=new URLSearchParams(url.split("?")[1]);
    const ref=params.get("work");
    const older=params.get("before");
    reads.push([ref,older]);
    const item=i=>({history_reference:digest(i),worker_label:i===1?"甲":"乙",work_title:"依頼"+i,
      completed_at:"2026-10-01T00:00:00Z",state:"completed"});
    const entries=["instruction","report","review"].map((kind,i)=>({
      reference:digest(20+i),kind,text:["指示本文","報告本文","審査本文"][i]}));
    return {ok:true,json:async()=>ref ? {work:item(ref===digest(1)?1:2),entries,
      session_availability:ref===digest(1)?"ready":"missing"} :
      !historyBatch ? {items:[]} : older ? {items:[item(2)]} :
      {items:[item(1)],has_more:true,next_before:"previous"}};
  }
  if(historyCase && url.includes("/history?"))return {ok:true,json:async()=>({items:[{event:{type:"fixture.changed"}}]})};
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
    reports.push([body.cursor,body.snapshot_digest===digest(body.cursor),get("boards").textContent.includes(b.worker_label),mode]);
    const ok=mode!=="report";if(!ok)mode="";
    return {ok,status:ok?204:503};
  }
  if(url.endsWith("/requests")){
    posts.push(JSON.parse(options.body));
    if(visibility) {
      live = visibility.after;
      return {status:visibility.status};
    }
    if(mode==="sending") return new Promise(resolve => { reply=resolve; mode=""; });
    if(sequence) live = await exchange({request:posts.at(-1)});
    return {status:202};
  }
  if(url.includes("work-history?work=")) {
    const id=new URLSearchParams(url.split("?")[1]).get("work");
    return new Promise(resolve=>pending.set(id,resolve));
  }
  if(process.argv[3]==="--boards" && url.includes("/work-history?limit="))
    return {ok:true,json:async()=>({items:op.recently_completed})};
  if(url.includes("/history?"))history++;
  return {ok:true,json:async()=>({items:[]})};
}
// Use the real template's ID ancestry, including hidden page containers.
const transitions=[];
if (visibility?.layout || historyCase) {
  window.location.hash=historyCase ? "#history-page" : "#project-board";
  for (const [id,[parent,hidden,tag,label]] of Object.entries(historyCase?.layout || visibility.layout)) {
    if(tag) get(id).tagName=tag;
    if(label) get(id).textContent=label;
    get(id).hidden=hidden;
    if (parent) get(parent).append(get(id));
  }
  window.history.pushState=function(state,_,hash) {
    transitions.push([window.location.hash,this.state]);
    this.state=state;
    window.location.hash=hash;
  };
  Node.prototype.getClientRects=function() {
    for(let n=this;n;n=n.parent) {
      if(n.hidden || (n.parent?.nodeName==="details" && !n.parent.open && n!==n.parent.children[0])) return [];
    }
    return [1];
  };
  Node.prototype.querySelectorAll=function(selector){
    assert.equal(selector,"[data-map-key]");
    const all=n=>[...(n.hasAttribute("data-map-key")?[n]:[]),...n.children.flatMap(all)];
    return all(this);
  };
  document.querySelectorAll=selector=>{
    if(selector!=="[data-map-key]") return [];
    const keys=n=>[...(n.hasAttribute("data-map-key")?[n]:[]),...n.children.flatMap(keys)];
    return ["project-board","history-page","current-workers"].flatMap(id=>keys(get(id)));
  };
}
// Isolated contract for the separately supplied Worker list. Never enabled
// by default or by the Playwright check against the integrated source.
const foldMode=process.argv[4];
const probe=foldMode==="--closed-control" || foldMode==="--closed-candidate";
let source=script;
const visits=[];
if (probe) {
  assert.ok(visibility?.pair && visibility.layout);
  const anchor="      target.focus({preventScroll: true});";
  assert.equal(script.split(anchor).length,2);
  assert.ok(script.indexOf(anchor)>script.indexOf("function jump("));
  assert.ok(script.indexOf(anchor)<script.indexOf("function prepareMaps("));
  source=script.replace(anchor,"      window.standardVisit(target);\n"+anchor);
  window.standardVisit=target=>{
    if (target.className!=="worker-card") return;
    visits.push(target);
    target.children.find(n=>n.className==="worker-details").open=true;
  };
}
const space=process.argv[3]==="--space" && await import("./dashboard_space.mjs");
const frames=new Map();
let clockMs=0;
if(space){
  live=space.fixture();
  window.history.pushState=function(state,_,hash){this.saved=this.state;this.state=state;window.location.hash=hash;};
  window.location.hash="#project-board";
  window.matchMedia=()=>({get matches(){return window.reduce;}});
  window.requestAnimationFrame=cb=>{frames.set(++token,cb);return token;};
  window.cancelAnimationFrame=id=>frames.delete(id);
  // Only the dense projection probe uses the dashboard's bounded content width.
  // Page placement and actual viewport dimensions require --browser-dense.
  const dense=["--dense","--skew"].includes(process.argv[5]);
  const originProbe=["--origin","--axes"].includes(process.argv[6]);
  Object.defineProperties(Node.prototype,{
    clientWidth:{get(){return dense?Math.min(1198,window.innerWidth-(originProbe && window.innerWidth>620?50:28)):window.innerWidth-48;}},
    clientHeight:{get(){return dense?(window.innerWidth<640?378:window.innerWidth===1280?315:originProbe?405:475):420;}},
    offsetHeight:{get(){return 32+18*Math.ceil(this.textContent.length/10);}}
  });
  const keyed=n=>[...(n.hasAttribute("data-map-key")?[n]:[]),...n.children.flatMap(keyed)];
  Node.prototype.querySelectorAll=function(){return keyed(this);};
  Node.prototype.getClientRects=()=>[1];
  document.querySelectorAll=()=>[...elements.values()].flatMap(keyed);
}
vm.runInNewContext(source,{window,navigator:{platform:historyCase?"MacIntel":"Linux"},document,ResizeObserver,fetch,EventSource,AbortController,URLSearchParams,Intl,Option:class extends Node{}});
await tick();
const sync=(id=++cursor)=>streams.at(-1)["dashboard-synced"]({lastEventId:String(id)});
const step=async()=>{sync();await tick();};
const find=(el,match)=>match(el)?el:el.children.map(n=>find(n,match)).find(Boolean);
if(space){
  const advance=ms=>{
    clockMs+=ms;
    const current=[...frames.values()];
    frames.clear();
    for(const cb of current) cb(clockMs);
  };
  await space.exercise({get,find,window,document,live,step,width:window.innerWidth,frames,advance});
  process.exit(0);
}
if (historyCase) {
  const visit=hash=>{window.location.hash="#"+hash;window.hashchange();};
  const shown=id=>get(id).getClientRects().length>0;
  const extras=["goal-inbox","projects","goal-list","goal-history","restore-result",
    "inactive-section","runtime-section","history-section"];
  const ordinary=()=>{
    assert.ok(shown("recently-completed-section"));
    assert.equal(get("history-title").textContent,"作業の履歴");
    assert.deepEqual(extras.filter(shown),[]);
  };
  const tab=()=>{
    window.scrollY=935;
    let prevented=false;
    get("history-tab").onclick({button:0,preventDefault(){prevented=true;}});
    assert.ok(prevented);
    assert.equal(window.scrollY,0);
    ordinary();
  };
  // Simulate an update that independently reveals every auxiliary child.
  for(const id of extras)get(id).hidden=false;
  console.log(window.innerWidth,"navigation",get("history-tab").textContent,
    "headings",historyCase.headings,"exposed if populated",extras.filter(shown));
  if(historyCase.baseline) {
    assert.equal(extras.filter(shown).length,extras.length);
    process.exit(0);
  }
  assert.equal(historyCase.headings,1);
  assert.equal(get("history-tab").textContent,"作業の履歴");
  ordinary();
  assert.ok(shown("history-empty") && !shown("work-reader"));
  assert.match(get("history-empty").textContent,/まだ/);
  for(const [hash,visible] of [["goal-history","goal-history"],["archived-goals","goal-history"],
    ["goal-list","goal-list"],["goal-unplaced","goal-inbox"],["project-list","projects"],
    ["inactive-section","inactive-section"],["runtime-section","runtime-section"],["history-section","history-section"]]){
    visit(hash);
    assert.ok(shown(visible) && !shown("recently-completed-section"),hash);
    tab();
  }
  tab();
  visit("recently-completed-section"); ordinary();
  historyBatch++;
  await step();
  assert.ok(shown("history-refresh"));
  get("history-refresh").onclick();await tick();
  assert.ok(shown("history-more") && shown("reader-session"));
  assert.equal(get("reader-session").getAttribute("href"),"cao-session://work/"+digest(1));
  await get("history-more").onclick();
  assert.ok(reads.some(([,before])=>before==="previous"));
  const search=get("history-search"), index=get("recently-completed");
  for(const value of ["乙","依頼2","なし"]){
    search.value=value;search.oninput();
    assert.equal(index.children.length,value==="なし"?0:1);
    if(value==="なし")assert.match(get("history-empty").textContent,/該当/);
    else assert.match(index.textContent,/依頼2/);
  }
  search.value="乙";search.oninput();
  const button=index.children[0].children[0];
  button.focus();button.onclick();await tick();
  assert.equal(window.location.hash,"#work-reader/"+digest(2));
  assert.equal(document.activeElement,get("work-reader"));
  assert.ok(!shown("reader-session"));
  assert.match(get("reader-content").textContent,/指示本文.*報告本文.*審査本文/);
  const record=get("reader-content").children[0];
  await step();
  assert.equal(get("reader-content").children[0],record);
  assert.equal(search.value,"乙");
  ordinary();
  [window.location.hash,window.history.state]=transitions.pop();window.hashchange();
  assert.equal(window.location.hash,"#recently-completed-section");ordinary();
  assert.equal(document.activeElement,button);
  assert.equal(search.value,"乙");
  visit("work-reader/"+digest(1));await tick();
  assert.match(get("reader-content").textContent,/依頼1/);
  assert.ok(shown("reader-session"));
  assert.equal(posts.length,0);
  visit("goal-history");
  await step();
  assert.ok(!shown("recently-completed-section"));
  tab();
  await step();
  ordinary();
  console.log("Empty, 8 auxiliary links, legacy index, top, search, older work, review, session gate, back, direct, delta OK");
  process.exit(0);
}
if (process.argv[3] === "--compact") {
  const visibleText=n=>n.hidden ? "" : n.nodeType===3 ? n.data :
    (n.nodeName==="details" && !n.open ? n.children.slice(0,1) : n.childNodes).map(visibleText).join("");
  const byClass=(node,name)=>find(node,n=>n.className===name);
  const boards=get("boards");
  const long="長い記録を確認する。".repeat(100);
  const conditions=["met","unverified","unmet"].map((verdict,i)=>({
    verdict,condition:"条件"+i,evidence:long,required:"観測",tasks:[{title:"予定",reason:long}]}));
  Object.assign(a,{worker_label:"担当甲",project_label:"P1",
    purpose_card:{purpose:long,outcome:"到達点",conditions,next_decision:"次の判断"},
    current_work_items:[{work_title:"進行中の仕事",instruction_text:long,latest_report_text:long}]});
  const staff=(name,n)=>Array.from({length:n},(_,i)=>({...card(name+i),project_label:name.slice(0,2)}));
  Object.assign(op,{working:[],ready:[a,...staff("P1r",1),...staff("P2r",5),...staff("P3r",1)],
    user_confirmation:staff("P2u",2).map(w=>({...w,attention_reason:"user-action-required"})),
    cao_processing:[...staff("P1c",6),...staff("P2c",6)],
    recently_completed:Array.from({length:20},(_,i)=>({worker_label:"担当甲",work_title:"完了"+i,
      project_label:i<13?"P1":"P2",history_reference:digest(100+i),display_label:"Work item "+i,
      latest_report_text:long, latest_cao_review_decision:"ok", dismiss_ref:digest(200+i)}))});
  const complete=Array.from({length:21},(_,i)=>({...card("done"+i),project_label:i<13?"P1":"P2",
    purpose_supervision_state:"achieved",current_work_items:[],completed_source:digest(300+i),
    completion_ref:digest(400+i),purpose_card:{purpose:"確認済み",outcome:"達成",conditions:[
      {condition:"納品",verdict:"met",evidence:long,tasks:[]}]}}));
  op.ready.push(...complete);
  await step();
  const sizes=boards.children.map(board=>board.children[1].children.map(col=>col.children[2].children.length));
  assert.deepEqual(sizes,[[2,0,0,0,6,13],[5,0,0,2,6,8],[1,0,0,0,0,0]]);
  assert.deepEqual(boards.children.map(b=>b.children[0].textContent),["P1 · 21人","P2 · 21人","P3 · 1人"]);
  assert.equal(get("worker-count").textContent,"43");
  const row=get("ready").children[0], closed=visibleText(row);
  const body=byClass(row,"worker-details");
  if(process.argv[5]==="--baseline") {
    assert.ok(!body);
    assert.match(closed,/大目的/);
    console.log("baseline visible text characters",closed.length,"sizes",JSON.stringify(sizes));
    process.exit(0);
  }
  assert.ok(body && !body.open, "initial worker details must be collapsed");
  const pages=[["workers","current-workers"],["history","history-page"],["board","project-board"]];
  const stack=[];
  const push=window.history.pushState;
  window.history.pushState=function(value,title,hash){
    stack.push(window.location.hash);
    push.call(this,value,title,hash);
  };
  const clickTab=(tab,id,y)=>{
    window.scrollY=y;
    let prevented=false;
    const previous=window.location.hash;
    const depth=stack.length;
    get(tab+"-tab").onclick({preventDefault(){prevented=true;}});
    // Native fragment alignment may still run after the hash handler.
    if(!prevented){
      window.location.hash="#"+id;
      window.hashchange();
      if(tab==="workers") window.scrollY=167;
    }
    assert.equal(window.scrollY,0,tab+" must not yield to fragment alignment");
    assert.equal(window.location.hash,"#"+id);
    assert.ok(prevented);
    assert.equal(stack.length,depth+Number(previous!=="#"+id));
    assert.equal(get(tab+"-tab").getAttribute("aria-current"),"page");
    assert.deepEqual(pages.filter(([,page])=>!get(page).hidden),[[tab,id]]);
  };
  window.location.hash="#project-board";window.hashchange();
  clickTab("board","project-board",0);
  clickTab("workers","current-workers",0);
  clickTab("board","project-board",2400);
  for(const pair of pages) {
    clickTab(...pair,2400);
    clickTab(...pair,2400);
  }
  get("workers-tab").onclick({ctrlKey:true,preventDefault(){assert.fail("modified click");}});
  assert.equal(window.location.hash,"#project-board");
  window.location.hash=stack.pop();window.hashchange();
  assert.ok(!get("history-page").hidden);
  console.log("short board reselect -> workers, scrollable tabs, history depth and back OK");
  window.location.hash="#ready-section";window.hashchange();
  assert.equal(document.scrolled,get("ready-section"));
  assert.match(closed,/担当甲.*1 \/ 3 達成/);
  assert.doesNotMatch(closed,/大目的|長い記録|進行中の仕事|着手|待機|次の判断/);
  assert.match(visibleText(boards),/依頼者の対応が必要/);
  const box=find(row,n=>n.type==="checkbox");
  box.checked=true;box.onchange();box.focus();
  body.open=true;body.ontoggle();
  const condition=byClass(body,"purpose-condition");
  condition.open=true;condition.ontoggle();
  assert.match(visibleText(row),/大目的.*長い記録.*予定.*次の判断.*進行中の仕事/);
  assert.ok(!byClass(row,"request-start") && !byClass(row,"request-wait") && !byClass(row,"request-comment"));
  row.ondragstart({dataTransfer:{setData(){}}});
  const foreign=boards.children[1].children[1].children[1];
  foreign.ondrop({preventDefault(){assert.fail("cross-project request");}});
  assert.ok(!get("request-dialog").open);
  assert.ok(!boards.children[0].children[1].children[5].ondrop);
  get("working-section").ondrop({preventDefault(){}});
  assert.equal(get("request-choice").value,"start");
  get("request-cancel").onclick();
  const move=byClass(row,"move-worker");
  move.value="start";move.onchange();
  assert.equal(get("request-choice").value,"start");
  assert.ok(get("request-choice").disabled);
  const note=get("request-note");
  note.value="keep";note.focus();
  conditions[1].verdict="met";
  a.project_label="P2";op.working.push(op.ready.shift());
  await step();
  assert.equal(byClass(boards.children[1].children[1].children[1],"worker-card"),row);
  assert.equal(byClass(row,"worker-details"),body);
  assert.ok(body.open && condition.open && box.checked);
  assert.ok(get("request-dialog").open && note.value==="keep" && document.activeElement===note);
  get("request-cancel").onclick();
  assert.equal(posts.length,0);
  body.open=false;body.ontoggle();
  await step();
  assert.match(visibleText(row),/2 \/ 3 達成/);
  assert.doesNotMatch(visibleText(row),/進行中の仕事|着手|大目的/);
  assert.ok(box.checked && !body.open);
  const member=find(get("project-list"),n=>n.getAttribute("data-map-key")==="member:a");
  member.focus();member.onclick();
  assert.equal(document.activeElement,row);
  assert.equal(document.scrolled,row);
  assert.ok(body.open && box.checked);
  assert.equal(get("worker-count").textContent,"43");
  const doneList=boards.children[0].children[1].children[5].children[2];
  const panel=byClass(doneList.children[0],"worker-details");
  assert.equal(get("completed-workers-count").textContent,"21");
  assert.equal(get("ready-count").textContent,"7");
  assert.match(visibleText(panel),/1 \/ 1 達成/);
  assert.ok(!panel.open && !boards.textContent.includes("完了0"));
  panel.open=true;panel.ontoggle();
  assert.match(visibleText(panel),/CAOが目的達成を確認済み/);
  assert.ok(!byClass(doneList.children[1],"worker-details").open);
  await step();
  assert.ok(panel.isConnected && panel.open && box.checked);
  const close=()=>byClass(panel,"close-worker").onclick();
  const send=()=>get("request-form").onsubmit({preventDefault(){}});
  close();assert.equal(get("request-choice").value,"finish");
  get("request-cancel").onclick();assert.equal(posts.length,0);
  close();complete[0].completion_ref=digest(999);await step();await send();
  assert.equal(posts.length,0);
  mode="sending";close();
  const posted=Promise.all([send(),send()]);await tick();
  const next=byClass(doneList.children[1],"worker-details");
  next.open=true;next.ontoggle();byClass(next,"close-worker").onclick();
  assert.ok(get("request-dialog").open && get("request-send").disabled);
  await send();assert.equal(posts.length,1);
  reply({status:202});await posted;await tick();
  assert.ok(!get("request-send").disabled);
  get("request-cancel").onclick();
  assert.deepEqual(posts,[{cards:["done0"],action:"finish",comment:"",completion_ref:digest(999)}]);
  assert.match(get("request-result").textContent,/終了は未確認/);
  assert.equal(doneList.children.length,13);
  close();assert.ok(!get("request-dialog").open);
  Object.assign(complete[0],{request_status:"pending",card_action:"finish",card_ref:"rotated"});
  await step();assert.ok(byClass(panel,"close-worker").disabled);
  byClass(next,"close-worker").onclick();
  op.ready=op.ready.filter(x=>x!==complete[0]);await step();
  assert.ok(!panel.isConnected && box.checked && body.open && next.open);
  await send();await tick();
  assert.deepEqual(posts[1],{cards:["done1"],action:"finish",comment:"",completion_ref:digest(401)});
  assert.equal(get("worker-count").textContent,"42");
  can_request=false;await step();
  assert.ok(!byClass(boards,"close-worker") && !byClass(boards,"move-worker"));
  console.log("mock width",window.innerWidth,"sizes",JSON.stringify(sizes),
    "43 workers including 21 done, 20 history records ignored; progress, move, cancel, stale, double, consecutive close, authority OK");
  process.exit(0);
}
if (process.argv[3] === "--boards") {
  const pages = ["project-board","current-workers","history-page"];
  const visible = expected => assert.deepEqual(pages.filter(id=>!get(id).hidden),[expected]);
  const done = (name, id) => ({history_reference:id.repeat(64),work_title:"Work "+id,
    worker_label:"Same",project_label:name,latest_report_summary:"Reviewed "+id,completed_at:"2026-10-01T00:00:00Z"});
  const alpha = done("Alpha","a"), beta = done("Beta","b");
  a.project_label="Alpha"; b.project_label="Beta";
  a.worker_label=b.worker_label="Same";
  Object.assign(op,{ready:[a],working:[b],user_confirmation:[c],stopped_or_failed:[{...card("d"),project_label:"Alpha"}],
    cao_processing:[{...card("e"),project_label:"Beta"}],inactive_workers:[card("z")],recently_completed:[alpha,beta]});
  op.ready.push(...[alpha,beta].map((w,i)=>({...card("closed"+i),project_label:w.project_label,
    purpose_text:w.latest_report_summary,completed_source:w.history_reference,
    purpose_supervision_state:"achieved", current_work_items:[]})));
  await step();
  const boards = get("boards");
  const columns = i=>boards.children[i].children[1].children;
  const items = (i,j)=>columns(i)[j].children[2].children;
  const sizes = ()=>boards.children.map((_,i)=>columns(i).map((_,j)=>items(i,j).length));
  const request = ref=>find(boards,n=>n.getAttribute("data-map-key")==="select:"+ref);
  const visit = hash=>{window.location.hash="#"+hash; window.hashchange();};
  const active = (page,tab) => {
    visible(page);
    assert.deepEqual(["workers","board","history"].filter(k=>get(k+"-tab").getAttribute("aria-current")==="page"),[tab]);
    assert.equal(window.scrollY,0);
  };
  active("current-workers","workers");
  window.scrollY=810;
  get("workers-tab").onclick({preventDefault(){}});
  active("current-workers","workers");
  const trail=[window.location.hash];
  for(const [tab,page] of [["board","project-board"],["history","history-page"]]){
    window.scrollY=721;
    get(tab+"-tab").onclick({preventDefault(){}});
    active(page,tab);
    trail.push(window.location.hash);
  }
  assert.deepEqual(trail,["","#project-board","#history-page"]);
  for(const i of [1,0,1,2]){
    window.location.hash=trail[i];window.hashchange();
    active(trail[i].slice(1)||"current-workers",["workers","board","history"][i]);
    await step();
    active(trail[i].slice(1)||"current-workers",["workers","board","history"][i]);
  }
  visit("project-board");
  visible("project-board");
  visit("working-section");
  visible("current-workers");
  assert.equal(document.scrolled,columns(1)[1]);
  assert.equal(get("worker-count").textContent,"7");
  assert.deepEqual(boards.children.map(b=>b.children[0].textContent),["Alpha · 3人","Beta · 3人","未分類 · 1人"]);
  const initial = sizes();
  assert.deepEqual(initial,[[1,0,1,0,0,1],[0,1,0,0,1,1],[0,0,0,1,0,0]]);
  for (const [i,row] of initial.entries()) {
    assert.deepEqual(columns(i).map(c=>c.children[0].textContent.split(" ")[0]),
      ["待機・再開可能","Worker作業中","停止・異常","あなたの確認待ち","CAOが処理中","完了"]);
    row.forEach((count,j)=>assert.equal(columns(i)[j].children[1].hidden,!!count));
  }
  get("project-jump").selectedIndex=3;
  get("project-jump").onchange();
  assert.equal(document.activeElement,boards.children[2].children[0]);
  const check=request("a");
  check.checked=true;check.onchange();
  const link=find(items(0,5)[0],n=>n.className==="worker-details");
  assert.match(link.textContent,/Reviewed a/);
  assert.equal(link.nodeName,"details");
  assert.ok(!link.open);
  link.open=true;link.ontoggle();
  visible("current-workers");
  assert.ok(!find(link,n=>n.className==="dismiss-completion"));
  const historyLink=panel=>find(panel,n=>n.textContent==="履歴で確認" && n.nodeName==="button");
  historyLink(link).focus();historyLink(link).onclick();
  visible("history-page");
  const previous=window.location.hash;
  assert.equal(previous,"#work-reader/"+alpha.history_reference);
  a.project_label="Beta";op.working.push(op.ready.shift());
  op.recently_completed.reverse();
  await step();
  assert.equal(window.location.hash,previous);
  assert.equal(request("a"),check);
  assert.ok(check.checked && !request("b").checked);
  visit("current-workers");
  assert.equal(items(1,1)[1],find(boards,n=>n.getAttribute("data-map-key")==="card:a"));
  assert.ok(link.open && link.isConnected);
  historyLink(items(1,5)[0]).onclick();
  const answer=work=>pending.get(work.history_reference)({ok:true,json:async()=>({work,entries:[]})});
  answer(beta);await tick();answer(alpha);await tick();
  assert.match(get("reader-content").textContent,/Work b/);
  assert.doesNotMatch(get("reader-content").textContent,/Work a/);
  visit(previous.slice(1));answer(alpha);await tick();
  assert.match(get("reader-content").textContent,/Work a.*Reviewed a/);
  get("history-refresh").onclick();await tick();
  answer(alpha);await tick();
  get("history-search").value="Work b";
  get("history-search").oninput();
  assert.match(get("recently-completed").textContent,/Work b/);
  assert.doesNotMatch(get("recently-completed").textContent,/Work a/);
  get("history-search").value="";
  get("history-search").oninput();
  visit("current-workers");
  get("request-batch").onclick();
  a.card_ref="rotated";await step();
  await get("request-form").onsubmit({preventDefault(){}});
  assert.equal(posts.length,0);
  assert.ok(!request("rotated").checked);
  console.log(JSON.stringify({initial,after:sizes(),workers:7,history:"B then A; stale A ignored",stalePosts:posts.length}));
  process.exit(0);
}
function chooseProject(project) {
  const select = get("map-project");
  select.value = project.display_ref;
  select.onchange();
  assert.equal(get("goal-maps").children.filter(c=>!c.hidden).length,1);
  assert.equal(get("goal-maps").children.find(c=>!c.hidden).children[0].textContent,project.project_label);
}
if (visibility?.pair) {
  const dialog=get("goal-popup");
  const key=(el,value)=>find(el,n=>n.getAttribute("data-map-key")===value);
  const product=name=>live.operator.goal_maps.find(m=>m.project_label===name);
  const branch=name=>product(name).instructions[0].goal;
  const worker=ref=>live.operator.shared_goals.find(g=>g.display_ref===ref).nodes.flatMap(n=>n.links)[0].worker;
  const a=branch("製品A"), b=branch("製品B");
  assert.notEqual(worker(a), worker(b));
  const board=get("goal-maps");
  const click=id=>key(board,"branch:"+id);
  const summary=()=>find(dialog,n=>n.className==="popup-summary");
  const close=()=>find(dialog,n=>n.textContent==="閉じる").onclick();
  const port=find(board,n=>n.className==="branch-viewport");
  port.scrollLeft=83;port.scrollTop=123;
  if (visibility.activity) {
    const project=product("製品B");
    chooseProject(project);
    const goal=project.steps.find(s=>s.relation==="root").goal;
    const own=Object.values(live.operator).filter(Array.isArray).flat()
      .find(w=>w.display_ref===worker(b) && w.current_work_items);
    const work=own.current_work_items.find(w=>w.history_reference===project.instructions[0].display_ref);
    assert.ok(work);
    const current=id=>find(click(id),n=>n.className==="branch-activity").textContent;
    assert.equal(current(b),"進行中");
    console.log("Owner snapshot matched Work:",work.state,work.attempt_state,work.trajectory,work.attention_owner,current(b));
    const section=board.children.find(c=>!c.hidden);
    const grid=find(section,n=>n.className==="branch-grid");
    const region=find(section,n=>n.className==="branch-viewport");
    Object.assign(region,{clientWidth:320,clientHeight:460,scrollLeft:34,scrollTop:67});
    grid.getBoundingClientRect=()=>({width:0});
    find(section,n=>n.textContent==="拡大").onclick();
    assert.equal(grid.style.zoom,"1.25");
    const initial=[region.scrollLeft,region.scrollTop];
    click(b).onclick();
    const link=key(dialog,"assignee:"+b+":"+worker(b));
    link.focus();
    // Modify only the anonymous snapshot. The second Work is on a separate goal.
    const parallel={history_reference:digest(701),attempt_state:"working",state:"active"};
    own.current_work_items.push(parallel);
    project.instructions.push({display_ref:parallel.history_reference,goal,title:"非表示の作業",source:"cao"});
    Object.assign(work,{state:"active",attempt_state:"working",attention_owner:"worker",
      trajectory:"advancing",cao_supervision_state:null,status_request_state:null});
    for(const [fields,expected] of [
      [{},"進行中"],[{trajectory:"stalled"},"停滞"],
      [{trajectory:"advancing",state:"suspended"},"停止"],
      [{state:"waiting_user",attention_owner:"user"},"判断待ち"],
      [{state:"active",attempt_state:null,trajectory:"untracked",attention_owner:null},"状況不明"],
      [{history_reference:digest(702),attempt_state:"working"},"現在の作業情報なし"]
    ]) {
      if (fields.state==="suspended") {
        live.operator.shared_goals.find(g=>g.display_ref===goal).title+=" 更新";
      }
      // One stalled Work can move the whole card to the stopped lane.
      // Do not transfer that classification to a concurrent Work.
      if (fields.trajectory==="stalled" || fields.state==="suspended") {
        const source=["working","stopped_or_failed"].find(k=>live.operator[k].includes(own));
        live.operator[source].splice(live.operator[source].indexOf(own),1);
        live.operator[fields.trajectory==="stalled"?"stopped_or_failed":"working"].push(own);
      }
      Object.assign(work,fields);
      await step();
      assert.equal(current(b),expected);
      assert.equal(current(goal),"進行中");
      assert.equal(click(goal).getAttribute("aria-pressed"),"false");
      assert.equal(click(b).getAttribute("aria-pressed"),"true");
      assert.ok(dialog.open);
      assert.equal(document.activeElement,key(dialog,"assignee:"+b+":"+worker(b)));
      assert.equal(get("map-project").value,project.display_ref);
      const visible=board.children.find(c=>!c.hidden);
      const frame=find(visible,n=>n.className==="branch-viewport");
      assert.deepEqual([frame.scrollLeft,frame.scrollTop],initial);
      assert.equal(find(frame,n=>n.className==="branch-grid").style.zoom,"1.25");
      assert.doesNotMatch(board.textContent+dialog.textContent,/非表示の作業|午後の照合|依頼B/);
      console.log("Projected update:",live.operator.stopped_or_failed.includes(own)?"stopped lane":"working lane",current(goal),expected,"popup focus, 125%, offsets",initial);
    }
    close();
    assert.equal(document.activeElement,click(b));
    process.exit(0);
  }
  const expectedOpen=foldMode==="--closed-candidate";
  const cards=new Map();
  if (probe) {
    assert.equal(get("boards").children.length,2);
    for (const board of get("boards").children) assert.equal(board.children[1].children.length,6);
    for(const ref of [a,b]) {
      const card=key(get("boards"),"card:"+worker(ref));
      const work=card.children.find(n=>n.classList.includes("work-summary"));
      const check=find(card,n=>n.type==="checkbox");
      assert.ok(work && check && !check.disabled);
      const details=new Node("details");
      details.className="worker-details";
      details.open=false;
      details.append(new Node("summary"),work);
      card.append(details);
      cards.set(ref,{card,work,check,details});
    }
    // Exercise the standard link on the same card as a positive control.
    key(get("project-list"),"member:"+worker(b)).onclick();
    assert.equal(visits.pop(),cards.get(b).card);
    assert.ok(cards.get(b).work.getClientRects().length);
    cards.get(b).details.open=false;
    [window.location.hash,window.history.state]=transitions.pop();
    window.hashchange();
    console.log("Standard link control opened B on the existing two six-column boards.");
  }
  for(const [name,ref,other] of [["製品A",a,b],["製品B",b,a]]) {
    if (probe) {
      const {check}=cards.get(other);
      check.checked=true;
      check.onchange();
      get("request-note").value="保存中の入力";
      assert.ok([...cards.values()].every(c=>!c.details.open));
    }
    chooseProject(product(name));
    const button=click(ref);
    assert.equal(button.nodeName,"button");
    button.focus();
    const before=document.scrolled;
    // Model the default Enter activation of an HTML button.
    let prevented=false;
    button.onkeydown({key:"Enter",preventDefault(){prevented=true;}});
    if(!prevented) button.onclick();
    assert.ok(dialog.open);
    assert.equal(document.scrolled,before);
    assert.equal(get("project-board").hidden,false);
    assert.equal(button.getAttribute("aria-pressed"),"true");
    assert.equal(click(other).getAttribute("aria-pressed"),"false");
    assert.equal(summary().textContent,"受付担当");
    assert.doesNotMatch(dialog.textContent,/依頼[AB]|タスク|集計|午後|登録なし|観測|履歴|未整理|[a-f0-9]{8}/);
    assert.ok(!find(dialog,n=>n.nodeName==="details"));
    assert.ok(!find(get("project-board"),n=>n.id==="goal-list"));
    assert.ok(!summary().textContent.includes(ref===a?"依頼B":"依頼A"));

    const person=worker(ref),link=key(dialog,"assignee:"+ref+":"+person);
    link.onclick();
    assert.equal(get("current-workers").hidden,false);
    const card=key(get("boards"),"card:"+person);
    if (probe) {
      const target=cards.get(ref),peer=cards.get(other);
      assert.equal(target.card,card);
      assert.equal(target.details.open,expectedOpen);
      assert.equal(Boolean(target.work.getClientRects().length),expectedOpen);
      assert.equal(visits.length,expectedOpen?1:0);
      if (expectedOpen) assert.equal(visits.pop(),card);
      assert.equal(peer.details.open,false);
      assert.equal(peer.work.getClientRects().length,0);
      assert.equal(peer.check.checked,true);
      assert.equal(peer.check.isConnected,true);
      assert.equal(get("request-note").value,"保存中の入力");
      assert.equal(posts.length,0);
      console.log(name,"one click, standard visits",Number(expectedOpen),"visible work and plan",expectedOpen,
        "other closed, selection and draft intact, no post");
    }
    assert.equal(document.activeElement,card);
    assert.equal(document.scrolled,card);
    assert.ok(card.textContent.includes(name));
    assert.ok(card.textContent.includes("受付担当"));
    assert.ok(card.textContent.includes(product(name).instructions[0].title));
    assert.doesNotMatch(card.textContent,ref===a?/依頼B|午後の照合/:/依頼A/);
    assert.match(card.textContent,ref===a?/次の予定登録なし/:/次の予定午後の照合を行う/);
    assert.equal(get("boards").textContent.split("午後の照合を行う").length,2);
    assert.doesNotMatch(get("history-page").textContent,/午後の照合を行う/);
    [window.location.hash,window.history.state]=transitions.pop();
    window.hashchange();
    assert.ok(dialog.open);
    assert.equal(document.activeElement,key(dialog,"assignee:"+ref+":"+person));
    close();
    assert.equal(document.activeElement,button);
    assert.deepEqual([port.scrollLeft,port.scrollTop],[83,123]);
    if (probe) cards.get(ref).details.open=false;
  }
  const work=visibility.reader.work.history_reference;
  const current=key(get("boards"),"card:"+worker(b));
  const historyButton=key(current,"history:"+work);
  historyButton.focus();
  historyButton.onclick();
  pending.get(work)({ok:true,json:async()=>visibility.reader});
  await tick();
  const content=get("reader-content");
  assert.doesNotMatch(content.textContent,/午後の照合を行う/);
  assert.ok(!find(content,n=>n.className==="work-summary"));
  const owner=key(content,"history-owner:"+work);
  assert.equal(owner.textContent,"受付担当");
  owner.onclick();
  assert.equal(document.activeElement,current);
  assert.equal(get("current-workers").hidden,false);
  console.log("Active B reader: history link returns to B card, no copy of current work summary or plan.");
  window.history.state=null;
  window.location.hash="#project-board";
  window.hashchange();
  chooseProject(product("製品A"));
  click(a).onclick();
  const old=key(dialog,"assignee:"+a+":"+worker(a));
  old.focus();
  live=visibility.after;
  await step();
  assert.equal(document.activeElement.textContent,"閉じる");
  assert.match(summary().textContent,/現在の担当なし/);
  assert.ok(!find(summary(),n=>n.getAttribute("data-map-key")?.startsWith("assignee:")));
  const priorVisits=visits.length;
  old.onclick();
  assert.equal(visits.length,priorVisits);
  assert.equal(get("current-workers").hidden,true);
  close();
  console.log("Names only, A work with no plan, B work with registered next boundary once in exact card. Enter (modeled): same display name A/B → distinct exact Worker cards → Back to popup → close to same branch, offsets 83/123. Refresh removed former assignee, stale click inert.");
  process.exit(0);
}
if (visibility) {
  const active=get("goal-list"), historyList=get("archived-goals");
  const action=root=>find(root,n=>n.className==="goal-visibility");
  const finish=root=>find(root,n=>n.className==="goal-finish");
  const {restore,zero,baseline,status}=visibility;
  const from=restore?historyList:active, to=restore?active:historyList;
  assert.ok(from.textContent.includes("達成"));
  assert.ok(!action(to));
  if (baseline) {
    assert.ok(!action(from));
    assert.equal(!!finish(from),!zero);
    console.log(JSON.stringify({archive:false,workerDialog:!!finish(from)}));
    process.exit(0);
  }
  const page = archived => {
    assert.equal(get("project-board").hidden,archived);
    assert.equal(get("history-page").hidden,!archived);
    assert.equal(get("current-workers").hidden,true);
  };
  const shown=(n,parent)=>{
    assert.ok(n && n.getClientRects().length, "target and ancestors must be visible");
    assert.ok(find(get(parent),e=>e===n), "wrong page ancestor");
    assert.deepEqual(["project-board","history-page","current-workers"].filter(id=>!get(id).hidden),[parent]);
  };
  if (visibility.layout) {
    const board=get("project-board"), past=get("history-page");
    const work=visibility.reader.work.history_reference;
    const product=name=>live.operator.goal_maps.find(m=>m.project_label===name);
    const branch=product("製品A").instructions.find(item=>item.display_ref===work).goal;
    const key=(root,id)=>find(root,n=>n.getAttribute("data-map-key")===id);
    const modal=get("goal-popup");
    const back=origin=>{
      [window.location.hash,window.history.state]=transitions.pop();
      window.hashchange();
      assert.equal(document.activeElement.getAttribute("data-map-key"),origin.getAttribute("data-map-key"));
      assert.ok(modal.open);
      page(false);
    };
    const overview=()=>find(modal,n=>n.className==="popup-summary");
    const close=()=>find(modal,n=>n.textContent==="閉じる").onclick();
    const beta=product("製品B").instructions[0].goal;
    const other=key(board,"branch:"+beta);
    const port=find(board,n=>n.className==="branch-viewport");
    port.scrollTop=147;port.scrollLeft=91;
    window.scrollY=295;window.scrollX=0;
    window.scrollTo=(x,y)=>{window.scrollX=x;window.scrollY=y;};
    const position=()=>assert.deepEqual([window.scrollY,port.scrollTop,port.scrollLeft],[295,147,91]);
    assert.ok(!find(board,n=>n.id==="goal-inbox"));
    assert.ok(find(past,n=>n.id==="goal-inbox"));
    assert.doesNotMatch(get("goal-maps").textContent,/未整理|案件未指定|依頼A|依頼B|[a-f0-9]{8}/);
    chooseProject(product("製品B"));
    shown(other,"project-board");
    const prior=document.scrolled;
    other.onclick();
    assert.ok(modal.open);
    assert.equal(document.scrolled,prior);
    page(false);
    assert.equal(overview().textContent,"受付担当");
    assert.doesNotMatch(overview().textContent,/依頼A/);
    const person=live.operator.shared_goals.find(g=>g.display_ref===beta).nodes.flatMap(n=>n.links)[0].worker;
    const worker=key(modal,"assignee:"+beta+":"+person);
    assert.equal(worker.title,"兼務");
    assert.doesNotMatch(modal.textContent,/依頼|午後の照合|集計|兼務.*兼務/);
    modal.scrollTop=37;
    worker.onclick();
    assert.ok(!modal.open);
    shown(document.activeElement,"current-workers");
    assert.equal(document.activeElement,key(get("boards"),"card:"+person));
    assert.match(document.activeElement.textContent,/受付担当/);
    window.scrollY=21;
    back(worker);
    assert.equal(modal.scrollTop,37);
    position();
    close();
    assert.equal(document.activeElement,other);
    chooseProject(product("製品A"));
    const root=key(board,"branch:"+product("製品A").steps.find(s=>s.relation==="root").goal);
    root.onclick();
    assert.match(overview().textContent,/現在の担当なし/);
    assert.doesNotMatch(overview().textContent,/過去の担当|受付担当|依頼B/);
    modal.oncancel({preventDefault(){}});
    assert.equal(document.activeElement,root);
    const origin=key(board,(restore?"history-goal:":"branch:")+branch);
    shown(origin,"project-board");
    origin.onclick();
    position();
    assert.equal(window.location.hash,"#project-board");
    assert.match(overview().textContent,/現在の担当なし/);
    assert.doesNotMatch(overview().textContent,/受付担当|依頼B/);
    assert.ok(!find(modal,n=>n.getAttribute("data-map-key")?.startsWith("assignee:")));
    assert.doesNotMatch(modal.textContent,/依頼A|過去の担当|履歴/);
    const records=key(modal,"goal-record:"+branch);
    records.onclick();
    page(true);
    assert.ok(!modal.open);
    const panel=find(from,n=>n.getAttribute("data-reading-key")==="goal:"+branch);
    shown(panel,"history-page");
    assert.ok(!get("recently-completed-section").getClientRects().length);
    assert.ok(panel.open);
    assert.match(panel.textContent,/過去の担当あり/);
    const requests=find(panel,n=>n.getAttribute("data-reading-key")==="requests:"+branch);
    requests.open=true;
    requests.ontoggle();
    const instruction=key(panel,"map-work:"+work);
    instruction.onclick();
    assert.equal(window.location.hash,"#work-reader/"+work);
    assert.equal(document.activeElement,get("work-reader"));
    shown(get("work-reader"),"history-page");
    assert.ok(!panel.getClientRects().length);
    pending.get(work)({ok:true,json:async()=>visibility.reader});
    await tick();
    shown(get("reader-content"),"history-page");
    assert.match(get("reader-content").textContent,/依頼A/);
    assert.doesNotMatch(get("reader-content").textContent,/依頼B/);
    [window.location.hash,window.history.state]=transitions.pop();
    window.hashchange();
    page(true);
    assert.equal(document.activeElement,instruction);
    back(records);
    position();
    assert.doesNotMatch(modal.textContent,/依頼A|過去の担当/);
    key(modal,"goal-record:"+branch).onclick();
    shown(action(from),"history-page");
  }
  const inHistory = !!visibility.layout || restore;
  page(inHistory);
  assert.equal(!!finish(from),!zero&&!restore);
  const trigger=()=>action(from);
  assert.equal(trigger().textContent,restore?"一覧に戻す":"履歴へ移す");
  const click=()=>trigger().onclick({preventDefault(){},stopPropagation(){}});
  window.confirm=()=>false;
  await click();
  assert.equal(posts.length,0);
  window.confirm=message=>{
    assert.match(message,/担当はクローズされず/);
    assert.ok(message.includes(visibility.title));
    return true;
  };
  await click();
  await tick();
  assert.equal(posts.length,1);
  page(inHistory);
  const result=get(inHistory?"restore-result":"goal-result");
  assert.ok(!result.hidden && result.textContent.includes(visibility.title));
  assert.match(result.textContent,
    status===409?/変更しませんでした/:status===403?/権限/:restore?/戻しました/:/移しました/);
  if(status===204){
    assert.ok(!action(from));
    assert.ok(action(to));
    assert.ok(to.textContent.includes(visibility.title));
    find(result,n=>n.nodeName==="button").onclick();
    const outside = restore && !visibility.layout;
    page(!restore || outside);
    assert.equal(window.location.hash,!restore?"#goal-history":outside?"#goal-inbox":"#shared-goals");
    if(restore) {
      assert.ok(get("goal-popup").open);
      assert.ok(find(get("goal-popup"),n=>n.getAttribute("data-map-key")==="goal-record:"+posts[0].display_ref));
    } else {
      assert.ok(document.activeElement.textContent.includes(visibility.title));
      assert.equal(document.scrolled.children[0],document.activeElement);
      if(visibility.layout) {
        shown(document.activeElement,"history-page");
        assert.ok(document.scrolled.open);
        assert.equal(document.scrolled.getAttribute("data-reading-key"),"goal:"+posts[0].display_ref);
        shown(action(to),"history-page");
      }
    }
    assert.equal(posts.length,1);
  } else {
    assert.ok(!find(result,n=>n.nodeName==="button"));
  }
  console.log(JSON.stringify(posts[0]));
  process.exit(0);
}
if (sequence && process.argv[4]==="person") {
  window.location.hash="#current-workers";window.hashchange();
  const panel=find(get("boards"),n=>n.className==="worker-details");
  panel.open=true;panel.ontoggle();
  const close=()=>find(panel,n=>n.className==="close-worker");
  const submit=()=>get("request-form").onsubmit({preventDefault(){}});
  close().onclick();get("request-cancel").onclick();assert.equal(posts.length,0);
  close().onclick();await Promise.all([submit(),submit()]);await tick();
  assert.equal(posts.length,1);
  assert.ok(panel.isConnected && panel.open && close().disabled);
  process.exit(0);
}
if (sequence) {
  window.location.hash="#history-page";
  window.hashchange();
  assert.equal(get("history-page").hidden,false);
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
    const ref=goals[index].display_ref;
    const panel=find(get("goal-list"),n=>n.getAttribute("data-reading-key")==="goal:"+ref);
    if (panel.hidden) {
      // The anonymous roster can have unplaced goals in the history inbox.
      const outside=find(get("goal-unplaced"),n=>n.getAttribute("data-reading-key")?.startsWith("outside:")
        && find(n,b=>b.getAttribute("data-map-key")==="branch:"+ref));
      outside.open=true;
      outside.ontoggle();
      find(outside,n=>n.getAttribute("data-map-key")==="branch:"+ref).onclick();
      find(get("goal-popup"),n=>n.getAttribute("data-map-key")==="goal-record:"+ref).onclick();
    }
    assert.ok(!panel.hidden && !get("history-page").hidden);
    const trigger=find(panel,n=>n.className==="goal-finish");
    trigger.focus();
    trigger.onclick({preventDefault(){},stopPropagation(){}});
    assert.ok(dialog.open);
    get("goal-clear").onclick();
    assert.ok(!checks()[target].disabled);
    checks()[target].checked=true;
    checks()[target].onchange();
  };
  get("goal-list").querySelector=selector=>find(get("goal-list"),n=>
    selector===`[data-map-key="${n.getAttribute("data-map-key")}"]`);
  const observe=stage=>console.error(stage, get("goal-count").textContent,
    "disabled",submit.disabled,"locked rows",checks().map(c=>Number(c.disabled)).join(""),"posts",posts.length);
  openGoal(1-second,0);
  mode="delay";
  await Promise.all([send(),send()]);await tick();
  assert.equal(posts.length,1);
  assert.equal(document.activeElement.getAttribute("data-map-key"),"finish-goal:"+goals[1-second].display_ref);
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
  assert.equal(document.activeElement.getAttribute("data-map-key"),"finish-goal:"+goals[second].display_ref);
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
  assert.ok(!submit.disabled && checks().at(-2).disabled && checks().at(-1).checked);
  if (checks().length === 3) {
    get("request-cancel").onclick();
    await send();
    assert.equal(posts.length,2);
    openGoal(second,2);
  } else {
    assert.match(get("goal-count").textContent,/一覧から外れました/);
  }
  await Promise.all([send(),send()]);await tick();
  assert.equal(posts.length,3);
  assert.equal(streams.length,1);
  assert.equal(document.activeElement.getAttribute("data-map-key"),"finish-goal:"+goals[second].display_ref);
  console.error("history, A/B/B focus restored, three accepted, snapshots", snapshots.length);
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
    get("boards").children.reduce((sum,board)=>sum+board.children[1].children[1].children[2].children.length,0)===op.working.length];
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
    early[kind]=[find(get("boards"),n=>n.nodeName==="h4" && n.textContent!==a.worker_label).textContent,reports.at(-1)[0]===String(cursor)];
    if(kind==="draw"){sync(cursor);await tick();}
    await advance(250);
  });
}
const open=()=>{const m=find(get("ready"),n=>n.className==="move-worker");m.value="start";m.onchange();};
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
const startGoal=()=>{
  window.location.hash="#history-page";
  window.hashchange();
  assert.equal(get("history-page").hidden,false);
  trigger().onclick({preventDefault(){},stopPropagation(){}});
};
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
mode="sending";
const posting=Promise.all([send(),send()]);
await tick();
startGoal();
assert.ok(get("request-dialog").open && submit.disabled && inputs()[0].disabled);
assert.match(get("goal-count").textContent,/送信中/);
const kept=inputs()[1];
kept.checked=true;
kept.onchange();
get("request-note").value="next";
await send();
assert.equal(posts.length,2);
assert.equal(get("request-batch").disabled,false);
assert.ok(normal.checked);
a.request_status="pending";a.card_action="finish";a.card_ref="pending";
await step();
assert.ok(inputs()[0].disabled && submit.disabled && kept.checked);
reply({status:202});
await posting;await tick();
a.request_status="handled";a.card_ref="done";
await step();
assert.match(get("goal-candidates").textContent,/CAO処理済み/);
assert.ok(kept===inputs()[1] && kept.checked && !submit.disabled);
assert.equal(get("request-note").value,"next");
goal.finish_ref=digest(503);
await step();await send();
const recheck=get("goal-recheck");
assert.ok(!recheck.hidden && submit.disabled);
recheck.onclick();
assert.ok(kept===inputs()[1] && kept.checked && !submit.disabled);
op.shared_goals=[];
await step();await send();
assert.ok(recheck.hidden && submit.disabled && kept.checked);
op.shared_goals=[goal];
await step();await send();
assert.ok(!recheck.hidden && submit.disabled);
recheck.onclick();
assert.ok(kept===inputs()[1] && kept.checked && !submit.disabled);
b.card_ref="changed";
await step();await send();
assert.ok(submit.disabled && !recheck.hidden);
recheck.onclick();
assert.ok(!inputs()[1].checked && submit.disabled);
assert.equal(posts.length,2);
console.log("POST overlap: pending before 202, handled, in-place review retained peer and cleared changed target.");
cancel();
assert.deepEqual(posts.slice(1),[{action:"finish",cards:["fresh"],comment:"keep",goal_finish_ref:digest(501)}]);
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
