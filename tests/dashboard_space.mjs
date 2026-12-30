// Public fixture only. No scoring, storage, live session or external requests.
import assert from "node:assert/strict";
import fs from "node:fs";
import {createRequire} from "node:module";

const ref=n=>n.toString(16).padStart(64,"0");
export function fixture(){
  const operator={working:[],ready:[],inactive_workers:[],cao_processing:[],user_confirmation:[],
    stopped_or_failed:[],recently_completed:[],shared_goals:[],goal_maps:[]};
  for(const [k,project_label] of [[100,"星の庭"],[200,"月の庭"]]){
    const worker=ref(k+9), id=i=>ref(k+i);
    operator.ready.push({worker_label:"案内役",project_label,display_ref:worker,current_work_items:[]});
    const goal=(i,title,x,y)=>({id:id(i),title,x,y,z:0,kind:"goal",status:"unmet",
      reason:"観察に必要",criterion:"同じ星が見える",effect:"観察ができる",
      required:true,available:false,preview:null,distance:null,remaining_x:null});
    const task=(i,owner,title,x,z,extra={})=>({...goal(i,title,x,owner===1?82:45),
      owner:id(owner),kind:"task",z,reason:"視界を確かめるため",criterion:"目印が読める",
      effect:"星の位置を特定できる",...extra});
    const nodes=[goal(0,"みんなで星空を観察する",145,0),goal(1,"観察場所を決める",100,82),
      goal(2,"案内を整える",110,45),goal(3,"空の見え方を調べる",50,65),
      task(4,1,"見晴らしを確認する",24,78,{available:true,preview:63,distance:115.1,remaining_x:121}),
      task(5,1,"安全な足場を確かめる",0,0,{status:"met"}),
      task(6,2,"夜道の目印を選ぶ",59,40),
      task(7,2,"予備の道を歩く",59,40,{required:false}),
      task(8,2,"新しい道を検討する",null,null,{required:false,status:"unverified"}),
      task(10,2,"別の目印を探す",72,18,{required:false})];
    const edge=(a,b,relation,selected)=>({source:id(a),target:id(b),relation,length:null,
      ...(relation==="alternative"?{group:"route"+b,selected}:{})});
    const edges=[edge(1,0,"requires"),edge(2,0,"requires"),edge(3,1,"requires"),
      edge(3,2,"requires"),edge(1,2,"supports"),edge(4,6,"supports"),edge(4,1,"requires"),edge(4,2,"supports"),
      edge(5,4,"requires"),edge(6,2,"alternative",true),edge(7,2,"alternative",false),
      edge(8,1,"alternative",null),edge(10,1,"alternative",null)];
    const steps=nodes.slice(0,4).map(n=>{
      operator.shared_goals.push({title:n.title,status:n.status,display_ref:n.id,root:1,influences:[],
        nodes:[{title:"空を確認",status:"unverified",rule:"observe",inputs:[],
          links:n.id===id(1)?[{worker,role:"produce"}]:[]}]});
      const parents=edges.filter(e=>e.source===n.id).map(e=>({parent:e.target,relation:e.relation}));
      return {goal:n.id,relation:"root",parent:null,...parents[0],additional_parents:parents.slice(1),past:[]};
    });
    operator.goal_maps.push({display_ref:id(20),project_label,steps,instructions:[],
      roadmap:{root:id(0),nodes,edges,unit:1,progress:34,remaining:145}});
  }
  return {operator,format:"cao-dashboard-read-model/v1",cursor:"1",snapshot_digest:ref(1)};
}

// One evaluated, available task on each of two required paths.
// A short X domain, repeated coordinates and shared prerequisites.
function densePlan(){
  const op=fixture().operator, board=op.goal_maps[0], plan=board.roadmap;
  const title=i=>("観察計画"+String(i).padStart(2,"0")+" · "+ "手順と観察場所を確かめ次の参加者に記録を渡す".repeat(3)).slice(0,i===18?66:40+i*7%27);
  const goals=Array.from({length:19},(_,i)=>({...plan.nodes[0],id:ref(300+i),title:title(i),
    x:i?30-5*Math.floor((i-1)/3):34,y:i?[100,65,65,85,50,25][(i-1)%6]:0}));
  const tasks=Array.from({length:22},(_,i)=>{
    const owner=goals[1+i%18];
    return {...plan.nodes[4],id:ref(400+i),owner:owner.id,title:i>=15&&i<17?"記録の確認":"観察タスク "+(i+1),
      x:owner.x-4,y:owner.y,z:[40,40,65,100,80,0][i%6],available:i>=15&&i<18,
      preview:20+i,remaining_x:null,distance:null};
  });
  const edges=[];
  const add=(a,b,relation="requires")=>edges.push({source:a.id,target:b.id,relation,length:null});
  goals.slice(1).forEach((g,i)=>add(g,goals[Math.max(0,i-2)]));
  tasks.forEach((t,i)=>add(t,goals[1+i%18]));
  for(let i=4;i<=18;i++) add(goals[i],goals[i-3+(i%3?1:-2)]);
  for(let i=0;i<5;i++) add(tasks[i],goals[2+i],"supports");
  op.goal_maps=[board];
  op.shared_goals=goals.map(n=>({...op.shared_goals[0],display_ref:n.id,title:n.title}));
  board.steps=goals.map(n=>{
    const parents=edges.filter(e=>e.source===n.id).map(e=>({parent:e.target,relation:e.relation}));
    return {goal:n.id,parent:null,relation:"root",...parents[0],additional_parents:parents.slice(1),past:[]};
  });
  Object.assign(plan,{root:goals[0].id,nodes:[...goals,...tasks],edges,remaining:34});
  return op;
}

function skewPlan(direct=false,digits=false){
  const op=densePlan(),plan=op.goal_maps[0].roadmap;
  const goals=plan.nodes.slice(0,19), tasks=plan.nodes.slice(19);
  const names="星空観察 会場選定 機材点検 天候判断 交通手段 避難経路 受付準備 安全確認 道順案内 定員確認 夜間照明 電源確保 記録方法 周知文面 当番調整 会場予約 視界調査 予備日程 設営手順".split(" ");
  const xs=[34,28,28,28,22,22,22,16,16,10,10,0,0,0,0,0,5,0,0];
  goals.forEach((g,i)=>{
    g.x=xs[i];
    g.title=names[i]+g.title.slice(4);
    op.shared_goals[i].title=g.title;
  });
  const owners=[2,3,4,6,7,9,16,2,3,4,6,7,9,7,9,16,7,9,9,16,16,16];
  // The exact direct case shares one XZ point (letter tags). Also exercise
  // two-digit tags by separating the tasks and exchanging two owner pairs.
  if(digits) [owners[0],owners[7],owners[10],owners[11]]=[6,7,2,2];
  const pairs=[[10,92],[10,93],[5,94],[5,95],[0,92],[0,93],[0,94],[10,92],[16,40],[10,96],[0,95],[0,96],[0,97],[0,98],[0,92],[5,100],[0,93],[0,94],[5,15],[0,95],[0,96],[0,97]];
  tasks.forEach((t,i)=>{
    const g=goals[direct && owners[i]===2 ? 0 : owners[i]];
    t.owner=g.id;t.y=g.y;[t.x,t.z]=pairs[i];
    if(digits) t.z=i===15?100:i===16?99:50+i;
    plan.edges.find(e=>e.source===t.id && e.relation==="requires").target=g.id;
  });
  return op;
}
// Same distribution and direct pair. Only the displayed titles change.
const outcomes=["受付票を発行する","座席を増やす","足場を補強する"];
const qualifiedTitles=[
  "申込者には案内が届き、対象外の人への送信がない。",
  "参加者の予約が一度だけ届き、取り消した予約の配送がない。",
  "だれが今何をやり、なぜ手伝いがいるかがわかる。",
  "15分以内に返信を受け取り、あとからでもすぐに読み返せる。",
  "３０ 秒以内に入場券を受け取り、あとからでもすぐに開ける。"
];
function checkTopics(names){
  assert.deepEqual(names.slice(0,3),["案内","予約","手伝い"]);
  assert.ok(["15分以内","返信"].includes(names[3]));
  assert.ok(["３０ 秒以内","入場券"].includes(names[4]));
}
function readingPlan(meaning=false,qualified=false){
  const op=skewPlan(true), plan=op.goal_maps[0].roadmap;
  const topics="星空観察 夜間照明 設営 交通手段 定員 予約 受付 防寒 路面 誘導 天候判断 観察記録 同行者 連絡先 避難経路 予備日 視界 安全確認 撤収".split(" ");
  topics.forEach((topic,i)=>{
    const title=(i%2?"反映済みと未反映の記録を照合し、":"原因と対策を記録し、")+topic+"の確認を終え、初めて参加する人にも観察場所と準備の手順を案内できるようにする";
    plan.nodes[i].title=op.shared_goals[i].title=title;
  });
  if(meaning){
    const intros=["状態を記録して","今回の集計に基づいて","重要な作業として"];
    outcomes.forEach((outcome,i)=>{
      const title=intros[i]+"、初めての参加者も迷わず安全に観察場所へたどり着けるよう、"+outcome;
      plan.nodes[2+i].title=op.shared_goals[2+i].title=title;
    });
  }
  if(qualified) qualifiedTitles.forEach((title,i)=>{
    plan.nodes[i+8].title=op.shared_goals[i+8].title=title;
  });
  plan.nodes[34].title=plan.nodes[35].title="観察場所から星が見える方角を記録して次の班に渡す";
  return op;
}
function resultsPlan(){
  const op=readingPlan(true,true);
  const nodes=op.goal_maps[0].roadmap.nodes;
  for(const [i,title] of [[0,"本人が目的を伝え、要件が変わっても合意した成果を受け取れる"],
    [16,"利用者が現在地と次の一手を判断できる"]]){
    nodes[i].title=op.shared_goals[i].title=title;
  }
  nodes[34].title=nodes[35].title="次の一手を選んだ後の見通しを地図上で確認する";
  nodes[34].effect="次に選ぶ経路を判断できる";
  nodes[35].effect="別の経路の見通しを比較できる";
  return op;
}
// Keep the same topology and two-line next action. Both outcomes end in the last line.
function longResultsPlan(){
  const op=resultsPlan(), nodes=op.goal_maps[0].roadmap.nodes;
  for(const [i,title] of [
    [0,"本人が最初に目的を伝え、途中で要件が変わっても、変更の理由を確かめながら合意した成果を受け取れる"],
    [16,"利用者が複数の作業の進み具合と残っている課題を一枚の地図で見渡し、現在地と次の一手を判断できる"]
  ]){
    assert.ok(title.length>=47 && title.length<=52);
    nodes[i].title=op.shared_goals[i].title=title;
  }
  return op;
}
function precisionPlan(){
  const op=longResultsPlan(), plan=op.goal_maps[0].roadmap;
  plan.progress=66.43597287;
  for(const [i,preview] of [[34,73.456781],[35,69.12003]]){
    Object.assign(plan.nodes[i],{preview,
      effect:plan.nodes[i].effect+"。初めて参加する人が、夜間の観察場所に安全に向かえるかを、出発前に自分で判断できる。",
      criterion:"暗い場所で目印を見分け、道を間違えた人も集合場所に戻れる。\n案内に不明な点があれば出発前に問い合わせられる。",
      reason:"夜間の案内は照明の位置で見え方が変わるため、参加者が実際に歩く方向から確かめた記録を使う。"});
  }
  return op;
}
function originPlan(){
  const op=longResultsPlan(), plan=op.goal_maps[0].roadmap;
  const left=[8,9,11,12,14,15,17,18];
  plan.nodes.slice(1,19).forEach((n,index)=>{
    const i=index+1, row=left.indexOf(i);
    if(row>=0){
      n.status=op.shared_goals[i].status="met";
      n.x=0;
      n.y=[100,92,85,75,66,55,55,40][row];
    } else n.x=i===16?5:[28,28,22,16,10][Math.floor(index/3)];
  });
  return op;
}
// Supplied projections, not a scoring implementation. Each equal contribution
// is (24,32,30), norm 50. Keep the original unit as four requirements are added.
function axesPlan(expanded){
  const op=originPlan(), plan=op.goal_maps[0].roadmap;
  const [root]=plan.nodes, branch=plan.nodes[16], task=plan.nodes[34];
  plan.nodes=plan.nodes.slice(0,19);
  plan.edges=plan.edges.filter(e=>plan.nodes.some(n=>n.id===e.source));
  for(const n of plan.nodes) n.y=Math.min(64,n.y);
  branch.y=32;
  Object.assign(root,expanded?{x:144,y:192,z:180,distance:300}:{x:48,y:64,z:60,distance:100});
  root.remaining_x=0;
  plan.progress=0;
  plan.remaining=root.distance;
  for(let i=0;i<(expanded?6:2);i++){
    const n={...task,id:ref(415+i),title:i?"確認項目"+i:task.title,x:1+i/2,y:32,z:30,
      distance:null,remaining_x:null,preview:null};
    plan.nodes.push(n);
    plan.edges.push({source:n.id,target:branch.id,relation:"requires",length:null});
  }
  assert.ok(plan.nodes.every(n=>["x","y","z"].every(k=>0<=n[k] && n[k]<=root[k])));
  assert.equal(Math.hypot(root.x,root.y,root.z),plan.remaining);
  assert.equal(plan.remaining,50*(plan.nodes.length-19));
  return op;
}
function parallelPlan(mixed) {
  const op=fixture().operator, board=op.goal_maps[0], plan=board.roadmap;
  const [root,left,right,,first,,second]=plan.nodes;
  plan.nodes=[root,left,right,first,second];
  for(const n of plan.nodes) {
    n.status=mixed && (n===left || n===first) ? "unmet" : "unverified";
    n.available=n.kind==="task";
  }
  plan.progress=0;
  plan.edges=[[first,left],[second,right],[left,root],[right,root]].map(([a,b])=>
    ({source:a.id,target:b.id,relation:"requires",length:null}));
  board.steps=board.steps.slice(0,3).map(step=>({...step,additional_parents:[]}));
  op.shared_goals=op.shared_goals.filter(g=>g.display_ref!==ref(103));
  for(const goal of op.shared_goals.slice(0,3)) goal.status=plan.nodes.find(n=>n.id===goal.display_ref).status;
  return op;
}

// One goal awaits verification after its task was confirmed. The other
// goal is still unverified and its task awaits verification.
function outcomePlan() {
  const op=parallelPlan(false);
  const plan=op.goal_maps[0].roadmap;
  const [,goal,,done,task]=plan.nodes;
  op.shared_goals[1].status=goal.status=task.status="verify_outcome";
  done.status="met";
  done.available=task.available=false;
  task.preview=75;
  plan.progress=40;
  plan.remaining=60;
  return op;
}

function joinedPlan() {
  const op=parallelPlan(false), plan=op.goal_maps[0].roadmap;
  const [root,a,b,shared,alternative]=plan.nodes;
  plan.remaining=100;
  for (const [n,x,y,z] of [[root,100,0,0],[a,200/3,80,0],[b,200/3,50,0],
      [shared,100/3,80,0],[alternative,100/3,50,45]]) {
    Object.assign(n,{x,y,z,distance:null,remaining_x:null,preview:null});
  }
  shared.title="共通の観察記録";
  Object.assign(plan.edges[1],{relation:"alternative",selected:true,group:"route"});
  plan.edges.push({source:shared.id,target:b.id,relation:"requires",length:null});
  return op;
}

function destinationPlan() {
  const op=joinedPlan();
  const [root,a,b,shared]=op.goal_maps[0].roadmap.nodes;
  root.effect="観察会を開ける";
  root.criterion="全員が同じ星を確認する";
  for(const [i,goal] of [a,b].entries()) {
    op.shared_goals[i+1].title=goal.title="観察の準備";
    goal.criterion=i?"道順を確認する":"場所を確認する";
  }
  shared.status="verify_outcome";
  shared.available=false;
  return op;
}

// Measure the actual quadratic curves, not just different path strings.
function checkJoin(width,selected,edges,names) {
  const paths=new Map(edges.map(e=>[e.key,e]));
  const sample=({d},t)=>{
    const [,x,y,,cx,cy,u,v]=d.split(" ").map(Number), s=1-t;
    return [s*s*x+2*t*s*cx+t*t*u,s*s*y+2*t*s*cy+t*t*v];
  };
  const pairs=[["41","42"],["10","20"]];
  const gaps=pairs.map(pair=>Math.min(...[.25,.5,.75].map(t=>{
    const [a,b]=pair.map(key=>sample(paths.get(key),t));
    return Math.hypot(a[0]-b[0],a[1]-b[1]);
  })));
  const distinct=new Set(edges.map(e=>e.d)).size;
  const active=edges.filter(e=>e.active==="true").map(e=>e.key).sort();
  console.log(JSON.stringify({width,selected,distinct,gaps,active,marks:edges.map(e=>e.mark)}));
  assert.equal(paths.size,5);
  assert.equal(distinct,5);
  assert.ok(gaps.every(g=>g>=18));
  assert.deepEqual(active,selected===1?["10","41"]:selected===2?["20","42","62"]:["10","20","41","42"]);
  for(const [key,mark] of Object.entries({41:"A",42:"B",10:"A",20:"B",62:"B"})){
    const edge=paths.get(key);
    assert.equal(edge.mark,mark);
    assert.ok(names[mark].startsWith(mark+" "));
    assert.equal(edge.arrowActive,edge.active);
    assert.equal(edge.markActive,edge.active);
    const [x,y]=sample(edge,1);
    assert.ok(edge.arrow.includes("L "+x+" "+y+" "));
    const [mx,my]=sample(edge,.5);
    assert.ok(Math.hypot(mx-edge.mx,my-edge.my)<.001);
  }
  for(const [a,b] of pairs) assert.notEqual(paths.get(a).arrow,paths.get(b).arrow);
  for(const a of edges) for(const b of edges) if(a!==b) {
    assert.ok(Math.hypot(a.mx-b.mx,a.my-b.my)>20,"route labels need distinct positions");
  }
}

// Mixed past and future edges, overlapping and reversed task envelopes.
export function directionPlan(){
  const op=fixture().operator, board=op.goal_maps[0], {nodes,edges}=board.roadmap;
  const id=i=>ref(100+i);
  Object.assign(nodes[0],{x:144,y:192,z:180,distance:300});
  board.roadmap.remaining=300;
  const add=(i,j,relation="requires")=>edges.push({source:id(i),target:id(j),relation,length:null});
  for(const [i,j,status,x] of [[11,1,"met",0],[12,11,"met",0],[13,12,"unmet",36]]){
    const n={...nodes[1],id:id(i),title:"観測"+i,x,y:i*5,status,required:i!==13};
    nodes.push(n);
    const relation=i===13?"supports":"requires";
    board.steps.push({goal:n.id,parent:id(j),relation,additional_parents:[],past:[]});
    op.shared_goals.push({...op.shared_goals[0],display_ref:n.id,title:n.title,status});
    add(i,j,relation);
  }
  Object.assign(nodes[8],{x:23,z:50});
  nodes.push({...nodes[4],id:id(14),owner:id(3),title:"空を見上げる",x:23.9,z:78});
  add(14,3);add(14,4);add(10,5,"supports");
  nodes.push({...nodes.at(-1),id:id(16),title:"視界の確認",x:20,z:40});
  add(16,3);
  nodes.push({...nodes[5],id:id(15),owner:id(1),title:"地面を調べる"});
  add(15,5);
  return op;
}

// A opens B. C is independent. G still needs A, B and C together.
function currentPlan(alternative=false){
  const op=fixture().operator, board=op.goal_maps[0], plan=board.roadmap;
  plan.nodes=plan.nodes.slice(0,4);
  const [g,a,b,c]=plan.nodes;
  Object.assign(g,{title:"G",x:96,y:128,z:120,available:false});
  Object.assign(a,{title:"A",x:0,y:0,z:0,status:"met"});
  Object.assign(b,{title:"B",x:42,y:70,z:50,available:true});
  Object.assign(c,{title:"C",x:24,y:48,z:80,available:true});
  const edge=(s,t,relation="requires")=>({source:s.id,target:t.id,relation,length:null});
  plan.edges=[edge(a,g),edge(b,g),edge(c,g),edge(a,b),edge(c,a,"supports")];
  if(alternative) Object.assign(plan.edges[3],{relation:"alternative",group:"path",selected:true});
  board.steps=plan.nodes.map((n,i)=>{
    Object.assign(op.shared_goals[i],{title:n.title,status:n.status});
    const parents=plan.edges.filter(e=>e.source===n.id).map(e=>({parent:e.target,relation:e.relation}));
    return {goal:n.id,parent:null,relation:"root",...parents[0],additional_parents:parents.slice(1),past:[]};
  });
  return op;
}

function confirmView(plan){
  Object.assign(plan.nodes[4],{x:0,y:0,z:0,status:"met",available:false,preview:null});
}
function smallPlan(expanded,done=false){
  const op=fixture().operator, plan=op.goal_maps[0].roadmap;
  if(expanded){
    Object.assign(plan.nodes[0],{x:144,y:192,z:180,distance:300});
    plan.remaining=300;
  }
  if(done) confirmView(plan);
  return op;
}
const smallTips=(side,done=false)=>["1/0","2/0","3/1","3/2","guide/3",...(side?["guide/6","4/1","6/2",...(done?[]:["5/4"])]:[])];

export async function exercise({get,find,window,document,live,step,width,frames,advance}){
  const boards=get("goal-maps"), board=()=>boards.children.find(el=>!el.hidden);
  const all=(el,p)=>[...(p(el)?[el]:[]),...el.children.flatMap(c=>all(c,p))];
  const cls=name=>find(board(),n=>n.className===name);
  const key=(el,k)=>find(el,n=>n.getAttribute("data-map-key")===k);
  let k=100;
  const control=keyName=>key(board(),"space:"+ref(k+20)+":"+keyName);
  const node=i=>control("node:"+ref(k+i));
  const dot=i=>find(board(),n=>n.getAttribute("data-point")===ref(k+i));
  const port=()=>cls("space-port"),world=()=>cls("space-world");
  const angle=()=>Number(world().getAttribute("data-angle"));
  const pos=i=>["cx","cy"].map(a=>Number(dot(i).getAttribute(a)));
  const close=(x,y)=>assert.ok(Math.abs(x-y)<.0001,[x,y]);
  const small=process.argv[6]==="--small";
  if(small || process.argv[6]==="--visibility"){
    const failures=[];
    const css=fs.readFileSync(process.argv[2].replace(/dashboard\.js$/,"dashboard.css"),"utf8");
    const layer=selector=>Number(css.split(selector+" {")[1].split("}")[0].match(/z-index: (\d+)/)[1]);
    const layers=[layer('.space[data-overview] .space-area[data-active="true"]'),layer(".space-world svg")];
    console.log("active frame / SVG stack levels",layers);
    if(layers[0]>=layers[1]) failures.push("frame covers routes");
    for(const scenario of small?["base","expanded"]:["current","direction"]){
      const op=live.operator=small?smallPlan(scenario==="expanded"):scenario==="current"?currentPlan():directionPlan();
      const plan=op.goal_maps[0].roadmap;
      for(const done of small || scenario==="current"?[false,true]:[false]){
        if(small && done) confirmView(plan);
        else if(done){
          Object.assign(plan.nodes[2],{status:"met",available:false,x:0,y:0,z:0});
          op.shared_goals[2].status="met";
        }
        const original=JSON.stringify(plan);
        await step();
        const frontX=pos(0)[0];
        for(const plane of [0,90]){
          if(plane){node(small?1:scenario==="current"?2:3).onclick();advance(0);advance(200);}
          assert.equal(angle(),plane);
          if(small && done){
            assert.equal(node(4).getAttribute("data-met"),"true");
            assert.equal(node(4).hidden,!plane);
            if(plane) assert.equal(dot(4).getAttribute("data-met"),"true");
          }
          if(small && plane){
            node(4).onclick();
            assert.match(control("edge:"+ref(105)+":"+ref(104)).textContent,done?/履歴/:/現在地発/);
            if(!done) assert.match(cls("space-forecast").textContent,/63%/);
          }
          const labels=all(world(),e=>e.nodeName==="button" && !e.hidden).map(e=>{
            const [x,y,w,h]=["left","top","width","height"].map(key=>parseFloat(e.style[key]));
            return {x,y,w,h:h||e.offsetHeight};
          });
          const inside=(x,y,w,h)=>x>=0 && y>=0 && x+w<=port().clientWidth && y+h<=port().clientHeight;
          const clip=labels.filter(b=>!inside(b.x,b.y,b.w,b.h));
          const covered=(x,y)=>labels.some(b=>x>b.x-2 && x<b.x+b.w+2 && y>b.y-2 && y<b.y+b.h+2);
          const obscured=[], routes=[], tips=[];
          if(plane && scenario==="current"){
            const link=control("edge:"+ref(101)+":"+ref(102));
            assert.ok(link.textContent.includes(done?"履歴":"現在地発"));
          }
          for(const line of all(world(),el=>el.getAttribute("visibility")==="visible" &&
            (el.hasAttribute("data-source") || el.hasAttribute("data-guide")))){
            const tip=line.nextSibling, arrow=tip.getAttribute("visibility")==="visible";
            if(!arrow && line.getAttribute("data-route-kind")!=="past") continue;
            const name=line.hasAttribute("data-guide")?"guide/"+(parseInt(line.getAttribute("data-guide"),16)-100):
              ["source","target"].map(k=>parseInt(line.getAttribute("data-"+k),16)-100).join("/");
            routes.push(name);
            if(arrow) tips.push(name);
            const [,x,y,,cx,cy,u,v]=line.getAttribute("d").split(" ").map(Number);
            for(let i=0;i<=1024;i++){
              const t=i/1024,s=1-t;
              if(covered(s*s*x+2*s*t*cx+t*t*u,s*s*y+2*s*t*cy+t*t*v)){obscured.push(name);break;}
            }
            if(arrow){
              const [,a,b,,,,c,d]=tip.getAttribute("d").split(" ").map(Number);
              for(const [l,r] of [[a,b],[c,d]]) for(let j=0;j<=8;j++){
                if(covered(u+(l-u)*j/8,v+(r-v)*j/8)){obscured.push(name+" tip");break;}
              }
            }
          }
          const origin=cls("space-origin"), now=cls("space-now");
          const start=[+origin.getAttribute("cx"),+origin.getAttribute("cy")];
          const end=pos(0);
          const folded=!!cls("space-options") && !cls("space-options").open;
          const ends=inside(start[0]-12,start[1]-12,24,24) && inside(end[0]-8,end[1]-8,16,16) &&
            inside(parseFloat(now.style.left),parseFloat(now.style.top),54,26);
          const expected=small?smallTips(plane,done):scenario==="current"?["1/0","2/0","3/0","guide/3",...(done?[]:["1/2"])]:
            ["11/1","1/0","2/0","3/1","3/2",...(plane?["5/4","guide/14","guide/16","guide/6","4/1","6/2","14/3","16/3","14/4"]:["guide/3"])];
          assert.deepEqual(tips.sort(),expected.sort());
          if(small){
            close(end[0],frontX);
            assert.ok(end[0]>start[0]);
            assert.equal(all(world(),e=>e.hasAttribute("data-source") && e.getAttribute("visibility")==="visible").length,plane?12:5);
            if(plane){
              assert.ok(routes.includes("5/4"));
              assert.equal(node(4).getAttribute("aria-pressed"),"true");
              if(folded) assert.ok(cls("space-readout").textContent.includes(plan.nodes[4].title));
            }
          }
          if(small && done && plane){
            const badge=find(world(),el=>el.getAttribute("data-route")===ref(105)+":"+ref(104));
            assert.equal(badge.getAttribute("visibility"),"visible");
            assert.equal(badge.textContent,"A·B");
            // Conservative marker footprint; the browser probe measures actual text.
            const x=+badge.getAttribute("x")-23,y=+badge.getAttribute("y")-12;
            const left=parseFloat(now.style.left),top=parseFloat(now.style.top);
            const overlap=x<left+54 && x+46>left && y<top+26 && y+24>top;
            const line=find(world(),el=>el.getAttribute("data-source")===ref(105) && el.getAttribute("data-target")===ref(104));
            assert.equal(line.getAttribute("data-route-kind"),"past");
            assert.equal(line.nextSibling.getAttribute("visibility"),"hidden");
            assert.ok(!labels.some(b=>x<b.x+b.w && x+46>b.x && y<b.y+b.h && y+24>b.y));
            console.log("history",width,scenario,JSON.stringify({x,y,left,top,overlap,path:line.getAttribute("d")}));
            if(overlap || !inside(x,y,46,24)) failures.push("history caption");
          }
          const row={width,scenario,done,plane,folded,start,end,ends,labels:labels.length,clip,obscured,routes,tips};
          console.log(JSON.stringify(row));
          if(!folded || !ends || clip.length || obscured.length || !routes.length) failures.push(row);
        }
        control("back").onclick();advance(0);advance(200);
        if(small){
          assert.equal(angle(),0);
          assert.equal(node(1).getAttribute("aria-pressed"),"true");
          node(0).onclick();advance(0);advance(200);
        }
        assert.equal(JSON.stringify(plan),original);
      }
    }
    assert.equal(failures.length,0);
    return;
  }
  if(process.argv[6]==="--current"){
    window.reduce=true;
    const mismatches=[];
    for(const alternative of [false,true]){
      live.operator=currentPlan(alternative);
      const plan=live.operator.goal_maps[0].roadmap;
      for(const phase of ["beforeA","afterA","afterB"]){
        const before=phase==="beforeA", done=phase==="afterB";
        if(!done){
          Object.assign(plan.nodes[1],before?{status:"unmet",x:16,y:32,z:24}:{status:"met",x:0,y:0,z:0});
          live.operator.shared_goals[1].status=plan.nodes[1].status;
          plan.nodes[2].available=!before;
        } else {
          Object.assign(plan.nodes[2],{status:"met",available:false,x:0,y:0,z:0});
          live.operator.shared_goals[2].status="met";
        }
        const input=JSON.stringify(plan);
        await step();
        for(const plane of [0,90]){
          if(plane) node(2).onclick();
          assert.equal(angle(),plane);
          const routes={}, guides=[], arrivals=[];
          for(const line of all(world(),el=>el.getAttribute("visibility")==="visible")){
            if(line.hasAttribute("data-guide")) guides.push(parseInt(line.getAttribute("data-guide"),16)-100);
            if(!line.hasAttribute("data-source")) continue;
            const [i,j]=["source","target"].map(key=>parseInt(line.getAttribute("data-"+key),16)-100);
            const tip=line.nextSibling.getAttribute("visibility")==="visible";
            if(j===0 && (i===1 || i===2)){
              const [,x,y,,cx,cy,u,v]=line.getAttribute("d").split(" ").map(Number);
              arrivals.push([(x+2*cx+u)/4,(y+2*cy+v)/4]);
            }
            routes[i+"/"+j]=[line.getAttribute("data-route-kind"),tip];
            if(tip){
              const [,x,y,,c,,u,v]=line.getAttribute("d").split(" ").map(Number);
              assert.ok(x<c && c<u);
              close(Math.hypot(x-pos(i)[0],y-pos(i)[1]),6);
              close(Math.hypot(u-pos(j)[0],v-pos(j)[1]),6);
            }
          }
          const fromA=before?"forward":"current";
          const expected={"1/0":[fromA,true],"2/0":[done?"current":"forward",true],
            "3/0":["forward",true],"1/2":done?["past",false]:[fromA,true],"3/1":[before?"reference":"past",false]};
          const gap=Math.hypot(...arrivals[0].map((v,i)=>v-arrivals[1][i]));
          const readyB=plane && cls("space-data").textContent.includes("着手可能");
          if(plane) assert.equal(readyB,phase==="afterA");
          console.log(JSON.stringify({width,alternative,phase,plane,guides,routes,gap,readyB:plane?readyB:undefined}));
          if(done && gap<10) mismatches.push({plane,gap});
          if(Object.keys(routes).length!==5 || Object.entries(expected).some(([key,pair])=>
            routes[key]?.[0]!==pair[0] || routes[key]?.[1]!==pair[1]) || guides.sort().join()!==(before?"1,3":"3"))
            mismatches.push({routes,guides,expected});
          if(plane){
            const link=control("edge:"+ref(101)+":"+ref(102)).textContent;
            console.log("B",link);
            assert.ok(link.includes(alternative?"代替・採用":"必要"));
            if(before?/履歴|現在地発/.test(link):!link.includes(done?"履歴":"現在地発")) mismatches.push(link);
            control("back").onclick();
          }
        }
        assert.equal(JSON.stringify(plan),input);
      }
    }
    // A met task is absent in XY. Only replace the guide when the edge is drawn.
    live.operator=outcomePlan();
    Object.assign(live.operator.goal_maps[0].roadmap.nodes[3],{x:0,y:0,z:0});
    await step();
    for(const plane of [0,90]){
      if(plane) control("next").onclick();
      const ids=all(world(),n=>n.hasAttribute("data-guide") && n.getAttribute("visibility")==="visible")
        .map(n=>parseInt(n.getAttribute("data-guide"),16)-100).sort();
      const edge=find(world(),n=>n.getAttribute("data-source")===ref(104));
      console.log("verify_outcome",angle(),ids,edge.nextSibling.getAttribute("visibility"));
      assert.equal(angle(),plane);
      if(ids.join()!==(plane?"6":"1,2") || edge.nextSibling.getAttribute("visibility")!==(plane?"visible":"hidden"))
        mismatches.push(ids);
    }
    assert.deepEqual(mismatches,[]);
    return;
  }
  if(process.argv[6]==="--direction"){
    const op=live.operator=directionPlan(), plan=op.goal_maps[0].roadmap;
    const input=JSON.stringify(plan), failures=[];
    await step();
    function inspect(){
      const seen=[], arrows=[], back=[], wrong=[], kinds=new Set();
      const paths=all(world(),p=>p.getAttribute("visibility")==="visible" &&
        (p.hasAttribute("data-source") || p.hasAttribute("data-guide")));
      for(const line of paths){
        const number=key=>parseInt(line.getAttribute("data-"+key),16)-100;
        const guide=line.hasAttribute("data-guide"), i=number("source"), j=number(guide?"guide":"target");
        const name=guide?"start/"+j:i+"/"+j;
        if(!guide) {
          seen.push(name);
          kinds.add(line.getAttribute("data-ends"));
        }
        const forward=guide || ["11/1","5/4","1/0","2/0","3/1","3/2","4/1","6/2","14/3","14/4","16/3"].includes(name);
        const arrow=line.nextSibling, visible=arrow.getAttribute("visibility")==="visible";
        if(visible) arrows.push(name);
        if(visible!==forward) wrong.push(name);
        const [,x,y,,c,h,u,v]=line.getAttribute("d").split(" ").map(Number);
        if(forward){
          // A quadratic with both positive control differences has dx/dt>0 throughout.
          if(!(x<c && c<u)) back.push([name,line.getAttribute("data-ends")||"guide"]);
          assert.ok(arrow.getAttribute("d").includes("L "+u+" "+v+" "));
          const [,ax,ay,,,,bx,by]=arrow.getAttribute("d").split(" ").map(Number);
          if(!(u>(ax+bx)/2)) failures.push("tip "+name);
          for(const [id,px,py,type] of [[i,x,y,0],[j,u,v,1]]){
            const frame=!guide && line.getAttribute("data-ends").split("-")[type]==="frame";
            if(frame){
              const box=find(world(),n=>n.getAttribute("data-group")===ref(100+id));
              const [l,t,w,h]=["left","top","width","height"].map(k=>parseFloat(box.style[k]));
              close(Math.max(Math.abs(px-l-w/2)-w/2,Math.abs(py-t-h/2)-h/2),0);
            } else if(guide && !type){
              const origin=cls("space-origin");
              close(Math.hypot(px-origin.getAttribute("cx"),py-origin.getAttribute("cy")),11);
            } else close(Math.hypot(px-pos(id)[0],py-pos(id)[1]),6);
          }
        }
      }
      const ids=new Set(plan.nodes.filter(n=>angle() || n.kind==="goal").map(n=>n.id));
      const expected=plan.edges.filter(e=>ids.has(e.source)&&ids.has(e.target))
        .map(e=>[e.source,e.target].map(id=>parseInt(id,16)-100).join("/"));
      assert.deepEqual(seen.sort(),expected.sort());
      console.log(JSON.stringify({width,angle:angle(),edges:seen.length,kinds:[...kinds],arrows,wrong,back}));
      failures.push(...wrong,...back);
      if(angle()===90) assert.ok(kinds.has("frame-frame") && kinds.has("point-point") && kinds.has("point-frame"));
    }
    inspect();
    node(3).onclick();advance(0);advance(100);inspect();advance(200);inspect();
    for(const i of [13,12,2,1,6]){
      node(i).onclick();advance(0);advance(200);
      const text=cls("space-links").textContent;
      console.log(i,text);
      if(i===13) assert.match(text,/貢献先.*支援.*観測12/);
      if(i===12) assert.match(text,/貢献先.*必要.*観測11.*貢献元.*支援.*観測13/);
      if(i===2) assert.match(text,/代替・採用.*夜道の目印.*代替・選外.*予備の道/);
      if(i===1) assert.match(text,/代替・未選択.*新しい道/);
    }
    inspect();
    assert.equal(JSON.stringify(plan),input);
    assert.deepEqual(failures,[]);
    // A vertical, still-required link is retained without inventing horizontal progress.
    plan.nodes[4].x=plan.nodes.find(n=>n.id===ref(114)).x;
    await step();
    const same=find(world(),n=>n.getAttribute("data-source")===ref(114) && n.getAttribute("data-target")===ref(104));
    assert.equal(same.getAttribute("visibility"),"visible");
    assert.equal(same.nextSibling.getAttribute("visibility"),"hidden");
    node(14).onclick();
    assert.match(cls("space-links").textContent,/開く先.*必要.*見晴らし/);
    console.log("equal X required retained",same.getAttribute("d"));
    window.reduce=true;
    control("back").onclick();
    live.operator=joinedPlan();
    await step();
    for(const i of [1,2,4]){
      node(i).onclick();
      const edges=all(world(),el=>el.hasAttribute("data-source")).map(line=>{
        const source=line.getAttribute("data-source"),target=line.getAttribute("data-target");
        const badge=find(world(),el=>el.getAttribute("data-route")===source+":"+target);
        const [,x,,,c,,u]=line.getAttribute("d").split(" ").map(Number);
        assert.ok(x<c && c<u);
        assert.equal(line.nextSibling.getAttribute("visibility"),"visible");
        return {key:[source,target].map(id=>parseInt(id,16)-100).join(""),d:line.getAttribute("d"),
          active:line.getAttribute("data-path"),arrow:line.nextSibling.getAttribute("d"),
          arrowActive:line.nextSibling.getAttribute("data-path"),mark:badge?.textContent,
          markActive:badge?.getAttribute("data-path"),mx:+badge?.getAttribute("x"),my:+badge?.getAttribute("y")};
      });
      checkJoin(width,i,edges,{A:node(1).textContent,B:node(2).textContent});
    }
    return;
  }
  if(process.argv[6]==="--axes"){
    const observed=[];
    for(const expanded of [false,true]){
      live.operator=axesPlan(expanded);
      const plan=live.operator.goal_maps[0].roadmap, root=plan.nodes[0], before=JSON.stringify(plan);
      await step();
      const b=control("node:"+root.id), branch=control("node:"+plan.nodes[16].id);
      if(expanded){
        control("picker").value=root.id;
        control("picker").onchange();
      }
      const detail=cls("space-data").textContent;
      const sample=()=>{
        const circle=cls("space-origin"), cx=+circle.getAttribute("cx"), cy=+circle.getAttribute("cy");
        const dots=all(world(),e=>e.hasAttribute("data-point") && e.getAttribute("visibility")==="visible");
        const edges=all(world(),e=>e.hasAttribute("data-source") && e.getAttribute("visibility")==="visible");
        const tip=dots.find(e=>e.getAttribute("data-point")===root.id);
        const x=Number(tip?.getAttribute("cx")), y=Number(tip?.getAttribute("cy"));
        const expectedY=cy-(cy-36)*(angle()?root.z:root.y)/Math.hypot(root.y,root.z);
        const guides=all(world(),e=>e.hasAttribute("data-guide") && e.getAttribute("visibility")==="visible");
        const remaining=cls("space-numbers").textContent;
        const markerBoxes=all(world(),e=>e.nodeName==="button" && !e.hidden).map(e=>
          ["left","top","width","height"].map(k=>parseFloat(e.style[k])));
        const clear=(x,y,r)=>markerBoxes.every(([a,b,w,h])=>x+r<=a || x-r>=a+w || y+r<=b || y-r>=b+h);
        const clearStart=clear(cx,cy,13) && guides.every(g=>{
          const [,x,y,,a,b,u,v]=g.getAttribute("d").split(" ").map(Number);
          for(let i=0;i<=2048;i++){
            const t=i/2048, s=1-t, px=s*s*x+2*s*t*a+t*t*u, py=s*s*y+2*s*t*b+t*t*v;
            if(Math.hypot(px-x,py-y)>24) break;
            if(!clear(px,py,1)) return false;
          }
          return true;
        });
        console.log("clear start",clearStart,"visible markers",markerBoxes.length,"canvas",world().style.height);
        // Keep these checks independent of whether a terminal dot was drawn.
        const now=cls("space-now"), left=parseFloat(now.style.left), top=parseFloat(now.style.top);
        assert.equal(now.textContent,"現在地");
        assert.ok(!now.hidden && left>=0 && top>cy+12);
        // DOM shim has no glyph metrics. Test a padded 3-character envelope.
        const captionClear=left+54<=port().clientWidth && top+26<=port().clientHeight &&
          markerBoxes.every(([a,b,w,h])=>left+54<=a || left>=a+w || top+26<=b || top>=b+h);
        assert.ok(captionClear);
        const sheet=fs.readFileSync(new URL("../src/cao_control_plane/static/dashboard.css",import.meta.url),"utf8");
        const flow=sheet.match(/\.space-outcomes \.space-destination,[^{]+\{([^}]+)\}/)[1];
        assert.match(flow,/overflow-wrap: anywhere/);
        assert.match(flow,/display: block/);
        assert.doesNotMatch(flow,/(?:^|[;\s])(?:max-height|height|overflow|overflow-y|line-clamp):/);
        // Relative to a modelled top of the heading block. No browser layout.
        let bottom=0;
        const ends=[cls("space-destination"),cls("space-branch")].map((box,index)=>{
          const title=index?plan.nodes[16].title:root.title;
          assert.ok(!box.hidden && !cls("space-outcomes").hidden && box.textContent.endsWith(title));
          const em=index || width<640?14:16, available=width<640?port().clientWidth-8:320;
          const lines=Math.ceil((box.textContent.length+1)/Math.floor(available/em));
          bottom+=lines*em*1.35+(index?3:0);
          return [title.slice(-9),lines,Math.ceil(bottom)];
        });
        const screenHeight=width<640?740:720;
        assert.ok(bottom+port().clientHeight<=screenHeight);
        console.log("caption and flow model",JSON.stringify({width,expanded,angle:angle(),tip:!!tip,
          caption:[now.textContent,left,top,54,26],captionClear,ends,
          spareForOtherUI:Math.floor(screenHeight-bottom-port().clientHeight),route:cls("space-branch").firstChild.textContent}));
        const first=angle()?plan.nodes[19]:plan.nodes[16];
        assert.ok(guides.some(g=>g.getAttribute("data-guide")===first.id));
        assert.ok(edges.some(e=>e.getAttribute("data-source")===plan.nodes[16].id && e.getAttribute("data-weight")==="focus"));
        assert.ok(markerBoxes.every(([a,b,w,h])=>a>=0 && b>=0 && a+w<=port().clientWidth && b+h<=port().clientHeight));
        assert.ok(cls("space-outcomes").textContent.includes(root.title) && cls("space-outcomes").textContent.includes(plan.nodes[16].title));
        if(tip){
          assert.ok(clear(x,y,7));
          const scaleY=(cy-36)/Math.hypot(root.y,root.z), scaleX=(port().clientWidth-2-2*cx)/root.x;
          for(const d of dots){
            const n=plan.nodes.find(n=>n.id===d.getAttribute("data-point"));
            close(+d.getAttribute("cx"),cx+n.x*scaleX);
            close(+d.getAttribute("cy"),cy-(angle()?n.z:n.y)*scaleY);
          }
          const [left,top,w,h]=["left","top","width","height"].map(k=>parseFloat(b.style[k]));
          assert.ok(find(world(),l=>l.getAttribute("class")==="space-leader" &&
            +l.getAttribute("x1")===x && +l.getAttribute("y1")===y &&
            Math.abs(+l.getAttribute("x2")-left-w/2)<=w/2 &&
            Math.abs(+l.getAttribute("y2")-top-h/2)<=h/2));
          assert.ok(b.getAttribute("aria-label").includes(root.title));
        }
        console.log({width,unit:plan.unit,expanded,angle:angle(),x,y,expectedY,points:dots.length,edges:edges.length,
          label:!b.hidden,guides:guides.length,remaining,detail});
        assert.ok(remaining.includes("残距離 "+plan.remaining));
        return {x,y,clearStart,expectedY,expectedX:port().clientWidth-2-cx,visible:!b.hidden,
          dots:dots.length,edges:edges.length,guides:guides.length};
      };
      const xy=sample();
      branch.onclick();advance(0);advance(200);
      assert.equal(angle(),90);
      const xz=sample();
      control("back").onclick();advance(0);advance(200);
      assert.equal(angle(),0);
      assert.deepEqual(sample(),xy);
      assert.equal(document.activeElement,branch);
      assert.equal(control("picker").value,plan.nodes[16].id);
      assert.equal(JSON.stringify(plan),before);
      observed.push({xy,xz,root,plan,detail});
    }
    for(const {xy,xz,root,plan} of observed){
      for(const p of [xy,xz]){
        assert.ok(p.visible && p.guides>0,"missing aggregate or guide");
        assert.ok(p.clearStart,"guide start covered");
        close(p.x,p.expectedX); close(p.y,p.expectedY);
        assert.equal(p.dots,p===xy?19:plan.nodes.length);
        assert.equal(p.edges,p===xy?33:plan.edges.length);
      }
      close(xy.x,xz.x);
    }
    for(const {detail,root} of observed){
      assert.ok(detail.includes("X "+root.x+"　Y "+root.y+"　Z "+root.z));
      assert.ok(detail.includes("点距離 "+root.distance) && !detail.includes("必要性 Y"));
    }
    // Missing coordinates stay unknown. An out-of-range score or percentage
    // does not become valid when aggregate coordinates are accepted.
    live.operator=axesPlan(true);
    const plan=live.operator.goal_maps[0].roadmap;
    plan.nodes[0].z=null;
    plan.nodes[19].z=101;
    plan.nodes[20].preview=101;
    plan.progress=101;
    await step();
    assert.ok(control("node:"+plan.root).hidden);
    assert.match(cls("space-numbers").textContent,/実績 未評価/);
    control("node:"+plan.nodes[16].id).onclick();advance(0);advance(200);
    assert.ok(control("node:"+plan.nodes[19].id).hidden);
    control("node:"+plan.nodes[20].id).onclick();
    assert.match(cls("space-forecast").textContent,/予測 未評価/);
    console.log("missing root Z, score 101 and percentages 101 remain unevaluated");
    return;
  }
  // Audit the same interaction on both builds before asserting the new labels.
  if(process.argv[6]==="--sample-progress"){
    live.operator=precisionPlan();
    const plan=live.operator.goal_maps[0].roadmap, saved=JSON.stringify(plan);
    await step();
    for(const action of [null,"node:"+ref(316),"node:"+ref(416),"next","back"]){
      if(action){control(action).onclick();advance(0);advance(200);}
      const visible=all(world(),el=>el.getAttribute("visibility")==="visible");
      const labels=all(world(),el=>el.nodeName==="button" && !el.hidden);
      console.log(JSON.stringify({angle:angle(),action,actual:cls("space-numbers").firstChild.textContent,
        forecast:cls("space-forecast").textContent,bar:cls("space-track").children.map(el=>el.style.width),
        branch:cls("space-branch").textContent,labelCount:labels.length,
        overflow:labels.filter(b=>parseFloat(b.style.top)+parseFloat(b.style.height)>port().clientHeight).length,
        points:visible.filter(el=>el.hasAttribute("data-point")).map(el=>["data-point","cx","cy","data-met"].map(k=>el.getAttribute(k))),
        edges:visible.filter(el=>el.hasAttribute("data-source")).map(el=>["data-source","data-target","d","data-weight"].map(k=>el.getAttribute(k)))}));
    }
    assert.equal(JSON.stringify(plan),saved);
    return;
  }
  if(process.argv[5]==="--percent"){
    const failures=[];
    let geometry;
    for(const [progress,status,want,pending=false] of [
      [66.43597287,"unmet","66.44%"],[0,"unverified","0%"],[null,"unverified","未評価"],
      [0.000001,"unmet","0.01%未満"],[1.005,"unmet","1.01%"],[12.3,"unmet","12.3%"],
      [99.994,"unmet","99.99%"],[99.999999,"unmet","99.99%超"],[100,"unverified","確認待ち"],
      [null,"unverified","確認待ち",true],[100,"met","100%"],[-1,"unmet","未評価"],[101,"unmet","未評価"]
    ]){
      live.operator=fixture().operator;
      const plan=live.operator.goal_maps[0].roadmap;
      Object.assign(plan,{progress,confirmation_pending:pending,remaining:pending?null:status==="met"?0:145});
      live.operator.shared_goals[0].status=plan.nodes[0].status=status;
      const input=JSON.stringify(plan);
      await step();
      const numbers=cls("space-numbers"), label=numbers.firstChild.textContent;
      const bar=cls("space-track").children[1], state=numbers.children[3].textContent;
      console.log(width,progress,status,label,state,bar.hidden?"hidden":bar.style.width);
      if(label!=="実績 "+want) failures.push([label,want]);
      assert.ok(state.endsWith({met:"確認済み",unverified:"未確認",unmet:"未達"}[status]));
      assert.equal(bar.hidden,["未評価","確認待ち"].includes(want));
      if(!bar.hidden) assert.equal(bar.style.width,progress+"%");
      geometry??=[0,1,2,3].map(pos);
      assert.deepEqual([0,1,2,3].map(pos),geometry);
      assert.equal(JSON.stringify(plan),input);
    }
    assert.deepEqual(failures,[]);
    return;
  }
  if(process.argv[5]==="--skew"){
    const precision=process.argv[6]==="--precision";
    const originProbe=process.argv[6]==="--origin";
    const longResults=precision || originProbe || process.argv[6]==="--long-results";
    const results=longResults || process.argv[6]==="--results";
    const qualified=results || process.argv[6]==="--topics";
    const meaning=qualified || process.argv[6]==="--meaning";
    const reading=meaning || process.argv[6]==="--reading";
    const digits=process.argv[6]==="--digits", direct=reading || digits || process.argv[6]==="--direct";
    live.operator=precision?precisionPlan():originProbe?originPlan():longResults?longResultsPlan():results?resultsPlan():reading?readingPlan(meaning,qualified):skewPlan(direct,digits);
    const plan=live.operator.goal_maps[0].roadmap, before=JSON.stringify(plan);
    const goals=plan.nodes.slice(0,19),tasks=plan.nodes.slice(19);
    const counts=new Map();
    for(const n of plan.nodes) counts.set(n.owner,(counts.get(n.owner)||0)+1);
    counts.delete(undefined);
    const distribution=[new Set(plan.nodes.map(n=>n.x)).size,goals.filter(n=>!n.x).length,
      tasks.filter(n=>!n.x).length,tasks.filter(n=>n.z>=92).length,
      new Set(plan.nodes.map(n=>n.x+","+n.z)).size,plan.edges.length];
    console.log(width,distribution,[...counts.values()].sort());
    assert.deepEqual(distribution,originProbe?[7,8,13,20,22,60]:digits?[7,7,13,2,29,60]:[7,7,13,20,22,60]);
    assert.deepEqual([...counts.values()].sort(),[2,2,2,2,4,5,5]);
    await step();
    const marker=n=>control("node:"+n.id);
    const branch=goals[16], other=tasks[0];
    const read=()=>cls("space-readout").textContent;
    const settle=()=>{advance(0);advance(200);};
    const check=()=>{
      const buttons=all(world(),n=>n.nodeName==="button"&&!n.hidden);
      const boxes=buttons.map(b=>["left","top","width","height"].map(prop=>parseFloat(b.style[prop])));
      for(const [i,[x,y,w,h]] of boxes.entries()){
        assert.ok(x>=0 && y>=0 && x+w<=port().clientWidth && y+h<=port().clientHeight);
        assert.ok(boxes.slice(i+1).every(([a,b,c,d])=>x+w<=a||a+c<=x||y+h<=b||b+d<=y));
      }
      console.log("angle",angle(),"labels",buttons.length,"height",world().style.height);
      return buttons;
    };
    const start=marker(branch).firstChild.textContent;
    const xyNames=goals.map(n=>find(marker(n),b=>b.className==="space-short")?.textContent);
    console.log("XY name fragments",xyNames);
    const x=id=>find(world(),n=>n.getAttribute("data-point")===id).getAttribute("cx");
    const originalX=x(branch.id);
    const readings=[];
    const checkReading=()=>{
      if(!reading) return;
      const info=cls("space-branch")?.textContent;
      const successors=plan.edges.filter(e=>e.source===branch.id && e.relation==="requires").map(e=>e.target);
      const tags=successors.map(id=>control("node:"+id).firstChild.textContent);
      const dots=all(world(),n=>n.hasAttribute("data-point")&&n.getAttribute("visibility")==="visible");
      const edges=all(world(),n=>n.hasAttribute("data-source")&&n.getAttribute("visibility")==="visible");
      const origin=find(world(),n=>n.className==="space-origin");
      const span=(x(goals[0].id)-Number(origin.getAttribute("cx")))/port().clientWidth;
      console.log("reading",angle(),info,{span,dots:dots.length,edges:edges.length,tags});
      assert.ok(span>.75 && span<=1);
      assert.deepEqual([dots.length,edges.length],angle()?[41,60]:[19,33]);
      const focus=edges.filter(e=>e.getAttribute("data-source")===branch.id && e.getAttribute("data-weight")==="focus");
      assert.ok(successors.every(id=>focus.some(e=>e.getAttribute("data-target")===id)));
      const ahead=successors.every(id=>control("node:"+id).getAttribute("data-ahead")==="true");
      const taskCode=marker(tasks[15]).firstChild.textContent.split("›")[0];
      const next=control("next").textContent;
      assert.ok(next.includes(taskCode+" · "+tasks[15].title));
      // These two required connections point to the left. Keep both names
      // without announcing a forward step the drawing cannot show.
      assert.ok(successors.every(id=>+x(id)<+x(branch.id)));
      assert.ok(focus.every(e=>e.nextSibling.getAttribute("visibility")==="hidden"));
      readings.push({info,ahead,route:start+" · 関連 "+tags.join("、")});
    };
    const observations=[];
    function observe(task){
      if(!results) return;
      const overview=cls("space-outcomes");
      const focused=all(world(),el=>el.hasAttribute("data-source") && el.getAttribute("data-weight")==="focus");
      const contacts=goals.filter(g=>marker(g).getAttribute("data-contact")==="true").map(g=>g.id);
      const ring=find(world(),n=>n.getAttribute("class")==="space-ring");
      const target=find(world(),n=>n.getAttribute("data-point")===task?.id);
      const pinned=task?ring?.getAttribute("visibility")==="visible" &&
        ["cx","cy"].every(k=>ring.getAttribute(k)===target.getAttribute(k)):ring?.getAttribute("visibility")==="hidden";
      if(task) assert.ok(cls("space-facts").textContent.includes(task.effect));
      if(precision){
        const actual=cls("space-numbers").firstChild.textContent,forecast=cls("space-forecast").textContent;
        console.log("precision",actual,forecast,cls("space-next").textContent);
        assert.equal(actual,"実績 66.44%");
        assert.equal(cls("space-track").children[1].style.width,plan.progress+"%");
        assert.ok(cls("space-effect").textContent.includes(tasks[15].effect));
        if(task){
          const expected=task===tasks[15]?"73.46%":"69.12%";
          assert.ok(forecast.endsWith("確認後の予測 "+expected));
          assert.ok(cls("space-data").textContent.includes("確認後の予測 "+expected));
          assert.equal(cls("space-track").firstChild.style.width,task.preview+"%");
          for(const field of ["effect","criterion","reason"])
            assert.ok(cls("space-facts").textContent.includes(task[field]));
        }else assert.equal(forecast,"");
      }
      const both=overview?.textContent.includes(goals[0].title) && overview.textContent.includes(branch.title);
      const routes=focused.map(e=>[e.getAttribute("data-source"),e.getAttribute("data-target")]);
      const counts=all(world(),el=>el.hasAttribute("data-source") && el.getAttribute("visibility")==="visible").length;
      console.log("outcomes",angle(),overview?.textContent,"task",task?.id,"contacts",contacts,"focus",routes,"edges",counts);
      observations.push({pinned,both:!!both,task:!!task,mode:world().getAttribute("data-task"),contacts,routes,counts,
        expected:task && [task.id,task.owner]});
    }
    observe();
    checkReading();
    assert.ok(control("next").textContent.includes(start+" › "));
    assert.equal(check().length,19);
    if(longResults){
      if(originProbe){
        const circle=cls("space-origin"), cx=+circle.getAttribute("cx"), cy=+circle.getAttribute("cy");
        const boxes=goals.map(n=>["left","top","width","height"].map(key=>parseFloat(marker(n).style[key])));
        const blocked=(x,y,r)=>boxes.some(([a,b,w,h])=>x+r>a && x-r<a+w && y+r>b && y-r<b+h);
        const guides=all(world(),n=>n.hasAttribute("data-guide") && n.getAttribute("visibility")==="visible");
        assert.ok(guides.some(g=>g.getAttribute("data-guide")===branch.id));
        const hits=guides.map(g=>{
          const [,x,y,,a,b,u,v]=g.getAttribute("d").split(" ").map(Number);
          close(Math.hypot(x-cx,y-cy),11);
          for(let i=0;i<=2048;i++){
            const t=i/2048, s=1-t, px=s*s*x+2*s*t*a+t*t*u, py=s*s*y+2*s*t*b+t*t*v;
            if(Math.hypot(px-x,py-y)>24) break;
            if(blocked(px,py,1)) return true;
          }
          return false;
        });
        const overlap=Math.max(0,...boxes.filter(([x,,w])=>x<=cx && cx<=x+w).map(([,y,,h])=>Math.min(y+h,cy+11)-Math.max(y,cy-11)));
        const now=cls("space-now");
        console.log("geometry",JSON.stringify(goals.map(n=>{
          const dot=find(world(),d=>d.getAttribute("data-point")===n.id);
          assert.equal(dot.getAttribute("data-met"),String(n.status==="met"));
          return [dot.getAttribute("cx"),dot.getAttribute("cy"),n.status];
        })),guides.map(g=>g.getAttribute("d")).join("|"));
        console.log({width,cx,cy,overlap,hits,text:now.textContent,top:now.style.top});
        assert.equal(now.textContent,"現在地");
        assert.equal(goals.filter(n=>n.status==="met" && n.x===0).length,8);
        assert.ok(!blocked(cx,cy,13) && !hits.some(Boolean),"clear origin and first 24px of each guide");
      }
      assert.ok(observations[0].both && readings[0].ahead);
      assert.deepEqual([goals[0],branch].map(g=>g.title.length),[48,47]);
      assert.equal(JSON.stringify(plan),before);
      if(!precision) return;
    }
    const click={clientX:80,clientY:220,pointerType:"mouse"};
    marker(branch).onpointerdown?.(click);
    marker(branch).onclick();settle();
    marker(other).onmouseenter?.(click);
    marker(other).onpointermove?.(click);
    console.log("stationary",read(),control("picker").value===branch.id);
    assert.ok(read().includes(branch.title)&&!read().includes(other.title));
    assert.equal(x(branch.id),originalX);
    assert.ok(xyNames.every((text,i)=>text && goals[i].title.includes(text)));
    assert.ok(!cls("space-preview").textContent);
    assert.equal(document.activeElement,marker(branch));
    assert.equal(control("picker").value,branch.id);
    checkReading();
    for(const {info,ahead,route} of readings){
      assert.ok(info?.includes(branch.title) && info.includes(route) && ahead,"recommended goal and immediate destinations");
      assert.ok(xyNames[16].includes(results?"利用者":"視界") && xyNames[1].includes("照明"));
    }
    if(reading){
      const bounds=b=>[b.firstChild.textContent,parseFloat(b.style.top),parseFloat(b.style.height)];
      console.log("focus bounds",JSON.stringify([control("group:"+goals[9].id),control("group:"+branch.id),
        marker(goals[17]),marker(goals[12])].map(bounds)));
    }
    if(meaning){
      const xzNames=goals.map(n=>find(marker(n),b=>b.className==="space-short").textContent);
      if(qualified){
        console.log("topics XY/XZ",xyNames.slice(8,13),xzNames.slice(8,13));
        checkTopics(xyNames.slice(8,13));
        checkTopics(xzNames.slice(8,13));
        assert.equal(xyNames[11],"15分以内");
        assert.equal(xyNames[12],"３０ 秒以内");
        for(const [i,title] of qualifiedTitles.entries()){
          const b=marker(goals[i+8]);
          b.onfocus();
          assert.ok(cls("space-preview").textContent.includes(title));
          b.onblur();
          b.onclick();settle();
          assert.ok(read().includes(title) && control("picker").value===goals[i+8].id);
        }
        marker(branch).onclick();settle();
        console.log("qualified full preview and selection",qualifiedTitles.length);
      }
      console.log("outcomes XY/XZ",xyNames.slice(2,5),xzNames.slice(2,5));
      console.log("related terms XY/XZ",xyNames[6],xzNames[6]);
      assert.deepEqual([xyNames[6],xzNames[6]],["受付","受付"]);
      outcomes.forEach((outcome,i)=>{
        const subject=outcome.split("を")[0];
        assert.ok(xyNames[2+i].includes(width>=640?outcome:subject));
        assert.ok(xzNames[2+i].includes(subject));
        assert.ok(marker(goals[2+i]).getAttribute("aria-label").includes(goals[2+i].title));
      });
    }
    const buttons=check();
    assert.equal(buttons.length,48);
    if(direct){
      const group=control("group:"+goals[0].id);
      const children=digits?[tasks[10],tasks[11]]:[tasks[0],tasks[7]];
      const family=[group,...children.map(marker)];
      assert.deepEqual(tasks.filter(t=>t.owner===goals[0].id),children);
      if(digits) assert.deepEqual(family.slice(1).map(b=>b.firstChild.textContent),["T13›終点","T14›終点"]);
      console.log("root markers",family.map(b=>[b.firstChild.textContent,b.style.width,b.style.height]));
      assert.equal(group.firstChild.textContent,"枠 終点");
      assert.ok(family.slice(1).every(b=>b.firstChild.textContent.endsWith("›終点")));
      // Geometric reserve only. Chromium checks glyphs and scroll extents below.
      assert.ok(family.every(b=>parseFloat(b.style.width)>=52),"reserve width for root labels");
    }
    for(const owner of counts.keys()){
      const caption=control("group:"+owner);
      assert.ok(caption && !caption.hidden);
      assert.ok(caption.textContent.includes(marker(plan.nodes.find(n=>n.id===owner)).firstChild.textContent));
    }
    assert.ok(tasks.every(t=>marker(t).firstChild.textContent.endsWith("›"+marker(goals.find(g=>g.id===t.owner)).firstChild.textContent)));
    for(const b of buttons){
      const short=find(b,n=>n.className==="space-short");
      assert.ok(short?.textContent.length>=2);
      b.onfocus();
      assert.ok(read().includes(branch.title));
      if(b!==marker(branch) && b.getAttribute("aria-label")!==marker(branch).getAttribute("aria-label"))
        assert.ok(cls("space-preview").textContent.includes(b.getAttribute("aria-label")));
      b.onblur();
    }
    marker(other).onpointermove({...click,clientX:84});
    assert.ok(cls("space-preview").textContent.includes("プレビュー")&&cls("space-preview").textContent.includes(other.title));
    assert.ok(read().includes(branch.title));
    marker(other).onpointerleave();
    assert.equal(cls("space-preview").textContent,"");
    if(reading){
      // Reproduce the final two frame transitions, then a pointer selection.
      const frameJ=control("group:"+goals[9].id), frameG=control("group:"+branch.id);
      frameJ.onfocus();
      assert.ok(cls("space-preview").textContent.includes(goals[9].title));
      frameJ.onblur();
      frameG.onfocus();
      assert.equal(cls("space-preview").textContent,"");
      const target=marker(goals[17]);
      const xy=[target.style.left,target.style.top];
      target.onpointermove({...click,clientX:120});
      assert.ok(cls("space-preview").textContent.includes(goals[17].title));
      assert.deepEqual([target.style.left,target.style.top],xy);
      assert.equal(control("picker").value,branch.id);
      target.onclick();settle();
      assert.equal(control("picker").value,goals[17].id);
      console.log("frame preview and selection",target.firstChild.textContent,read());
      marker(branch).onclick();settle();
      const manual=tasks[16];
      const code=marker(manual).firstChild.textContent.split("›")[0];
      assert.equal(manual.title,tasks[15].title);
      assert.ok(!control("next").textContent.includes(code+" · "));
      marker(manual).onclick();settle();
      assert.ok(read().includes(goals[7].title) && read().includes(code+" · "+manual.title));
      assert.ok(cls("space-forecast").textContent.includes(code+" · 確認後の予測 "+(precision?"69.12%":"36%")));
      assert.ok(!cls("space-branch").children[1].hidden);
      observe(manual);
      console.log("manual",read(),cls("space-numbers").textContent);
    }
    control("next").onclick();settle();
    assert.ok(read().includes(branch.title)&&read().includes(tasks[15].title));
    assert.equal(control("group:"+branch.id).getAttribute("data-owner"),"true");
    assert.equal(find(world(),el=>el.getAttribute("data-group")===branch.id).getAttribute("data-active"),"true");
    const active=all(world(),n=>n.getAttribute("data-source")===tasks[15].id&&n.getAttribute("data-weight")==="focus");
    assert.ok(active.some(n=>n.getAttribute("data-target")===branch.id));
    observe(tasks[15]);
    console.log("selected task",read(),cls("space-numbers").textContent);
    assert.equal(control("picker").value,tasks[15].id);
    assert.ok(cls("space-forecast").textContent.includes(precision?"73.46%":"35%"));
    control("back").onclick();settle();
    assert.equal(angle(),0);
    assert.equal(control("picker").value,branch.id);
    assert.equal(JSON.stringify(plan),before);
    if(results){
      observe();
      assert.deepEqual(observations.map(o=>o.counts),[33,60,60,33]);
      for(const o of observations){
        assert.ok(o.both,"destination and recommended goal together");
        assert.ok(o.pinned);
        assert.equal(o.mode,String(o.task));
        assert.deepEqual(o.contacts,o.task?[o.expected[1]]:[]);
        if(o.task) assert.deepEqual(o.routes,[o.expected]);
      }
    }
    console.log("stationary, pointer and keyboard preview, 7 named frames, ownership, forecast and return OK");
    return;
  }
  if(process.argv[5]==="--dense"){
    live.operator=densePlan();
    const plan=live.operator.goal_maps[0].roadmap;
    const original=JSON.stringify(plan);
    const lengths=plan.nodes.filter(n=>n.kind==="goal").map(n=>n.title.length);
    assert.deepEqual([Math.min(...lengths),Math.max(...lengths)],[40,66]);
    await step();
    const button=n=>control("node:"+n.id);
    const x=n=>Number(find(world(),e=>e.getAttribute("data-point")===n.id).getAttribute("cx"));
    const [root]=plan.nodes, branch=plan.nodes[16];
    const inspect=()=>{
      const visible=n=>n.getAttribute("visibility")==="visible";
      const dots=all(world(),n=>visible(n)&&n.hasAttribute("data-point"));
      const positions=dots.map(n=>["cx","cy"].map(k=>Number(n.getAttribute(k))));
      const origin=find(world(),n=>n.className==="space-origin");
      const span=(x(root)-Number(origin.getAttribute("cx")))/port().clientWidth;
      const edges=all(world(),n=>visible(n)&&n.hasAttribute("data-source"));
      const buttons=plan.nodes.map(button).filter(n=>!n.hidden);
      const boxes=buttons.map(b=>[parseFloat(b.style.left),parseFloat(b.style.top),parseFloat(b.style.width),parseFloat(b.style.height)||b.offsetHeight]);
      const separated=boxes.every(([x,y,w,h],i)=>boxes.slice(i+1).every(([a,b,c,d])=>x+w<=a||a+c<=x||y+h<=b||b+d<=y));
      const clear=boxes.every(([x,y,w,h])=>positions.every(([cx,cy])=>
        cx+6<=x || cx-6>=x+w || cy+6<=y || cy-6>=y+h));
      const snapshot={width,port:port().clientWidth,angle:angle(),span,clear,height:parseFloat(world().style.height),dots:dots.length,
        distinct:new Set(positions.map(String)).size,edges:edges.length,buttons:buttons.length,separated};
      console.log(JSON.stringify(snapshot));
      return snapshot;
    };
    const xy=inspect(), start=x(branch);
    const suggestion=control("next").textContent;
    const camera=()=>[world().style.zoom,port().scrollLeft||0,port().scrollTop||0];
    const initial=camera();
    const settle=()=>{advance(0);advance(200);};
    button(branch).onclick();settle();
    const xz=inspect();
    assert.equal(x(branch),start);
    const next=control("next");
    next.onclick();settle();
    const selected=plan.nodes.find(n=>button(n).getAttribute("aria-pressed")==="true");
    console.log("next",next.textContent,cls("space-numbers").textContent);
    assert.equal(selected.id,ref(415));
    assert.ok(suggestion.includes("T1 · 記録の確認"));
    assert.ok(cls("space-forecast").textContent.includes(selected.preview+"%"));
    control("back").onclick();settle();
    assert.equal(angle(),0);
    assert.equal(x(branch),start);
    assert.equal(button(branch).getAttribute("aria-pressed"),"true");
    assert.deepEqual(camera(),initial);
    assert.equal(JSON.stringify(plan),original);
    assert.deepEqual([xy.dots,xy.edges,xz.dots,xz.edges],[19,33,41,60]);
    for(const view of [xy,xz]){
      assert.ok(view.span>.75 && view.span<=1,"horizontal spread");
      assert.ok(view.height<=port().clientHeight && view.clear && view.separated && view.buttons===view.dots);
      assert.ok(view.distinct<view.dots);
    }
    for(const n of plan.nodes.slice(1,19)){
      button(n).onfocus();
      assert.ok(cls(n===branch?"space-readout":"space-preview").textContent.includes(n.title));
    }
    assert.ok(suggestion.includes(button(branch).firstChild.textContent+" › "));
    const [a,b]=plan.nodes.slice(2,4);
    assert.equal(x(a),x(b));
    for(const n of [a,b]){
      button(n).onclick();settle();
      assert.equal(control("picker").value,n.id);
      assert.ok(cls("space-heading").textContent.includes(n.title));
      const direct=all(world(),el=>el.hasAttribute("data-source")&&el.getAttribute("data-weight")==="focus");
      assert.ok(direct.length && direct.every(el=>[el.getAttribute("data-source"),el.getAttribute("data-target")].includes(n.id)));
    }
    board().onkeydown({key:"Escape",target:button(b),preventDefault(){}});
    settle();
    assert.equal(angle(),0);
    assert.equal(control("picker").value,b.id);
    console.log("dense projection, focus, coincident selection, route and return OK");
    // One selected task with both adopted and informational connections.
    const probe=densePlan(), graph=probe.goal_maps[0].roadmap;
    const relations=[["requires"],["alternative",true],["alternative",false],["alternative",null],["supports"]];
    graph.edges=graph.edges.filter(e=>e.source!==selected.id);
    const cases=relations.map(([relation,choice],i)=>({source:selected.id,target:ref(316-i),relation,
      ...(relation==="alternative"?{group:"probe",selected:choice}:{}),length:null}));
    graph.edges.push(...cases);
    live.operator=probe;
    await step();
    control("next").onclick();settle();
    const weights=cases.map(e=>{
      const path=find(world(),el=>el.getAttribute("data-source")===e.source && el.getAttribute("data-target")===e.target);
      assert.equal(path.getAttribute("visibility"),"visible");
      assert.equal(path.nextSibling.getAttribute("data-weight"),path.getAttribute("data-weight"));
      return [path.getAttribute("class"),path.getAttribute("data-weight"),path.getAttribute("data-path")];
    });
    console.log("dense direct connections",JSON.stringify(weights));
    assert.deepEqual(weights,[["requires","focus","true"],["chosen","focus","true"],
      ["alternative","base","false"],["open","base","false"],["supports","base","false"]]);
    return;
  }
  if(process.argv[5]==="--forecast"){
    // Optional read-only operator extract. No injected selection, ordering or forecast.
    const twins=process.argv[6]==="--twins";
    const file=!twins && process.argv[6];
    const op=file ? JSON.parse(fs.readFileSync(file,"utf8")) : parallelPlan(false);
    if(twins){
      for(const n of op.goal_maps[0].roadmap.nodes){
        if(n.kind==="task") n.title="観察の確認";
        else if(n.id!==op.goal_maps[0].roadmap.root){
          op.shared_goals.find(g=>g.display_ref===n.id).title=n.title="準備";
        }
      }
    }
    live.operator=file ? {...Object.fromEntries(Object.keys(live.operator).map(k=>[k,[]])),
      goal_maps:op.goal_maps,shared_goals:op.shared_goals} : op;
    const before=JSON.stringify(live.operator);
    await step();
    const plan=op.goal_maps[0].roadmap;
    const picker=find(board(),n=>n.nodeName==="select");
    const next=cls("space-next").firstChild;
    const label=id=>key(board(),"space:"+op.goal_maps[0].display_ref+":node:"+id);
    const visible=n=>n.getAttribute("visibility")==="visible";
    const guides=()=>all(world(),n=>visible(n)&&n.hasAttribute("data-guide")).map(n=>n.getAttribute("data-guide"));
    const branch=guides()[0];
    label(branch).onclick();advance(0);advance(200);
    assert.equal(angle(),90);
    const tasks=plan.nodes.filter(n=>guides().includes(n.id)&&n.kind==="task"&&n.required&&n.available);
    assert.equal(tasks.length,2);
    const [manual,recommended]=tasks.sort((a,b)=>a.z-b.z);
    const option=n=>picker.children.find(o=>o.value===n.id).textContent;
    const name=n=>label(n.id).getAttribute("aria-label");
    const path=()=>all(world(),n=>visible(n)&&n.hasAttribute("data-source")&&n.getAttribute("data-path")==="true");
    const totals=()=>[cls("space-numbers").firstChild.textContent,cls("space-numbers").children[3].textContent];
    console.log(width,"before choice",totals(),picker.children.map(o=>o.textContent),tasks.map(name),next.textContent);
    const shownPercent=v=>v===null?"未評価":v>0 && v<.005?"0.01%未満":
      v>=99.995 && v<100?"99.99%超":v.toLocaleString("ja-JP",{maximumFractionDigits:2})+"%";
    const initial=totals(), observed=[], owners=[];
    const pointNames=tasks.map(name), options=tasks.map(option), suggestion=next.textContent;
    assert.ok(tasks.every(n=>!label(n.id).hidden));
    assert.ok(cls("space-next").textContent.includes(recommended.effect));
    for(const n of tasks){
      if(n===manual){picker.value=n.id;picker.onchange();}
      else next.onclick();
      const forecast=cls("space-forecast").textContent;
      const facts=cls("space-facts").textContent;
      const edges=path();
      console.log(n===manual?"manual":"next",name(n),option(n),forecast,totals(),
        cls("space-data").textContent,facts,edges.map(e=>e.firstChild.textContent));
      assert.deepEqual(totals(),initial);
      assert.equal(next.textContent,suggestion);
      assert.equal(picker.value,n.id);
      assert.equal(label(n.id).getAttribute("aria-pressed"),"true");
      assert.equal(cls("space-heading").firstChild.textContent,name(n));
      assert.ok(facts.includes(n.effect)&&facts.includes(n.criterion));
      owners.push(cls("space-data").textContent);
      const bar=cls("space-track").firstChild;
      const prediction=shownPercent(n.preview);
      assert.ok(forecast.endsWith("確認後の予測 "+prediction));
      assert.equal(bar.hidden,n.preview===null);
      if(!bar.hidden) assert.equal(bar.style.width,n.preview+"%");
      const direct=plan.edges.filter(e=>e.source===n.id);
      // SVG paints the selected task's direct edges last, above the rest.
      const onward=plan.edges.filter(e=>direct.some(d=>d.target===e.source));
      assert.deepEqual(edges.map(e=>[e.getAttribute("data-source"),e.getAttribute("data-target"),e.getAttribute("data-weight")]),
        [...onward,...direct].map(e=>[e.source,e.target,e.source===n.id?"focus":"branch"]));
      observed.push(forecast);
    }
    assert.equal(JSON.stringify(live.operator),before);
    assert.deepEqual(initial,["実績 "+shownPercent(plan.progress),"残距離 "+plan.remaining+" · 未確認"]);
    assert.equal(new Set(pointNames).size,2,"distinct task labels before selection");
    assert.deepEqual(pointNames,tasks.map(name));
    assert.deepEqual(options,tasks.map(option));
    assert.equal(new Set(picker.children.map(o=>o.textContent)).size,picker.children.length);
    assert.equal(next.textContent,"次の一手　"+name(recommended));
    for(const [i,n] of tasks.entries()){
      assert.ok(!label(n.id).hidden && name(n).endsWith(n.title));
      assert.equal(option(n),"タスク · "+name(n));
      assert.ok(owners[i].includes("所属目標　"+name(plan.nodes.find(g=>g.id===n.owner))));
      const prefix=name(n).slice(0,-n.title.length);
      if(manual.title===recommended.title) assert.ok(prefix);
      else assert.equal(prefix,"");
      assert.ok(observed[i].startsWith("選択中 · "+prefix+"確認後の予測 "));
    }
    console.log(width,"forecast subjects, paths and unchanged input OK");
    return;
  }
  const a=live.operator.goal_maps[0].roadmap;
  const choose=i=>{const p=control("picker");p.value=ref(k+i);p.onchange();};
  const guides=()=>all(world(),n=>n.getAttribute("data-guide") && n.getAttribute("visibility")==="visible");
  const targets=()=>guides().map(n=>parseInt(n.getAttribute("data-guide"),16)-k).sort();
  const currentEdge=(from,to)=>{
    const edge=find(world(),n=>n.getAttribute("data-source")===ref(k+from) &&
      n.getAttribute("data-target")===ref(k+to));
    assert.equal(edge.getAttribute("data-route-kind"),"current");
    assert.equal(edge.nextSibling.getAttribute("visibility"),"visible");
    assert.ok(!targets().includes(to));
  };
  const checkRoutes=()=>{
    const ring=cls("space-origin");
    for(const path of guides()){
      const i=parseInt(path.getAttribute("data-guide"),16)-k;
      const [,x,y,,,,u,v]=path.getAttribute("d").split(" ");
      close(Math.hypot(x-ring.getAttribute("cx"),y-ring.getAttribute("cy")),11);
      close(Math.hypot(u-pos(i)[0],v-pos(i)[1]),6);
      assert.equal(path.hasAttribute("data-source"),false);
      assert.ok(path.nextSibling.getAttribute("d").includes("L "+u+" "+v+" "));
    }
  };
  const realEdges=()=>all(world(),n=>n.hasAttribute("data-source") && n.getAttribute("visibility")==="visible").length;
  async function parallelRoutes(){
    const observations=[];
    for(const mixed of [false,true]) {
      live.operator=parallelPlan(mixed);
      const plan=live.operator.goal_maps[0].roadmap;
      const original=JSON.stringify(plan);
      await step();
      assert.equal(angle(),0);
      const xy=targets();checkRoutes();
      assert.equal(realEdges(),2);
      const state=i=>node(i).textContent.match(/未確認|未達|確認済み/)[0];
      const expected=mixed?"未達":"未確認";
      assert.deepEqual([state(0),state(1),state(2)],["未確認",expected,"未確認"]);
      const numbers=()=>cls("space-numbers").textContent;
      assert.match(numbers(),/実績 0%.*残距離 145/);
      choose(1);
      assert.equal(angle(),90);
      const xz=targets();checkRoutes();
      assert.equal(realEdges(),4);
      assert.deepEqual([state(4),state(6)],[expected,"未確認"]);
      assert.match(numbers(),/実績 0%.*残距離 145/);
      assert.equal(JSON.stringify(plan),original);
      console.log(JSON.stringify({width,mixed,xy,xz,states:[1,2,4,6].map(state),numbers:numbers()}));
      observations.push([xy,xz]);
      control("back").onclick();
    }
    assert.deepEqual(observations,[[[1,2],[4,6]],[[1,2],[4,6]]]);
  }
  if(process.argv[5]==="--parallel"){
    window.reduce=true;
    await parallelRoutes();
    return;
  }
  const pickProject=i=>{k=i;get("map-project").value=ref(k+20);get("map-project").onchange();};
  const collision=()=>{
    const items=all(world(),n=>n.nodeName==="button" && !n.hidden);
    for(const p of items) for(const q of items) if(p!==q){
      const diff=a=>Math.abs(parseFloat(p.style[a])-parseFloat(q.style[a]));
      const upper=parseFloat(p.style.top)<parseFloat(q.style.top)?p:q;
      assert.ok(diff("left")>=parseFloat(p.style.width) || diff("top")>=(parseFloat(upper.style.height)||upper.offsetHeight));
    }
  };
  assert.ok(world(),"expected XY");
  assert.equal(angle(),0);
  assert.ok(pos(0)[0]>pos(1)[0] && pos(1)[1]<pos(2)[1]);
  assert.ok(node(4).hidden && !node(3).hidden);
  collision();
  assert.ok(!find(board(),n=>n.className==="branch-grid"));
  port().onkeydown({key:"ArrowRight",target:node(1),preventDefault(){}});
  assert.equal(document.activeElement,node(2));
  control("fit").onclick();
  assert.ok(+world().style.zoom<=1);
  control("one").onclick();
  control("in").onclick();
  port().scrollLeft=53;port().scrollTop=24;
  const x=pos(1)[0],y=pos(1)[1],base=pos(0)[1];
  const first=()=>{node(1).focus();node(1).onclick();advance(0);advance(100);};
  first();
  assert.equal(angle(),45);close(pos(1)[0],x);close(pos(1)[1],base-(base-y)/Math.sqrt(2));
  close(pos(4)[1],base-(base-y)*(1+78/82)/Math.sqrt(2));
  control("back").onclick();advance(0);advance(50);assert.ok(angle()<45);
  choose(2);advance(0);advance(200);assert.equal(angle(),90);
  assert.equal(node(2).getAttribute("aria-pressed"),"true");
  assert.equal(frames.size,0);
  control("back").onclick();advance(0);advance(200);
  first();advance(100);
  assert.equal(angle(),90);close(pos(1)[0],x);close(pos(1)[1],base);
  assert.equal(port().scrollLeft,53);assert.equal(world().style.zoom,"1.25");
  assert.deepEqual(pos(6),pos(7));collision();
  const ring=cls("space-origin"), met=dot(5);
  assert.deepEqual(pos(5),["cx","cy"].map(key=>Number(ring.getAttribute(key))));
  assert.equal(met.getAttribute("data-met"),"true");
  assert.equal(ring.parent,met.parent);
  assert.ok(ring.parent.children.indexOf(ring)<met.parent.children.indexOf(met),"origin must be behind the met task");
  assert.ok(Number(ring.getAttribute("r"))>Number(met.getAttribute("r"))+3);
  assert.equal(ring.getAttribute("pointer-events"),"none");
  met.onclick();
  assert.equal(node(5).getAttribute("aria-pressed"),"true");
  console.log(width,"origin ring behind confirmed task, same XZ, dot selection OK");
  assert.ok(!node(5).hidden && node(8).hidden);
  assert.equal(all(world(),n=>n.className==="space-area" && !n.hidden).length,2);
  const kinds=all(world(),n=>n.getAttribute("visibility")==="visible" && n.getAttribute("data-ends")).map(n=>n.getAttribute("data-ends"));
  for(const kind of ["frame-frame","point-frame","point-point"]) assert.ok(kinds.includes(kind),kind);
  assert.equal(kinds.length,12);
  choose(2);advance(0);
  assert.match(cls("space-links").textContent,/代替・採用/);
  assert.match(cls("space-links").textContent,/代替・選外/);
  choose(1);advance(0);
  assert.match(cls("space-links").textContent,/代替・未選択/);
  node(4).onclick();
  assert.deepEqual(cls("space-track").children.map(el=>el.style.width),["63%","34%"]);
  console.log({width,anchorX:x,xzX:pos(1)[0],zoom:world().style.zoom,edges:kinds.length});
  assert.match(board().textContent,/実績 34%/);assert.match(board().textContent,/予測 63%/);
  for(const t of [a.nodes[4].effect,a.nodes[4].reason,a.nodes[4].criterion]) assert.ok(cls("space-detail").textContent.includes(t));
  control("out").onclick();port().scrollLeft=88;
  control("back").onclick();advance(0);advance(100);assert.equal(angle(),45);advance(100);
  assert.deepEqual([port().scrollLeft,port().scrollTop,world().style.zoom],[53,24,"1.25"]);
  assert.equal(document.activeElement,node(1));
  window.reduce=true; choose(4);assert.equal(angle(),90);assert.equal(frames.size,0);
  node(4).focus();
  a.progress=47;a.nodes[4].preview=null;a.nodes[4].title="星が見える場所を探す".repeat(20);
  await step();
  assert.equal(angle(),90);assert.equal(world().style.zoom,"1.25");
  assert.equal(port().scrollLeft,53);
  assert.ok(cls("space-readout").textContent.includes(a.nodes[4].title));collision();
  assert.equal(document.activeElement,node(4));
  assert.match(board().textContent,/実績 47%/);assert.match(board().textContent,/予測 未評価/);
  choose(8);assert.match(cls("space-detail").textContent,/座標未評価/);
  choose(5);assert.match(cls("space-detail").textContent,/重要度 Z 0/);
  board().onkeydown({key:"Escape",preventDefault(){}});
  assert.equal(angle(),0);
  for(const project of [200,100]){
    pickProject(project);
    node(1).onclick();control("people").onclick();
    const dialog=get("goal-popup");
    assert.ok(dialog.open);
    const link=key(dialog,"assignee:"+ref(k+1)+":"+ref(k+9));
    assert.equal(link.textContent,"案内役");
    const hash=window.location.hash;
    link.onclick();
    assert.equal(document.activeElement.getAttribute("data-map-key"),"card:"+ref(k+9));
    assert.equal(get("current-workers").hidden,false);
    window.location.hash=hash;window.history.state=window.history.saved;window.hashchange();
    assert.ok(dialog.open);
    key(dialog,"goal-record:"+ref(k+1)).onclick();
    assert.equal(get("history-page").hidden,false);
    find(get("goal-list").children.find(p=>!p.hidden),n=>n.textContent==="関係図のこの枝に戻る").onclick();
    assert.equal(get("project-board").hidden,false);
    assert.equal(angle(),90);
  }
  a.nodes[0].status="unverified";
  a.progress=100;a.remaining=0;
  await step();
  assert.match(cls("space-numbers").textContent,/実績 確認待ち.*残距離 確認待ち/);
  a.progress=null;a.remaining=null;
  await step();
  assert.match(cls("space-numbers").textContent,/実績 未評価.*残距離 未評価/);
  const xz=targets();checkRoutes();currentEdge(5,4);
  control("back").onclick();
  const xy=targets();checkRoutes();
  // The second route now has only a supporting goal and a selected task as inputs.
  a.edges=a.edges.filter(e=>!(e.source===ref(103) && e.target===ref(102)));
  await step();
  const parallel=targets();checkRoutes();
  // A support and an excluded branch must never replace the adopted alternative.
  const edges=a.edges;
  a.edges=edges.filter(e=>e.source!==ref(106));
  await step();
  choose(2);
  const withoutSelected=targets();currentEdge(5,4);
  control("back").onclick();
  a.edges=edges;
  for(const n of a.nodes.slice(1)) {n.status="met";n.available=false;}
  a.confirmation_pending=true;
  a.nodes[0].x=null;
  a.nodes[0].criterion="観察結果の確認を受ける";
  await step();
  const waiting=cls("space-numbers").textContent;
  console.log(JSON.stringify({width,xy,parallel,xz,waiting}));
  assert.deepEqual({xy,parallel,xz},{xy:[3],parallel:[2,3],xz:[3,6]});
  assert.deepEqual(withoutSelected,[2,3]);
  assert.match(waiting,/実績 確認待ち.*残距離 確認待ち/);
  assert.ok(cls("space-next").textContent.includes(a.nodes[0].criterion));
  assert.ok(node(0).hidden && !guides().length);
  a.confirmation_pending=false;
  a.nodes[0].status="met";a.nodes[0].x=0;a.progress=100;a.remaining=0;
  await step();
  assert.match(cls("space-numbers").textContent,/実績 100%.*残距離 0 .*確認済み/);
  assert.equal(guides().length,0);
  console.log(width,"pending with null X, unknown, confirmed 100% / 0 OK");
  a.root=ref(200);
  await step();assert.ok(!world());
  await parallelRoutes();
  const plan=live.operator.goal_maps[0].roadmap;
  const input=plan.nodes[3];
  input.x=null;
  await step();choose(1);
  assert.ok(node(4).hidden);
  assert.deepEqual(targets(),[6]);
  input.x=24;input.status="met";input.available=false;
  await step();
  assert.deepEqual(targets(),[6]);currentEdge(4,1);
  input.status="unverified";
  for(const [relation,selected] of [["supports",null],["alternative",false],["alternative",null]]) {
    Object.assign(plan.edges[0],{relation,selected,group:"choice"});
    await step();
    assert.deepEqual(targets(),[1,6]);
  }
  console.log(width,"excluded met, missing X, supporting, rejected and undecided OK");
  control("back").onclick();
  live.operator=joinedPlan();
  const join=live.operator.goal_maps[0].roadmap;
  const original=JSON.stringify(join);
  await step();
  const anchor=pos(1)[0];
  const joinXY=targets();
  assert.deepEqual(joinXY,[1,2]);
  assert.notEqual(pos(1)[1],pos(2)[1]);
  const samples=[];
  for(const i of [1,2,4]){
    choose(i);
    assert.equal(angle(),90);
    assert.deepEqual(pos(1),pos(2));
    close(pos(1)[0],anchor);
    assert.deepEqual(targets(),[4,6]);
    console.log(JSON.stringify({width,selected:i,joinXY,joinXZ:targets(),dx:pos(1)[0]-anchor}));
    collision();
    const edges=all(world(),n=>n.hasAttribute("data-source") && n.getAttribute("visibility")==="visible").map(n=>{
      const attr=name=>n.getAttribute("data-"+name);
      const key=["source","target"].map(name=>parseInt(attr(name),16)-k).join("");
      const badge=find(world(),el=>el.getAttribute("data-route")===attr("source")+":"+attr("target"));
      return {key,source:attr("source"),target:attr("target"),d:n.getAttribute("d"),active:attr("path"),arrow:n.nextSibling.getAttribute("d"),
        arrowActive:n.nextSibling.getAttribute("data-path"),mark:badge?.textContent,
        markActive:badge?.getAttribute("data-path"),mx:+badge?.getAttribute("x"),my:+badge?.getAttribute("y")};
    });
    samples.push({i,edges,names:{A:node(1).textContent,B:node(2).textContent}});
  }
  console.log(width,"XZ paths by selection",samples.map(({i,edges})=>[i,new Set(edges.map(e=>e.d)).size]));
  // Focus raises line/arrow pairs in SVG paint order. Keep geometry bound to directed endpoints.
  const geometry=edges=>edges.map(({source,target,d,arrow})=>[source,target,d,arrow]).sort();
  const baseline=geometry(samples[0].edges);
  for(const {i,edges,names} of samples){
    checkJoin(width,i,edges,names);
    assert.deepEqual(geometry(edges),baseline);
  }
  assert.equal(JSON.stringify(join),original);
  control("back").onclick();
  assert.equal(angle(),0);
  assert.ok(!node(1).textContent.startsWith("A "));
  live.operator=outcomePlan();
  const outcome=live.operator.goal_maps[0].roadmap;
  const saved=JSON.stringify(outcome);
  await step();
  const front=targets();checkRoutes();
  const goalLabel=node(1).textContent;
  assert.match(node(2).textContent,/未確認/);
  node(1).onclick();
  const side=targets();checkRoutes();
  const goalDetail=cls("space-data").textContent;
  const taskLabel=node(6).textContent;
  node(6).onclick();
  const taskDetail=cls("space-data").textContent;
  const numbers=cls("space-numbers").textContent;
  console.log(JSON.stringify({width,front,side,goalLabel,taskLabel,numbers}));
  assert.deepEqual([front,side],[[1,2],[6]]);currentEdge(4,1);
  for(const text of [goalLabel,taskLabel,goalDetail,taskDetail]) {
    assert.match(text,/利用結果の確認待ち/);
    assert.doesNotMatch(text,/確認済み|未確認|未達|着手可能/);
  }
  assert.match(numbers,/実績 40%.*予測 75%.*残距離 60/);
  assert.deepEqual(cls("space-track").children.map(el=>el.style.width),["75%","40%"]);
  assert.equal(JSON.stringify(outcome),saved);
  assert.equal(realEdges(),4);
  control("back").onclick();
  control("next").onclick();
  assert.match(cls("space-data").textContent,/利用結果の確認待ち/);
  assert.ok(cls("space-facts").textContent.includes(outcome.nodes[1].criterion));
  // The remaining verification moves to the other branch after an update.
  live.operator.shared_goals[1].status=outcome.nodes[1].status="met";
  await step();
  assert.deepEqual(targets(),[6]);
  control("next").onclick();
  assert.equal(node(6).getAttribute("aria-pressed"),"true");
  assert.ok(cls("space-facts").textContent.includes(outcome.nodes[4].criterion));
  console.log(width,"goal then task verification selected; criteria, confirmation and forecast OK");
  // A pending final confirmation must not mask a located prerequisite.
  outcome.nodes[4].status="met";
  live.operator.shared_goals[2].status=outcome.nodes[2].status="verify_outcome";
  Object.assign(outcome,{confirmation_pending:true,progress:null,remaining:null});
  outcome.nodes[0].x=null;
  await step();
  assert.deepEqual(targets(),[]);currentEdge(6,2);
  assert.match(cls("space-numbers").textContent,/実績 確認待ち.*残距離 確認待ち/);
  control("back").onclick();
  assert.deepEqual(targets(),[2]);
  node(2).onclick();
  assert.match(cls("space-data").textContent,/利用結果の確認待ち/);
  console.log(width,"pending final and located outcome verification OK");
  control("back").onclick();
  live.operator=destinationPlan();
  const [root,left,right]=live.operator.goal_maps[0].roadmap.nodes;
  await step();
  const route=(from,to)=>control("edge:"+ref(k+from)+":"+ref(k+to));
  const camera=()=>[world().style.zoom,port().scrollLeft,port().scrollTop];
  const results=[];
  for(const branch of [1,2]) {
    window.reduce=branch===2;
    const settle=()=>{advance(0);advance(200);};
    const viaTask=()=>{
      node(branch).onclick();settle();
      node(4).onclick();
      assert.match(cls("space-data").textContent,/利用結果の確認待ち/);
      const link=route(4,branch);
      assert.match(link.textContent,/開く先.*観察の準備/);
      link.onclick();
      assert.equal(node(branch).getAttribute("aria-pressed"),"true");
      assert.ok(cls("space-facts").textContent.includes((branch===1?left:right).criterion));
    };
    control("one").onclick();control("in").onclick();
    port().scrollLeft=47;port().scrollTop=22;
    const start=camera();
    viaTask();
    control("out").onclick();port().scrollLeft=3;port().scrollTop=5;
    if(branch===1) control("back").onclick();
    else board().onkeydown({key:"Escape",target:node(branch),preventDefault(){}});
    settle();
    assert.equal(angle(),0);
    assert.equal(document.activeElement,node(branch));
    assert.deepEqual(camera(),start);
    assert.equal(node(branch).getAttribute("aria-pressed"),"true");
    viaTask();
    const finish=route(branch,0);
    assert.ok(finish.textContent.startsWith("開く先") && finish.textContent.includes(root.title));
    finish.focus();finish.onclick();settle();
    const facts=cls("space-facts").textContent;
    const selected=[0,1,2,4,6].filter(i=>node(i).getAttribute("aria-pressed")==="true");
    const result={selected,focus:document.activeElement===node(0),picker:control("picker").value===root.id,
      title:cls("space-heading").textContent.includes(root.title),
      effect:facts.includes(root.effect),criterion:facts.includes(root.criterion)};
    console.log(JSON.stringify({width,branch,back:branch===1?"button":"Escape",start,angle:angle(),result}));
    assert.equal(angle(),0);
    results.push(result);
  }
  for(const result of results) assert.deepEqual(result,
    {selected:[0],focus:true,picker:true,title:true,effect:true,criterion:true});
  console.log(width,"XY/XZ 0/45/90°, 200ms, interrupt, reduced motion, projected frames, collisions, updates, identity and history OK");
}

// CAODEV only. Offline public fixture with the actual template, CSS, JS and browser layout.
function contrast(fg,bg){
  const luminance=color=>{
    const rgb=/^rgb\((\d+), (\d+), (\d+)\)$/.exec(color);
    assert.ok(rgb,"expected opaque sRGB: "+color);
    const [r,g,b]=rgb.slice(1).map(v=>{
      const c=Number(v)/255;
      return c<=.04045?c/12.92:((c+.055)/1.055)**2.4;
    });
    return .2126*r+.7152*g+.0722*b;
  };
  const a=luminance(fg), b=luminance(bg);
  return (Math.max(a,b)+.05)/(Math.min(a,b)+.05);
}

// The prior CSS may put endpoints outside the viewport. Capture both views
// before checking the identity of the sample. This is not an acceptance run.
export async function recordReadingBaseline(measure,openGoal,plan){
  const xy=await measure("initial");
  await openGoal();
  const xz=await measure("depth");
  for(const [view,count,edges] of [[xy,19,33],[xz,41,60]]){
    assert.equal(view.metrics.branch,null,"baseline requires the overview-root assets");
    assert.deepEqual([view.points,view.labels,view.edges],[count,count,edges]);
    assert.ok(view.metrics.next.includes(plan.nodes[34].title));
  }
  assert.ok(xz.metrics.readout.includes(plan.nodes[16].title));
  console.log("baseline only: both views recorded; no display verdict");
}

export function assertStableSelection(trace,top,target){
  assert.deepEqual(trace.map(r=>r.step),["arrow","frame 300","frame 303","frame 304","frame 306",
    "frame 307","frame 309","frame 316","hover 317","select 317"]);
  for(const row of trace){
    assert.deepEqual(row.scroll,[0,0,0,0],row.step);
    assert.equal(row.top,top,row.step);
  }
  assert.equal(trace.at(-3).preview,0);
  assert.ok(trace.at(-2).preview>0);
  assert.deepEqual(trace.at(-1).events,["pointerdown","pointerup","click"].map(type=>[type,target]));
}

async function screen(browser,width,dir,hover,dense,skew=false,direct=false,digits=false,reading=false,expanded=false,short=false){
  const precision=reading==="--precision";
  const small=reading==="--small";
  const axes=reading==="--axes";
  const originProbe=axes || reading==="--origin";
  const height=short?568:reading && width===320?740:dense?(width<=390?844:width===1280?720:originProbe?768:900):800;
  const page=await browser.newPage({viewport:{width,height},offline:true,serviceWorkers:"block",
    reducedMotion:"no-preference"});
  page.setDefaultTimeout(6000);
  const read=ext=>fs.readFileSync("src/cao_control_plane/static/dashboard."+ext,"utf8");
  const errors=[];
  page.on("pageerror",e=>errors.push(e.message));
  try {
    await page.setContent(read("html").replace(/<(link|script).*$/gm,""));
    await page.addStyleTag({content:read("css")});
    const input=fixture();
    const longResults=precision || originProbe || reading==="--long-results";
    const results=longResults || reading==="--results";
    if(precision) input.operator=precisionPlan();
    else if(small) input.operator=smallPlan(expanded);
    else if(reading==="--current") input.operator=currentPlan();
    else if(reading==="--direction") input.operator=directionPlan();
    else if(axes) input.operator=axesPlan(expanded);
    else if(originProbe) input.operator=originPlan();
    else if(longResults) input.operator=longResultsPlan();
    else if(results) input.operator=resultsPlan();
    else if(dense) input.operator=reading?readingPlan(["--meaning","--topics"].includes(reading),reading==="--topics"):skew?skewPlan(direct,digits):densePlan();
    if(hover){
      input.operator={...Object.fromEntries(Object.keys(input.operator).map(k=>[k,[]])),
        goal_maps:hover.goal_maps,shared_goals:hover.shared_goals};
    }
    await page.evaluate(data=>{
      location.hash="project-board";
      window.fixture=data;
      window.EventSource=class extends EventTarget{
        constructor(){super();window.source=this;}
        close(){}
      };
      window.fetch=async url=>{
        if(url==="/dashboard/api/snapshot") return Response.json(data);
        if(url==="/dashboard/session/rendered") return new Response(null,{status:204});
        if(/^\/dashboard\/api\/(work-)?history\?/.test(url)) return Response.json({items:[]});
        throw Error("unexpected request");
      };
    },input);
    // Constrain only the anonymous navigation fixture to reproduce a wrapped tab row.
    if(reading && width<=390) await page.locator("#pages").evaluate(el=>el.style.maxWidth="285px");
    await page.addScriptTag({content:read("js")});
    const panel=page.locator(".space:visible");
    const port=panel.locator(".space-port");
    const node=i=>panel.locator('[data-map-key$=":node:'+ref(i)+'"]');
    const phase=angle=>panel.locator('[data-angle="'+angle+'"]').waitFor({state:"visible"});
    const key=id=>panel.locator('[data-map-key$=":'+id+'"]');
    const capture=step=>page.screenshot({path:dir+"/"+width+"-"+step+".png",fullPage:true});
    const view=()=>port.evaluate(p=>[p.scrollLeft,p.scrollTop,p.firstChild.style.zoom]);
    const anchor=()=>panel.locator('[data-point="'+ref(101)+'"]').evaluate(n=>n.getBoundingClientRect().x);
    const inspect=async label=>{
      const results=await panel.evaluate(section=>{
        const world=section.querySelector(".space-world");
        const buttons=[...world.querySelectorAll("button:not([hidden])")];
        const rects=buttons.map(b=>b.getBoundingClientRect());
        const issues=[];
        for(const [i,a] of rects.entries()){
          const b=buttons[i];
          if(b.scrollWidth>b.clientWidth+1 || b.scrollHeight>b.clientHeight+1) issues.push("text");
          for(const c of rects.slice(i+1)) if(Math.min(a.right,c.right)>Math.max(a.left,c.left)+1 &&
              Math.min(a.bottom,c.bottom)>Math.max(a.top,c.top)+1) issues.push("label");
        }
        const paths=[...world.querySelectorAll('path[data-source][visibility="visible"]')];
        for(const path of paths) {
          const matrix=path.getScreenCTM();
          const ends=path.dataset.ends.split("-");
          for (const [i,id] of [path.dataset.source,path.dataset.target].entries()){
            const at=path.getPointAtLength(i?path.getTotalLength():0).matrixTransform(matrix);
            if(ends[i]==="point"){
              const dot=world.querySelector('[data-point="'+id+'"]').getBoundingClientRect();
              if(Math.abs(Math.hypot(at.x-dot.x-dot.width/2,at.y-dot.y-dot.height/2)-
                 6*Number(world.style.zoom))>2) issues.push("point");
            } else {
              const box=world.querySelector('[data-group="'+id+'"]').getBoundingClientRect();
              if(Math.min(Math.abs(at.x-box.left),Math.abs(at.x-box.right),
                 Math.abs(at.y-box.top),Math.abs(at.y-box.bottom))>2) issues.push("frame");
            }
          }
        }
        const routes=[...world.querySelectorAll('path[data-guide][visibility="visible"]')];
        for (const path of routes) {
          const ends=[world.querySelector(".space-origin"),world.querySelector('[data-point="'+path.dataset.guide+'"]')];
          for (const [i,end] of ends.entries()){
            const at=path.getPointAtLength(i?path.getTotalLength():0).matrixTransform(path.getScreenCTM());
            const box=end.getBoundingClientRect();
            if(Math.abs(Math.hypot(at.x-box.x-box.width/2,at.y-box.y-box.height/2)-
                (i?6:11)*Number(world.style.zoom))>2) issues.push("guide");
          }
        }
        return {labels:rects.length,edges:paths.length,guides:routes.length,issues};
      });
      console.log(width,label,results);
      assert.deepEqual(results.issues,[]);
      return results;
    };
    await phase(0);
    await page.evaluate(()=>document.fonts.ready);
    if(small || reading==="--direction" || reading==="--current"){
      const sightlines=async name=>{
        const initial=name.startsWith("small-xy-") || name==="front" || name==="current-xy-false";
        if(initial) await page.screenshot({path:dir+"/"+width+(small?"-"+name:"")+"-initial.png"});
        const view=await panel.evaluate((section,rootId)=>{
          const port=section.querySelector(".space-port");
          const canvas=port.querySelector(".space-world");
          const rect=el=>el.getBoundingClientRect(), frame=rect(port);
          const inside=r=>r.width>0 && r.height>0 && r.left>=Math.max(frame.left,0) &&
            r.right<=Math.min(frame.right,innerWidth) && r.top>=Math.max(frame.top,0) &&
            r.bottom<=Math.min(frame.bottom,innerHeight);
          const ring=rect(canvas.querySelector(".space-origin"));
          const end=rect(canvas.querySelector('[data-point="'+rootId+'"]'));
          const caption=rect(canvas.querySelector(".space-now"));
          const labels=[...canvas.querySelectorAll("button:not([hidden])")].map(rect);
          const blocked=[], paths=[];
          for(const line of canvas.querySelectorAll('path:is([data-source],[data-guide])[visibility="visible"]')){
            const arrow=line.nextElementSibling;
            const forward=getComputedStyle(arrow).visibility==="visible";
            if(!forward && line.dataset.routeKind!=="past") continue;
            const id=k=>parseInt(line.dataset[k],16)-100;
            const key=line.dataset.guide?"guide/"+id("guide"):id("source")+"/"+id("target");
            paths.push(key);
            for(const part of forward?[line,arrow]:[line]){
              const length=part.getTotalLength(), matrix=part.getScreenCTM();
              const samples=Math.max(1,Math.ceil(length));
              for(let i=0;i<=samples;i++){
                const {x,y}=part.getPointAtLength(length*i/samples).matrixTransform(matrix);
                if(labels.some(r=>x>r.left-2 && x<r.right+2 && y>r.top-2 && y<r.bottom+2)){
                  blocked.push([key,x,y]);break;
                }
              }
            }
          }
          const layer=Number(getComputedStyle(canvas.querySelector("svg")).zIndex);
          const over=[...canvas.querySelectorAll(".space-area:not([hidden])")].some(el=>
            (parseInt(getComputedStyle(el).zIndex)||0)>=layer);
          return {scroll:[scrollX,scrollY,port.scrollLeft,port.scrollTop],bounds:[frame.top,frame.bottom],
            origin:ring.top,goal:end.top,ends:[ring,end,caption].every(inside),
            clipped:labels.filter(r=>!inside(r)).length,paths,blocked,over};
        },ref(100));
        console.log(width,name,JSON.stringify(view));
        assert.ok(view.paths.length && !view.over);
        if(small && !initial) assert.ok(view.paths.includes("5/4"));
        assert.deepEqual(view.blocked,[]);
        if(initial) assert.deepEqual(view.scroll,[0,0,0,0]);
        if(short){
          assert.deepEqual(view.scroll,[0,0,0,0]);
          assert.ok(view.bounds[0]>=0 && view.bounds[1]<=height);
        }
        assert.ok(view.ends && !view.clipped);
      };
      const check=async (name,count,expected)=>{
        await sightlines(name);
        const result=await inspect(name);
        assert.equal(result.edges,count);
        const tips=await panel.evaluate(section=>{
          const arrows=[];
          for(const path of section.querySelectorAll('path:is([data-source],[data-guide])[visibility="visible"]')){
            const arrow=path.nextElementSibling;
            if(getComputedStyle(arrow).visibility!=="visible") continue;
            const id=k=>parseInt(path.dataset[k],16)-100;
            const key=path.dataset.guide?"start/"+id("guide"):id("source")+"/"+id("target");
            const length=path.getTotalLength();
            let prev=path.getPointAtLength(0).x;
            for(let i=1;i<=100;i++){
              const x=path.getPointAtLength(length*i/100).x;
              if(x<prev-.001) throw Error("left turn "+key);
              prev=x;
            }
            if(prev<=path.getPointAtLength(0).x) throw Error("no advance "+key);
            arrows.push(key);
          }
          return arrows.sort();
        });
        assert.deepEqual(tips,(expected || ["11/1","1/0","2/0","3/1","3/2",...(count===8?["start/3"]:
          ["5/4","start/14","start/16","start/6","4/1","6/2","14/3","16/3","14/4"])]).sort());
        if(name.endsWith("-true")){
          const mid=await panel.locator('path[data-route-kind="current"][data-target="'+ref(100)+'"]').evaluateAll(lines=>
            lines.map(p=>{const m=p.getPointAtLength(p.getTotalLength()/2);return [m.x,m.y];}));
          assert.equal(mid.length,2);
          assert.ok(Math.hypot(...mid[0].map((v,i)=>v-mid[1][i]))>=10);
        }
        await capture(name);
      };
      if(small){
        const variant=expanded?"expanded":"base";
        const expected=side=>smallTips(side).map(k=>k.replace("guide/","start/"));
        await check("small-xy-"+variant,5,expected(false));
        const start=await view(), x=await anchor();
        await node(101).click();await phase(90);
        assert.ok(Math.abs(await anchor()-x)<2);
        await node(104).click();
        await check("small-xz-"+variant,12,expected(true));
        assert.match(await key("edge:"+ref(105)+":"+ref(104)).innerText(),/現在地発/);
        assert.match(await panel.locator(".space-forecast").innerText(),/63%/);
        await node(104).press("Escape");await phase(0);
        assert.deepEqual(await view(),start);
        assert.equal(await node(101).getAttribute("aria-pressed"),"true");
        if(short) await sightlines("small-xy-return-"+variant);
        await page.evaluate(operator=>{
          Object.assign(window.fixture,{operator,cursor:"2",snapshot_digest:"2".repeat(64)});
          window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"2"}));
        },smallPlan(expanded,true));
        // XY updates the task button, but projects its dot only in XZ.
        await node(104).and(panel.locator('[data-met="true"]')).waitFor({state:"attached"});
        await node(101).click();await phase(90);
        await panel.locator('[data-point="'+ref(104)+'"][data-met="true"]').waitFor({state:"visible"});
        await node(104).click();
        await check("small-history-"+variant,12,smallTips(true,true).map(k=>k.replace("guide/","start/")));
        assert.match(await key("edge:"+ref(105)+":"+ref(104)).innerText(),/履歴/);
        const badge=panel.locator('text[data-route="'+ref(105)+':'+ref(104)+'"]');
        assert.equal(await badge.textContent(),"A·B");
        const history=await badge.evaluate(el=>{
          const box=el.getBoundingClientRect(), port=el.closest(".space-port");
          const now=port.querySelector(".space-now").getBoundingClientRect();
          const frame=port.getBoundingClientRect();
          const overlap=r=>[Math.max(0,Math.min(box.right,r.right)-Math.max(box.left,r.left)),
            Math.max(0,Math.min(box.bottom,r.bottom)-Math.max(box.top,r.top))];
          const intersects=r=>overlap(r).every(n=>n>0);
          return {captionOverlap:overlap(now),visible:getComputedStyle(el).visibility==="visible" &&
            box.width>0 && box.height>0 && box.left>=Math.max(0,frame.left) &&
            box.right<=Math.min(innerWidth,frame.right) && box.top>=Math.max(0,frame.top) &&
            box.bottom<=Math.min(innerHeight,frame.bottom),
            blocked:intersects(now) || [...port.querySelectorAll("button:not([hidden])")].some(b=>intersects(b.getBoundingClientRect()))};
        });
        console.log(width,variant,"history",history);
        assert.ok(history.visible && !history.blocked);
        assert.deepEqual(errors,[]);
        return;
      }
      if(reading==="--current"){
        for(const done of [false,true]){
          if(done){
            const operator=currentPlan();
            Object.assign(operator.goal_maps[0].roadmap.nodes[2],{x:0,y:0,z:0,status:"met",available:false});
            operator.shared_goals[2].status="met";
            await page.evaluate(operator=>{
              Object.assign(window.fixture,{operator,cursor:"2",snapshot_digest:"2".repeat(64)});
              window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"2"}));
            },operator);
            await panel.locator('[data-point="'+ref(102)+'"][data-met="true"]').waitFor({state:"attached"});
          }
          const expected=["1/0","2/0","3/0","start/3",...(done?[]:["1/2"])];
          await check("current-xy-"+done,5,expected);
          await node(102).click();await phase(90);
          await check("current-xz-"+done,5,expected);
          assert.ok((await key("edge:"+ref(101)+":"+ref(102)).innerText()).includes(done?"履歴":"現在地発"));
          await key("back").click();await phase(0);
        }
        assert.deepEqual(errors,[]);
        return;
      }
      await check("front",8);
      await node(103).click();await phase(90);
      await check("frames",21);
      await node(112).click();
      assert.match(await panel.locator(".space-links").innerText(),/貢献先.*観測11[\s\S]*貢献元.*観測13/);
      await sightlines("past");
      await capture("past");
      assert.deepEqual(errors,[]);
      return;
    }
    if(hover){
      const next=panel.locator(".space-next button");
      const readButton=()=>next.evaluate(el=>{
        const style=getComputedStyle(el);
        return {text:el.innerText,over:el.matches(":hover"),fg:style.color,bg:style.backgroundColor};
      });
      for(const colorScheme of ["light","dark"]){
        await page.emulateMedia({colorScheme});
        await page.mouse.move(0,0);
        await next.scrollIntoViewIfNeeded();
        const normal=await readButton();
        assert.equal(normal.over,false);
        assert.match(normal.text,/^次の一手\s+T\d+ · .+/);
        const options=await key("picker").locator("option").allTextContents();
        assert.ok(options.includes(normal.text.replace(/^次の一手\s+/,"タスク · ")));
        await next.hover();
        const over=await readButton();
        assert.equal(over.over,true);
        assert.equal(over.text,normal.text);
        const ratios=[normal,over].map(b=>contrast(b.fg,b.bg));
        console.log(width,colorScheme,normal,over,ratios);
        await capture("hover-"+colorScheme);
        if(ratios.some(r=>r<4.5) || normal.fg!==over.fg || normal.bg!==over.bg)
          hover.failures.push([width,colorScheme,ratios]);
      }
      assert.deepEqual(errors,[]);
      return;
    }
    if(dense){
      // No scrolling or locator actions before measuring the entire initial page.
      const plan=input.operator.goal_maps[0].roadmap;
      const measure=async name=>{
        if(axes) name=(expanded?"expanded-":"base-")+name;
        const result=await panel.evaluate(section=>{
          const rect=el=>el.getBoundingClientRect();
          const port=section.querySelector(".space-port"), frame=rect(port);
          const origin=rect(section.querySelector(".space-origin"));
          const points=[...section.querySelectorAll('circle[data-point][visibility="visible"]')].map(rect);
          const end=points[0];
          const labels=[...section.querySelectorAll(".space-label:not([hidden])")];
          const captions=[...section.querySelectorAll(".space-caption:not([hidden])")];
          const markerButtons=[...labels,...captions];
          const boxes=markerButtons.map(rect);
          const picker=section.querySelector(".space-tools select");
          const rootMarkers=markerButtons.filter(b=>/^(枠 |.+›)終点$/.test(b.querySelector("strong").textContent)).map(b=>{
            const code=b.querySelector("strong"), range=document.createRange();
            range.selectNodeContents(code);
            const box=rect(b), ink=range.getBoundingClientRect(), runs=[...range.getClientRects()];
            const singleLine=runs.length && Math.max(...runs.map(r=>r.top))<Math.min(...runs.map(r=>r.bottom));
            return {text:code.innerText,font:parseFloat(getComputedStyle(code).fontSize),
              inner:[b.clientWidth,b.clientHeight],content:[b.scrollWidth,b.scrollHeight],
              fits:singleLine && ink.left>=box.left && ink.right<=box.right &&
                ink.top>=box.top && ink.bottom<=box.bottom && b.scrollWidth<=b.clientWidth && b.scrollHeight<=b.clientHeight};
          });
          const readable=markerButtons.every(b=>{
            const name=b.querySelector(".space-short");
            return name && rect(name).width>0 && rect(name).height>0 &&
              name.innerText.length>=2 && b.scrollHeight<=b.clientHeight+1 && b.scrollWidth<=b.clientWidth+1;
          });
          const inside=r=>r.left>=frame.left && r.right<=frame.right &&
            r.top>=frame.top && r.bottom<=frame.bottom && r.bottom<=innerHeight && r.top>=0;
          const overlaps=(a,b)=>a.left<b.right && b.left<a.right && a.top<b.bottom && b.top<a.bottom;
          const paths=[...section.querySelectorAll('path[data-source][visibility="visible"]')];
          const active=paths.filter(p=>p.dataset.weight==="focus");
          const shown=p=>{
            const s=getComputedStyle(p);
            return s.visibility==="visible" && Number(s.opacity)>.25 && s.stroke!=="none" && p.getTotalLength()>0;
          };
          const mid=r=>r.left+r.width/2;
          return {rootMarkers,scroll:[scrollX,scrollY,port.scrollLeft,port.scrollTop],top:frame.top,
            visible:Math.min(frame.bottom,innerHeight)-frame.top,span:(mid(end)-mid(origin))/frame.width,
            endpoints:inside(origin)&&inside(end)&&inside(rect(section.querySelector(".space-now"))),
            picker:getComputedStyle(picker).whiteSpace,readable,captions:captions.length,
            points:points.length,labels:labels.length,unique:new Set(labels.map(b=>b.innerText)).size,
            inside:[...points,...boxes].every(inside),
            overlap:boxes.some((r,i)=>[...boxes.slice(i+1),...points,origin].some(b=>overlaps(r,b))),
            distinct:new Set(points.map(r=>[r.x,r.y].join())).size,
            edges:paths.filter(shown).length,focus:active.filter(shown).length,
            x:mid(points[16]),height:port.scrollHeight,port:port.clientHeight,
            next:insideButton(section.querySelector(".space-next button"))};
          function insideButton(el){const r=rect(el);return r.top>=0 && r.bottom<=innerHeight;}
        });
        if(reading){
          const metrics=await panel.evaluate((el,below)=>{
            const tabs=[...document.querySelectorAll("#pages a")];
            const button=el.querySelector(".space-next button");
            const range=document.createRange();
            range.selectNodeContents(button);
            // Mixed fonts can give several glyph runs on a single line.
            const rows=[];
            for(const r of range.getClientRects()) if(r.width && !rows.some(y=>r.top<y && y<r.bottom)) rows.push((r.top+r.bottom)/2);
            const port=el.querySelector(".space-port").getBoundingClientRect();
            const titles=[...el.querySelectorAll(".space-outcomes .space-destination strong,.space-outcomes .space-branch span")].map(n=>{
              const box=n.parentElement, rect=box.getBoundingClientRect();
              range.selectNodeContents(n);
              const lines=[];
              for(const r of range.getClientRects()) if(r.width && !lines.some(y=>r.top<y && y<r.bottom)) lines.push((r.top+r.bottom)/2);
              range.setStart(n.firstChild,n.firstChild.length-1);
              const last=range.getBoundingClientRect();
              const endVisible=last.width>0 && last.top>=rect.top && last.bottom<=rect.bottom &&
                last.left>=rect.left && last.right<=rect.right && last.bottom<=(below?document.documentElement.scrollHeight:innerHeight) &&
                box.scrollTop===0 && box.scrollLeft===0 && getComputedStyle(box).overflowY==="visible";
              return {lines:lines.length,endVisible,lastBottom:last.bottom,boxBottom:rect.bottom,text:n.innerText,font:parseFloat(getComputedStyle(n).fontSize),
                fits:rect.height>0 && rect.top>=0 && (below?rect.top>=port.bottom:rect.bottom<=port.top) &&
                  box.scrollHeight<=box.clientHeight+1 && box.scrollWidth<=box.clientWidth+1};
            });
            const paths=[...el.querySelectorAll('path[data-source][visibility="visible"]')];
            const focus=paths.filter(p=>p.dataset.weight==="focus");
            const foreground=focus.every(p=>paths.slice(paths.indexOf(p)).every(q=>q.dataset.weight==="focus"));
            const contrast=focus.every(p=>paths.filter(q=>!focus.includes(q)).every(q=>
              +getComputedStyle(p).opacity>+getComputedStyle(q).opacity &&
              parseFloat(getComputedStyle(p).strokeWidth)>parseFloat(getComputedStyle(q).strokeWidth)));
            const quiet=[...el.querySelectorAll('.space-area[data-active="false"]:not([data-contact="true"])')]
              .every(a=>+getComputedStyle(a).opacity<.5);
            const contacts=[...el.querySelectorAll('.space-label[data-contact="true"]')].map(n=>n.getAttribute("data-map-key").split(":node:")[1]);
            const ring=el.querySelector(".space-ring"), selected=el.querySelector('circle[data-selected="true"]');
            const pinned=ring && selected && getComputedStyle(ring).visibility==="visible" &&
              ["cx","cy"].every(k=>ring.getAttribute(k)===selected.getAttribute(k));
            return {pinned,titles,foreground,contrast,quiet,contacts,focusPairs:focus.map(p=>[p.dataset.source,p.dataset.target]),tabs:new Set(tabs.map(t=>t.offsetTop)).size,lines:rows.length,
              routeBottom:el.querySelector(".space-branch strong")?.getBoundingClientRect().bottom ?? null,
              markers:[...el.querySelectorAll(".space-label:not([hidden])")].map(b=>b.innerText),
              bottom:port.bottom,height:innerHeight,branch:el.querySelector(".space-branch")?.innerText ?? null,
              readout:el.querySelector(".space-readout").innerText,next:button.innerText,scrollWidth:document.documentElement.scrollWidth};
          },short);
          Object.assign(result,{metrics});
        }
        if(originProbe){
          result.start=await panel.evaluate(el=>{
            const port=el.querySelector(".space-port").getBoundingClientRect();
            const circle=el.querySelector(".space-origin"), r=circle.getBoundingClientRect();
            const now=el.querySelector(".space-now"), text=now.getBoundingClientRect();
            const boxes=[...el.querySelectorAll(".space-label:not([hidden])")].map(b=>b.getBoundingClientRect());
            const clear=(x,y,pad)=>!boxes.some(b=>x+pad>b.left && x-pad<b.right && y+pad>b.top && y-pad<b.bottom);
            const inside=b=>b.left>=port.left && b.right<=port.right && b.top>=port.top &&
              b.bottom<=port.bottom && b.top>=0 && b.bottom<=innerHeight;
            const guides=[...el.querySelectorAll('path[data-guide][visibility="visible"]')].map(path=>{
              const transform=path.getScreenCTM(), length=path.getTotalLength();
              const style=getComputedStyle(path);
              let visible=length>=24 && style.visibility==="visible" && style.stroke!=="none" && +style.opacity>0;
              for(let i=0;i<=24;i++){
                const p=path.getPointAtLength(i).matrixTransform(transform);
                visible &&= clear(p.x,p.y,2) && p.x>=port.left && p.x<=port.right && p.y>=port.top && p.y<=port.bottom;
              }
              return {target:path.dataset.guide,visible};
            });
            const safe=r.width/2+parseFloat(getComputedStyle(circle).strokeWidth)/2;
            return {ring:inside(r) && clear(r.left+r.width/2,r.top+r.height/2,safe),
              caption:now.innerText==="現在地" && text.height>0 && inside(text) &&
                !boxes.some(b=>b.left<text.right && b.right>text.left && b.top<text.bottom && b.bottom>text.top),
              captionBottom:text.bottom,screenHeight:innerHeight,guides};
          });
        }
        console.log(width,name,result);
        await page.screenshot({path:dir+"/"+width+"-"+name+".png",fullPage:false});
        if(reading) fs.writeFileSync(dir+"/"+width+"-"+name+".json",JSON.stringify(result,null,2));
        return result;
      };
      if(reading==="--reading-before"){
        await recordReadingBaseline(measure,async()=>{
          // Avoid Playwright's automatic scroll into view on a clipped map.
          await node(316).evaluate(el=>el.focus({preventScroll:true}));
          await page.keyboard.press("Enter");
          await phase(90);
          await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve()))));
        },plan);
        assert.deepEqual(errors,[]);
        return;
      }
      const check=async (name,count,edges)=>{
        const result=await measure(name);
        if(originProbe){
          const {ring,caption,guides}=result.start;
          assert.ok(ring && caption && guides.some(g=>g.target===ref(axes && count>19?415:316)) && guides.every(g=>g.visible),
            "origin, caption and guide starts must be clear");
        }
        if(reading){
          const m=result.metrics;
          if(precision){
            assert.equal(await panel.locator(".space-numbers strong").innerText(),"実績 66.44%");
            assert.ok((await panel.locator(".space-effect").innerText()).includes(plan.nodes[34].effect));
            const selected=name==="manual"?35:name==="recommended"?34:null;
            if(selected){
              const facts=await panel.locator(".space-facts").innerText();
              for(const field of ["effect","criterion","reason"]) assert.ok(facts.includes(plan.nodes[selected][field]));
              assert.match(await panel.locator(".space-data").innerText(),selected===34?/予測 73[.]46%/:/予測 69[.]12%/);
            }
            const colors=await panel.evaluate(section=>{
              const nodes=[...section.querySelectorAll(".space-numbers > *, .space-effect, .space-facts :is(small,span), .space-data span, .space-links button, .space-readout")].filter(n=>n.textContent);
              return nodes.map((n,i)=>{
                const r=n.getBoundingClientRect();
                if(!r.width || !r.height || r.left<0 || r.right>innerWidth ||
                   n.scrollWidth>n.clientWidth+1 || n.scrollHeight>n.clientHeight+1) throw Error("clipped "+n.textContent);
                for(const other of nodes.slice(i+1)){
                  const b=other.getBoundingClientRect();
                  if(Math.min(r.bottom,b.bottom)>Math.max(r.top,b.top)+1 &&
                    Math.min(r.right,b.right)>Math.max(r.left,b.left)+1) throw Error("overlap "+n.textContent);
                }
                let bg=n;
                while(getComputedStyle(bg).backgroundColor==="rgba(0, 0, 0, 0)") bg=bg.parentElement;
                return [getComputedStyle(n).color,getComputedStyle(bg).backgroundColor];
              });
            });
            const minimum=Math.min(...colors.map(pair=>contrast(...pair)));
            console.log("reading contrast",width,name,minimum);
            assert.ok(minimum>=4.5);
          }
          assert.ok(m.bottom<=m.height && m.scrollWidth<=width && (short?m.routeBottom>m.bottom:m.routeBottom<=m.height));
          if(width<=390 && name==="initial") assert.deepEqual([m.tabs,m.lines],[2,2]);
          assert.ok(m.branch.includes("推奨の枝") && m.next.includes(plan.nodes[axes?19:34].title));
          assert.ok((m.branch+m.readout).includes(plan.nodes[16].title));
          const targets=plan.edges.filter(e=>e.source===ref(316) && e.relation==="requires");
          for(const e of targets){
            const target=panel.locator('[data-map-key$=":node:'+e.target+'"]');
            assert.equal(await target.getAttribute("data-ahead"),"true");
            assert.ok(m.branch.includes(await target.locator("strong").innerText()));
          }
          assert.ok((await node(316).locator(".space-short").innerText()).includes(results?"利用者":"視界"));
          if(longResults){
            if(width===320) assert.deepEqual(m.titles.map(t=>t.lines),[3,3]);
            if(width===390) assert.equal(m.titles[1].lines,3);
            assert.ok(m.titles.every(t=>t.endVisible),"both final glyphs visible without inner scrolling");
          }
          if(results){
            assert.deepEqual(m.titles.map(t=>t.text),[plan.nodes[0].title,plan.nodes[16].title]);
            assert.ok(m.titles.every(t=>t.fits && t.font>=13.9));
            if(name==="manual" || name==="recommended"){
              const manual=name==="manual", owner=ref(manual?307:316);
              assert.deepEqual(m.contacts,[owner]);
              assert.deepEqual(m.focusPairs,[[ref(manual?416:415),owner]]);
              assert.ok(m.pinned && m.contrast && m.quiet && m.foreground);
              assert.ok((await panel.locator(".space-facts").innerText()).includes(plan.nodes[manual?35:34].effect));
            }
          }
          if(reading==="--topics"){
            const names=[];
            for(const [i,title] of qualifiedTitles.entries()){
              const b=node(308+i);
              names.push(await b.locator(".space-short").innerText());
              assert.ok((await b.getAttribute("aria-label")).includes(title));
            }
            console.log(name,"topics",names);
            checkTopics(names);
            if(count===19) assert.deepEqual(names.slice(3),["15分以内","３０ 秒以内"]);
          }
          if(["--meaning","--topics"].includes(reading)) assert.equal(await node(306).locator(".space-short").innerText(),"受付");
          if(["--meaning","--topics"].includes(reading)) for(const [i,outcome] of outcomes.entries()){
            const label=node(302+i);
            const word=await label.locator(".space-short").innerText();
            assert.ok(word.includes(width>=640 && count===19?outcome:outcome.split("を")[0]));
            assert.ok((await label.getAttribute("aria-label")).includes(plan.nodes[2+i].title));
          }
        }
        assert.deepEqual(result.scroll,[0,0,0,0]);
        assert.ok(result.visible>=page.viewportSize().height*.4 && result.span>.75);
        assert.ok(result.endpoints && result.next && result.inside && !result.overlap);
        assert.ok(result.height<=result.port+1 && result.distinct<count && result.focus>0);
        if(direct && count===41){
          console.log("root marker metrics",JSON.stringify(result.rootMarkers));
          assert.equal(result.rootMarkers.length,3);
          if(digits) assert.deepEqual(result.rootMarkers.map(m=>m.text).sort(),["T13›終点","T14›終点","枠 終点"]);
          assert.ok(result.rootMarkers.every(m=>m.fits && m.font>=(m.text.startsWith("枠")?11:10)));
        }
        assert.ok(result.readable);
        assert.equal(result.picker,"nowrap");
        if(skew && count===41) {
          assert.equal(result.captions,7);
          assert.equal(result.distinct,digits?29:22);
        }
        assert.deepEqual([result.points,result.labels,result.unique,result.edges],[count,count,count,edges]);
        return result;
      };
      const initial=await check("initial",19,33);
      assert.ok((await panel.locator(".space-destination").innerText()).includes(plan.nodes[0].title));
      if(axes){
        const root=plan.nodes[0], start=await view();
        const detail=await panel.locator(".space-data").innerText();
        assert.ok(detail.includes("点距離 "+root.distance) && detail.includes("Z "+root.z));
        const projection=async depth=>{
          const position=await panel.evaluate((section,id)=>{
            const port=section.querySelector(".space-port");
            const dot=section.querySelector('[data-point="'+id+'"]');
            const ring=section.querySelector(".space-origin");
            const xy=n=>[n.cx.baseVal.value,n.cy.baseVal.value];
            const [x,y]=xy(dot), [cx,cy]=xy(ring);
            const label=section.querySelector('[data-map-key$=":node:'+id+'"]');
            const leader=[...section.querySelectorAll("line.space-leader")].some(l=>
              Math.abs(l.x1.baseVal.value-x)<.01 && Math.abs(l.y1.baseVal.value-y)<.01 &&
              Math.abs(l.x2.baseVal.value-label.offsetLeft-label.offsetWidth/2)<=label.offsetWidth/2+1 &&
              Math.abs(l.y2.baseVal.value-label.offsetTop-label.offsetHeight/2)<=label.offsetHeight/2+1);
            return {x,y,cx,cy,width:port.clientWidth,leader,shown:!label.hidden && dot.getAttribute("visibility")==="visible"};
          },root.id);
          const {x,y,cx,cy,width:w}=position;
          console.log("aggregate",width,expanded,depth,position);
          assert.ok(position.shown && position.leader);
          assert.ok(Math.abs(x-(w-2-cx))<.01);
          assert.ok(Math.abs(y-(cy-(cy-36)*(depth?root.z:root.y)/Math.hypot(root.y,root.z)))<.01);
          assert.ok((await panel.locator(".space-numbers").innerText()).includes("残距離 "+root.distance));
          return x;
        };
        const x=await projection(false);
        await node(316).click();await phase(90);
        await check("depth",plan.nodes.length,plan.edges.length);
        assert.equal(await projection(true),x);
        await node(316).press("Escape");await phase(0);
        assert.equal(await node(316).getAttribute("aria-pressed"),"true");
        assert.deepEqual(await view(),start);
        await check("return",19,33);
        assert.equal(await projection(false),x);
        assert.deepEqual(errors,[]);
        return;
      }
      if(longResults && !precision){ assert.deepEqual(errors,[]); return; }
      const start=await view();
      const selectedText=panel.locator(".space-readout"), previewText=panel.locator(".space-preview");
      const selectedTitle=plan.nodes[16].title;
      await node(316).focus();
      assert.ok((await previewText.innerText()).includes(selectedTitle));
      if(skew){
        assert.equal(await node(316).getAttribute("data-next"),"true");
        await node(316).click();
      } else await node(316).press("Enter");
      await phase(90);
      // Leave the pointer at the click location through layout and hit testing.
      await page.evaluate(()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve()))));
      const side=await check("depth",41,60);
      const trace=[];
      const sample=async step=>{
        if(!reading) return;
        const row=await port.evaluate(async p=>{
          await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
          const page=getComputedStyle(document.documentElement);
          const panel=p.closest(".space");
          return {scroll:[scrollX,scrollY,p.scrollLeft,p.scrollTop],top:p.getBoundingClientRect().top,
            focus:document.activeElement.querySelector("strong")?.innerText,
            padding:page.scrollPaddingBottom,anchor:getComputedStyle(panel).overflowAnchor,
            preview:panel.querySelector(".space-preview").getBoundingClientRect().height,
            events:window.markerEvents};
        });
        trace.push({step,...row});
        fs.writeFileSync(dir+"/"+width+"-focus.json",JSON.stringify(trace,null,2));
        console.log(width,step,row);
      };
      if(reading) await page.evaluate(()=>{
        window.markerEvents=[];
        for(const type of ["pointerdown","pointerup","click"]) document.addEventListener(type,event=>{
          window.markerEvents.push([type,event.target.closest("button")?.getAttribute("data-map-key")]);
        },true);
      });
      assert.ok(Math.abs(initial.x-side.x)<1);
      if(skew){
        const pinned=async()=>{
          assert.equal(await key("picker").inputValue(),ref(316));
          assert.ok((await selectedText.innerText()).startsWith("選択中"));
          assert.ok((await selectedText.innerText()).includes(selectedTitle));
          assert.ok((await panel.locator(".space-heading").innerText()).includes(selectedTitle));
        };
        await pinned();
        assert.ok(await node(316).evaluate(b=>b===document.activeElement));
        assert.equal(await previewText.textContent(),"");
        console.log("stationary pointer over",await panel.locator(".space-world button:hover").allTextContents());
        await page.mouse.move(0,0);
        await node(400).hover();
        await pinned();
        assert.ok((await previewText.innerText()).includes(plan.nodes[19].title));
        await node(400).press("ArrowRight");
        await sample("arrow");
        await pinned();
        assert.ok((await previewText.innerText()).includes(plan.nodes[20].title));
        await page.screenshot({path:dir+"/"+width+"-preview.png"});
        for(const id of [direct?300:302,303,304,306,307,309,316]){
          const group=key("group:"+ref(id));
          await group.focus();
          await sample("frame "+id);
          if(reading) assert.ok(await group.evaluate(el=>el===document.activeElement));
          const title=plan.nodes[id-300].title;
          assert.ok((await group.getAttribute("aria-label")).includes(title));
          assert.ok((await (id===316?selectedText:previewText).innerText()).includes(title));
        }
      }
      if(reading){
        await node(317).hover();
        await sample("hover 317");
        assert.ok((await previewText.innerText()).includes(plan.nodes[17].title));
      }
      for(const id of [317,...(reading==="--topics"?[308,309,310,311,312]:[]),318,416]){
        if(reading==="--topics" && id>=308 && id<=312){
          await node(id).hover();
          assert.ok((await previewText.innerText()).includes(qualifiedTitles[id-308]));
        }
        await node(id).click();
        if(reading && id===317){
          await sample("select 317");
          assertStableSelection(trace,side.top,await node(id).getAttribute("data-map-key"));
        }
        assert.equal(await node(id).getAttribute("aria-pressed"),"true");
        assert.equal(await key("picker").inputValue(),ref(id));
        if(reading && id===416){
          assert.ok((await selectedText.innerText()).includes(plan.nodes[7].title));
          assert.match(await panel.locator(".space-forecast").innerText(),precision?/69[.]12%/:/36%/);
          assert.ok((await panel.locator(".space-branch").innerText()).includes(plan.nodes[16].title));
          await check("manual",41,60);
        }
        const selected=plan.nodes.find(n=>n.id===ref(id));
        if(reading==="--topics") assert.ok((await selectedText.innerText()).includes(selected.title));
        assert.ok((await panel.locator(".space-heading").innerText()).includes(selected.title));
      }
      await key("next").click();
      assert.equal(await key("picker").inputValue(),ref(415));
      assert.match(await panel.locator(".space-forecast").innerText(),precision?/73[.]46%/:/35%/);
      await check("recommended",41,60);
      assert.ok((await selectedText.innerText()).includes(selectedTitle));
      assert.ok((await selectedText.innerText()).includes(plan.nodes[34].title));
      assert.equal(await node(316).getAttribute("data-owner"),"true");
      // A task selection preserves the last explicitly opened goal.
      await node(318).press("Escape");await phase(0);
      assert.equal(await node(318).getAttribute("aria-pressed"),"true");
      assert.deepEqual(await view(),start);
      await check("return",19,33);
      if(short){
        // Only after all zero-scroll checks, read the continuation by normal page scrolling.
        await page.mouse.move(1,1);
        await page.mouse.wheel(0,Math.floor(height/2));
        await page.waitForFunction(()=>{
          const el=document.querySelector(".space:not([hidden]) .space-outcomes");
          const r=el.getBoundingClientRect();
          return r.top>=0 && r.bottom<=innerHeight && r.left>=0 && r.right<=innerWidth;
        });
        await page.screenshot({path:dir+"/outcomes.png"});
      }
      assert.deepEqual(errors,[]);
      return;
    }
    await capture("xy");
    const front=await inspect("XY");
    assert.deepEqual([front.edges,front.guides],[5,1]);
    await panel.locator(".space-options summary").click();
    await key("in").click();
    await node(101).focus();
    const before=await view(), x=await anchor();
    await node(101).press("Enter");
    await phase(90);
    assert.ok(Math.abs(await anchor()-x)<2);
    assert.equal((await view())[2],before[2]);
    await capture("xz");
    const side=await inspect("XZ");
    assert.deepEqual([side.edges,side.guides],[12,2]);
    const currentEdge=(from,to)=>panel.locator('path[data-source="'+ref(from)+'"][data-target="'+ref(to)+'"][data-route-kind="current"] + path[visibility="visible"]');
    assert.equal(await currentEdge(105,104).count(),1);
    assert.equal(await panel.locator('path[data-guide="'+ref(104)+'"][visibility="visible"]').count(),0);
    const met=panel.locator('[data-point="'+ref(105)+'"]');
    await met.scrollIntoViewIfNeeded();
    assert.ok(await met.evaluate(dot=>{
      const ring=dot.ownerSVGElement.querySelector(".space-origin");
      const style=getComputedStyle(ring);
      const box=dot.getBoundingClientRect(), outer=ring.getBoundingClientRect();
      return style.fill==="none" && style.stroke!=="none" && style.pointerEvents==="none" &&
        outer.width>box.width && ring.getAttribute("cx")===dot.getAttribute("cx") &&
        ring.getAttribute("cy")===dot.getAttribute("cy") &&
        document.elementFromPoint(box.x+box.width/2,box.y+box.height/2)===dot;
    }));
    await met.click();
    assert.equal(await node(105).getAttribute("aria-pressed"),"true");
    await node(104).click();
    assert.match(await panel.locator(".space-forecast").innerText(),/63%/);
    await node(104).press("Escape");await phase(0);
    assert.deepEqual(await view(),before);
    await page.emulateMedia({reducedMotion:"reduce"});
    await node(101).press("Enter");await phase(90);
    await node(104).click();
    assert.equal(await node(104).getAttribute("aria-pressed"),"true");
    await page.evaluate(()=>{
      const data=window.fixture;
      data.cursor="2";
      data.snapshot_digest="2".repeat(64);
      data.operator.goal_maps[0].roadmap.nodes[4].title="観察場所を選ぶ".repeat(24);
      window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"2"}));
    });
    await panel.locator(".space-readout").filter({hasText:"観察場所を選ぶ".repeat(24)}).waitFor();
    assert.equal(await node(104).getAttribute("aria-pressed"),"true");
    await inspect("updated");await capture("updated");
    await key("people").click();
    await page.locator('[data-map-key="assignee:'+ref(101)+':'+ref(109)+'"]').click();
    await page.locator('[data-map-key="card:'+ref(109)+'"] > .worker-details[open]').waitFor();
    await page.evaluate(()=>history.back());
    await page.locator("#goal-popup[open]").waitFor();
    await page.locator("#popup-title").click();
    await page.locator("#history-page:visible").waitFor();
    await page.locator("#goal-list button:visible").filter({hasText:"関係図のこの枝に戻る"}).click();
    await phase(90);
    assert.equal(await node(104).getAttribute("aria-pressed"),"true");
    await page.evaluate(()=>{
      const data=window.fixture;
      const plan=data.operator.goal_maps[0].roadmap;
      for(const n of plan.nodes.slice(1)) {n.status="met";n.available=false;}
      Object.assign(plan,{progress:null,remaining:null,confirmation_pending:true});
      Object.assign(plan.nodes[0],{x:null,status:"unverified",criterion:"観察結果の確認を受ける"});
      data.cursor="3";data.snapshot_digest="3".repeat(64);
      window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"3"}));
    });
    await panel.locator(".space-next").getByText("観察結果の確認を受ける").waitFor();
    assert.match(await panel.locator(".space-numbers").textContent(),/実績 確認待ち.*残距離 確認待ち/);
    assert.equal((await inspect("pending")).guides,0);
    await capture("pending");
    await key("back").click();await phase(0);
    for(const mixed of [false,true]) {
      await page.evaluate(({operator,id})=>{
        Object.assign(window.fixture,{operator,cursor:id,snapshot_digest:id.repeat(64)});
        window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:id}));
      },{operator:parallelPlan(mixed),id:mixed?"5":"4"});
      const status=mixed?"未達":"未確認";
      await node(101).getByText(new RegExp(status)).waitFor({state:"attached"});
      await node(101).focus();
      assert.match(await panel.locator(await node(101).getAttribute("aria-pressed")==="true"?".space-readout":".space-preview").innerText(),new RegExp(status));
      const entrances=async (ids,count)=>{
        const lines=panel.locator('path[data-guide][visibility="visible"]');
        assert.deepEqual(await lines.evaluateAll(paths=>paths.map(p=>p.dataset.guide).sort()),ids.map(ref));
        assert.equal(await panel.locator('path[data-source][visibility="visible"]').count(),count);
        assert.match(await panel.locator(".space-numbers").textContent(),/実績 0%.*残距離 145/);
        assert.match(await node(ids[0]).textContent(),new RegExp(status));
        assert.match(await node(ids[1]).textContent(),/未確認/);
      };
      await entrances([101,102],2);
      await node(101).press("Enter");await phase(90);
      await entrances([104,106],4);
      await key("back").click();await phase(0);
    }
    await page.evaluate(operator=>{
      Object.assign(window.fixture,{operator,cursor:"6",snapshot_digest:"6".repeat(64)});
      window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"6"}));
    },joinedPlan());
    await panel.locator(".space-numbers").filter({hasText:"残距離 100"}).waitFor();
    for(const i of [1,2,4]){
      await node(100+i).click();await phase(90);
      const label="join-"+i;
      await inspect(label);await capture(label);
      const edges=await panel.evaluate(section=>{
        const world=section.querySelector(".space-world");
        return [...world.querySelectorAll('path[data-source][visibility="visible"]')].map(path=>{
          const {source,target}=path.dataset;
          const badge=world.querySelector('[data-route="'+source+':'+target+'"]');
          const rect=badge.getBoundingClientRect();
          if(!rect.width || !rect.height || getComputedStyle(badge).visibility!=="visible" ||
             getComputedStyle(path).visibility!=="visible" || getComputedStyle(path).stroke==="none" ||
             getComputedStyle(path.nextElementSibling).visibility!=="visible")
            throw Error("missing route label");
          for(const el of world.querySelectorAll('button:not([hidden]),text[data-route]')){
            if(el===badge) continue;
            const r=el.getBoundingClientRect();
            if(rect.left<r.right && rect.right>r.left && rect.top<r.bottom && rect.bottom>r.top)
              throw Error("covered route label");
          }
          const arrow=path.nextElementSibling;
          return {key:[source,target].map(id=>parseInt(id,16)-100).join(""),d:path.getAttribute("d"),
            active:path.dataset.path,arrow:arrow.getAttribute("d"),arrowActive:arrow.dataset.path,
            mark:badge.textContent,markActive:badge.dataset.path,mx:+badge.getAttribute("x"),my:+badge.getAttribute("y")};
        });
      });
      checkJoin(width,i,edges,{A:await node(101).textContent(),B:await node(102).textContent()});
    }
    await key("back").click();await phase(0);
    await page.evaluate(operator=>{
      Object.assign(window.fixture,{operator,cursor:"7",snapshot_digest:"7".repeat(64)});
      window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"7"}));
    },outcomePlan());
    await node(101).getByText(/利用結果の確認待ち/).waitFor({state:"attached"});
    await node(101).focus();
    assert.match(await panel.locator(await node(101).getAttribute("aria-pressed")==="true"?".space-readout":".space-preview").innerText(),/利用結果の確認待ち/);
    const entrances=()=>panel.locator('path[data-guide][visibility="visible"]')
      .evaluateAll(paths=>paths.map(p=>p.dataset.guide).sort());
    assert.deepEqual(await entrances(),[ref(101),ref(102)]);
    await capture("verify-xy");
    await key("next").click();await phase(90);
    assert.deepEqual(await entrances(),[ref(106)]);
    assert.equal(await currentEdge(104,101).count(),1);
    assert.equal(await node(101).getAttribute("aria-pressed"),"true");
    await node(106).press("Enter");
    assert.match(await panel.locator(".space-data").textContent(),/利用結果の確認待ち/);
    assert.match(await panel.locator(".space-numbers").textContent(),/実績 40%.*予測 75%.*残距離 60/);
    await capture("verify-xz");
    await key("back").click();await phase(0);
    const operator=destinationPlan();
    const [root,left,right]=operator.goal_maps[0].roadmap.nodes;
    await page.evaluate(operator=>{
      Object.assign(window.fixture,{operator,cursor:"8",snapshot_digest:"8".repeat(64)});
      window.source.dispatchEvent(new MessageEvent("dashboard-synced",{lastEventId:"8"}));
    },operator);
    await panel.getByRole("button",{name:"A · "+left.title,exact:true}).first().waitFor();
    await panel.locator(".space-options summary").click();
    const link=(from,to)=>key("edge:"+ref(from)+":"+ref(to));
    for(const branch of [101,102]){
      await page.emulateMedia({reducedMotion:branch===101?"no-preference":"reduce"});
      await node(branch).focus();
      const initial=await view();
      await node(branch).press("Enter");await phase(90);
      await key("out").click();
      if(branch===101) await key("back").click();
      else await node(branch).press("Escape");
      await phase(0);
      assert.deepEqual(await view(),initial);
      assert.equal(await node(branch).getAttribute("aria-pressed"),"true");
      await node(branch).press("Enter");await phase(90);
      await node(104).click();
      assert.match(await panel.locator(".space-data").textContent(),/利用結果の確認待ち/);
      await link(104,branch).click();
      const facts=panel.locator(".space-facts");
      assert.ok((await facts.textContent()).includes((branch===101?left:right).criterion));
      await link(branch,100).press("Enter");await phase(0);
      assert.equal(await node(100).getAttribute("aria-pressed"),"true");
      assert.equal(await key("picker").inputValue(),root.id);
      for(const text of [root.criterion,root.effect]) assert.ok((await facts.textContent()).includes(text));
      await capture("destination-"+branch);
    }
    assert.deepEqual(errors,[]);
  } finally {await page.close();}
}
if(["--browser","--browser-hover","--browser-dense","--browser-skew"].includes(process.argv[2])){
  const skew=process.argv[2]==="--browser-skew";
  const dense=skew || process.argv[2]==="--browser-dense";
  const reading=skew && ["--reading","--reading-before","--meaning","--topics","--results","--long-results","--origin","--axes","--direction","--current","--small","--precision"].includes(process.argv[4]) && process.argv[4];
  const digits=skew && process.argv[4]==="--digits";
  const direct=reading || digits || (skew && process.argv[4]==="--direct");
  const hover=process.argv[2]==="--browser-hover" ?
    {...JSON.parse(fs.readFileSync(process.argv[4],"utf8")),failures:[]} : null;
  const dir=process.argv[3];
  fs.mkdirSync(dir);
  const {chromium}=createRequire(import.meta.url)("playwright");
  const browser=await chromium.launch({headless:true});
  try {
    if(dense){
      const failures=[];
      const widths=["--axes","--direction","--current","--small","--precision"].includes(reading)?[320,1280]:reading==="--origin"?[1024,1280,1366,320,390]:direct?[320,390,1280,1440]:skew?[390,1280,1440]:[390,1440];
      for(const w of widths) for(const expanded of (reading==="--axes" || reading==="--small"?[false,true]:[false])){
        try { await screen(browser,w,dir,null,true,skew,direct,digits,reading,expanded); }
        catch(error){ failures.push(error); }
      }
      if(["--precision","--small"].includes(reading)){
        const folder=dir+"/320x568";
        fs.mkdirSync(folder);
        for(const expanded of reading==="--small"?[false,true]:[false]){
          try { await screen(browser,320,folder,null,true,skew,direct,digits,reading,expanded,true); }
          catch(error){ failures.push(error); }
        }
      }
      if(failures.length) throw new AggregateError(failures,"dense map");
    } else for(const w of [320,1100]) await screen(browser,w,dir,hover,false);
    if(hover) assert.deepEqual(hover.failures,[],"recommendation hover contrast");
  }
  finally {await browser.close();}
}
