// Offline only. PW points at a local Playwright index.mjs, CHROME at a local headless binary.
import fs from "node:fs";
import assert from "node:assert/strict";
const { chromium } = await import(process.env.PW || "playwright");
const root = "src/cao_control_plane/static/dashboard.";
const browser = await chromium.launch({ executablePath: process.env.CHROME });
try {
  const page = await browser.newPage({offline:true, viewport:{width:960,height:540}});
  await page.route("**/*", route => route.abort());
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  await page.setContent(fs.readFileSync(root+"html","utf8").replace(/<(link|script).*$/gm,""));
  await page.addStyleTag({content:fs.readFileSync(root+"css","utf8")});
  await page.evaluate(() => {
    history.replaceState(null, "", "#project-board");
    const card = id => ({worker_label:id,display_ref:id.repeat(64),card_ref:id.repeat(64),
      purpose_text:"abcdef".repeat(80),current_work_items:[{history_reference:id,
        instruction_text:"fixed",latest_report_text:"initial"}]});
    const a = card("a"), b = card("b"), c = card("c");
    const op = {working:[a,b],ready:[],inactive_workers:[],cao_processing:[],user_confirmation:[],stopped_or_failed:[],recently_completed:[]};
    Object.assign(window,{a,b,c,op,seq:1,reads:0,reports:[],posts:[],warnings:[],streams:[],
      active:0,peak:0,aborts:0,delay:0,fail:"",allowed:true});
    new MutationObserver(() => {
      if (connection.className==="warning") warnings.push(connection.textContent);
    }).observe(connection,{childList:true});
    window.EventSource = class extends EventTarget {
      constructor(url){super(); this.url=url; streams.push(this);}
      close(){this.closed=true;}
    };
    window.sync = (id=++window.seq) => streams.at(-1).dispatchEvent(
      new MessageEvent("dashboard-synced",{lastEventId:String(id)}));
    window.fetch = async (url,options) => {
      if (url.endsWith("/snapshot")) {
        reads++;
        peak=Math.max(peak,++window.active);
        const body=structuredClone({format:"cao-dashboard-read-model/v1",cursor:String(seq),snapshot_digest:seq.toString(16).padStart(64,"0"),
          operator:op,can_request:allowed});
        const mode=fail;
        if(mode!=="report") window.fail="";
        if(mode==="draw") body.operator.ready=[{...c,purpose_card:{conditions:"bad"}}];
        if(mode==="digest") body.snapshot_digest="";
        const wait=async ms=>new Promise((resolve,reject)=>{
          const timer=setTimeout(resolve,ms);
          options.signal.addEventListener("abort",()=>{clearTimeout(timer);aborts++;reject(Error("timeout"));});
        });
        try {
          if(delay || mode==="hang") await wait(mode==="hang"?30000:delay);
          if(mode==="fetch") return new Response("",{status:502});
          return {ok:true,json:async()=>{if(mode==="body") await wait(30000);return body;}};
        } finally {active--;}
      }
      if(url.endsWith("/rendered")){
        const record=JSON.parse(options.body);
        reports.push({...record,visible:document.querySelector("#working")?.textContent,failed:fail==="report"});
        if(fail==="report"){window.fail="";return new Response("",{status:503});}
        return new Response(null,{status:204});
      }
      if(url.endsWith("/requests")){posts.push(JSON.parse(options.body));return new Response(null,{status:202});}
      if(!url.includes("history")) throw Error(url);
      return Response.json({items:[]});
    };
  });
  await page.addScriptTag({content:fs.readFileSync(process.argv[2] || root+"js","utf8")});
  const timeout = 5000;
  await page.waitForFunction(()=>streams.length===1, null, {timeout});
  await page.locator("#project-board").waitFor({state:"visible",timeout});
  // The top navigation uses pushState, which does not fire hashchange.
  await page.locator("#workers-tab").click({timeout});
  await page.waitForFunction(() => {
    const list = document.getElementById("current-workers");
    const header = document.querySelector(".page-header");
    const visible = el => el?.checkVisibility({checkOpacity:true, checkVisibilityCSS:true})
      && el.getBoundingClientRect().width > 0 && el.getBoundingClientRect().height > 0;
    return document.getElementById("workers-tab")?.getAttribute("aria-current") === "page"
      && !list?.hidden && visible(list) && visible(list.querySelector("#working .worker-card"))
      && window.scrollY === 0 && visible(header) && header.getBoundingClientRect().top >= 0
      && header.getBoundingClientRect().bottom <= window.innerHeight;
  }, null, {timeout});
  const results = await page.evaluate(async () => {
    const sleep=ms=>new Promise(r=>setTimeout(r,ms));
    async function settled(){
      for(let i=0;i<200;i++){
        if(reports.at(-1)?.cursor===String(seq) && !reports.at(-1).failed && !active) return;
        await sleep(10);
      }
      throw Error("no sync "+seq+" "+connection.textContent);
    }
    const row=id=>document.querySelector('[data-map-key="card:'+id.repeat(64)+'"]');
    const original=row("a"), other=row("b"), box=original.querySelector("input");
    box.click();box.focus();
    const cardDetails=original.querySelector(".worker-details");
    cardDetails.open=true;
    const detail=original.querySelector(".reading-disclosure");
    detail.open=true;
    const node=detail.querySelector(".reading-text").firstChild;
    node.parentElement.scrollIntoView();
    const y=scrollY;
    getSelection().setBaseAndExtent(node,10,node,3);
    const checks={};
    async function step(name,change){
      change(); sync();await settled();
      const s=getSelection();
      checks[name]=[original===row("a"),node.isConnected,s.anchorNode===node && s.anchorOffset===10 &&
        s.focusNode===node && s.focusOffset===3,document.activeElement===box,cardDetails.open && detail.open,
        box.checked && row("a").querySelector("input").checked,other===row("b")];
    }
    await step("same",()=>{});
    await step("other",()=>b.worker_label="second");
    checks.otherText=row("b").textContent.includes("second");
    await step("field",()=>a.current_work_items[0].latest_report_text="<img src=x>");
    checks.safe=row("a").textContent.includes("<img src=x>") && !row("a").querySelector("img");
    checks.scroll=[y,scrollY];
    await step("add",()=>op.working.push(c));
    checks.added=!!row("c");
    await step("move",()=>op.ready.push(op.working.shift()));
    checks.moved=row("a").parentElement.id==="ready";
    await step("delete",()=>op.working.pop());
    checks.deleted=!row("c");
    const start=reads;
    for(let i=0;i<100;i++)sync();
    await settled();
    checks.burst=reads-start;
    window.delay=90;
    const prev=reads;
    sync();await sleep(25);
    for(let i=0;i<15;i++)sync();
    await settled();window.delay=0;
    checks.delayed=reads-prev;
    await step("afterBurst",()=>{});
    checks.normalWarnings=warnings.length;
    const idle=reads;
    await sleep(400);
    checks.idle=reads-idle;
    for(const mode of ["fetch","draw","report"]){
      const before=reads;
      window.fail=mode;
      b.worker_label=mode;sync();await sleep(70);
      const early=reports.at(-1)?.cursor===String(seq);
      const visible=row("b").querySelector("h4").textContent;
      await settled();
      checks[mode]=[reads-before,early,visible,row("b").querySelector("h4").textContent];
    }
    const move=()=>{
      const menu=row("a").querySelector(".move-worker");
      menu.value="start";menu.dispatchEvent(new Event("change"));
    };
    move();
    a.card_ref="d".repeat(64);sync();await settled();
    const form=document.querySelector("#request-form");
    const submit=()=>form.dispatchEvent(new Event("submit",{cancelable:true}));
    submit();await sleep(40);
    checks.stale=posts.length;
    document.querySelector("dialog").close();
    move();
    submit();submit();await sleep(50);
    checks.sent=posts.map(p=>p.cards[0][0]);
    const old=streams.at(-1);
    ++window.seq;old.onerror();old.onerror();await settled();await sleep(30);
    checks.reconnect=[streams.length,old.closed,streams.at(-1).url.endsWith("after="+seq)];
    checks.digest=reports.every(r=>r.snapshot_digest===Number(r.cursor).toString(16).padStart(64,"0"));
    return {checks,reads,peak,warnings,confirmations:reports.length};
  });
  console.log(JSON.stringify({version:browser.version(),...results,errors}));
  const t=results.checks;
  for(const name of ["same","other","field","add","move","delete","afterBurst"]) assert.ok(t[name].every(Boolean),name);
  for(const name of ["otherText","safe","added","moved","deleted","digest"]) assert.ok(t[name],name);
  assert.ok(t.scroll[0]>0 && t.scroll[0]===t.scroll[1]);
  assert.deepEqual([t.burst,t.delayed,t.normalWarnings,t.idle,results.peak],[1,2,0,0,1]);
  assert.deepEqual(t.fetch,[2,false,"second","fetch"]);
  assert.deepEqual(t.draw,[2,false,"fetch","draw"]);
  assert.deepEqual(t.report,[1,true,"report","report"]);
  assert.equal(t.stale,0);
  assert.deepEqual(t.sent,["d"]);
  assert.deepEqual(t.reconnect,[2,true,true]);
  assert.deepEqual(errors,[]);
} finally {await browser.close();}
