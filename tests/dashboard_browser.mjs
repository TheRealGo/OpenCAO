// Exercise the full dashboard script offline, including its sync event path.
import assert from "node:assert/strict";
import fs from "node:fs";
import { createRequire } from "node:module";
import finish from "./dashboard_goal_finish.mjs";

const { chromium } = createRequire(import.meta.url)("playwright");
const read = ext => fs.readFileSync("src/cao_control_plane/static/dashboard." + ext, "utf8");

async function selection(browser, width, incremental) {
  const page = await browser.newPage({offline:true, serviceWorkers:"block", viewport:{width,height:680}});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("**/*", route => {
    errors.push("unexpected network request");
    return route.abort();
  });
  await page.setContent(read("html").replace(/<(link|script).*$/gm, ""));
  await page.addStyleTag({content:read("css")});
  await page.evaluate(() => {
    const card = id => ({worker_label:id, display_ref:id.repeat(64), card_ref:id.repeat(64),
      purpose_text:"abcdef".repeat(80), current_work_items:[]});
    const operator = {ready:[card("a"),card("b")], working:[], inactive_workers:[],
      cao_processing:[], user_confirmation:[], stopped_or_failed:[], recently_completed:[]};
    operator.ready[0].purpose_card = {
      purpose:"匿名の長い目的".repeat(150), outcome:"比較対象",
      conditions:["met","unmet","unverified"].map((verdict,i)=>({
        condition:"条件"+i, verdict, evidence:"根拠", required:"要件", tasks:[]
      }))
    };
    let cursor = "1";
    window.posts = [];
    window.unexpected = [];
    window.EventSource = class extends EventTarget {
      constructor() { super(); window.stream = this; }
      close() {}
    };
    window.update = () => {
      operator.ready[1].worker_label = "second";
      cursor = "2";
      window.stream.dispatchEvent(new MessageEvent("dashboard-synced", {lastEventId:cursor}));
    };
    const reviewed = {history_reference:"c".repeat(64),worker_label:"a",
      work_title:"Reviewed A",latest_report_text:"匿名の報告",latest_cao_review_decision:"ok",project_label:"Alpha",completed_at:"2026-09-01T00:00:00Z"};
    window.showProjects = () => {
      operator.ready[0].project_label = "Alpha";
      operator.ready[1].project_label = "Alpha";
      operator.ready.push({...card("d"),project_label:"Beta"},card("e"));
      operator.recently_completed = [reviewed];
      operator.ready.push({...card("f"),project_label:"Alpha",purpose_text:"匿名の報告",
        purpose_supervision_state:"achieved",completed_source:reviewed.history_reference});
      cursor = "3";
      window.stream.dispatchEvent(new MessageEvent("dashboard-synced", {lastEventId:cursor}));
    };
    window.moveProject = () => {
      operator.working.push({...operator.ready.splice(1,1)[0],project_label:"Beta"});
      cursor = "4";
      window.stream.dispatchEvent(new MessageEvent("dashboard-synced", {lastEventId:cursor}));
    };
    window.fetch = async (url, options = {}) => {
      if (url.includes("work-history?work="+reviewed.history_reference))
        return Response.json({work:reviewed,entries:[]});
      if (url === "/dashboard/api/requests" && options.method === "POST") {
        posts.push(JSON.parse(options.body));
        return new Response(null, {status:202});
      }
      if (url === "/dashboard/session/rendered") {
        window.rendered = JSON.parse(options.body).cursor;
        return new Response(null, {status:204});
      }
      if (url === "/dashboard/api/snapshot") return Response.json({
        format:"cao-dashboard-read-model/v1", cursor, snapshot_digest:cursor.repeat(64),
        operator, can_request:true
      });
      if (url.includes("history")) return Response.json({items:[]});
      unexpected.push(url);
      throw Error("unexpected request");
    };
  });
  await page.addScriptTag({content:read("js")});
  await page.waitForFunction(() => window.stream && window.rendered === "1");
  const tabs = page.locator("#pages a");
  assert.deepEqual(await tabs.allTextContents(), ["Worker一覧","プロジェクトロードマップ","作業の履歴"]);
  const atPage = async (id, index) => {
    await page.locator("#"+id).waitFor({state:"visible"});
    assert.equal(await page.locator("#pages [aria-current=page]").count(),1);
    const title = await page.locator("#"+id).getAttribute("aria-labelledby");
    assert.equal(await page.locator("#"+title).evaluate(el=>el.firstChild.textContent.trim()),await tabs.nth(index).innerText());
    assert.equal(await tabs.nth(index).getAttribute("aria-current"),"page");
    assert.ok(await page.evaluate(()=>scrollY===0 && document.querySelector(".page-header").getBoundingClientRect().top>=0));
  };
  await atPage("current-workers",0);
  await tabs.first().focus();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await atPage("project-board",1);
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await atPage("history-page",2);
  await page.goBack();
  await atPage("project-board",1);
  await page.goForward();
  await atPage("history-page",2);
  await page.locator("#board-tab").click();
  await atPage("project-board",1);
  await page.locator("#workers-tab").click();
  await page.locator("#current-workers").waitFor({state:"visible"});
  const boxes = page.locator("#ready input[type=checkbox]");
  const first = boxes.first();
  assert.equal(await boxes.count(), 2);
  assert.ok(await first.isVisible());
  assert.equal(await first.getAttribute("data-map-key"), "select:" + "a".repeat(64));
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "page overflow");
  const row = page.locator("#ready .worker-card").first();
  const summary = row.locator(".worker-details > summary");
  const start = row.locator(".move-worker");
  const height = await row.evaluate(el=>el.offsetHeight);
  assert.match(await summary.innerText(), /1 \/ 3 達成/);
  assert.ok(!await start.isVisible());
  assert.doesNotMatch(await row.innerText(), /大目的|匿名の長い目的/);
  await summary.press("Enter");
  await start.waitFor({state:"visible"});
  assert.match(await row.innerText(), /大目的/);
  assert.ok(await row.evaluate(el=>el.offsetHeight) > height);
  await start.selectOption("start");
  assert.equal(await page.locator("#request-choice").inputValue(),"start");
  assert.ok(await page.locator("#request-choice").isDisabled());
  await page.keyboard.press("Escape");
  await summary.press("Space");
  await start.waitFor({state:"hidden"});
  assert.equal(await row.evaluate(el=>el.offsetHeight),height);
  await summary.press("Enter");
  await row.locator(".reading-disclosure > summary").first().press("Enter");
  await row.locator(".reading-text").first().waitFor({state:"visible"});
  await first.focus();
  await page.keyboard.press("Space");
  assert.ok(await first.isChecked());
  await page.evaluate(() => {
    window.box = document.activeElement;
    const detail = document.querySelector("#ready .reading-disclosure");
    window.node = detail.querySelector(".reading-text").firstChild;
    getSelection().setBaseAndExtent(node, 10, node, 3);
    window.update();
  });
  await page.waitForFunction(() => window.rendered === "2");
  assert.match(await page.locator("#ready").innerText(), /second/);
  assert.deepEqual(await boxes.evaluateAll(ns => ns.map(n => n.checked)), [true,false], "batch selection");
  assert.ok(await page.locator("#ready details").first().evaluate(d => d.open));
  if (incremental) {
    assert.ok(await first.evaluate(el => {
      const s = getSelection();
      return el === window.box && el === document.activeElement && window.node.isConnected &&
        s.anchorNode === node && s.anchorOffset === 10 && s.focusNode === node && s.focusOffset === 3;
    }), "delta lost focus or text selection");
  }
  assert.ok(await row.locator(".reading-text").first().isVisible());
  // Keep the original sequence at the original viewport.
  let deepScroll=false;
  for (const tab of ["workers","history","history","board","board","workers"]) {
    // A DOM click avoids Playwright scrolling the link into view before dispatch.
    const y = await page.evaluate(name=>{
      window.scrollTo(0,document.documentElement.scrollHeight);
      const y=window.scrollY;
      document.getElementById(name+"-tab").click();
      return y;
    },tab);
    await page.waitForFunction(name=>document.getElementById(name+"-tab").getAttribute("aria-current")==="page"
      && window.scrollY===0 && document.querySelector(".page-header").getBoundingClientRect().top>=0,tab);
    deepScroll ||= y>0;
    console.log(width,tab,"previous scroll",y,"now at header");
  }
  assert.ok(deepScroll, "the fixture must scroll before navigation");
  // Check actual focus, wrapping and the normal page after a keyboard transition.
  await page.locator("#history-tab").press("Enter");
  await page.locator("#history-empty").waitFor();
  assert.deepEqual(await page.locator("#history-page h2:visible").allTextContents(), ["作業の履歴"]);
  assert.ok(await page.locator("#work-reader").isHidden());
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth && window.scrollY===0));
  for (const id of ["goal-inbox","projects","goal-list","goal-history","inactive-section","runtime-section","history-section"]) {
    assert.ok(await page.locator("#"+id).isHidden(), id);
  }
  await page.keyboard.press("Tab");
  if (await page.locator("#history-refresh").isVisible()) {
    assert.ok(await page.locator("#history-refresh").evaluate(n=>document.activeElement===n));
    await page.keyboard.press("Tab");
  }
  assert.ok(await page.locator("#history-search").evaluate(n=>document.activeElement===n));
  await page.locator("#workers-tab").press("Enter");
  // Short board: reselect and switch within one task, without a wait between clicks.
  const boardHeight=await page.evaluate(()=>{
    document.getElementById("board-tab").click();
    return document.documentElement.scrollHeight;
  });
  await page.setViewportSize({width,height:Math.max(680,boardHeight+20)});
  const short=await page.evaluate(()=>{
    const atTop=()=>[window.scrollY,document.querySelector(".page-header").getBoundingClientRect().top>=0];
    window.scrollTo(0,document.documentElement.scrollHeight);
    const start=window.scrollY;
    document.getElementById("board-tab").click();
    const board=atTop();
    document.getElementById("workers-tab").click();
    return [start,board,atTop()];
  });
  assert.deepEqual(short,[0,[0,true],[0,true]]);
  await page.waitForFunction(()=>document.getElementById("workers-tab").getAttribute("aria-current")==="page"
    && !document.getElementById("current-workers").hidden && window.scrollY===0
    && document.querySelector(".page-header").getBoundingClientRect().top>=0);
  await page.setViewportSize({width,height:680});
  // Long pages: require a real nonzero starting offset on every transition.
  const tall=await page.addStyleTag({content:"#project-board,#current-workers,#history-page { min-height: 200vh; }"});
  for (const tab of ["workers","history","history","board","board","workers"]) {
    const result=await page.evaluate(name=>{
      window.scrollTo(0,document.documentElement.scrollHeight);
      const before=window.scrollY;
      const link=document.getElementById(name+"-tab");
      link.click();
      return [before>0,link.getAttribute("aria-current"),document.querySelector(link.hash).hidden,
        window.scrollY,document.querySelector(".page-header").getBoundingClientRect().top>=0];
    },tab);
    assert.deepEqual(result,[true,"page",false,0,true],tab);
  }
  await tall.evaluate(el=>el.remove());
  console.log(width,"short board and all scrollable tabs at header");
  assert.ok(await first.isChecked() && await start.isVisible());
  const batch = page.locator("#request-batch");
  const dialog = page.locator("#request-dialog");
  await batch.press("Enter");
  assert.ok(await dialog.isVisible());
  await page.keyboard.press("Escape");
  await dialog.waitFor({state:"hidden"});
  assert.deepEqual(await page.evaluate(() => posts), []);
  await batch.press("Enter");
  await page.locator("#request-send").press("Enter");
  await page.locator("#request-result.accepted").waitFor();
  assert.deepEqual(await page.evaluate(() => posts), [{action:"start", cards:["a".repeat(64)], comment:""}]);
  await boxes.nth(1).check();
  await page.locator("#ready .worker-details > summary").nth(1).press("Enter");
  await page.evaluate(() => window.showProjects());
  await page.waitForFunction(() => window.rendered === "3");
  const grids = page.locator(".lanes");
  assert.equal(await grids.count(), 3);
  const widths = await grids.evaluateAll(nodes => nodes.map(n => [n.clientWidth,n.scrollWidth]));
  assert.ok(widths.every(([frame,content]) => width < 1100 ? frame < content : frame >= content - 1));
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  const done = page.locator(".done .worker-details > summary").first();
  await done.press("Enter");
  await page.locator(".done").getByText("匿名の報告",{exact:true}).waitFor();
  const historyButton = page.getByRole("button",{name:"履歴で確認",exact:true}).first();
  await historyButton.waitFor();
  assert.ok(await page.locator("#current-workers").isVisible());
  await historyButton.press("Enter");
  await page.locator("#history-page").waitFor();
  await page.getByRole("heading",{name:"Reviewed A"}).waitFor();
  await page.evaluate(() => window.moveProject());
  await page.waitForFunction(() => window.rendered === "4");
  await page.getByRole("heading",{name:"Reviewed A"}).waitFor();
  await page.evaluate(() => window.history.back());
  await page.locator("#current-workers").waitFor();
  assert.ok(await done.evaluate(el => el === document.activeElement));
  const selected = page.locator(".worker-card input:checked");
  assert.equal(await selected.count(),1);
  assert.equal(await selected.getAttribute("data-map-key"),"select:"+"b".repeat(64));
  assert.equal(await grids.nth(1).locator(".working input:checked").count(),1);
  assert.ok(await grids.nth(1).locator(".working .move-worker").isVisible());
  console.log(width,"projects, history, back and selection",widths);
  assert.deepEqual(await page.evaluate(() => unexpected), []);
  assert.deepEqual(errors, []);
  console.log(width, "layout, Space, sync, selection, Escape 0, batch a only", {incremental});
  await page.close();
}

const browser = await chromium.launch({args:["--disable-background-networking",
  "--host-resolver-rules=MAP * ~NOTFOUND"], executablePath:process.env.CHROME});
try {
  console.log("Chromium", browser.version());
  for (const width of [320, 1100]) {
    await selection(browser, width, true);
    await finish(browser, width);
  }
} finally {
  await browser.close();
}
