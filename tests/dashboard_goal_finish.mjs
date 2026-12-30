// Offline layout check, also used by dashboard_browser.mjs.
import assert from "node:assert/strict";
import fs from "node:fs";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
const read = ext => fs.readFileSync("src/cao_control_plane/static/dashboard." + ext, "utf8");
const workers = Array.from({length: 51}, (_, i) => ({
  display_ref: String(i).padStart(64, "0"), card_ref: "card-" + i,
  worker_label: ["実施担当", "検証担当", "利用担当", "依頼中担当", "参照担当"][i] || "担当" + i,
  current_work_items: [], purpose_supervision_state:"none",
}));
const link = (i, role = "produce") => ({worker: workers[i].display_ref, role});
const condition = links => ({title:"条件", status:"met", inputs:[], rule:"observe", links});
const goal = (id, status, links) => ({
  display_ref:id, finish_ref:"a".repeat(64), title:"ゴール" + id, status, influences:[], root:1, nodes:[condition(links)],
});
const target = goal("A", "met", [link(0), link(1, "verify"), link(2, "use"), link(3), link(4)]);
target.nodes.push(condition([link(0, "verify")]));
const snapshot = {can_request:true, operator:{
  ready:workers.slice(0, 5).map((w,i) => i === 3 ? {...w, request_status:"pending"}
    : i === 4 ? {...w, card_ref:null} : w),
  shared_goals:[target, goal("B","unmet",[link(1)]), goal("C","unverified",[link(2)]),
    goal("D","verify_outcome",[link(2)]), goal("E","met",[link(0)])],
}};

// Keep the synthetic registration stable as individual goals change.
function mapped(operator) {
  const goals = operator.shared_goals;
  if (!goals.length) return {...operator,goal_maps:[]};
  const project_label = "受付";
  const root = goal("root","unmet",[]);
  delete root.finish_ref;
  return {...operator,
    ready:(operator.ready || []).map(w=>({...w,project_label})),
    shared_goals:[...goals,root],
    goal_maps:[{display_ref:"map",project_label,instructions:[],steps:[
      {goal:"root",relation:"root",parent:null},
      ...goals.map(g=>({goal:g.display_ref,relation:"requires",parent:"root"})),
    ]}],
  };
}

async function records(page,id,archived=false) {
  if (await page.locator("#project-board").isHidden()) await page.locator("#board-tab").click();
  const prefix = archived ? "history-goal:" : "branch:";
  const branch = page.locator(`#goal-maps [data-map-key="${prefix}${id}"]`);
  await branch.waitFor();
  await branch.press("Enter");
  const link = page.locator(`#goal-popup [data-map-key="goal-record:${id}"]`);
  await link.waitFor();
  await link.press("Enter");
  await page.locator("#history-page").waitFor();
  const panel = page.locator((archived ? "#archived-goals" : "#goal-list") +
    ` > [data-reading-key="goal:${id}"]`);
  await panel.waitFor();
  assert.ok(await panel.evaluate(n=>n.open));
  assert.equal(await branch.getAttribute("aria-pressed"),"true");
  return panel;
}

async function returned(page,id,count) {
  await page.waitForFunction(n => window.closedDialogs === n, count, {timeout:3000});
  assert.ok(await page.locator("#request-dialog").isHidden());
  const result = await page.evaluate(ref=>{
    const panel = document.querySelector(`#goal-list > [data-reading-key="goal:${ref}"]`);
    const expected = panel?.querySelector(".goal-finish") || panel?.querySelector("summary")
      || document.querySelector("#history-title");
    return {active:document.activeElement===expected, visible:!!expected.getClientRects().length,
      history:!document.querySelector("#history-page").hidden, tag:expected.tagName};
  },id);
  assert.ok(result.active && result.visible && result.history, JSON.stringify({id,count,result}));
  console.log("close",count,id,result.tag);
}

async function run(browser, width) {
  const page = await browser.newPage({viewport:{width,height:680}, offline:true});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  await page.route("**/*", route => route.abort());
  await page.setContent(read("html").replace(/<(link|script) .*?>/g, "").replace("</script>", ""));
  await page.addStyleTag({content:read("css")});
  const script = read("js");
  await page.addScriptTag({content:script.slice(0, script.lastIndexOf("  (async () => {")) +
    "window.draw = renderSnapshot; window.state = state; })();"});
  await page.evaluate(() => {
    window.posts = [];
    window.closedDialogs = 0;
    document.querySelector("#request-dialog").addEventListener("close", () => window.closedDialogs++);
    window.fetch = async (url, options) => {
      if (options.method === "POST") posts.push([url, JSON.parse(options.body)]);
      return new Promise(resolve => { window.reply = resolve; });
    };
  });
  const draw = (body = snapshot) => page.evaluate(data => window.draw(data),
    {...body,operator:mapped(body.operator)});
  let activeId="A";
  const button = page.locator("#goal-list .goal-finish:visible");
  const dialog = page.locator("#request-dialog");
  const checks = page.locator("#goal-candidates input");
  const all = page.getByRole("button", {name:"すべて選択", exact:true});
  const filter = page.getByRole("button", {name:"兼務を除いて選択", exact:true});
  const clear = page.getByRole("button", {name:"選択解除", exact:true});
  const send = page.locator("#request-send");
  const press = key => page.keyboard.press(key);
  const posts = () => page.evaluate(() => posts);
  const normal = page.locator("#ready input").first();
  const selectNormal = async () => {
    await page.locator("#workers-tab").click();
    await normal.check();
    await page.locator("#history-tab").click();
    await page.locator("#history-page").waitFor();
    assert.ok(await page.locator("#project-board").isHidden());
  };
  let closes = 0;
  const closeAndCheck = async (action = () => press("Escape")) => {
    await action();
    await returned(page,activeId,++closes);
  };
  const open = async (id="A") => {
    activeId=id;
    const panel=await records(page,id);
    // Keep the original closed-summary keyboard check too.
    await panel.locator(":scope > summary").press("Enter");
    assert.equal(await panel.getAttribute("open"),null);
    assert.equal(await button.getAttribute("data-map-key"),"finish-goal:"+id);
    await button.focus();
    await press("Enter");
    assert.ok(await dialog.isVisible());
    assert.ok(await dialog.evaluate(d => document.activeElement ===
      (d.querySelector("#goal-candidates input:enabled") || d.querySelector("#request-cancel"))));
    assert.equal(await panel.getAttribute("open"), null);
  };
  await draw();
  assert.equal(await page.locator(".goal-finish").count(), 2);
  const other = await records(page,"E");
  const otherSize = await other.locator(".goal-finish").evaluate(n=>
    [n.clientWidth,n.scrollWidth,n.getBoundingClientRect().right]);
  const unverified = await records(page,"C");
  const badge = await unverified.locator("summary .purpose-verdict.unverified").evaluate(n=>{
    const {width,height}=n.getBoundingClientRect();
    return {width,height,font:getComputedStyle(n).fontSize};
  });
  assert.ok(badge.width && badge.height);
  await records(page,"A");
  assert.equal(await button.innerText(), "片付け");
  const layout = await button.evaluate(el => {
    const met = el.previousElementSibling;
    const measure = n => {
      const {top, bottom, x, width, height} = n.getBoundingClientRect();
      return {top, bottom, center:x + width / 2, width, height, font:getComputedStyle(n).fontSize};
    };
    return {met:measure(met), button:measure(el),
      label:met.textContent, ink:getComputedStyle(el).color, accent:getComputedStyle(met).color};
  });
  layout.badge=badge;
  assert.equal(layout.label, "達成");
  assert.ok(layout.button.top >= layout.met.bottom);
  assert.ok(Math.abs(layout.button.center - layout.met.center) < 1);
  assert.equal(layout.button.font, layout.badge.font);
  assert.ok(Math.abs(layout.button.height - layout.badge.height) <= 3);
  assert.ok(Math.abs(layout.button.width - layout.badge.width) <= 12);
  assert.equal(layout.ink, layout.accent);
  await open();
  assert.equal(await send.innerText(), "関連ワーカーをクローズ");
  const palette = await send.evaluate(el => {
    const style = getComputedStyle(el);
    const probe = document.createElement("span");
    probe.style.color = "var(--on-accent)";
    el.append(probe);
    const expected = getComputedStyle(probe).color;
    probe.remove();
    return {ink:style.color, fill:style.backgroundColor, expected};
  });
  assert.equal(palette.ink, palette.expected);
  assert.equal(palette.fill, layout.accent);
  console.log(width, "片付け", layout, "関連ワーカーをクローズ", palette);
  assert.deepEqual(await checks.evaluateAll(nodes => nodes.map(n => [n.checked,n.disabled])),
    [[true,false],[false,false],[false,false],[false,true],[false,true]]);
  const labels = await page.locator("#goal-candidates label").allInnerTexts();
  assert.match(labels[1], /ゴールB（未達）/);
  assert.match(labels[2], /ゴールC（未確認）.*ゴールD（利用結果の確認待ち）/s);
  assert.match(await page.locator("#request-help").innerText(), /未完了/);
  const sizes = await page.locator(".goal-finish:visible, #request-dialog, #goal-selection, #goal-selection button:visible, #goal-candidates").evaluateAll(
    nodes => nodes.map(n => [n.clientWidth,n.scrollWidth,n.getBoundingClientRect().right]));
  sizes.push(otherSize);
  assert.ok(sizes.every(([w,scroll,right]) => w && scroll <= w && right <= width));
  console.log(width, sizes, labels, await page.locator("#goal-count").innerText());
  assert.ok(await checks.first().evaluate(n => n === document.activeElement));
  await press("Shift+Tab");
  assert.ok(await clear.evaluate(n => n === document.activeElement));
  await press("Space");
  assert.ok(await send.isDisabled());
  assert.match(await page.locator("#goal-count").innerText(), /選択 0件/);
  assert.deepEqual(await checks.evaluateAll(ns => ns.map(n => n.checked)), [false,false,false,false,false]);
  await press("Shift+Tab");
  assert.ok(await filter.evaluate(n => n === document.activeElement));
  await press("Shift+Tab");
  assert.ok(await all.evaluate(n => n === document.activeElement));
  await press("Enter");
  assert.deepEqual(await checks.evaluateAll(ns => ns.map(n => [n.checked,n.disabled])),
    [[true,false],[true,false],[true,false],[false,true],[false,true]]);
  assert.match(await page.locator("#goal-count").innerText(), /選択 3件/);
  assert.ok(await send.isEnabled());
  assert.deepEqual(await posts(), []);
  await press("Tab");
  await press("Space");
  assert.deepEqual(await checks.evaluateAll(ns => ns.map(n => n.checked)), [true,false,false,false,false]);
  assert.match(await page.locator("#goal-count").innerText(), /選択 1件/);
  assert.deepEqual(await posts(), []);
  console.log(width, "Clear 0, all 3, exclude shared 1 via keyboard, POST 0");
  await press("Tab");
  await press("Space");
  await press("Tab");
  assert.ok(await checks.first().evaluate(n => n === document.activeElement));
  await press("Space");
  assert.ok(await checks.first().isChecked());
  await press("Space");
  assert.equal(await checks.first().isChecked(), false);
  assert.ok(await send.isDisabled());
  await press("Tab");
  await press("Space");
  await draw();
  assert.ok(await checks.nth(1).isChecked());
  await closeAndCheck();
  await open();
  await closeAndCheck(() => page.click("#request-cancel"));
  const leadingDisabled = structuredClone(snapshot);
  leadingDisabled.operator.ready[0].request_status = "pending";
  await draw(leadingDisabled);
  await open();
  assert.ok(await checks.nth(1).evaluate(n => n === document.activeElement && !n.checked));
  await closeAndCheck();
  const unavailable = structuredClone(snapshot);
  unavailable.operator.shared_goals[0].nodes = [condition([link(3),link(4)])];
  await draw(unavailable);
  await open();
  assert.ok(await send.isDisabled());
  await closeAndCheck(() => press("Enter"));
  assert.deepEqual(await posts(), []);
  for (const change of [
    s => s.operator.ready[0].card_ref = "new",
    s => s.operator.ready[0].request_status = "pending",
    s => s.operator.shared_goals[0].status = "unmet",
    s => s.operator.shared_goals[1].nodes[0].links.push(link(0)),
    s => s.operator.shared_goals = [],
    s => s.can_request = false,
  ]) {
    await draw();
    const changed = structuredClone(snapshot);
    change(changed);
    const invalidatesCard = !changed.can_request || changed.operator.ready[0].card_ref !== workers[0].card_ref;
    if (invalidatesCard) await selectNormal();
    await open();
    await all.click();
    await filter.click();
    await draw(changed);
    assert.ok(await all.isDisabled() && await clear.isDisabled() && await filter.isDisabled());
    assert.ok(await send.isDisabled());
    await page.evaluate(() => document.querySelector("form").requestSubmit());
    await closeAndCheck();
    if (!changed.can_request) assert.equal(await page.locator(".goal-finish").count(), 0);
    if (invalidatesCard) {
      await draw();
      assert.equal(await normal.isChecked(), false);
    }
  }
  for (const n of [0,51]) {
    await draw({can_request:true, operator:{ready:workers,
      shared_goals:[goal("F","met",workers.slice(0,n).map((_,i) => link(i)))]}});
    await open("F");
    assert.equal(await checks.count(), n);
    assert.ok(await send.isDisabled());
    console.log(width, await page.locator("#goal-count").innerText());
    if (n) {
      await clear.click();
      await all.click();
      assert.match(await page.locator("#goal-count").innerText(), /選択 51件/);
      assert.ok(await send.isDisabled());
      await checks.first().uncheck();
      assert.ok(await send.isEnabled());
    }
    await closeAndCheck();
  }
  assert.deepEqual(await posts(), []);
  console.log(width, "cancel, stale and unavailable POST count", (await posts()).length);
  await draw();
  await selectNormal();
  await open();
  await clear.click();
  await all.click();
  await checks.first().uncheck();
  assert.match(await page.locator("#goal-count").innerText(), /選択 2件/);
  assert.deepEqual(await posts(), []);
  await send.focus();
  await closeAndCheck(() => press("Enter"));
  await page.evaluate(() => document.querySelector("form").requestSubmit());
  assert.deepEqual(await posts(), [["/dashboard/api/requests",
    {action:"finish",cards:["card-1","card-2"],comment:"",goal_finish_ref:"a".repeat(64)}]]);
  await page.evaluate(() => reply({status:202}));
  await page.locator("#request-result.accepted").waitFor({timeout:3000});
  assert.ok(await normal.isChecked());
  await page.locator("#workers-tab").click();
  await page.locator("#current-workers").waitFor();
  assert.match(await page.locator("#request-batch").innerText(), /1件/);
  console.log(width, "first enabled, Space, fallback cancel, close and focus return", closes);
  assert.equal(closes,13);
  assert.deepEqual(errors, []);
  console.log(width, "cancel, stale, pending, authority, keyboard, batch preserved, POST", await posts());
  // Both controls live in history, also when every Worker has gone.
  for (const archived of [false, true]) {
    const moved = {...goal("Z","met",[]), title:"達成済みの長いゴール".repeat(12),
      archived, archive_ref:"d".repeat(64)};
    delete moved.finish_ref;
    await draw({can_request:true,operator:{shared_goals:[moved]}});
    await records(page,"Z",archived);
    const root = archived ? "#archived-goals" : "#goal-list";
    const control = page.locator(root + " .goal-visibility");
    assert.equal(await control.innerText(), archived ? "一覧に戻す" : "履歴へ移す");
    assert.equal(await page.locator(".goal-finish").count(), 0);
    const size = await control.evaluate(button => {
      const {left,right,height}=button.getBoundingClientRect();
      return {left,right,height,scroll:document.documentElement.scrollWidth};
    });
    console.log(width, root, size);
    assert.ok(size.left>=0 && size.right<=width && size.height>=40 && size.scroll<=width);
  }
  assert.deepEqual(errors, []);
  await page.close();
  await sequence(browser, width);
  await sequence(browser, width, true);
}

async function sequence(browser, width, archive = false) {
  const page = await browser.newPage({viewport:{width,height:680}, offline:true, serviceWorkers:"block"});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("**/*", route => route.abort());
  await page.setContent(read("html").replace(/<(link|script).*$/gm, ""));
  await page.addStyleTag({content:read("css")});
  await page.evaluate(({operator, archive}) => {
    let rev = 1;
    window.posts = [];
    window.closedDialogs = 0;
    document.querySelector("#request-dialog").addEventListener("close",()=>window.closedDialogs++);
    window.EventSource = class extends EventTarget {
      constructor() { super(); window.stream = this; }
      close() {}
    };
    window.fetch = async (url, options) => {
      if (url === "/dashboard/api/requests") {
        const data = JSON.parse(options.body);
        posts.push(data);
        const item = operator.ready.find(w => w.card_ref === data.cards[0]);
        item.card_ref += "-new";
        item.request_status = archive && rev === 1 ? "handled" : "pending";
        if (archive && rev === 1) await new Promise(resolve => { window.accept = resolve; });
        if (archive && rev === 2) {
          operator.ready.shift();
          operator.shared_goals.shift();
          operator.goal_maps[0].steps=operator.goal_maps[0].steps.filter(step=>step.goal!=="A");
          const goal = operator.shared_goals[0];
          goal.nodes[0].links.shift();
          goal.finish_ref = "c".repeat(64);
        }
        item.card_action = "finish";
        rev++;
        return new Response(null,{status:202});
      }
      if (url === "/dashboard/api/snapshot") {
        if (rev > 1) await new Promise(resolve => {window.resumeRead = resolve;});
        return Response.json({operator, can_request:true, format:"cao-dashboard-read-model/v1",
          cursor:String(rev), snapshot_digest:String(rev).repeat(64)});
      }
      if (url === "/dashboard/session/rendered") {
        window.rendered = rev;
        return new Response(null,{status:204});
      }
      if (url.includes("history")) return Response.json({items:[]});
      throw Error("Unexpected request");
    };
  }, {archive, operator:mapped({ready:workers.slice(0,4),working:[],user_confirmation:[],cao_processing:[],
    stopped_or_failed:[],inactive_workers:[],recently_completed:[],
    shared_goals:[goal("A","met",[link(0),link(3)]),
      {...goal("B","met",[link(0),link(1),link(2)]),finish_ref:"b".repeat(64)}]})});
  await page.addScriptTag({content:read("js")});
  await page.waitForFunction(() => window.stream && window.rendered === 1);
  const boxes = page.locator("#goal-candidates input");
  const send = page.locator("#request-send");
  for (const i of [0,1,2]) {
    const id=i ? "B" : "A";
    const panel=await records(page,id);
    const trigger=panel.locator(".goal-finish");
    await trigger.press("Enter");
    await page.locator("#request-dialog").waitFor();
    assert.ok(await panel.evaluate(n=>n.open));
    await page.locator("#goal-clear").click();
    await boxes.nth(i).check();
    if (i) {
      assert.ok(await send.isDisabled());
      if (archive && i === 1) {
        assert.match(await page.locator("#goal-count").innerText(), /送信中/);
        await page.evaluate(() => window.accept());
        await page.waitForFunction(() => !!window.resumeRead);
        assert.match(await page.locator("#goal-candidates").innerText(), /受付済み/);
      }
      const chosen = await boxes.nth(i).elementHandle();
      assert.match(await page.locator("#goal-count").innerText(), /更新中/);
      await page.evaluate(() => {window.resumeRead(); window.resumeRead = null;});
      await page.waitForFunction(n => window.rendered === n, i+1);
      console.log(width, "step", i+1, await page.locator("#goal-count").innerText(),
        "disabled", await send.isDisabled());
      assert.ok(await chosen.evaluate(n => n.isConnected && n.checked && !n.disabled));
      const indices = archive && i === 2 ? [1,2] : [0,1,2];
      assert.deepEqual(await boxes.evaluateAll(ns=>ns.map(n=>n.disabled)), indices.map(j=>j<i));
      if (archive && i === 1) assert.match(await page.locator("#goal-candidates").innerText(), /CAO処理済み/);
    }
    assert.ok(await send.isEnabled());
    await send.press("Enter");
    await returned(page,id,i+1);
    if (archive && !i) await page.waitForFunction(() => !!window.accept);
    else await page.waitForFunction(() => !!window.resumeRead);
  }
  assert.deepEqual(await page.evaluate(()=>posts),[0,1,2].map(i=>({
    action:"finish",cards:["card-"+i],comment:"",goal_finish_ref:(archive && i === 2 ? "c" : i ? "b" : "a").repeat(64)})));
  await page.evaluate(()=>window.resumeRead());
  await page.waitForFunction(()=>window.rendered===4);
  assert.deepEqual(errors,[]);
  console.log(width, "A to B to B, one mock POST per target", archive ? "handled then removed" : "pending");
  await page.close();
}

export { mapped };
export default run;
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) (async () => {
  const { chromium } = process.env.PW
    ? await import(process.env.PW)
    : createRequire(import.meta.url)("playwright");
  const browser = await chromium.launch({chromiumSandbox:true, executablePath:process.env.CHROME,
    args:["--disable-background-networking","--host-resolver-rules=MAP * ~NOTFOUND"]});
  try {
    console.log("Chromium", browser.version());
    for (const width of [320, 1100]) await run(browser, width);
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exitCode = 1; });
