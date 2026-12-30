// CAODEV only, after merging the real Worker list and map. No DOM or JS
// replacements for cards, links, expansion or routing. Anonymous stdin only.
import assert from "node:assert/strict";
import fs from "node:fs";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)("playwright");
const {pair, snapshot} = JSON.parse(fs.readFileSync(0,"utf8"));
assert.equal(pair,true);
const op = snapshot.operator;
const read = ext => fs.readFileSync("src/cao_control_plane/static/dashboard."+ext,"utf8");
function target(project) {
  const map = op.goal_maps.find(m=>m.project_label===project);
  const {goal,title} = map.instructions[0];
  const record = op.shared_goals.find(g=>g.display_ref===goal);
  const {worker} = record.nodes.flatMap(n=>n.links)[0];
  for (const ref of [goal,worker]) assert.match(ref,/^[a-f0-9]{64}$/);
  return {project,goal,worker,title};
}
const a=target("製品A"), b=target("製品B");
assert.notEqual(a.worker,b.worker);
const key = id => '[data-map-key="'+id+'"]';
const card = person => '#boards .worker-card'+key("card:"+person.worker);

async function check(browser,width,person,other) {
  const page = await browser.newPage({offline:true,serviceWorkers:"block",viewport:{width,height:740}});
  page.setDefaultTimeout(6000);
  const errors=[];
  try {
    page.on("pageerror",e=>errors.push(e.message));
    await page.route("**/*",route=>{errors.push("unexpected network request");return route.abort();});
    await page.setContent(read("html").replace(/<(link|script).*$/gm,""));
    await page.addStyleTag({content:read("css")});
    await page.evaluate(data=>{
      history.replaceState(null,"","#project-board");
      window.badRequests=0;
      window.EventSource=class extends EventTarget {close(){}};
      window.fetch=async(url,options={})=>{
        if (url==="/dashboard/api/snapshot") return Response.json(data);
        if (url==="/dashboard/session/rendered") {
          window.rendered=true;
          return new Response(null,{status:204});
        }
        if (url.includes("history") && (!options.method || options.method==="GET")) return Response.json({items:[]});
        window.badRequests++;
        throw Error("unexpected request");
      };
    },snapshot);
    await page.addScriptTag({content:read("js")});
    await page.waitForFunction(()=>window.rendered);
    const boards=page.locator("#boards .lanes");
    assert.deepEqual(await boards.evaluateAll(rows=>rows.map(r=>r.children.length)),[6,6]);
    const own=page.locator(card(person));
    const peer=page.locator(card(other));
    const details=own.locator(":scope > .worker-details");
    const peerDetails=peer.locator(":scope > .worker-details");
    for (const d of [details,peerDetails]) {
      assert.equal(await d.count(),1,"integrated worker-details missing");
      assert.equal(await d.evaluate(n=>n.open),false);
    }
    const box=peer.locator("input[type=checkbox]").first();
    await box.evaluate(n=>{ if (!n.checked) n.click(); });
    assert.ok(await box.isChecked());
    await page.evaluate(()=>{document.querySelector("#request-note").value="匿名の下書き";});
    await page.locator("#map-project").selectOption({label:person.project});
    const node=page.locator("#goal-maps "+key("branch:"+person.goal));
    await node.focus();
    await node.scrollIntoViewIfNeeded();
    const offsets=()=>node.evaluate(n=>{
      const port=n.closest(".branch-viewport");
      return [scrollX,scrollY,port.scrollLeft,port.scrollTop];
    });
    const before=await offsets();
    await node.press("Enter");
    const dialog=page.locator("#goal-popup");
    assert.equal((await dialog.locator(".popup-summary").innerText()).trim(),"受付担当");
    assert.doesNotMatch(await dialog.innerText(),/依頼[AB]|午後の照合|次の予定/);
    const link=dialog.locator(key("assignee:"+person.goal+":"+person.worker));
    await link.click();
    await own.waitFor({state:"visible"});
    await page.waitForFunction(selector=>{
      const rect=document.querySelector(selector).getBoundingClientRect();
      return rect.left<innerWidth && rect.right>0 && rect.top<innerHeight && rect.bottom>0;
    },card(person));
    assert.ok(await page.locator("#current-workers").isVisible());
    assert.equal(await details.evaluate(n=>n.open),true,"one click must open the target");
    assert.equal(await peerDetails.evaluate(n=>n.open),false);
    assert.ok(await own.evaluate(n=>n.contains(document.activeElement)));
    assert.equal(await own.evaluate(n=>n.closest(".lanes").getAttribute("aria-label")),person.project+"の担当");
    assert.ok((await own.innerText()).includes(person.title));
    assert.ok(!(await own.innerText()).includes(other.title));
    const plan=person===b?"午後の照合を行う":"登録なし";
    assert.ok(await details.getByText(plan,{exact:true}).isVisible(),"plan must be readable without opening another disclosure");
    assert.ok(await box.isChecked());
    assert.equal(await page.locator("#request-note").inputValue(),"匿名の下書き");
    await page.evaluate(()=>history.back());
    await dialog.waitFor({state:"visible"});
    await page.waitForFunction(selector=>document.activeElement?.matches(selector),
      key("assignee:"+person.goal+":"+person.worker));
    await page.keyboard.press("Escape");
    await dialog.waitFor({state:"hidden"});
    assert.ok(await node.evaluate(n=>document.activeElement===n && n.getAttribute("aria-pressed")==="true"));
    await page.evaluate(()=>new Promise(done=>requestAnimationFrame(()=>requestAnimationFrame(done))));
    assert.deepEqual(await offsets(),before);
    assert.equal(await page.evaluate(()=>window.badRequests),0);
    assert.deepEqual(errors,[]);
    console.log(width,person.project,person.title,plan,"one click, peer closed, selection, draft, Back and Escape OK");
  } finally { await page.close(); }
}
const browser=await chromium.launch({headless:true});
try {
  for (const width of [320,1100]) {
    await check(browser,width,b,a);
    await check(browser,width,a,b);
  }
} finally { await browser.close(); }
