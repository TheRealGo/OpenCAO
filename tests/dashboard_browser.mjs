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
    window.fetch = async (url, options = {}) => {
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
  const boxes = page.locator("#ready input[type=checkbox]");
  const first = boxes.first();
  assert.equal(await boxes.count(), 2);
  assert.ok(await first.isVisible());
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "page overflow");
  await first.focus();
  await page.keyboard.press("Space");
  assert.ok(await first.isChecked());
  await page.evaluate(() => {
    window.box = document.activeElement;
    const detail = document.querySelector("#ready details");
    detail.open = true;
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
