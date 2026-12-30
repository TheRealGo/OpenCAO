import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";

class Element {
  constructor(tag = "div") {
    this.tagName = tag;
    this.style = {};
    this.children = [];
    this.attributes = new Map();
    this.textContent = "";
    this.hidden = false;
    this.scrollTop = 0;
    this.scrollHeight = 100;
    this.value = "";
  }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  setAttribute(key, value) { this.attributes.set(key, value); }
  removeAttribute(key) { this.attributes.delete(key); }
  setCustomValidity(message) { this.validationMessage = message; }
  getAttribute(key) { return this.attributes.get(key); }
  set innerHTML(_) { throw new Error("Untrusted text must never become HTML"); }
}
const elements = new Map();
const document = {
  getElementById(id) {
    if (!elements.has(id)) elements.set(id, new Element());
    return elements.get(id);
  },
  createElement(tag) { return new Element(tag); },
};
const requests = [];
const fetch = async (url, options) => new Promise((resolve, reject) => {
  requests.push({ url, resolve, method:options.method, body:options.body, signal: options.signal });
  options.signal.addEventListener("abort", () => reject(new Error("Request deadline")));
});
let now = 0;
let timerId = 0;
const timers = new Map();
const clock = {
  scrollTo({top}) { this.scrollY = top; },
  setTimeout(callback, delay) { timers.set(++timerId, { callback, due: now + delay }); return timerId; },
  clearTimeout(id) { timers.delete(id); },
};
function advance(milliseconds) {
  now += milliseconds;
  for (const [id, timer] of timers) {
    if (timer.due <= now) { timers.delete(id); timer.callback(); }
  }
}
const source = fs.readFileSync(process.argv[2], "utf8");
const sandbox = { navigator: { platform: "MacIntel", maxTouchPoints: 0 }, document, fetch, AbortController, URLSearchParams, Intl,
  window: clock, testAPI: null };
vm.runInNewContext(source.slice(0, source.lastIndexOf("  (async () => {")) +
  "globalThis.testAPI = { route, state, appendWork, workerCard, renderSnapshot, selectHistoryWork, loadWorkIndex, renderWorkIndex, fetchWithDeadline }; })();", sandbox);
const api = sandbox.testAPI;
const text = (node, visible = false) => node.hidden && visible ? "" : [node.textContent,
  ...(visible && node.tagName === "details" && !node.open ? node.children.slice(0, 1) : node.children)
    .map((child) => text(child, visible))].join("\n");
const find = (node, test) => test(node) ? node : node.children.map((child) => find(child, test)).find(Boolean);
const full = "Readable paragraph.\n".repeat(80) + "THE FINAL SENTENCE";
const work = {
  history_reference: "a".repeat(64), work_title: "A work", objective_text: full,
  purpose_text: "Keep the service reliable as requirements evolve.",
  instruction_text: full,
  latest_report_text: full, latest_report_summary: "truncated…", latest_report_kind: "progress",
  attention_owner: "worker", status_request_state: "responded", closure_summary: {},
  completed_at: "2026-09-01T00:00:00Z", state: "waiting_user", attempt_state: "completed",
  latest_cao_review_decision: "ok", requester_decision: "pending",
};
const container = new Element();
api.appendWork(container, work, { completed: true });
assert.match(text(container), /THE FINAL SENTENCE/);
assert.match(text(container), /指示時の業務目的/);
assert.match(text(container), /今回の指示/);
assert.match(text(container), /Keep the service reliable/);
const idleWorker = api.workerCard({ worker_label: "Reliability Worker", purpose_text: work.purpose_text,
  purpose_status: "defined", current_work_items: [] });
assert.match(text(idleWorker), /業務の目的/);
assert.match(text(idleWorker), /現在の作業なし · 登録された予定なし/);
assert.match(text(idleWorker), /Keep the service reliable/);
const purposeItem = {
  worker_label: "Offline editor", purpose_text: "Original contract",
  purpose_card: {purpose: "Keep edits", outcome: "Changes survive reconnect",
    conditions: [{verdict: "unmet", condition: "Offline edits", evidence: "An edit is missing",
      required: "Compare versions", tasks: [{title: "Replay <script>", reason: "Locate the gap"}]},
      {verdict: "met", condition: "Deletion", evidence: "Verified", required: "Check deletes", tasks: []},
      {verdict: "unverified", condition: "Notifications", evidence: "", required: "Inspect notices", tasks: []}],
    next_decision: "Investigate the gap"},
};
const purposeCard = api.workerCard(purposeItem);
const surface = find(purposeCard, n => n.className === "worker-details");
assert.match(text(purposeCard, true), /Offline editor.*1 \/ 3 達成/s);
assert.doesNotMatch(text(purposeCard, true), /大目的|Keep edits|Offline edits|Original contract/);
assert.match(text(idleWorker, true), /達成数不明/);
assert.doesNotMatch(text(idleWorker, true), /0 \/ 0|Keep the service/);
surface.open = true;
surface.ontoggle();
assert.match(text(purposeCard, true), /大目的.*Keep edits.*到達状態.*達成条件.*未達.*Offline edits.*達成.*Deletion.*未確認.*Notifications.*残課題と次の判断.*Investigate the gap/s);
assert.doesNotMatch(text(purposeCard, true), /Replay|Original contract/);
const firstCondition = find(purposeCard, n => n.className === "purpose-condition");
firstCondition.open = true;
firstCondition.ontoggle();
assert.match(text(firstCondition, true), /判定の根拠.*An edit is missing.*必要な証拠.*Compare versions.*Replay <script>.*狙い.*Locate the gap/s);
assert.doesNotMatch(text(firstCondition, true), /Verified|Deletion/);
assert.match(text(api.workerCard(purposeItem), true), /Locate the gap/);
assert.match(text(purposeCard), /Original contract/);
const unsetWorker = api.workerCard({ worker_label: "Unassigned Worker", current_work_items: [work] });
assert.match(text(unsetWorker), /業務の目的は未登録です/);
const connectionWait = api.workerCard({ worker_label: "Waiting Supervisor",
  attention_reason: "cao-connection-required", current_work_items: [{ ...work,
    state: "waiting_supervisor", attention_owner: "cao", cao_supervision_state: "connection_required" }] });
assert.match(text(connectionWait, true), /CAOの接続更新待ち/);
assert.doesNotMatch(text(connectionWait, true), /CAOが確認・判断中|CAOが自動処理中|あなたの回答・判断が必要/);
const recovering = new Element();
api.appendWork(recovering, { ...work, state: "waiting_supervisor", attention_owner: "cao",
  system_recovery: { owner: "cao", requester_action_required: false,
    reason: "An exact execution outcome remains unsettled.",
    resume_condition: "Authoritative target evidence clears the blocker." } });
assert.match(text(recovering, true), /CAO（利用者の判断は不要）/);
assert.match(text(recovering, true), /Authoritative target evidence/);
assert.doesNotMatch(text(recovering, true), /あなたの回答・判断が必要|指示者への相談/);
assert.doesNotMatch(text(container, true), /停滞検出|Runtime生存信号|依頼者の受理記録|復旧待ち開始/);
assert.match(text(container, true), /CAOレビュー済み/);
assert.doesNotMatch(text(container, true), /あなたの回答・判断が必要/);
const disclosure = find(container, (node) => node.getAttribute("data-reading-key") === `${work.history_reference}:report`);
disclosure.open = true;
disclosure.ontoggle();
const replacement = new Element();
api.appendWork(replacement, work);
assert.equal(find(replacement, (node) => node.getAttribute("data-reading-key") === `${work.history_reference}:report`).open, true);

const respond = (request, body, ok = true) => request.resolve({ ok, async json() { return body; } });
const body = (item, entries = [], availability = "ready") =>
  ({ work: item, entries, has_more: false, session_availability: availability });
const first = api.selectHistoryWork(work.history_reference);
const secondWork = { ...work, history_reference: "b".repeat(64), work_title: "B work", state: "completed" };
const second = api.selectHistoryWork(secondWork.history_reference);
respond(requests[1], body(secondWork));
await second;
respond(requests[0], body(work));
await first;
assert.match(text(elements.get("reader-content")), /B work/);
assert.doesNotMatch(text(elements.get("reader-content")), /A work/);
assert.equal(api.state.readerSelection, secondWork.history_reference);
const link = elements.get("reader-session");
assert.equal(link.hidden, false);
assert.equal(link.getAttribute("href"), `cao-session://work/${secondWork.history_reference}`);

api.state.readerLoaded = true;
const readingNode = elements.get("reader-content").children[0];
elements.get("work-reader").scrollTop = 240;
api.renderSnapshot({ cursor: "new-cursor", snapshot_digest: "c".repeat(64), operator: {} });
assert.equal(elements.get("reader-content").children[0], readingNode);
assert.equal(elements.get("work-reader").scrollTop, 240);

const entry = { reference: "d".repeat(64), kind: "progress", text: "Earlier report", occurred_at: "2026-09-01T00:00:00Z" };
api.state.readerEntries = [{ ...entry, reference: "e".repeat(64), text: "Latest report" }];
api.state.readerBefore = "e".repeat(64);
const older = api.selectHistoryWork(secondWork.history_reference, true);
respond(requests[2], body(secondWork, [entry]));
await older;
assert.deepEqual(Array.from(api.state.readerEntries, (entry) => entry.text), ["Earlier report", "Latest report"]);

const failure = api.selectHistoryWork("f".repeat(64));
assert.equal(link.hidden, true);
assert.equal(link.getAttribute("href"), undefined);
assert.equal(elements.get("reader-content").children.length, 0, "a different selection cannot retain the preceding work's content");
respond(requests[3], {}, false);
await failure;
assert.match(elements.get("reader-status").textContent, /読み込めません/);
const slowRead = api.selectHistoryWork(work.history_reference);
advance(12000);
assert.equal(requests[4].signal.aborted, false, "retained history can finish beyond the live-update deadline");
respond(requests[4], body(work, [entry]));
await slowRead;
assert.equal(link.hidden, false, "a nonterminal Work can open its original conversation");
assert.equal(link.getAttribute("href"), `cao-session://work/${work.history_reference}`);
assert.match(text(elements.get("reader-content")), /Earlier report/);
const stalledRead = api.selectHistoryWork(work.history_reference);
advance(30001);
await stalledRead;
assert.equal(requests[5].signal.aborted, true, "history still has a bounded failure path");
assert.match(elements.get("reader-status").textContent, /読み込めません/);
const liveRead = api.fetchWithDeadline("/dashboard/api/snapshot").catch(() => {});
advance(10001);
await liveRead;
assert.equal(requests[6].signal.aborted, true, "live update deadlines remain unchanged");
for (const platform of [{ platform: "iPhone", maxTouchPoints: 5 }, { platform: "MacIntel", maxTouchPoints: 5 }]) {
  sandbox.navigator = platform;
  const read = api.selectHistoryWork(secondWork.history_reference);
  respond(requests.at(-1), body(secondWork));
  await read;
  assert.equal(link.hidden, true);
  assert.equal(link.getAttribute("href"), undefined);
}
sandbox.navigator = { platform: "MacIntel", maxTouchPoints: 0 };
for (const status of ["worker_busy", "ready", "assigned", "assigned_busy", "pending", "missing", "other_terminal", "unavailable"]) {
  const read = api.selectHistoryWork(work.history_reference);
  respond(requests.at(-1), body(work, [], status));
  await read;
  const labels = { ready: "このセッションを開く", worker_busy: "回答後にこのセッションを開く",
    assigned: "担当Workerの会話を開く", assigned_busy: "回答後に担当Workerの会話を開く" };
  const available = Boolean(labels[status]);
  assert.equal(link.hidden, !available);
  assert.equal(link.getAttribute("href"), available ? `cao-session://work/${work.history_reference}` : undefined);
  if (available) assert.equal(link.textContent, labels[status]);
  else assert.ok(elements.get("reader-status").textContent.includes(" · ", "0件の記録 · 古い順".length));
}
console.log("Reading, pagination, selection races and native session availability passed.");

sandbox.Option = class extends Element { constructor(label, value) { super(); this.label = label; this.value = value; } };
const card = { worker_label:"Sample", card_ref:"a".repeat(64), current_work_items:[] };
const draw = (group, item) => api.renderSnapshot({can_request:true, operator:{[group]:[item]}});
const node = id => document.getElementById(id);
function checkGroups(populated = "") {
  for (const id of ["cao-processing", "user-confirmation", "stopped-or-failed", "working", "ready"]) {
    const hasCard = id === populated;
    assert.equal(node(id + "-link").hidden, false, id);
    assert.equal(node(id + "-count").textContent, hasCard ? "1" : "0", id);
    assert.equal(node(id + "-section").hidden, false, id);
    assert.equal(node(id + "-link").getAttribute("href"), hasCard ? "#" + id + "-section" : undefined, id);
  }
  assert.equal(node("empty-current").hidden, Boolean(populated));
}
api.renderSnapshot({operator:{}});
checkGroups();
draw("working",card);
checkGroups("working");
node("request-dialog").showModal = () => {};
node("request-dialog").close = () => {};
const before = requests.length;
const moveSelect = find(node("working"), el => el.className === "move-worker");
assert.match(moveSelect.getAttribute("aria-label"),/Sample.*移動先/);
node("working").children[0].ondragstart({dataTransfer:{setData(){}}});
node("ready-link").ondrop({preventDefault(){}});
assert.equal(node("request-choice").value, "wait");
assert.equal(node("request-choice").children.find(option => option.value === "wait").label, "待機");
assert.match(node("request-help").textContent, /次の報告/);
assert.equal(requests.length,before);
assert.equal(node("working").children.length,1);
node("request-cancel").onclick();
draw("working",{...card,request_status:"pending",card_action:"wait"});
assert.match(text(node("working")), /待機 · CAO対応待ち/);
assert.equal(node("working").children[0].draggable,undefined);
draw("ready",card);
checkGroups("ready");
assert.equal(node("working").children.length,0);
assert.equal(node("ready").children.length,1);

assert.equal(node("worker-count").textContent, "1");
assert.equal(node("working-count").textContent, "0");
assert.equal(node("ready-count").textContent, "1");
const readyCard = node("ready").children[0];
const checkbox = find(readyCard, el => el.type === "checkbox");
checkbox.checked = true;
checkbox.onchange();
assert.equal(node("request-batch").disabled, false);
assert.match(node("request-batch").textContent, /1件/);
readyCard.ondragstart({ dataTransfer: { setData() {} } });
node("working-link").ondragover({preventDefault() {}});
assert.equal(node("working-link").getAttribute("data-drop"), "true");
node("working-link").ondrop({preventDefault() {}});
assert.equal(node("working-link").getAttribute("data-drop"), undefined);
assert.equal(node("request-choice").value, "start");
node("request-cancel").onclick();
assert.ok(!find(readyCard, el => el.className === "request-finish"));
node("request-batch").onclick();
node("request-choice").value = "comment";
node("request-choice").onchange();
assert.equal(node("request-note").required, true);
assert.equal(node("request-send").textContent, "CAOへ送信");
node("request-cancel").onclick();
assert.equal(requests.length, before);
api.renderSnapshot({operator:{ready:[card]}});
assert.equal(node("request-tools").hidden, true);
checkGroups("ready");
assert.equal(node("ready").children[0].draggable, undefined);
api.renderSnapshot({can_request:true, operator:{
  working:[card], ready:[{...card, card_ref:"b".repeat(64)}],
}});
node("working").children[0].ondragstart({dataTransfer:{setData(){}}});
node("ready-section").ondrop({preventDefault(){}});
assert.equal(node("request-choice").value, "wait");
node("request-cancel").onclick();
assert.equal(requests.length, before);
// A drop from the end of a long list is a single-card request, even with a batch selected.
const longList = Array.from({length:40}, (_, i) => ({
  ...card, worker_label:"Worker " + (i + 1), card_ref:(i + 1).toString(16).padStart(64,"0"),
}));
const drag = row => row.ondragstart({dataTransfer:{setData(){}}});
const board = node("current-workers");
for (const [source, target, action] of [["ready","working","start"],["working","ready","wait"]]) {
  api.renderSnapshot({can_request:true, operator:{[source]:longList}});
  const rows = node(source).children;
  const first = find(rows[0], el => el.type === "checkbox");
  first.checked = true;
  first.onchange();
  const last = rows.at(-1);
  const zone = node(target + "-drop");
  assert.equal(node(target + "-section").hidden, false);
  drag(last);
  assert.equal(board.getAttribute("data-dragging"), "true");
  zone.ondragover({preventDefault(){}});
  assert.equal(zone.getAttribute("data-drop"), "true");
  last.ondragend();
  assert.equal(board.getAttribute("data-dragging"), undefined);
  assert.equal(zone.getAttribute("data-drop"), undefined);
  drag(last);
  zone.ondrop({preventDefault(){}});
  assert.equal(board.getAttribute("data-dragging"), undefined);
  assert.equal(node("request-names").textContent, "Worker 40");
  assert.equal(node("request-choice").value, action);
  assert.equal(node(source).children.at(-1), last);
  assert.equal(node(target).children.length, 0);
  node("request-cancel").onclick();
  const menu=find(last,el=>el.className==="move-worker");menu.value=action;menu.onchange();
  assert.equal(node("request-choice").value, action);
  assert.equal(node("request-names").textContent, "Worker 40");
  node("request-cancel").onclick();
}
draw("ready", card);
drag(node("ready").children[0]);
draw("ready", {...card,request_status:"pending"});
assert.equal(board.getAttribute("data-dragging"), undefined);
draw("ready", card);
drag(node("ready").children[0]);
api.renderSnapshot({operator:{ready:[card]}});
assert.equal(board.getAttribute("data-dragging"), undefined);
assert.equal(requests.length, before);
for (const id of ["cao-processing", "user-confirmation", "stopped-or-failed"]) {
  draw(id.replaceAll("-", "_"), card);
  checkGroups(id);
}
api.renderSnapshot({can_request:true, operator:{}});
checkGroups();

if (["--scale", "--projects", "--map", "--products", "--mixed", "--roots", "--map-history", "--legacy-root"].includes(process.argv[3])) {
  const [view, detached] = JSON.parse(fs.readFileSync(0, "utf8"));
  Element.prototype.focus = function () { document.activeElement = this; };
  Element.prototype.scrollIntoView = function () { document.scrolled = this; };
  document.querySelectorAll = selector => {
    const key = selector.includes("reading") ? "data-reading-key" : "data-map-key";
    const walk = el => !(el instanceof Element) ? [] : [...(el.getAttribute(key) ? [el] : []), ...el.children.flatMap(walk)];
    return [...elements.values()].flatMap(walk);
  };
  Element.prototype.getBoundingClientRect = () => ({top:0});
  clock.scrollBy = (x, y) => assert.ok(x === 0 && Number.isFinite(y));
  const observers = new Map();
  document.createElementNS = (_, tag) => new Element(tag);
  sandbox.ResizeObserver = class {
    constructor(callback) { this.callback = callback; }
    observe(el) { observers.set(el, this.callback); }
    disconnect() { for (const [el, cb] of observers) if (cb === this.callback) observers.delete(el); }
  };
  const projects = () => node("project-list").children;
  const popup = node("goal-popup");
  popup.showModal = () => { popup.open=true; };
  popup.close = () => { popup.open=false; };
  const goals = () => node("goal-list").children;
  const open = el => { el.open = true; el.ontoggle(); };
  const requestsFor = panel => find(panel, el => el.getAttribute("data-reading-key")?.startsWith("requests:"));
  const go = el => {
    const branch=el.getAttribute("aria-haspopup")==="dialog";
    const before=document.scrolled;
    el.onclick();
    if (branch) {
      assert.ok(popup.open);
      assert.equal(document.scrolled,before);
      assert.doesNotMatch(text(popup,true),/この目標の依頼|貢献先と経路|過去の担当あり/);
      if (process.argv[3]==="--projects") {
        assert.match(text(popup,true),/所属確認待ち/);
        assert.ok(!find(popup,e=>e.getAttribute("data-map-key")?.startsWith("assignee:")));
      }
      const records=find(popup,e=>e.id==="popup-title");
      records.isConnected=true;
      records.onclick();
      assert.ok(!popup.open);
      return document.activeElement;
    }
    if (el.textContent!=="関係図のこの枝に戻る") assert.equal(document.activeElement, document.scrolled);
    return document.activeElement;
  };
  api.renderSnapshot({operator:view});
  // Supply layout rectangles to the real ResizeObserver callback without a browser.
  function compareDiagram(panel, records, width) {
    const canvas = find(panel, el => el.className === "goal-canvas");
    const rows = canvas.children.slice(0, -1);
    const lines = canvas.children.at(-1);
    const buttons = [];
    const unit = width <= 540 ? 128 : 160;
    const span = row => row.children.reduce((sum, el) => sum + (el.tagName === "button" ? unit : 8) + 10, 0);
    const extent = Math.max(width, ...rows.map(span));
    canvas.getBoundingClientRect = () => ({left:0, top:0, width:extent});
    rows.forEach((row, level) => {
      let left = (extent - span(row)) / 2;
      for (const item of row.children) {
        const rect = {left, top:level * 168, bottom:level * 168 + 120, width:item.tagName === "button" ? unit : 8};
        item.getBoundingClientRect = () => rect;
        left += rect.width + 10;
        if (item.tagName === "button") {
          const index = Number(item.getAttribute("data-map-key").split(":").at(-1));
          buttons[index] = item;
          assert.ok(text(item).includes(records.nodes[index].title));
          assert.equal(item.className.includes("goal-root"), index + 1 === records.root);
          assert.equal(go(item), panel.children.filter(c => c.className === "map-node")[index]);
          assert.equal(go(document.activeElement.children.at(-1)), item);
        }
      }
    });
    observers.get(canvas)();
    assert.equal(lines.tagName, "svg");
    const expected = records.nodes.flatMap((n, i) => n.inputs.map(from => from + "-" + (i + 1)));
    assert.deepEqual(lines.children.map(p => p.getAttribute("data-input")), expected);
    for (const path of lines.children) {
      const [a,b] = path.getAttribute("data-input").split("-").map(Number);
      const start = buttons[a - 1].getBoundingClientRect();
      const end = buttons[b - 1].getBoundingClientRect();
      const d = path.getAttribute("d").split(" ");
      assert.equal(Number(d[1]), start.left + start.width / 2);
      assert.equal(Number(d[2]), start.bottom);
      assert.ok(start.bottom < end.top);
      assert.ok(Number(d.at(-10)) > end.left && Number(d.at(-10)) < end.left + end.width);
      assert.equal(Number(d.at(-9)), end.top - 3);
      assert.match(path.getAttribute("d"), /m -4 -5 l 4 6 4 -6$/);
    }
    console.log("Synthetic width", width, "canvas", extent, "edges", expected.join(","));
    return buttons;
  }
  if (process.argv[3] === "--scale") {
    const card=node("goal-maps"), inbox=node("goal-unplaced");
    const board=view.goal_maps.find(m=>m.project_label);
    const all=(el,pred)=>[...(pred(el)?[el]:[]),...el.children.flatMap(c=>all(c,pred))];
    const workButtons=()=>all(inbox,e=>e.getAttribute("data-map-key")?.startsWith("map-work:"));
    console.log("initial nodes",board.steps.length,"SVG edges",all(card,e=>e.tagName==="path").length,
      "pending",view.goal_maps.find(m=>!m.project_label).instructions.length,"mounted Work buttons",workButtons().length);
    assert.equal(workButtons().length,0);
    assert.equal(card.children.length,1);
    assert.equal(goals().filter(g=>!g.hidden).length,0);
    assert.match(text(inbox,true),/未整理 4501件/);
    const grid=find(card,e=>e.className==="branch-grid");
    const id=e=>e.getAttribute("data-map-key").split(":")[1];
    const cells=grid.children.slice(0,-1);
    const buttons=cells.filter(b=>b.tagName==="button");
    const paths=grid.children.at(-1).children;
    const byRef=new Map(buttons.map(b=>[id(b),b]));
    assert.equal(byRef.size,17);
    assert.equal(buttons.length,17);
    const steps=new Map(board.steps.map(s=>[s.goal,s]));
    const edges=s=>s.parent?[s,...s.additional_parents]:[];
    const count=board.steps.flatMap(edges).length;
    assert.equal(paths.length,count);
    const rank=b=>Number(b.style.gridRow);
    const column=b=>parseInt(b.style.gridColumn);
    const root=buttons[0];
    assert.equal(rank(root),1);
    assert.equal(Math.max(...buttons.map(rank)),4);
    for(const b of buttons) {
      const step=steps.get(id(b));
      assert.equal(rank(b),1+Math.max(0,...edges(step).map(e=>rank(byRef.get(e.parent)))));
      assert.ok(text(b).includes(view.shared_goals.find(g=>g.display_ref===id(b)).title));
    }
    for(const b of cells) for(const c of cells) if(b!==c && rank(b)===rank(c))
      assert.ok(Math.abs(column(b)-column(c))>=2);
    const long=Math.max(...buttons.map(b=>text(b).length));
    assert.ok(long>200);
    assert.doesNotMatch(text(card,true),/未整理|案件未指定|依頼|[a-f0-9]{8}/);
    assert.ok(!buttons.some(b=>text(b,true).includes(id(b).slice(0,8))));
    const port=find(card,e=>e.className==="branch-viewport");
    const zoom=label=>find(card,e=>e.textContent===label).onclick();
    for(const width of [320,1024,375]) {
      const w=Math.min(272,Math.max(176,width*.5+16));
      const height=b=>70+Math.ceil(text(b).length / Math.floor(w/16))*22;
      const rows=Array.from({length:4},(_,i)=>Math.max(...buttons.filter(b=>rank(b)===i+1).map(height)));
      const origin={left:width===320?-190:8,top:67};
      Object.assign(port,{clientWidth:width,clientHeight:460,scrollLeft:0,scrollTop:0});
      Object.assign(grid,{offsetWidth:(Math.max(...cells.map(column))+1)*(w+16)/2-16,
        offsetHeight:rows.reduce((a,b)=>a+b)+240});
      const z=()=>Number(grid.style.zoom);
      grid.getBoundingClientRect=()=>({...origin,width:grid.offsetWidth*z()});
      for(const b of cells) {
        const x=(column(b)-1)*(w+16)/2, y=rows.slice(0,rank(b)-1).reduce((a,r)=>a+r+80,0);
        b.getBoundingClientRect=()=>({left:origin.left+x*z(),top:origin.top+y*z(),height:rows[rank(b)-1]*z(),width:w*z()});
      }
      observers.get(grid)();
      const original=z();
      zoom("縮小");assert.ok(z()<original);
      zoom("拡大");assert.equal(z(),original);
      zoom("全体表示");assert.ok(grid.offsetWidth*z()<=width && grid.offsetHeight*z()<=460);
      const targets=new Set(), ports=new Map(), lanes=new Set();
      const arrivals=new Map();
      for(const path of paths) {
        const child=path.getAttribute("data-child"),parent=path.getAttribute("data-parent");
        const rel=edges(steps.get(child)).find(e=>e.parent===parent).relation;
        assert.equal(path.getAttribute("data-relation"),rel);
        targets.add(parent+child);
        const a=byRef.get(parent),b=byRef.get(child);
        const d=path.getAttribute("d");
        assert.match(d,/ m -5 -8 l 5 8 5 -8$/);
        const segments=d.split(" m ")[0].split(" L ");
        assert.equal(segments.length,rank(b)-rank(a));
        let source=a;
        segments.forEach((segment,j)=>{
          const [x,y,c1,y1,c2,y2,end,mid]=segment.replace(/^M /,"").split(" C ").join(" ").split(" ").map(Number);
          const onPort=(el,x,y,top)=>{
            const box=el.getBoundingClientRect();
            return x*z()+origin.left>box.left && x*z()+origin.left<box.left+box.width &&
              Math.abs(y*z()+origin.top-box.top-(top?0:box.height))<.01;
          };
          assert.ok(onPort(source,x,y,false));
          assert.ok(y<y1 && y1<y2 && y2<mid && x===c1 && end===c2);
          const target=j===segments.length-1?b:cells.find(c=>c.className==="edge-lane" && onPort(c,end,mid+2,true));
          assert.ok(target && onPort(target,end,mid+2,true));
          if(target!==b) {assert.ok(!lanes.has(target));lanes.add(target);}
          else {
            if (!arrivals.has(child)) arrivals.set(child,[]);
            arrivals.get(child).push({end,rel});
          }
          if(!ports.has(source)) ports.set(source,[]);
          ports.get(source).push([x,end]);
          source=target;
        });
      }
      for(const group of ports.values()) {
        group.sort((a,b)=>a[0]-b[0]);
        group.slice(1).forEach(([x,end],i)=>assert.ok(group[i][0]<x && group[i][1]<end));
      }
      const names={requires:"必要",supports:"支援",alternative:"代替"};
      let reordered=false;
      for (const [child, tips] of arrivals) {
        if(tips.length<2) continue;
        tips.sort((a,b)=>a.end-b.end);
        assert.ok(tips.slice(1).every((tip,i)=>tip.end>tips[i].end));
        const expected=tips.map(t=>names[t.rel]);
        const registered=edges(steps.get(child)).map(e=>names[e.relation]);
        const strip=find(byRef.get(child),e=>e.className==="join-labels");
        const shown=strip.children.map(el=>el.textContent);
        if(registered.join()!==expected.join()) reordered=true;
        console.log("join",width,"registered",registered.join(),"arrow tips",expected.join(),"shown",shown.join());
        assert.deepEqual(shown,expected);
        const box=byRef.get(child).getBoundingClientRect();
        strip.children.forEach((label,i)=>{
          const center=box.left+box.width*parseFloat(label.style.left)/100;
          assert.ok(Math.abs(center-origin.left-tips[i].end*z())<.01);
        });
      }
      if(count>16) assert.ok(reordered,"exercise reversed parent order");
      assert.equal(targets.size,count);
      assert.equal(lanes.size,cells.length-buttons.length);
      console.log("synthetic",width,"4 levels, edges",count,"reserved bypass cells",lanes.size,"fit",z(),"longest",long);
    }
    const leaf=buttons.find(b=>rank(b)===4 && edges(steps.get(id(b))).length>1) || buttons.find(b=>rank(b)===4);
    const selected=go(leaf);
    const trail=new Set();
    function visit(ref) {
      if(trail.has(ref)) return;
      trail.add(ref);
      edges(steps.get(ref)).forEach(e=>visit(e.parent));
    }
    visit(id(leaf));
    assert.deepEqual(new Set(buttons.filter(b=>b.getAttribute("data-trail")==="true").map(id)),trail);
    assert.equal(paths.filter(p=>p.getAttribute("data-trail")==="true").length,[...trail].flatMap(ref=>edges(steps.get(ref))).length);
    const panel=goals().find(g=>g.children[0]===selected);
    assert.match(text(panel,true),/貢献先と経路/);
    if(count>16) assert.match(text(panel,true),/代替/);
    assert.equal(go(find(panel,e=>e.textContent==="関係図のこの枝に戻る")),leaf);
    leaf.onkeydown({key:"ArrowUp",preventDefault(){}});
    assert.equal(document.activeElement,byRef.get(steps.get(id(leaf)).parent));
    // Same graph and old inbox, plus a public Worker label without any map row.
    const mixed=structuredClone(view);
    const other=board.project_label+"別";
    const names=[other,other,board.project_label,"未分類","案件未指定","所属不明","  ",null,"Unknown"];
    mixed.ready.push(...names.map((project_label,i)=>({
      display_ref:(7100+i).toString(16).padStart(64,"0"),worker_label:"匿名"+i,
      current_work_items:[],project_label
    })));
    assert.ok(!mixed.goal_maps.some(m=>m.project_label===other));
    const pristine=JSON.stringify(mixed);
    const select=node("map-project"),empty=node("map-empty");
    const labels=()=>select.children.map(o=>o.textContent);
    const z=()=>Number(grid.style.zoom), beforeZoom=z();
    port.scrollLeft=59;port.scrollTop=87;
    api.renderSnapshot({operator:mixed});
    console.log("Worker-only",other,"map rows 0, options",labels().join(","));
    assert.deepEqual(labels(),[board.project_label,other]);
    const choose=name=>{
      select.value=select.children.find(o=>o.textContent===name).value;
      select.onchange();
    };
    choose(other);
    for(let i=0;i<2;i++) {
      if(i) api.renderSnapshot({operator:structuredClone(mixed)});
      assert.equal(empty.hidden,false);
      assert.ok(text(empty,true).includes(other));
      assert.match(text(empty,true),/全体ゴール未設定/);
      assert.equal(node("overall-goals").hidden,true);
      assert.equal(text(card,true).trim(),"");
      assert.equal(workButtons().length,0);
      assert.equal(card.children.length,1);
    }
    assert.equal(JSON.stringify(mixed),pristine);
    choose(board.project_label);
    assert.equal(empty.hidden,true);
    assert.equal(node("overall-goals").hidden,false);
    assert.equal(find(card,n=>n.className==="branch-grid"),grid);
    assert.ok(text(card,true).includes(view.shared_goals.find(g=>g.display_ref===id(leaf)).title));
    assert.equal(leaf.getAttribute("aria-pressed"),"true");
    assert.deepEqual([z(),port.scrollLeft,port.scrollTop],[beforeZoom,59,87]);
    assert.equal(paths.length,count);
    console.log("Unconfigured after refresh, 0 mounted requests, returned to",board.project_label,
      "same selected node, zoom",z(),"offsets 59/87, edges",count);
    const browser=requestsFor(inbox);
    open(browser);
    assert.equal(workButtons().length,20);
    const input=find(browser,e=>e.tagName==="input");
    input.value="検索対象";
    input.oninput();
    assert.match(text(browser,true),/1–20 \/ 26件/);
    find(browser,e=>e.textContent==="次の20件").onclick();
    assert.equal(workButtons().length,6);
    api.renderSnapshot({operator:structuredClone(view)});
    const item=workButtons().at(-1);
    const ref=detached.work.history_reference;
    assert.equal(item.getAttribute("data-map-key"),"map-work:"+ref);
    clock.location={hash:"#history-page"};
    const stack=[];
    clock.history={replaceState(state){this.state=state;},pushState(state,_,hash){
      stack.push([this.state,clock.location.hash]);this.state=state;clock.location.hash=hash;}};
    item.onclick();
    assert.equal(clock.location.hash,"#work-reader/"+ref);
    assert.equal(node("history-page").hidden,false);
    assert.ok(requests.at(-1).url.includes(ref));
    respond(requests.at(-1),detached);
    await new Promise(resolve=>setImmediate(resolve));
    assert.match(text(node("reader-content")),/旧依頼 検索対象/);
    [clock.history.state,clock.location.hash]=stack.pop();
    item.getClientRects=()=>[1];
    api.route();
    assert.equal(document.activeElement,item);
    assert.equal(node("history-page").hidden,false);
    assert.equal(input.value,"検索対象");
    assert.match(text(browser,true),/21–26 \/ 26件/);
    const noMaps={...mixed,goal_maps:[],shared_goals:[]};
    api.renderSnapshot({operator:noMaps});
    assert.equal(node("shared-goals").hidden,false);
    assert.equal(node("overall-goals").hidden,true);
    assert.equal(card.children.length,0);
    choose(other);
    assert.match(text(empty,true),/全体ゴール未設定/);
    assert.equal(node("goal-inbox").hidden,true);
    api.renderSnapshot({operator:{ready:[{worker_label:"匿名",current_work_items:[]}]}});
    assert.equal(node("shared-goals").hidden,true);
    assert.equal(select.children.length,0);
    console.log("Zero map rows: named Worker project selectable, unnamed alone hides picker.");
    console.log("Selected path and return passed. 4501 → 26 matches → second page → exact retained Work → same filter, page and focus.");

    // A scroll changes both DOMRects. Check the first draw before any zoom or second observer tick.
    const errors=[];
    for (const [width,center] of [[320,901],[1024,1088]]) {
      api.renderSnapshot({operator:noMaps});
      api.renderSnapshot({operator:view});
      const changed=structuredClone(view);
      changed.shared_goals[0].title+=" 更新";
      for (const phase of ["center","restore"]) {
        if (phase==="restore") api.renderSnapshot({operator:changed});
        const viewport=find(card,e=>e.className==="branch-viewport");
        const canvas=find(card,e=>e.className==="branch-grid");
        const span=width+2*center;
        // Before layout, saved scroll writes can be clamped to zero.
        Object.assign(viewport,{clientWidth:width,scrollLeft:0,scrollTop:0});
        canvas.offsetWidth=span;
        assert.equal(Number(canvas.style.zoom),1);
        canvas.getBoundingClientRect=()=>({left:8-viewport.scrollLeft,top:67-viewport.scrollTop,width:span});
        const boxes=canvas.children.slice(0,-1);
        const unit=span/(Math.max(...boxes.map(column))+1);
        for(const b of boxes) b.getBoundingClientRect=()=>({
          left:8-viewport.scrollLeft+(column(b)-1)*unit,top:67-viewport.scrollTop+rank(b)*150,
          width:2*unit-16,height:90
        });
        observers.get(canvas)();
        assert.deepEqual([viewport.scrollLeft,viewport.scrollTop],phase==="center"?[center,0]:[317,129]);
        const origin=canvas.getBoundingClientRect();
        const lines=canvas.children.at(-1).children;
        assert.equal(lines.length,count);
        const offsets=[];
        for(const line of lines) {
          const start=boxes.find(b=>b.tagName==="button" && id(b)===line.getAttribute("data-parent"));
          const end=boxes.find(b=>b.tagName==="button" && id(b)===line.getAttribute("data-child"));
          const d=line.getAttribute("d").split(" m ")[0].split(" ");
          const a=start.getBoundingClientRect(), b=end.getBoundingClientRect();
          const x=origin.left+Number(d[1]), tip=origin.left+Number(d.at(-2));
          if(!(x>a.left && x<a.left+a.width && tip>b.left && tip<b.left+b.width &&
              origin.top+Number(d[2])===a.top+a.height && origin.top+Number(d.at(-1))+2===b.top))
            errors.push([width,phase,"endpoint"]);
          const strip=find(end,e=>e.className==="join-labels");
          if(strip) {
            const name={requires:"必要",supports:"支援",alternative:"代替"}[line.getAttribute("data-relation")];
            const label=strip.children.find(el=>el.textContent===name);
            offsets.push(Math.abs(b.left+b.width*parseFloat(label.style.left)/100-tip));
          }
        }
        const gap=Math.max(0,...offsets);
        console.log(width,phase,"edges",count,"endpoint errors",errors.filter(e=>e[0]===width && e[1]===phase).length,
          "join labels",offsets.length,"max dx",gap);
        if(count>16) assert.equal(offsets.length,3);
        if(!(gap<.01)) errors.push([width,phase,"label"]);
        viewport.scrollLeft=317;
        viewport.scrollTop=129;
      }
    }
    assert.deepEqual(errors,[]);
  } else if (process.argv[3] === "--legacy-root") {
    for (const snapshot of [view,...detached]) {
      if(popup.open) popup.oncancel({preventDefault(){}});
      api.renderSnapshot({operator:snapshot});
      assert.equal(node("goal-maps").children.length,0);
      assert.ok(node("overall-goals").hidden);
      const inbox=node("goal-unplaced");
      assert.doesNotMatch(text(inbox),/全体ゴール/);
      const legacy=inbox.children.find(el => el.children[0].textContent.startsWith("案件未指定"));
      open(find(legacy, el => el.getAttribute("data-reading-key")?.startsWith("outside:")));
      const target=snapshot.goal_maps.flatMap(m=>m.instructions).find(i=>i.title==="Existing");
      const linked = find(legacy, el => el.getAttribute("data-map-key")==="branch:"+target.goal);
      go(linked);
      const current = goals().find(g => g.open);
      open(requestsFor(current));
      assert.match(text(current,true), /Existing/);
      assert.match(text(legacy,true), /旧目標/);
    }
    console.log("DOM previous snapshot and migrated snapshots: no overall goal, old individual goal and instruction retained.");
  } else if (process.argv[3] === "--map-history") {
    for (const [i,snapshot] of [view,...detached].entries()) {
      if(popup.open) popup.oncancel({preventDefault(){}});
      api.renderSnapshot({operator:snapshot,can_request:true});
      const history = i === 1 || i === 2;
      const past = node("archived-goals").children;
      assert.equal(past.length, Number(history));
      assert.equal(goals().length, snapshot.shared_goals.length - past.length);
      const maps = node("goal-maps");
      assert.equal(maps.children.length,2);
      const lookup = key => find(maps, el => el.getAttribute("data-map-key") === key);
      for (const board of snapshot.goal_maps) {
        node("map-project").value=board.display_ref;
        node("map-project").onchange();
        assert.equal(maps.children.filter(c=>!c.hidden).length,1);
        const a = board.project_label === "製品A";
        const item = board.instructions[0];
        for (const step of board.steps) {
          const id = step.goal;
          const moved = history && a && id === item.goal;
          const record = snapshot.shared_goals.find(g => g.display_ref === id);
          const link = lookup("history-goal:" + id);
          const normal = lookup("branch:" + id);
          assert.equal(Boolean(link), moved);
          assert.equal(Boolean(normal), !moved);
          const heading = go(link || normal);
          const panel = (moved ? past : goals()).find(g => g.children[0] === heading);
          assert.ok(panel.open && !panel.hidden);
          assert.ok(text(heading).includes(board.project_label));
          assert.equal(Boolean(find(panel,e => e.className === "goal-visibility")),a && id === item.goal);
          if (id !== item.goal) continue;
          if (a) {
            assert.ok(!find(panel,e => e.className === "goal-finish"));
            assert.ok(!text(panel,true).includes("受付担当"));
            if (moved) {
              assert.ok(!goals().some(g => !g.hidden));
              assert.match(text(panel,true),/貢献先と経路.*製品Aの入場確認.*必要/);
              open(requestsFor(panel));
              assert.ok(find(panel,e => e.getAttribute("data-map-key") === "map-work:" + item.display_ref));
              assert.match(text(panel),/依頼A/);
            }
            for (const width of [320,1024]) compareDiagram(panel,record,width);
          } else {
            assert.ok(text(panel,true).includes("受付担当"));
            assert.ok(!text(panel,true).includes("依頼A"));
          }
        }
      }
      console.log("DOM phase", i, "active", goals().length, "history", past.length, "roots protected, A and B independent");
    }
  } else if (process.argv[3] === "--roots") {
    const outcomes = [null,null,"最初の入場だけが成功する",null,"二重入場を防ぐ"];
    [view,...detached].forEach((snapshot,i) => {
      if(popup.open) popup.oncancel({preventDefault(){}});
      api.renderSnapshot({operator:snapshot});
      const roots = node("goal-maps");
      const inbox = node("goal-unplaced");
      assert.equal(roots.children.length, outcomes[i] ? 1 : 0);
      assert.equal(node("overall-goals").hidden,!outcomes[i]);
      if (!outcomes[i] && snapshot.goal_maps.some(m=>m.project_label)) {
        assert.equal(node("shared-goals").hidden,false);
        assert.match(text(node("map-empty")),/全体ゴール未設定/);
      }
      assert.doesNotMatch(text(inbox), /全体ゴール/);
      open(requestsFor(inbox));
      assert.match(text(inbox,true), /未整理 · Independent/);
      assert.match(text(inbox), /未定/);
      if (outcomes[i]) {
        const choose=node("map-project");
        const select=name=>{
          choose.value=choose.children.find(x=>x.textContent===name).value;
          choose.onchange();
        };
        select("登録のみ");
        assert.ok(roots.children.every(c=>c.hidden));
        assert.match(text(node("map-empty")),/登録のみ.*全体ゴール未設定/);
        select("入場管理");
        assert.equal(roots.children[0].hidden,false);
        assert.ok(text(roots,true).includes(outcomes[i]));
        assert.match(text(roots,true), /入場管理/);
        assert.doesNotMatch(text(roots), /案件未指定|所属不明|未分類/);
      }
      console.log("DOM", i, "roots",roots.children.length,outcomes[i] || "none","pending Work and individual goal retained");
    });
  } else if (process.argv[3] === "--mixed") {
    for (const [snapshot, source] of [[view,"指示時の関連"],[detached,"CAO指定"]]) {
      if(popup.open) popup.oncancel({preventDefault(){}});
      api.renderSnapshot({operator:snapshot});
      const cards = node("goal-maps").children;
      const legacy = node("goal-unplaced").children.find(c => c.children[0].textContent.startsWith("案件未指定"));
      assert.equal(cards.length,1);
      assert.doesNotMatch(text(legacy), /全体ゴール/);
      const product = cards.find(c => c.children[0].textContent.startsWith("製品A"));
      assert.ok(!text(product).includes("Existing"));
      open(find(legacy, el => el.getAttribute("data-reading-key")?.startsWith("outside:")));
      assert.ok(!text(legacy,true).includes("Existing"));
      const branch = find(legacy, el => el.className === "goal-step");
      go(branch);
      const shown = goals().filter(g => !g.hidden);
      assert.equal(shown.length,1);
      open(requestsFor(shown[0]));
      assert.ok(text(shown[0],true).includes(source + " · Existing"));
      assert.ok(text(shown[0],true).includes("8101"));
      console.log("案件未指定 → 個別目標 →", source, "Existing → 8101; 製品A isolated.");
    }
  } else if (process.argv[3] === "--products") {
    for (const [snapshot, updated] of [[view,false],[detached,true]]) {
      if(popup.open) popup.oncancel({preventDefault(){}});
      api.renderSnapshot({operator:snapshot});
      const entries = node("goal-maps").children;
      assert.equal(entries.length, 2);
      if (!updated) assert.ok(goals().every(g => g.hidden));
      for (const key of ["A", "B"]) {
        const label = "製品" + key;
        const other = key === "A" ? "B" : "A";
        const board = snapshot.goal_maps.find(m => m.project_label === label);
        const card = entries.find(el => el.children[0].textContent.startsWith(label));
        node("map-project").value=board.display_ref;
        node("map-project").onchange();
        assert.equal(card.hidden,false);
        assert.equal(entries.filter(c=>!c.hidden).length,1);
        const root = board.steps.find(s => s.relation === "root");
        const branch = board.steps.find(s => s.parent === root.goal);
        const step = id => find(card, el => el.getAttribute("data-map-key") === "branch:" + id);
        assert.ok(text(step(root.goal)).includes(label + "の入場確認"));
        assert.ok(find(card, el => el.getAttribute("data-child") === branch.goal &&
          el.getAttribute("data-parent") === root.goal && el.getAttribute("data-relation") === branch.relation));
        assert.ok(text(step(branch.goal)).includes(updated && key === "A" ? "支援" : "必要"));
        assert.ok(!text(card).includes("依頼"+key));
        assert.ok(!text(card).includes("依頼"+other));
        const owner = updated && key === "A" ? root : branch;
        assert.equal(board.instructions[0].goal, owner.goal);
        for (const selected of [root,branch]) {
          const n = snapshot.shared_goals.findIndex(g => g.display_ref === selected.goal);
          const panel = goals()[n];
          assert.equal(go(step(selected.goal)), panel.children[0]);
          assert.deepEqual(goals().filter(g => !g.hidden),[panel]);
          assert.ok(panel.open);
          assert.equal(panel.children[0].children[0].textContent, label);
          if (selected === owner) {
            open(requestsFor(panel));
            assert.ok(text(panel,true).includes("依頼"+key));
            assert.ok(!text(panel,true).includes("依頼"+other));
          } else assert.ok(!requestsFor(panel));
          if (selected === branch) {
            assert.ok(text(panel,true).includes("担当"+key));
            assert.ok(!text(panel,true).includes("担当"+other));
            compareDiagram(panel, snapshot.shared_goals[n],320);
            compareDiagram(panel, snapshot.shared_goals[n],1024);
          }
        }
        console.log(updated ? "reconnected" : "before", label, "one root →", branch.relation,
          "→ own conditions and worker only; instruction at", owner.relation);
      }
    }
    console.log("Registered project UI passed.");
  } else if (process.argv[3] === "--map") {
    const map = view.goal_maps.find(m => m.instructions.length);
    const target = title => map.instructions.find(i => i.title === title).goal;
    const east = target("Existing");
    const west = view.shared_goals.find(g => g.nodes.some(n =>
      n.links.some(l => l.worker === view.working.find(w => w.worker_label.includes("8102"))?.display_ref)))?.display_ref;
    assert.ok(west && west !== east);
    assert.ok(map.steps.every(s => !s.parent && s.relation === "outside"));
    const records = view.shared_goals;
    assert.equal(node("goal-maps").children.length, 0);
    assert.ok(node("overall-goals").hidden);
    const buttons = node("goal-unplaced");
    assert.doesNotMatch(text(buttons), /全体ゴール/);
    open(find(buttons, el => el.getAttribute("data-reading-key")?.startsWith("outside:")));
    assert.match(text(buttons), /未整理 1件/);
    open(requestsFor(buttons));
    assert.match(text(buttons), /未整理 · Ambiguous/);
    assert.match(text(buttons), /指示時の関連 · Existing/);
    assert.match(text(buttons), /達成履歴あり/);
    go(find(buttons,el=>el.className==="goal-step" && text(el).includes("達成履歴あり")));
    const past = find(goals().find(g => g.open), el => el.getAttribute("data-reading-key")?.startsWith("past:"));
    open(past);
    assert.match(text(past, true), /達成 · entry works/);
    assert.equal(target("Independent"), east);
    assert.ok(map.steps.some(s => s.goal === target("Explicit")));
    for (const width of [320, 1024]) {
      for (const [id, worker, previous] of [[east,"8101","8102"], [west,"8102","8101"]]) {
        open(find(buttons, el => el.getAttribute("data-reading-key")?.startsWith("outside:")));
        const step = find(buttons, el => el.getAttribute("data-map-key") === "branch:" + id);
        const selected = goals()[records.findIndex(g => g.display_ref === id)];
        assert.equal(go(step), selected.children[0]);
        assert.deepEqual(goals().filter(g => g.open), [selected]);
        if (id === east) {
          open(requestsFor(selected));
          assert.match(text(selected,true), /指示時の関連 · Existing/);
        }
        assert.ok(text(selected, true).includes(worker));
        assert.ok(!text(selected, true).includes(previous));
        compareDiagram(selected, records.find(g => g.display_ref === id), width);
        api.renderSnapshot({operator:structuredClone(view)});
        assert.equal(goals().filter(g => g.open).length, 1);
        console.log(width, "selected only", worker, "excluded", previous);
      }
    }
    console.log("Map drill-down passed");
  } else {
  assert.deepEqual(projects().map(p => p.children[0].textContent), ["Alpha · 2人", "Beta · 1人", "未分類 · 1人"]);
  for (const panel of projects()) open(panel);
  const [alpha, beta, other] = projects();
  assert.match(text(alpha, true), /8101.*作業中.*8102.*待機・再開可能/s);
  assert.doesNotMatch(text(alpha), /8103|8104/);
  assert.match(text(beta, true), /8103/);
  assert.match(text(other, true), /8104/);
  const current = go(alpha.children[1]);
  assert.equal(current, node("working").children[0]);
  assert.match(text(current, true), /99.95 percent/);
  assert.equal(go(alpha.children[2]), node("ready").children[0]);
  assert.equal(node("working-link").getAttribute("href"), "#working-section");
  const goal = goals()[0];
  assert.equal(goal.open, false);
  assert.equal(goal.children[0].children[0].textContent, "Alpha");
  const outside = find(node("goal-unplaced"), e => e.getAttribute("data-reading-key")?.startsWith("outside:"));
  open(outside);
  assert.equal(go(find(outside, e => e.className==="goal-step")),goal.children[0]);
  assert.ok(goal.open && !goal.hidden);
  assert.match(text(goal, true), /関係図を開く/);
  const boxes = goal.children.filter(c => c.className === "map-node");
  const saved = view.shared_goals[0];
  const statuses = {met:"達成", unmet:"未達", unverified:"未確認"};
  assert.equal(goal.children[0].children[1].textContent, saved.title);
  assert.equal(goal.children[0].children[2].textContent, statuses[saved.status]);
  assert.equal(go(find(goal,e=>e.getAttribute("data-map-key")?.endsWith(":root"))), boxes[saved.root - 1]);
  assert.equal(boxes.length, 8);
  boxes.forEach((box, i) => {
    const record = saved.nodes[i];
    assert.ok(text(box, true).includes(record.title));
    assert.equal(box.children[1].textContent, statuses[record.status]);
    assert.deepEqual(box.children[2].children.map(go), record.inputs.map(n => boxes[n - 1]));
    if (i) assert.match(text(box, true), /未割当/);
  });
  compareDiagram(goal, saved, 320);
  const graph = compareDiagram(goal, saved, 1024);
  assert.match(text(graph[2]), /いずれか/);
  assert.match(text(graph[saved.root - 1]), /すべて.*最終条件/s);
  graph.forEach((button, i) => {
    assert.equal(button.tagName, "button");
    assert.equal(button.type, "button");
    assert.equal(button.children[2].textContent, statuses[saved.nodes[i].status]);
  });
  assert.match(text(boxes[0].children.at(-2)),/一覧への移動なし/);
  assert.ok(!popup.open);
  assert.ok(!find(popup,e=>e.getAttribute("data-map-key")?.startsWith("assignee:")));
  const notes = find(goal, el => el.className === "map-notes");
  assert.match(text(notes), /参考.*改善.*悪化.*競合.*可能にする/s);
  for (const line of notes.children) {
    assert.equal(line.children[1].className, "goal-effect");
    assert.equal(go(line.children[0]), boxes[6]);
    assert.equal(go(line.children[2]), boxes[7]);
  }
  const oldCanvas = find(goal, el => el.className === "goal-canvas");
  const member = alpha.children[1];
  member.focus();
  api.renderSnapshot({operator:view});
  assert.equal(document.activeElement, projects()[0].children[1]);
  assert.ok(observers.has(oldCanvas));
  assert.ok(goals()[0].open && projects().every(p => p.open));
  api.renderSnapshot({operator:detached});
  assert.ok(goals()[0].open);
  assert.equal(goals()[0].children[0].children[0].textContent, "未分類");
  assert.match(text(goals()[0]), /担当なし/);
  assert.doesNotMatch(text(goals()[0]), /8101/);
  assert.equal(text(goals()[0], true).match(/未割当/g).length, 8);
  console.log("3 groups, 4 workers, report, 8 nodes, all inputs, 4 influences and final unlink passed.");

  const historyGoal = {...detached.shared_goals[0], archived:true, status:"met", archive_ref:"e".repeat(64)};
  api.renderSnapshot({operator:{shared_goals:[historyGoal]}});
  const historyPanel = node("archived-goals").children[0];
  assert.equal(goals().length, 0);
  assert.ok(!find(historyPanel, el => el.className === "goal-visibility"));
  for (const width of [320, 1024]) compareDiagram(historyPanel, historyGoal, width);
  console.log("Archived goal, no live links, read-only diagram at both synthetic widths.");

  const mixed = structuredClone(view);
  delete mixed.goal_maps; // Standalone condition diagram without a project map.
  const record = mixed.shared_goals[0];
  const link = (i, role) => ({worker:view.ready[i].display_ref, role});
  record.status = "verify_outcome";
  record.nodes[1].links = [link(0, "verify"), link(1, "use")];
  record.nodes[4].links = [link(2, "verify")];
  record.nodes[4].title = "長い日本語の条件".repeat(60);
  Object.assign(record.nodes[2], {rule:"sum", total:4, threshold:6, recheck:true});
  mixed.shared_goals.push({...detached.shared_goals[0], display_ref:"9".repeat(64)});
  api.renderSnapshot({operator:mixed});
  assert.deepEqual(goals().map(g => g.children[0].children[0].textContent), ["Alpha ／ Beta ／ 未分類", "未分類"]);
  assert.equal(goals()[1].open, false);
  assert.equal(goals()[0].children[0].children[2].textContent, "利用結果の確認待ち");
  const mixedBoxes = goals()[0].children.filter(c => c.className === "map-node");
  assert.match(text(mixedBoxes[2]), /再確認が必要.*合計 4 \/ 基準 6/s);
  assert.equal(go(find(mixedBoxes[1], el => el.textContent.startsWith("検証 →"))), node("ready").children[0]);
  assert.equal(go(find(mixedBoxes[1], el => el.textContent.startsWith("利用 →"))), find(node("boards"), el => el.getAttribute("data-map-key") === "card:" + view.ready[1].display_ref));
  const chosen = compareDiagram(goals()[0], record, 320)[4];
  chosen.focus();
  find(goals()[0], el => el.className === "goal-viewport").scrollLeft = 94;
  api.renderSnapshot({operator:mixed});
  assert.equal(document.activeElement, chosen);
  assert.equal(document.activeElement.getAttribute("data-map-key"), chosen.getAttribute("data-map-key"));
  assert.equal(find(goals()[0], el => el.className === "goal-viewport").scrollLeft, 94);
  console.log("Mixed roles, deduplication, unclassified, Japanese, recheck, sum, focus and scroll passed.");

  const one = {...card, project_label:"Alpha", display_ref:"1".repeat(64)};
  const two = {...one, card_ref:"b".repeat(64), display_ref:"2".repeat(64)};
  api.renderSnapshot({can_request:true, operator:{ready:[one, two]}});
  const check = find(node("ready").children[1], el => el.type === "checkbox");
  check.checked = true;
  check.onchange();
  check.focus();
  api.renderSnapshot({can_request:true, operator:{user_confirmation:[two], ready:[one]}});
  const moved = find(node("user-confirmation"), el => el.type === "checkbox");
  assert.equal(moved, document.activeElement);
  assert.equal(moved.checked, true);
  assert.equal(find(node("ready"), el => el.type === "checkbox").checked, false);
  assert.match(text(projects()[0]), /確認待ち 1/);
  assert.equal(go(projects()[0].children[1]), node("user-confirmation").children[0]);
  console.log("Duplicate names, confirmation count, selected target and focus across status change passed.");
  }
}

if (["--goal-finish", "--finish-return"].includes(process.argv[3])) {
  // Page links use ScrollToOptions, while map restoration uses (x, y).
  clock.scrollX = 0;
  clock.scrollY = 180;
  clock.scrollTo = (x, y) => {
    if (typeof x === "object") {
      clock.scrollX = x.left ?? clock.scrollX;
      clock.scrollY = x.top ?? clock.scrollY;
    } else {
      clock.scrollX = x;
      clock.scrollY = y;
    }
  };
  clock.location = {hash:"#history-page"};
  api.route();
  assert.ok(node("project-board").hidden && !node("history-page").hidden);
  const {refs, live, stale, preset} = process.argv[3] === "--finish-return" ? {refs:[]} : JSON.parse(fs.readFileSync(0, "utf8"));
  const workers = Array.from({length:51}, (_, i) => ({
    worker_label:"担当" + i, display_ref:String(i).padStart(64,"0"),
    card_ref:refs[i] || "card" + i, current_work_items:[], purpose_supervision_state:"none",
  }));
  const link = (i, role = "produce") => ({worker:workers[i].display_ref, role});
  const condition = links => ({title:"条件", status:"met", inputs:[], rule:"observe", links});
  const goal = (id, status, links) => ({
    display_ref:id, finish_ref:"a".repeat(64), title:"目標" + id, status, influences:[], root:1, nodes:[condition(links)],
  });
  const target = goal("A","met",[link(0),link(1,"verify"),link(2,"use"),link(3),link(4)]);
  target.nodes.push(condition([link(0,"verify")]));
  const snapshot = {can_request:true,operator:{
    ready:[...workers.slice(0,3), {...workers[3],request_status:"pending"}, {...workers[4],card_ref:null}],
    shared_goals:[target,goal("B","unmet",[link(1)]),goal("C","unverified",[link(2)]),
      goal("D","verify_outcome",[link(2)]),goal("E","met",[link(0)])],
  }};
  document.createElementNS = (_, tag) => new Element(tag);
  sandbox.ResizeObserver = class { observe() {} disconnect() {} };
  const dialog = node("request-dialog");
  dialog.showModal = () => {
    dialog.open = true;
    document.activeElement = node("goal-candidates");
  };
  dialog.close = () => { dialog.open = false; dialog.onclose(); };
  node("goal-list").querySelector = selector =>
    find(node("goal-list"), el => ["data-map-key","data-reading-key"].some(key =>
      selector === `[${key}="${el.getAttribute(key)}"]`));
  const button = () => find(node("goal-list"), el => el.className === "goal-finish");
  let triggerId;
  const open = (body = snapshot) => {
    api.renderSnapshot(body);
    const stack = find(node("goal-list"), el => el.className === "goal-cleanup");
    assert.equal(stack.children[0].textContent, "達成");
    assert.equal(stack.children[1], button());
    assert.equal(button().textContent, "片付け");
    assert.equal(button().type, "button");
    let prevented = false;
    triggerId = body.operator.shared_goals[0].display_ref;
    const panel=node("goal-list").querySelector(`[data-reading-key="goal:${triggerId}"]`);
    if (panel.hidden) {
      const match=n=>n.getAttribute("data-map-key")==="branch:"+triggerId;
      const outside=find(node("goal-unplaced"),n=>n.getAttribute("data-reading-key")?.startsWith("outside:") && find(n,match));
      outside.open=true;
      outside.ontoggle();
      find(outside,match).onclick();
      const records=find(node("goal-popup"),n=>n.getAttribute("data-map-key")==="goal-record:"+triggerId);
      records.isConnected=true;
      records.onclick();
    }
    assert.ok(!panel.hidden && !node("history-page").hidden);
    button().isConnected = true;
    button().onclick({preventDefault(){ prevented = true; }, stopPropagation(){}});
    assert.ok(prevented && dialog.open && node("request-choice").disabled);
    assert.equal(send.textContent, "関連ワーカーをクローズ");
    assert.equal(send.className, "");
    assert.match(node("request-help").textContent,/未完了/);
    const inputs = node("goal-candidates").children.map(label => label.children[0]);
    assert.equal(document.activeElement, inputs.find(input => !input.disabled) || node("request-cancel"));
    return inputs;
  };
  const send = node("request-send");
  const submit = () => node("request-form").onsubmit({preventDefault(){}});
  const cancel = () => {
    node("request-cancel").onclick();
    const list = node("goal-list");
    const trigger = list.querySelector(`[data-map-key="finish-goal:${triggerId}"]`);
    const panel = list.querySelector(`[data-reading-key="goal:${triggerId}"]`);
    assert.equal(document.activeElement,trigger || panel?.children[0] || node("history-title"));
  };
  const start = requests.length;
  const css = fs.readFileSync(process.argv[2].replace(/js$/, "css"), "utf8");
  assert.match(css, /#goal-list summary \{[^}]*flex-wrap: wrap/);
  assert.match(css, /#goal-list summary > \* \{[^}]*max-width: 100%/);
  assert.match(css, /#goal-candidates \{[^}]*overflow: auto/);
  assert.match(css, /#request-dialog \{[^}]*calc\(100% - 2rem\)/);
  Element.prototype.focus = function () { document.activeElement = this; };
  const popup=node("goal-popup");
  popup.showModal=()=>{popup.open=true;};
  popup.close=()=>{popup.open=false;};
  Element.prototype.scrollIntoView=function(){document.scrolled=this;};
  clock.history={replaceState(v){this.state=v;},pushState(v,_,hash){this.state=v;clock.location.hash=hash;}};
  if (process.argv[3] === "--finish-return") {
    const control=process.argv[4]==="--expect-body";
    const body=new Element("body");
    // A hidden ancestor suppresses focus, even when its child is in the DOM.
    Element.prototype.getClientRects=function(){
      const hidden = this.hidden || (this===node("board-title") && node("project-board").hidden)
        || (this===node("history-title") && node("history-page").hidden);
      return hidden ? [] : [1];
    };
    Element.prototype.focus=function(){if(this.getClientRects().length) document.activeElement=this;};
    dialog.close=()=>{dialog.open=false;document.activeElement=body;dialog.onclose();};
    const {mapped}=await import("./dashboard_goal_finish.mjs");
    const render=goals=>api.renderSnapshot({can_request:true,
      operator:mapped({ready:workers.slice(0,3),shared_goals:goals})});
    const other={...goal("other","met",[link(1)]),title:target.title};
    for (const kind of ["retained","replaced","lost-action","removed"]) {
      render([other,target]);
      clock.location.hash="#project-board";
      api.route();
      const get=(base,key)=>find(node(base),n=>n.getAttribute("data-map-key")===key);
      get("goal-maps","branch:A").onclick();
      const records=get("goal-popup","goal-record:A");
      records.isConnected=true;
      records.onclick();
      assert.ok(!popup.open && !node("history-page").hidden && node("project-board").hidden);
      const panel=()=>node("goal-list").querySelector('[data-reading-key="goal:A"]');
      assert.ok(panel().open && !panel().hidden);
      const original=get("goal-list","finish-goal:A");
      original.isConnected=true;
      original.onclick({preventDefault(){},stopPropagation(){}});
      assert.ok(dialog.open);
      if(kind!=="retained") {
        const updated={...target,title:"改訂",status:kind==="lost-action"?"unmet":"met"};
        render(kind==="removed"?[other]:[other,updated]);
        assert.notEqual(get("goal-list","finish-goal:A"),original);
      }
      node("request-cancel").onclick();
      const expected=kind==="removed" ? (control?body:node("history-title"))
        : kind==="lost-action" ? panel().children[0] : get("goal-list","finish-goal:A");
      assert.ok(document.activeElement===expected && !dialog.open);
      assert.equal(requests.length,start);
      console.log("Map → conditions → history → cancel",kind,
        expected===body?"BODY (hidden board title rejected)":expected===node("history-title")?"history-title":expected.tagName,"POST 0");
    }
    for (const archived of [false,true]) {
      const moved={...goal("Z","met",[]),archived,archive_ref:"d".repeat(64)};
      delete moved.finish_ref;
      api.renderSnapshot({can_request:true,operator:mapped({shared_goals:[moved]})});
      const list=node(archived?"archived-goals":"goal-list");
      assert.equal(find(list,n=>n.className==="goal-visibility").textContent,
        archived?"一覧に戻す":"履歴へ移す");
    }
    console.log("Worker-free fixture: move and restore controls retained");
    process.exit(0);
  }
  const missingGuard = structuredClone(snapshot);
  delete missingGuard.operator.shared_goals[0].finish_ref;
  api.renderSnapshot(missingGuard);
  assert.ok(!find(node("goal-list").children[0], el => el.className === "goal-finish"));
  const all = node("goal-select-all");
  const clear = node("goal-clear");
  const html = fs.readFileSync(process.argv[2].replace(/js$/, "html"), "utf8");
  assert.match(html, /<button type="button" id="goal-select-all"[^>]*>すべて選択<\/button>/);
  assert.match(html, /<button type="button" id="goal-clear"[^>]*>選択解除<\/button>/);
  assert.match(css, /#goal-selection \{[^}]*flex-wrap: wrap/);
  const filter = node("goal-exclude-shared");
  assert.match(html, /<button type="button" id="goal-exclude-shared"[^>]*>兼務を除いて選択<\/button>/);
  const checks = open();
  assert.equal(node("goal-selection").hidden, false);
  assert.ok(checks.every(check => check.type === "checkbox"));
  assert.equal(node("request-choice").value, "finish");
  assert.equal(node("request-send").disabled, false);
  api.state.snapshotRevision = ++api.state.pendingRevision;
  checks[0].onchange();
  await submit();
  assert.ok(send.disabled);
  api.state.completedRevision++;
  api.renderSnapshot(snapshot);
  assert.equal(send.disabled, false);
  assert.deepEqual(checks.map(c => [c.checked, c.disabled]),
    [[true,false],[false,false],[false,false],[false,true],[false,true]]);
  assert.deepEqual(node("goal-list").children.map(panel => Boolean(find(panel, el => el.className === "goal-finish"))),
    [true,false,false,false,true]);
  assert.match(text(node("goal-candidates")), /担当0.*条件1 実施.*条件2 検証.*担当1.*条件1 検証.*目標B（未達）.*担当2.*条件1 利用.*目標C（未確認）.*利用結果の確認待ち.*依頼中.*依頼不可/s);
  console.log("Roles, multi-condition dedup, overlap and disabled rows:", text(node("goal-candidates")).trim());
  function verifySelection(expected) {
    assert.deepEqual(checks.map(c => c.checked), expected);
    assert.deepEqual(checks.map(c => c.disabled), [false,false,false,true,true]);
    const size = expected.filter(Boolean).length;
    assert.ok(node("goal-count").textContent.includes("選択 " + size + "件"));
    assert.equal(send.disabled, !size);
    assert.equal(requests.length, start);
    console.log("Selection", expected, "submit disabled", send.disabled, "POST 0");
  }
  verifySelection([true,false,false,false,false]);
  all.onclick();
  verifySelection([true,true,true,false,false]);
  filter.onclick();
  verifySelection([true,false,false,false,false]);
  all.onclick();
  checks[1].checked = false;
  checks[1].onchange();
  verifySelection([true,false,true,false,false]);
  clear.onclick();
  verifySelection([false,false,false,false,false]);
  checks[0].checked = true;
  checks[0].onchange();
  verifySelection([true,false,false,false,false]);
  checks[0].checked = false;
  checks[0].onchange();
  assert.ok(send.disabled);
  await submit();
  cancel();
  await submit();
  const settled = {state:"completed",attempt_state:"completed",latest_cao_review_decision:"ok",
    closure_state:"awaiting-explicit-close",pending_supervisor_boundary:false,recovery_action:null};
  const cases = [
    {current_work_items:[{state:"active"}]},
    {current_work_items:[{state:"waiting_supervisor"}]},
    {current_work_items:[{state:"waiting_user",attempt_state:"input_required"}]},
    {current_work_items:undefined},
    {current_work_items:[{}]},
    {purpose_supervision_state:"pending"},
    {purpose_supervision_state:"waiting"},
    {purpose_supervision_state:"user_needed"},
    {purpose_supervision_state:null},
    {purpose_supervision_state:"paused"},
    {purpose_supervision_state:"assigned"},
    {purpose_supervision_state:"invalid"},
    {current_work_items:[{...settled,recovery_action:"system_reconciliation"}]},
    {current_work_items:[{...settled,pending_supervisor_boundary:true}]},
    {current_work_items:[{...settled,latest_cao_review_decision:"pending"}]},
    {current_work_items:[settled,{state:"active"}]},
    {attention_reason:"cao-action-required"},
  ];
  const mixed = structuredClone(snapshot);
  const extra = cases.map((fields,i)=>({...workers[i+5],...fields}));
  mixed.operator.ready.push(...extra);
  const finalIndex = cases.length + 5;
  mixed.operator.stopped_or_failed = [{...workers[finalIndex],
    attention_reason:"awaiting-explicit-close",current_work_items:[settled]}];
  mixed.operator.shared_goals[0].nodes.push(condition([...extra, settled].map((_,i)=>link(i+5))));
  const rows = open(mixed);
  const selectedRows = () => rows.flatMap((c,i)=>c.checked?[i]:[]);
  assert.equal(selectedRows().length,cases.length+2);
  const labels = node("goal-candidates").children.map(text);
  assert.match(labels[5], /作業中や判断待ち/);
  assert.match(labels[8], /情報不足/);
  assert.ok(labels.slice(5).every(label => !label.includes("兼務")));
  assert.ok(!labels.at(-1).includes("対象外"));
  for (const action of [clear,all,filter]) {
    action.onclick();
    filter.onclick();
    assert.deepEqual(selectedRows(),[0,finalIndex]);
    assert.match(node("goal-count").textContent,/選択 2件/);
    assert.ok(!send.disabled && requests.length === start);
  }
  console.log("Preset after clear/all/repeat: only idle and reviewed close-only", selectedRows(),
    "omitted work or unknown",cases.length,"POST 0");
  rows[0].checked = false;
  rows[0].onchange();
  assert.deepEqual(selectedRows(),[finalIndex]);
  cancel();
  for (const category of ["working","user_confirmation","cao_processing","stopped_or_failed","inactive_workers"]) {
    const grouped = structuredClone(snapshot);
    grouped.operator[category] = [grouped.operator.ready.shift()];
    const inputs = open(grouped);
    all.onclick();
    filter.onclick();
    assert.ok(inputs.every(c => !c.checked) && send.disabled);
    assert.equal(requests.length,start);
    cancel();
  }
  console.log("Empty work list in five non-ready categories: selected 0, POST 0");
  const noSafe = structuredClone(snapshot);
  noSafe.operator.ready[0].current_work_items = [{state:"active"}];
  open(noSafe);
  all.onclick();
  filter.onclick();
  assert.ok(send.disabled);
  assert.match(node("goal-count").textContent,/選択 0件/);
  await submit();
  cancel();
  for (const change of [
    s => s.operator.ready[0].current_work_items = [{state:"active"}],
    s => s.operator.ready[0].purpose_supervision_state = "pending",
    s => s.operator.ready[0].card_ref = "changed",
    s => s.operator.ready[0].request_status = "pending",
    s => s.operator.shared_goals[0].status = "unmet",
    s => s.operator.shared_goals[1].nodes[0].links.push(link(0)),
    s => s.operator.shared_goals = [],
    s => s.can_request = false,
  ]) {
    open();
    all.onclick();
    filter.onclick();
    const next = structuredClone(snapshot);
    change(next);
    api.renderSnapshot(next);
    assert.ok(all.disabled && clear.disabled && filter.disabled);
    assert.ok(send.disabled);
    await submit();
    cancel();
  }
  assert.ok(!button());
  for (const n of [0,51]) {
    const list = open({can_request:true,operator:{ready:workers,
      shared_goals:[goal("F","met",workers.slice(0,n).map((_,i) => link(i)))]}});
    assert.equal(list.length,n);
    assert.equal(all.disabled, !n);
    assert.equal(filter.disabled, !n);
    assert.equal(clear.disabled, !n);
    if (n) {
      clear.onclick();
      assert.ok(list.every(c => !c.checked) && send.disabled);
      all.onclick();
      assert.ok(list.every(c => c.checked));
    }
    assert.ok(send.disabled);
    console.log(node("goal-count").textContent);
    await submit();
    if (n) {
      list[0].checked = false;
      list[0].onchange();
      assert.equal(send.disabled,false);
    }
    cancel();
  }
  const leadingDisabled = structuredClone(snapshot);
  leadingDisabled.operator.ready[0].request_status = "pending";
  const remaining = open(leadingDisabled);
  assert.equal(document.activeElement, remaining[1]);
  assert.equal(remaining[1].checked, false);
  cancel();
  const unavailable = structuredClone(snapshot);
  unavailable.operator.shared_goals[0].nodes = [condition([link(3),link(4)])];
  assert.ok(open(unavailable).every(check => check.disabled));
  assert.ok(all.disabled && clear.disabled && filter.disabled);
  assert.match(node("goal-count").textContent, /依頼できる担当はいません/);
  await submit();
  cancel();
  console.log("Mock initial focus: first eligible, skip pending, cancel when empty or unavailable.");
  console.log("CSS wrapping, bounded dialog, native checkboxes, mock focus return, all unavailable passed.");
  assert.equal(requests.length,start);
  api.renderSnapshot(snapshot);
  const normal = find(node("ready"), el => el.type === "checkbox");
  normal.checked = true;
  normal.onchange();
  const chosen = open(live);
  assert.equal(chosen.length,3);
  clear.onclick();
  assert.ok(send.disabled);
  all.onclick();
  assert.ok(chosen.every(c => c.checked));
  assert.equal(requests.length,start);
  if (preset) {
    filter.onclick();
    assert.deepEqual(chosen.map(c=>c.checked),[false,true,true]);
    assert.equal(requests.length,start);
    console.log("Live anonymous preset excluded overlapping first card, selected second and third, POST 0");
  } else {
    chosen[0].checked = false;
    chosen[0].onchange();
  }
  api.renderSnapshot(live);
  assert.equal(send.disabled,false);
  assert.match(node("goal-count").textContent,/選択 2件/);
  const sent = submit();
  await submit();
  assert.equal(requests.length,start+1);
  const request = requests[start];
  assert.equal(request.url,"/dashboard/api/requests");
  assert.equal(request.method,"POST");
  const payload = JSON.parse(request.body);
  assert.deepEqual(payload,{action:"finish", cards:refs.slice(1), comment:"",
    goal_finish_ref:live.operator.shared_goals[0].finish_ref});
  request.resolve({status:stale ? 409 : 202});
  await sent;
  if (stale) {
    assert.match(node("request-result").textContent,/記録されませんでした.*再確認/);
    assert.equal(requests.filter(r => r.url === request.url).length, 1);
    assert.equal(requests.at(-1).url, "/dashboard/api/snapshot");
    console.log("Mock 409 prompts reconfirmation and requests a snapshot without replay.");
  }
  assert.match(node("request-batch").textContent,/1件/);
  node("request-batch").onclick();
  assert.equal(node("request-choice").disabled,false);
  assert.equal(node("request-names").textContent,live.operator.ready.find(w => w.card_ref === refs[0]).worker_label);
  assert.ok(node("goal-candidates").hidden && node("goal-selection").hidden);
  console.log("No POST on cancel, empty, overflow or eight stale cases. Double submit: one finish POST.");
  console.log(JSON.stringify(payload));
}
