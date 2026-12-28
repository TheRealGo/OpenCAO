import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";

class Element {
  constructor(tag = "div") {
    this.tagName = tag;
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
  "globalThis.testAPI = { state, appendWork, workerCard, renderSnapshot, selectHistoryWork, loadWorkIndex, renderWorkIndex, fetchWithDeadline }; })();", sandbox);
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
assert.match(text(purposeCard, true), /大目的.*Keep edits.*到達状態.*達成条件.*1 \/ 3 達成.*未達.*Offline edits.*達成.*Deletion.*未確認.*Notifications.*残課題と次の判断.*Investigate the gap/s);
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

sandbox.Option = class { constructor(label, value) { this.label = label; this.value = value; } };
const card = { worker_label:"Sample", card_ref:"a".repeat(64), current_work_items:[] };
const draw = (group, item) => api.renderSnapshot({can_request:true, operator:{[group]:[item]}});
const node = id => document.getElementById(id);
function checkGroups(populated = "") {
  for (const id of ["cao-processing", "user-confirmation", "stopped-or-failed", "working", "ready"]) {
    const hasCard = id === populated;
    assert.equal(node(id + "-link").hidden, false, id);
    assert.equal(node(id + "-count").textContent, hasCard ? "1" : "0", id);
    assert.equal(node(id + "-section").hidden, !hasCard, id);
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
const waitButton = find(node("working"), el => el.className === "request-wait");
assert.equal(waitButton.textContent, "待機");
assert.equal(waitButton.getAttribute("aria-label"), "Sample 待機");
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
find(readyCard, el => el.className === "request-finish").onclick();
assert.equal(node("request-send").textContent, "クローズを依頼");
assert.equal(node("request-send").className, "finish");
assert.match(node("request-help").textContent, /未完了/);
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
  assert.equal(node(target + "-section").hidden, true);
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
  find(last, el => el.className === "request-" + action).onclick();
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

if (process.argv[3] === "--projects") {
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
  const goals = () => node("goal-list").children;
  const open = el => { el.open = true; el.ontoggle(); };
  const go = el => {
    el.onclick();
    assert.equal(document.activeElement, document.scrolled);
    return document.activeElement;
  };
  api.renderSnapshot({operator:view});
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
  assert.match(text(goal, true), /関係図を開く/);
  open(goal);
  const boxes = goal.children.filter(c => c.className === "map-node");
  const saved = view.shared_goals[0];
  const statuses = {met:"達成", unmet:"未達", unverified:"未確認"};
  assert.equal(goal.children[0].children[1].textContent, saved.title);
  assert.equal(goal.children[0].children[2].textContent, statuses[saved.status]);
  assert.equal(go(goal.children[1]), boxes[saved.root - 1]);
  assert.equal(boxes.length, 8);
  boxes.forEach((box, i) => {
    const record = saved.nodes[i];
    assert.ok(text(box, true).includes(record.title));
    assert.equal(box.children[1].textContent, statuses[record.status]);
    assert.deepEqual(box.children[2].children.map(go), record.inputs.map(n => boxes[n - 1]));
    if (i) assert.match(text(box, true), /未割当/);
  });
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
  compareDiagram(goal, saved, 320);
  const graph = compareDiagram(goal, saved, 1024);
  assert.match(text(graph[2]), /いずれか/);
  assert.match(text(graph[saved.root - 1]), /すべて.*最終条件/s);
  graph.forEach((button, i) => {
    assert.equal(button.tagName, "button");
    assert.equal(button.type, "button");
    assert.equal(button.children[2].textContent, statuses[saved.nodes[i].status]);
  });
  assert.equal(go(boxes[0].children.at(-2)), current);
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

  const mixed = structuredClone(view);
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
  assert.equal(go(find(mixedBoxes[1], el => el.textContent.startsWith("利用 →"))), node("ready").children[1]);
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

if (process.argv[3] === "--goal-finish") {
  const {refs, live, stale, preset} = JSON.parse(fs.readFileSync(0, "utf8"));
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
    assert.equal(document.activeElement,trigger || panel?.children[0] || node("current-workers-title"));
  };
  const start = requests.length;
  const css = fs.readFileSync(process.argv[2].replace(/js$/, "css"), "utf8");
  assert.match(css, /#goal-list summary \{[^}]*flex-wrap: wrap/);
  assert.match(css, /#goal-list summary > \* \{[^}]*max-width: 100%/);
  assert.match(css, /#goal-candidates \{[^}]*overflow: auto/);
  assert.match(css, /#request-dialog \{[^}]*calc\(100% - 2rem\)/);
  Element.prototype.focus = function () { document.activeElement = this; };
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
