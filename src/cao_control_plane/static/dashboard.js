(() => {
  "use strict";

  const state = {
    cursor: "",
    source: null,
    history: [],
    updateQueue: Promise.resolve(),
    lastEventId: "",
    snapshotDigest: "",
    pendingRevision: 0,
    snapshotRevision: 0,
    refreshQueued: false,
    historyStarted: false,
    completedRevision: 0,
    retryTimer: null,
    retryDelayMs: 250,
    reconnectAfterRefresh: false,
    expanded: new Set(),
    readerItems: [],
    readerEntries: [],
    readerSelection: "",
    readerBefore: "",
    readerNext: "",
    readerLoaded: false,
    readerCursor: "",
    readerRequest: 0,
    readerLoading: false,
  };
  const REQUEST_DEADLINE_MS = 10000;
  // Default edge connect + snapshot read budgets, with one second for delivery.
  const SNAPSHOT_DEADLINE_MS = 21000;
  const HISTORY_REQUEST_DEADLINE_MS = 30000;
  const byId = (id) => document.getElementById(id);
  const text = (value, fallback = "未取得") => (
    typeof value === "string" || typeof value === "number" ? String(value) : fallback
  );
  const setConnection = (message, warning = false) => {
    const node = byId("connection");
    setText(node, message);
    const style = warning ? "warning" : (message === "接続済み" ? "connected" : "");
    if (node.className !== style) node.className = style;
  };
  const show = (id) => { if (byId(id).hidden) byId(id).hidden = false; };
  const hide = (id) => { if (!byId(id).hidden) byId(id).hidden = true; };
  function setText(node, value) {
    if (node.textContent !== value) node.textContent = value;
  }

  async function fetchWithDeadline(resource, options, deadlineMs = REQUEST_DEADLINE_MS, readJson = false) {
    const controller = new AbortController();
    const deadline = window.setTimeout(() => controller.abort(), deadlineMs);
    try {
      const response = await fetch(resource, { ...(options || {}), signal: controller.signal });
      if (readJson && response.ok) return {ok: true, body: await response.json()};
      return response;
    } finally {
      window.clearTimeout(deadline);
    }
  }

  function localTimestamp(value) {
    if (typeof value !== "string" || !value) return null;
    const instant = new Date(value);
    if (Number.isNaN(instant.getTime())) return null;
    try {
      return new Intl.DateTimeFormat(undefined, {
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        timeZoneName: "short",
      }).format(instant);
    } catch (_) {
      return null;
    }
  }

  function appendDefinition(container, label, value) {
    const term = document.createElement("dt");
    const description = document.createElement("dd");
    term.patchKey = label;
    description.patchKey = label;
    term.textContent = label;
    description.textContent = text(value);
    container.append(term, description);
  }

  const attentionReasonLabel = (value) => ({
    "user-action-required": "依頼者の対応が必要",
    "cao-action-required": "CAOの対応が必要",
    "cao-processing": "CAOが自動処理中",
    "cao-connection-required": "CAOの接続更新待ち",
    "external-action-required": "外部対応待ち",
    "progress-at-risk": "進捗に注意が必要",
    "awaiting-explicit-close": "完了確認・終了処理待ち",
    "system-reconciliation": "システム整合化待ち",
    "runner-failed": "Workerの実行が失敗",
    "runner-missing": "Workerの実行環境が見つからない",
    "runner-stopped": "Workerが停止中",
  }[value] || null);

  const reportKindLabel = (value) => ({
    progress: "進捗報告",
    question: "質問",
    blocker: "停止要因",
    artifact: "成果物報告",
    completion_claim: "完了申告",
    worker_output: "回答を自動回収（未検証）",
  }[value] || null);

  const statusRequestLabel = (value) => ({
    pending: "回答待ち",
    overdue: "回答期限超過",
    responded: "回答済み",
  }[value] || null);

  const completionContractLabel = (value) => ({
    completion_required: "成果物の引き渡しが必要",
    no_artifact_expected: "成果物なしで完了可能",
    legacy_unclassified: "旧形式（引き渡し条件未分類）",
  }[value] || null);

  const deliveryStateLabel = (value) => ({
    pending: "完了申告待ち",
    not_required: "成果物の引き渡し不要",
    legacy_unclassified: "旧形式（引き渡し状態未分類）",
    ready: "成果物を確認可能",
    delivery_missing: "成果物が未引き渡し",
  }[value] || null);

  const recoveryActionLabel = (value) => ({
    dispose_continue_or_correct: "同じWorkerで再開可能",
    reconcile_continue_same_thread: "同じWorkerで安全に照合・継続可能",
    system_reconciliation: "システム整合化が必要",
  }[value] || null);

  const recoveryNotificationLabel = (value) => ({
    queued: "未確認",
    leased: "確認処理中",
    dispatched: "確認結果が未確定",
    delivered: "受信済み",
    acknowledged: "確認済み",
    handled: "処理済み",
    dead: "通知配信終了",
  }[value] || null);

  const caoSupervisionLabel = (value) => ({
    scheduled: "CAO自動処理を予約済み",
    active: "CAO処理中",
    unscheduled: "自動処理が未起動（異常）",
    connection_required: "CAOの接続更新待ち",
  }[value] || null);

  function reportMeta(item) {
    const values = [reportKindLabel(item.latest_report_kind), localTimestamp(item.latest_reported_at)]
      .filter((value) => typeof value === "string" && value);
    return values.length ? values.join(" · ") : null;
  }

  function disclosure(key, label, className = "") {
    const details = document.createElement("details");
    details.className = className;
    details.setAttribute("data-reading-key", key);
    details.open = state.expanded.has(key);
    details.ontoggle = () => {
      if (details.open) state.expanded.add(key);
      else state.expanded.delete(key);
    };
    const summary = document.createElement("summary");
    summary.textContent = label;
    details.append(summary);
    return details;
  }

  function appendReadable(container, label, value, key, meta = null) {
    if (typeof value !== "string" || !value.trim()) return;
    const body = document.createElement("div");
    body.className = "reading-text";
    body.textContent = value;
    const block = document.createElement("section");
    block.patchKey = key;
    block.className = "reading-block";
    const compact = container.className === "worker-details" || container.className === "work-summary compact";
    if (value.length > (compact ? 130 : 500) || value.split("\n").length > (compact ? 3 : 8)) {
      const details = disclosure(key, label, "reading-disclosure");
      const summary = details.children[0];
      const preview = document.createElement("span");
      preview.className = "closed-preview";
      preview.textContent = value.slice(0, compact ? 76 : 180) + "…";
      const expand = document.createElement("span");
      expand.className = "expand-label";
      expand.textContent = `全文を表示 · ${value.length.toLocaleString()}文字`;
      const collapse = document.createElement("span");
      collapse.className = "collapse-label";
      collapse.textContent = "折りたたむ";
      summary.append(preview, expand, collapse);
      details.append(body);
      block.append(details);
    } else {
      const heading = document.createElement("p");
      heading.className = "reading-label";
      heading.textContent = label;
      block.append(heading, body);
    }
    if (meta) {
      const information = document.createElement("p");
      information.className = "reading-meta";
      information.textContent = meta;
      block.append(information);
    }
    container.append(block);
  }

  function appendKnown(container, label, value) {
    if (value === null || value === undefined || value === "") return;
    appendDefinition(container, label, value);
  }

  function actionLabel(item) {
    if (item.state === "suspended") return "中断中";
    if (item.state === "canceled") return "終了済み · 記録を保持";
    if (item.state === "failed") return "失敗した作業の記録";
    if (item.cao_supervision_state === "connection_required") return "CAOの接続更新待ち";
    if (item.cao_supervision_state === "active") return "CAOが確認・判断中";
    if (item.cao_supervision_state === "scheduled") return "CAOの自動処理待ち";
    return { user: "あなたの回答・判断が必要", cao: "CAOの確認・判断が必要",
      external: "外部の対応待ち", worker: "Workerが作業中" }[item.attention_owner] || null;
  }

  function appendWork(container, item, { completed = false, historyLink = true } = {}) {
    const work = document.createElement("section");
    const heading = document.createElement("h5");
    const key = item.history_reference || item.display_label || item.work_title;
    work.patchKey = key;
    work.className = container.className === "worker-details" ? "work-summary compact" : "work-summary";
    heading.textContent = text(item.work_title, text(item.display_label, "現在の作業"));
    work.append(heading);
    const status = document.createElement("p");
    status.className = completed ? "work-status complete" : "work-status";
    status.textContent = completed
      ? ["CAOレビュー済み", localTimestamp(item.completed_at)].filter(Boolean).join(" · ")
      : (actionLabel(item) || "作業の記録");
    work.append(status);
    if (item.purpose_text) {
      appendReadable(work, "指示時の業務目的", item.purpose_text, `${key}:purpose`);
    }
    appendReadable(work, "今回の指示", item.instruction_text || item.instruction_summary
      || item.objective_text || item.objective_summary, `${key}:instruction`);
    appendReadable(work, "最新のWorker報告", item.latest_report_text || item.latest_report_summary,
      `${key}:report`, reportMeta(item));
    if (!item.latest_report_text && !item.latest_report_summary && item.latest_reported_at) {
      const meta = document.createElement("p");
      meta.className = "reading-meta";
      meta.textContent = reportMeta(item);
      work.append(meta);
    }
    const current = document.createElement("dl");
    current.className = "work-facts";
    if (!completed) {
      if (item.progress_stage && !["completed", "working", "active"].includes(item.progress_stage)) {
        appendKnown(current, "進捗", item.progress_stage);
      }
      if (historyLink) appendKnown(current, "次の予定", item.next_boundary_summary?.trim() || "登録なし");
      if (item.supervision_pause) {
        appendKnown(current, "中断の理由", item.supervision_pause.reason);
        appendKnown(current, "再開の条件", item.supervision_pause.resume_condition);
      }
      if (item.requester_escalation) {
        appendKnown(current, "指示者への相談", item.requester_escalation.decision);
        appendKnown(current, "進められない理由", item.requester_escalation.reason);
        appendKnown(current, "続行に必要なこと", item.requester_escalation.resume_condition);
        appendKnown(current, "相談通知の配送", recoveryNotificationLabel(item.requester_escalation.notification_state));
      }
      if (item.system_recovery) {
        const reportedHold = ["none", "input_correlation"].includes(item.system_recovery.watch_kind);
        appendKnown(current, reportedHold ? "待機中の担当" : "復旧担当", "CAO（利用者の判断は不要）");
        appendKnown(current, reportedHold ? "待機の理由" : "復旧を待っている理由", item.system_recovery.reason);
        appendKnown(current, reportedHold ? "再開条件" : "復旧の条件", item.system_recovery.resume_condition);
      }
    }
    if (["ready", "delivery_missing"].includes(item.delivery_state)) {
      appendKnown(current, "成果物", deliveryStateLabel(item.delivery_state));
    }
    if (current.children.length) work.append(current);
    // Recovery is an observed exceptional state, never a standing suggestion.
    if (!completed && item.recovery_action) {
      const recovery = document.createElement("p");
      recovery.className = "recovery-notice";
      recovery.textContent = recoveryActionLabel(item.recovery_action) || "";
      work.append(recovery);
    }
    const technical = disclosure(`${key}:technical`, "記録・診断の詳細", "worker-technical");
    const facts = document.createElement("dl");
    [
      ["作業状態", item.state], ["実行状態", item.attempt_state],
      ["進行評価", item.trajectory], ["CAOレビュー", item.latest_cao_review_decision],
      ["依頼者の受理記録", item.requester_decision], ["終了処理", item.closure_state],
      ["成果物の条件", completionContractLabel(item.completion_contract)],
      ["最終Worker活動", localTimestamp(item.last_worker_activity_at)],
      ["Runtime生存信号", localTimestamp(item.runtime_heartbeat_at)],
      ["成果物更新", localTimestamp(item.last_artifact_at)],
    ].forEach(([label, value]) => appendKnown(facts, label, value));
    if (!completed && item.status_request_state) {
      appendKnown(facts, "システムの状況照会", statusRequestLabel(item.status_request_state));
      appendKnown(facts, "停滞検出の基準時刻", localTimestamp(item.status_response_due_at));
      appendKnown(facts, "状況照会への回答", localTimestamp(item.status_responded_at));
    }
    if (!completed && item.recovery_action) {
      appendKnown(facts, "復旧待ち開始", localTimestamp(item.recovery_waiting_since));
      appendKnown(facts, "復旧通知の配送", recoveryNotificationLabel(item.recovery_notification_state));
    }
    if (!completed && item.cao_supervision_state) {
      appendKnown(facts, "CAO自動処理", caoSupervisionLabel(item.cao_supervision_state));
    }
    const closure = item.closure_summary || {};
    if (closure.unresolved_deliveries > 0) appendKnown(facts, "未解決の配送", closure.unresolved_deliveries);
    if (closure.unresolved_effects > 0) appendKnown(facts, "未解決の外部効果", closure.unresolved_effects);
    technical.append(facts);
    work.append(technical);
    if (historyLink && item.history_reference) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "text-button";
      button.textContent = "指示・報告・レビューの履歴";
      button.setAttribute("data-map-key", "history:" + item.history_reference);
      button.onclick = () => {
        openWork(item.history_reference);
        byId("work-reader").scrollIntoView({ block: "start", behavior: "smooth" });
      };
      work.append(button);
    }
    container.append(work);
  }

  const isComplete = item => item.purpose_supervision_state === "achieved"
    && /^[a-f0-9]{64}$/.test(item.completed_source) && !item.purpose_resume_at && item.current_work_items?.length === 0;
  const closing = new Set();
  const selected = new Set();
  const actions = {start:"着手", wait:"待機", finish:"クローズ",
    high:"優先度を上げる", normal:"通常優先度", low:"優先度を下げる", comment:"コメント"};
  let dragging = null;
  let submitting = false;
  let available = new Map();
  const currentTarget = card => {
    const live = available.get(card.card_ref);
    return live && live.display_ref === card.display_ref && live.worker_label === card.worker_label
      && live.completion_ref === card.completion_ref && live.completed_source === card.completed_source;
  };

  const goalRole = {produce:"実施", verify:"検証", use:"利用"};
  const goalVerdict = {met:"達成", unmet:"未達", unverified:"未確認", verify_outcome:"利用結果の確認待ち"};
  const requestLimit = 50; // CardRequest.cards
  let goalReview = null;
  // A response and its snapshot can arrive in either order.
  const goalRequests = new Map();
  let lastFinish = [];
  const finishLabels = {
    sending:"送信中", accepted:"受付済み・処理待ち", pending:"依頼中",
    handled:"クローズ依頼をCAO処理済み（終了未確認）",
    unknown:"受付未確認", unconfirmed:"配送未確認", unavailable:"依頼不可"
  };
  function finishStatus(ref, item) {
    const local = goalRequests.get(ref);
    if (item?.request_status === "pending") return "pending";
    if (item?.card_action === "finish" || (local && !item?.card_action)) {
      if (item?.request_status === "handled") return "handled";
      if (item?.request_status === "unconfirmed") return "unconfirmed";
    }
    return local || (!item?.card_ref ? "unavailable" : "");
  }

  // Work has no goal membership in the public snapshot. Only goal links prove overlap.
  function remainingWorkReason(person) {
    const item = person?.item;
    const unknown = "作業状況の情報不足";
    const unresolved = "作業中や判断待ちの可能性あり";
    const work = item?.current_work_items;
    if (!Array.isArray(work) || item.purpose_status === "invalid") return unknown;
    const purpose = item.purpose_supervision_state;
    if (["pending", "waiting", "user_needed", "assigned", "paused"].includes(purpose)) return unresolved;
    if (!["none", "achieved", "stopped", "superseded"].includes(purpose)) return unknown;
    // Settled results normally leave current_work_items. A close marker alone is insufficient.
    for (const task of work) {
      if (!task?.state) return unknown;
      if (task.state !== "completed" && task.state !== "waiting_user") return unresolved;
      if (task.attempt_state !== "completed" || task.latest_cao_review_decision !== "ok" ||
          task.pending_supervisor_boundary !== false || task.recovery_action !== null ||
          task.requester_decision === "rejected") return unresolved;
    }
    if (["working", "user_confirmation", "cao_processing"].includes(person.category)) return unresolved;
    if (item.attention_reason && item.attention_reason !== "awaiting-explicit-close") return unresolved;
    if (item.attention_reason === "awaiting-explicit-close") {
      return work.length && ["ready", "stopped_or_failed"].includes(person.category) ? "" : unknown;
    }
    return person.category === "ready" ? "" : unknown;
  }

  function finishCandidates(goal, goals, people) {
    const members = new Map();
    goal.nodes.forEach((node, index) => {
      for (const {worker, role} of node.links) {
        if (!members.has(worker)) members.set(worker, []);
        members.get(worker).push("条件" + (index + 1) + " " + goalRole[role]);
      }
    });
    const others = new Map();
    for (const other of goals) {
      if (other.status === "met") continue;
      const related = new Set(other.nodes.flatMap(n => n.links.map(link => link.worker)));
      for (const ref of related) {
        if (!members.has(ref)) continue;
        if (!others.has(ref)) others.set(ref, []);
        others.get(ref).push([other.display_ref, other.title, other.status]);
      }
    }
    return [...members].map(([ref, roles]) => {
      const person = people.get(ref);
      const item = person?.item;
      return {display_ref:ref, roles, worker_label:item?.worker_label || "担当不明", card_ref:item?.card_ref,
        project:item?.project_label,
        blocked:finishStatus(ref, item),
        others:others.get(ref) || [], workReason:remainingWorkReason(person)};
    });
  }

  function prepareGoalSelection(goal, cards) {
    const list = byId("goal-candidates");
    const count = byId("goal-count");
    const send = byId("request-send");
    const recheck = byId("goal-recheck");
    let stale = "";
    const removed = [];
    let rows = new Map();
    let checks = [];
    function makeRow(card, checked) {
      const label = document.createElement("label");
      const check = document.createElement("input");
      check.type = "checkbox";
      check.disabled = Boolean(card.blocked);
      check.checked = !check.disabled && checked;
      check.onchange = selection;
      const name = card.worker_label + (card.project ? " · " + card.project : "");
      const detail = purposePart("span", "", name);
      detail.append(purposePart("small", "goal-roles", card.roles.join(" ／ ")));
      if (check.disabled) detail.append(purposePart("small", "", finishLabels[card.blocked]));
      for (const [, title, status] of card.others) {
        detail.append(purposePart("small", "", "兼務 · " + title + "（" + goalVerdict[status] + "）"));
      }
      if (!check.disabled && card.workReason) {
        detail.append(purposePart("small", "goal-roles", "絞り込み対象外 · " + card.workReason));
      }
      label.append(check, detail);
      return {card, label, check};
    }
    const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
    function render(initial = false) {
      const next = new Map();
      for (const card of cards) {
        const old = rows.get(card.display_ref);
        const unchanged = old && same(card, old.card);
        const row = unchanged ? old : makeRow(card, initial && !card.others.length);
        row.check.disabled = Boolean(card.blocked);
        next.set(card.display_ref, row);
      }
      rows = next;
      checks = Array.from(rows.values(), row => row.check);
      place(list, Array.from(rows.values(), row => row.label));
    }
    render(true);
    const all = byId("goal-select-all");
    const clear = byId("goal-clear");
    const excludeShared = byId("goal-exclude-shared");
    function setChecks(include) {
      checks.forEach((check, i) => {
        if (!check.disabled) check.checked = include(cards[i]);
      });
      selection();
    }
    all.onclick = () => setChecks(() => true);
    excludeShared.onclick = () => setChecks(card => !card.others.length && !card.workReason);
    clear.onclick = () => setChecks(() => false);
    let restoreSendFocus = false;
    function selection() {
      const chosen = cards.filter((card, i) => checks[i].checked && !card.blocked);
      const size = chosen.length;
      const unavailable = checks.every(check => check.disabled);
      all.disabled = excludeShared.disabled = clear.disabled = unavailable;
      const updating = state.snapshotRevision > state.completedRevision;
      recheck.disabled = updating || submitting;
      const reason = stale || (submitting ? "先の依頼を送信中です。"
        : updating ? "更新中です。完了後に再確認してください。"
        : !cards.length ? "関連ワーカーはいません。"
        : unavailable ? "依頼できる担当はいません。"
        : !size ? "担当を選択してください。"
        : size > requestLimit ? "一度に50件までです。選択を減らしてください。" : "");
      const eligible = checks.filter(check => !check.disabled).length;
      const requests = cards.filter(card => ["sending", "accepted", "pending"].includes(card.blocked)).length;
      const handled = cards.filter(card => card.blocked === "handled").length;
      const shared = cards.filter(card => card.others.length).length;
      const prior = lastFinish.filter(card => !rows.has(card.display_ref)).map(card => {
        const item = goalContext.people.get(card.display_ref)?.item;
        const status = item ? finishLabels[finishStatus(card.display_ref, item)] : "一覧外";
        return card.worker_label + "（" + (status || "状態未確認") + "）";
      });
      const gone = removed.length ? "一覧から外れました：" + removed.join("、") + "。" : "";
      setText(count, `関連 ${cards.length}件 · 選択可能 ${eligible}件 · 選択 ${size}件　` +
        `依頼中 ${requests}件 · CAO処理済み ${handled}件 · 未完了の兼務 ${shared}件　` +
        gone + reason + (prior.length ? "　先の依頼：" + prior.join("、") : ""));
      if (updating && document.activeElement === send) restoreSendFocus = true;
      send.disabled = Boolean(reason);
      if (!updating && restoreSendFocus) {
        restoreSendFocus = false;
        // A disabled button may lose focus. Never override the user's next focus.
        if (!reason && document.activeElement === document.body && byId("request-dialog").open) {
          send.focus({preventScroll:true});
        }
      }
      return reason ? [] : chosen;
    }
    // Only an already locked request may progress or drop out without a new review.
    // Strip exactly those departed links, never a changed role, warning or chosen card.
    function revalidate(goals, people, canRequest, explicit = false) {
      const current = goals.find(g => g.display_ref === goal.display_ref);
      const valid = canRequest && current?.status === "met" && /^[a-f0-9]{64}$/.test(current.finish_ref);
      recheck.hidden = !valid;
      if (!valid) {
        stale = !canRequest ? "依頼権限がありません。" : "達成済みのゴールを確認できません。";
      } else {
        const latest = finishCandidates(current, goals, people);
        const ids = new Set(latest.map(card => card.display_ref));
        const departed = cards.filter(card => !ids.has(card.display_ref));
        const locked = card => card.blocked && card.blocked !== "unavailable";
        const expected = departed.length ? {...goal, finish_ref:current.finish_ref, archive_ref:current.archive_ref,
          nodes:goal.nodes.map(node => ({...node, links:node.links.filter(link => ids.has(link.worker))}))} : goal;
        const archived = departed.every(card => locked(card) && !people.has(card.display_ref));
        const safe = same(expected, current) && archived && latest.every(card => {
          const old = rows.get(card.display_ref)?.card;
          return old && (same(old, card) || (locked(old) && locked(card) &&
            same({...old, blocked:card.blocked, card_ref:card.card_ref}, card)));
        });
        if (explicit || (!stale && safe)) {
          removed.push(...departed.map(card => card.worker_label));
          goal = current;
          cards = latest;
          byId("request-names").textContent = goal.title;
          render();
          stale = "";
          recheck.hidden = true;
        } else {
          stale = "対象が変わりました。最新の対象を再確認してください。";
        }
      }
      if (stale) for (const check of checks) check.disabled = true;
      selection();
    }
    recheck.hidden = true;
    recheck.onclick = () => {
      if (!stale || recheck.disabled || !state.canRequest) return;
      revalidate(goalContext.goals, goalContext.people, state.canRequest, true);
      (checks.find(check => !check.disabled) || byId("request-cancel")).focus();
    };
    selection();
    return {selection, revalidate, finishRef: () => goal.finish_ref, firstEnabled: checks.find(check => !check.disabled)};
  }

  function requestDialog(cards, action, goal = null, fixed = false) {
    const close = !goal && action === "finish";
    if (close && (cards.length !== 1 || !isComplete(cards[0]) || !cards[0].completion_ref ||
        closing.has(cards[0].card_ref) || cards[0].card_action === "finish")) return;
    if ((!cards.length && !goal) || (submitting && !goal && !close) || !state.canRequest) return;
    if (!goal && !cards.every(currentTarget)) return;
    byId("goal-candidates").replaceChildren();
    byId("goal-selection").hidden = !goal;
    byId("goal-candidates").hidden = byId("goal-count").hidden = !goal;
    byId("request-send").disabled = false;
    const dialog = byId("request-dialog");
    const choice = byId("request-choice");
    choice.replaceChildren(...Object.entries(actions).filter(([key]) => key !== "finish" || goal || close).map(([key, label]) => new Option(label, key)));
    choice.value = action;
    choice.disabled = Boolean(goal || fixed || close);
    const note = byId("request-note");
    note.value = "";
    byId("request-title").textContent = cards.length > 1 ? `CAOへの一括依頼（${cards.length}件）` : "CAOへの依頼";
    byId("request-names").textContent = cards.map(c =>
      close ? [c.project_label || "未分類", c.worker_label, c.purpose_card?.purpose || c.purpose_text].filter(Boolean).join(" · ")
            : c.worker_label).join("、");
    choice.onchange = () => {
      note.required = choice.value === "comment";
      note.oninput = () => note.setCustomValidity(
        note.required && note.value && !note.value.trim() ? "コメントを入力してください。" : ""
      );
      note.oninput();
      byId("request-required").textContent = note.required ? "必須" : "任意";
      const finish = choice.value === "finish";
      const send = byId("request-send");
      send.className = finish && !goal ? "finish" : "";
      send.textContent = goal ? "関連ワーカーをクローズ" : finish ? "クローズを依頼" : "CAOへ送信";
      note.placeholder = note.required ? "CAOに伝える内容を入力" : "補足や希望を入力";
      byId("request-help").textContent = ({
        wait:"実行は続きます。次の報告を受けたCAOが後続の指示を控えます。",
        finish:close ? "目的達成と残作業がないことを確認した担当です。CAOにクローズを依頼します。終了が確認されるまで表示し、履歴を残します。" : "CAOにこの担当の終了を依頼します。未完了の作業も終了対象です。履歴は残ります。",
        start:"中断している場合は、CAOに再開を依頼します。",
        comment:"選んだWorkerについて、CAOにコメントを送ります。",
        high:"この担当の業務を優先するようCAOに依頼します。",
        normal:"この担当の業務を通常の優先度に戻すよう依頼します。",
        low:"この担当の業務の優先度を下げるよう依頼します。"
      })[choice.value] || "選択した担当についてCAOに伝えます。";
    };
    choice.onchange();
    if (close) byId("request-send").disabled = submitting;
    if (goal) {
      byId("request-title").textContent = "関連ワーカーを一括クローズ";
      byId("request-names").textContent = goal.title;
    }
    let consumed = false;
    const review = goal ? prepareGoalSelection(goal, cards) : null;
    goalReview = review;
    dialog.onclose = () => {
      if (dialog.open) return;
      goalReview = null;
      if (goal) {
        // Resolve after redraw. A goal can lose its action or disappear while
        // confirmation is open. Never focus a hidden panel or a different goal.
        const trigger = byId("goal-list").querySelector(`[data-map-key="finish-goal:${goal.display_ref}"]`);
        const summary = goalViews.get(goal.display_ref)?.panel.children[0];
        const heading = !byId("history-page").hidden ? "history-title"
          : !byId("current-workers").hidden ? "current-workers-title" : "board-title";
        for (const target of [trigger, summary, byId(heading)]) {
          if (!target || target.disabled || target.getClientRects?.().length === 0) continue;
          target.focus();
          if (document.activeElement === target) break;
        }
      }
    };
    byId("request-form").onsubmit = async event => {
      event.preventDefault();
      if (consumed || submitting || !state.canRequest || (note.required && !note.value.trim())) return;
      if (!dialog.open || review !== goalReview) return;
      if (!goal && (fixed || close ? choice.value !== action : choice.value === "finish")) return;
      if (close && closing.has(cards[0].card_ref)) return;
      const targets = review ? review.selection() : cards;
      if (!targets.length) return;
      consumed = true;
      if (!targets.every(currentTarget)) {
        dialog.close();
        byId("request-result").textContent = "対象が変わったため送信しませんでした。最新のカードを確認してください。";
        return;
      }
      submitting = true;
      const payload = {cards: targets.map(c => c.card_ref), action: goal ? "finish" : choice.value,
        comment: note.value.trim()};
      if (close) {
        payload.completion_ref = cards[0].completion_ref;
        closing.add(cards[0].card_ref);
      }
      if (goal) {
        payload.goal_finish_ref = review.finishRef();
        lastFinish = targets.map(({display_ref, worker_label}) => ({display_ref, worker_label}));
        for (const card of targets) goalRequests.set(card.display_ref, "sending");
      }
      dialog.close();
      const result = byId("request-result");
      const dismiss = byId("request-dismiss");
      dismiss.hidden = true;
      dismiss.onclick = () => { result.textContent = ""; dismiss.hidden = true; };
      result.className = "";
      result.textContent = "CAOへ送信中…";
      try {
        const response = await fetchWithDeadline("/dashboard/api/requests", {
          method:"POST", credentials:"same-origin", headers:{"Content-Type":"application/json"},
          body:JSON.stringify(payload)
        });
        if (close && [401, 403, 409].includes(response.status)) closing.delete(cards[0].card_ref);
        if (goal && [401, 403, 409].includes(response.status)) {
          lastFinish = [];
          for (const card of targets) goalRequests.delete(card.display_ref);
        }
        if (response.status === 202) {
          if (goal) {
            for (const card of targets) goalRequests.set(card.display_ref, "accepted");
          } else {
            for (const card of targets) selected.delete(card.card_ref);
            for (const input of document.querySelectorAll?.(".worker-heading input") || []) {
              input.checked = selected.has(input.getAttribute("data-map-key").slice(7));
            }
            updateCount();
          }
          result.className = "accepted";
          result.textContent = goal || close
            ? `クローズ依頼を${targets.length}件受け付けました（${targets.map(c => c.worker_label).join("、")}）。終了は未確認です。`
            : "CAOへの依頼を記録しました。カードは実際の状態に合わせて移動します。";
        } else if (response.status === 409) {
          result.textContent = goal
            ? "対象が変わったため依頼は記録されませんでした。最新のゴールで担当を再確認してください。"
            : "対象が変わったため送信しませんでした。最新のカードを確認してください。";
        } else if (response.status === 401 || response.status === 403) {
          state.canRequest = false;
          goalReview?.revalidate([], new Map(), false);
          result.textContent = "本人認証が必要です。";
        } else throw new Error();
      } catch {
        if (goal) for (const card of targets) goalRequests.set(card.display_ref, "unknown");
        result.textContent = "受付を確認できません。再送前に依頼状況を確認してください。";
      } finally {
        dismiss.hidden = false;
        submitting = false;
        if (dialog.open && !goalReview && state.canRequest) byId("request-send").disabled = false;
        requestRefresh();
        // A second dialog may already be open behind the outstanding POST.
        if (goalReview && state.canRequest) {
          goalReview.revalidate(goalContext.goals, goalContext.people, true);
        }
      }
    };
    byId("request-cancel").onclick = () => dialog.close();
    dialog.showModal();
    dialog.scrollTop = 0;
    byId("request-names").scrollTop = 0;
    byId("goal-candidates").scrollTop = 0;
    // showModal may focus the scroll container before its checkboxes.
    if (review) (review.firstEnabled || byId("request-cancel")).focus();
  }

  function cardControls(row, heading, details, item, canRequest) {
    if (!item.card_ref || !canRequest) {
      row.append(heading);
      return;
    }
    const bar = document.createElement("div");
    bar.className = "card-controls";
    const check = document.createElement("input");
    check.type = "checkbox";
    check.setAttribute("data-map-key", "select:" + item.card_ref);
    check.disabled = item.request_status === "pending" || isComplete(item) || item.request_status === "unconfirmed";
    check.checked = !check.disabled && selected.has(item.card_ref);
    check.setAttribute("aria-label", item.worker_label + "を選択");
    check.onchange = function () {
      if (!currentTarget(item)) return;
      if (this.checked) selected.add(item.card_ref);
      else selected.delete(item.card_ref);
      updateCount();
    };
    const title = document.createElement("div");
    title.className = "worker-heading";
    if (!isComplete(item)) title.append(check);
    title.append(heading);
    if (!isComplete(item)) details.append(bar);
    row.append(title);
    if (!isComplete(item)) {
      const move = document.createElement("select");
      move.className = "move-worker";
      move.setAttribute("aria-label", item.worker_label + "の移動先を選ぶ");
      move.append(new Option("列へ移動…",""), new Option("Worker作業中","start"), new Option("待機・再開可能","wait"));
      move.disabled = check.disabled;
      move.onchange = function() {
        const action = this.value;
        this.value = "";
        if (["start","wait"].includes(action)) requestDialog([item], action, null, true);
      };
      bar.append(move);
    }
    if (actions[item.card_action]) {
      const status = document.createElement("small");
      status.textContent = actions[item.card_action] + " · " +
        ({pending:"CAO対応待ち", handled:"CAO処理済み", unconfirmed:"配送未確認"}[item.request_status] || "未確認");
      if (isComplete(item) && item.card_action === "finish") status.textContent += " · 終了は未確認";
      status.className = "request-status " + item.request_status;
      row.append(status);
    }
    if (check.disabled) return;
    // Drag from the heading only. Native text selection must win in the body.
    title.draggable = true;
    row.ondragstart = e => {
      if ((e.target && !e.target.closest?.(".worker-heading")) || !currentTarget(item)) return;
      dragging = item;
      byId("current-workers").setAttribute("data-dragging", "true");
      byId("history-page").setAttribute("data-dragging", "true");
      e.dataTransfer.setData("text/plain", "CAO");
      e.dataTransfer.effectAllowed = "move";
    };
    row.ondragend = clearDrag;
  }

  function updateCount() {
    const button = byId("request-batch");
    if (button.disabled !== !selected.size) button.disabled = !selected.size;
    setText(button, selected.size ? `選択した${selected.size}件をCAOに依頼` : "まとめて依頼");
  }

  function dropZones(id) {
    return [byId(id + "-link"), byId(id + "-drop"),
      ...Array.from(boards.values(), board => board.columns.get(id).section)];
  }

  function setupRequests(operator) {
    const cards = ["working","ready","user_confirmation","cao_processing","stopped_or_failed","inactive_workers"]
      .flatMap(k => operator[k] || []).filter(c => c.card_ref);
    available = new Map(cards.filter(c => !["pending","unconfirmed"].includes(c.request_status)).map(c => [c.card_ref, c]));
    if (!cards.length) {
      selected.clear();
      if (dragging) clearDrag();
      hide("request-tools");
      return;
    }
    show("request-tools");
    for (const ref of closing) if (!available.has(ref)) closing.delete(ref);
    if (dragging && (!currentTarget(dragging) ||
        available.get(dragging.card_ref).project_label !== dragging.project_label)) clearDrag();
    for (const ref of selected) if (!available.has(ref) || isComplete(available.get(ref))) selected.delete(ref);
    updateCount();
    byId("request-batch").onclick = () => requestDialog(cards.filter(c => selected.has(c.card_ref)), "start");
    for (const [id, key] of [["working", "start"], ["ready", "wait"]]) {
      for (const zone of dropZones(id)) {
        const allowed = () => {
          const project = zone.getAttribute("data-board-project");
          return dragging && currentTarget(dragging) && !isComplete(dragging)
            && (!project || project === (dragging.project_label || "未分類"));
        };
        zone.ondragover = event => {
          if (!allowed()) return;
          event.preventDefault();
          zone.setAttribute("data-drop", "true");
        };
        zone.ondragleave = event => {
          if (!zone.contains(event.relatedTarget)) zone.removeAttribute("data-drop");
        };
        zone.ondrop = event => {
          if (!allowed()) return;
          event.preventDefault();
          const item = dragging;
          clearDrag();
          requestDialog([item], key, null, true);
        };
      }
    }
  }

  function clearDrag() {
    dragging = null;
    byId("current-workers").removeAttribute("data-dragging");
    byId("history-page").removeAttribute("data-dragging");
    for (const id of ["working", "ready"]) {
      for (const zone of dropZones(id)) zone.removeAttribute("data-drop");
    }
  }

  function purposePart(tag, className, value) {
    const node = document.createElement(tag);
    node.className = className;
    node.textContent = value;
    return node;
  }

  function appendPurpose(row, item, next) {
    const key = "purpose:" + workerKey(item);
    const card = item.purpose_card;
    if (!card?.conditions?.length) {
      appendReadable(row, "業務の目的", item.purpose_text || (item.purpose_status === "invalid"
        ? "業務の目的の記録を確認できません。" : "業務の目的は未登録です。"), key);
      if (next) appendReadable(row, "次の作業", next, key + ":next");
      return;
    }

    appendReadable(row, "大目的", card.purpose, key + ":purpose");
    if (card.outcome !== card.purpose) appendReadable(row, "到達状態", card.outcome, key + ":outcome");
    const tree = document.createElement("section");
    tree.className = "purpose-tree";
    const header = purposePart("h5", "purpose-heading", "達成条件");
    tree.append(header);
    const verdicts = {met: "達成", unmet: "未達", unverified: "未確認"};
    card.conditions.forEach(condition => {
      const id = key + ":" + condition.condition;
      const detail = disclosure(id, "", "purpose-condition");
      const summary = detail.children[0];
      const tasks = condition.tasks;
      summary.append(
        purposePart("span", "purpose-verdict " + condition.verdict, verdicts[condition.verdict]),
        purposePart("span", "purpose-name", condition.condition),
        purposePart("span", "purpose-count", "タスク " + tasks.length)
      );
      const branch = document.createElement("div");
      branch.className = "purpose-branch";
      appendReadable(branch, "判定の根拠", condition.evidence || "根拠は未登録です。", id + ":evidence");
      appendReadable(branch, "必要な証拠", condition.required, id + ":required");
      tasks.forEach((task, i) => {
        const block = purposePart("div", "purpose-task", "");
        block.append(purposePart("h6", "purpose-task-title", task.title));
        appendReadable(block, "狙い", task.reason || "未記載", id + ":task:" + i);
        branch.append(block);
      });
      detail.append(branch);
      tree.append(detail);
    });
    row.append(tree);
    appendReadable(row, "残課題と次の判断", card.next_decision || next || "次の判断は未記録です。", key + ":next");
    if (item.purpose_text) {
      const original = disclosure(key + ":original", "元の業務目的・権限", "purpose-original");
      original.append(purposePart("div", "reading-text", item.purpose_text));
      row.append(original);
    }
  }

  function workerCard(item, canRequest = state.canRequest) {
    const row = document.createElement("li");
    const heading = document.createElement("h4");
    row.className = "worker-card";

    row.tabIndex = -1;
    row.setAttribute("data-map-key", "card:" + workerKey(item));
    heading.textContent = text(item.worker_label, "Worker");
    const details = disclosure("worker-details:" + workerKey(item), "詳細", "worker-details");
    const conditions = item.purpose_card?.conditions;
    const progress = conditions?.length
      ? conditions.filter(c => c.verdict === "met").length + " / " + conditions.length + " 達成"
      : "達成数不明";
    details.children[0].append(purposePart("span", "purpose-count", progress));
    cardControls(row, heading, details, item, canRequest);
    if (item.project_label) details.append(purposePart("p", "reading-meta", item.project_label));
    const purposeNext = {
      pending: "次の作業をCAOが判断する必要があります。",
      waiting: "目的の継続は、記録された観測時刻を待っています。",
      user_needed: "目的の継続には、具体的な入力・権限・予算の確認が必要です。",
      achieved: "固定した目的の達成条件を検証済みです。",
      paused: "依頼者の明示指示により、目的の継続を休止しています。",
      invalid: "目的の継続記録を確認できません。CAOの対応が必要です。",
    }[item.purpose_supervision_state];
    appendPurpose(details, item, purposeNext);
    if (["waiting","achieved"].includes(item.purpose_supervision_state) && item.purpose_resume_at) {
      appendReadable(details, "次の観測時刻", localTimestamp(item.purpose_resume_at),
        `worker:${workerKey(item)}:purpose-resume`);
    }
    const attentionText = attentionReasonLabel(item.attention_reason)
      || (["user_needed", "invalid"].includes(item.purpose_supervision_state) ? purposeNext : null);
    if (attentionText) {
      const attention = document.createElement("p");
      attention.className = "attention-reason";
      attention.textContent = attentionText;
      row.append(attention);
    }
    const workItems = Array.isArray(item.current_work_items) ? item.current_work_items : [];
    if (!workItems.length) {
      const scheduled = ["waiting","achieved"].includes(item.purpose_supervision_state) && item.purpose_resume_at;
      details.append(purposePart("p", "reading-meta", scheduled ? "現在の作業なし" : "現在の作業なし · 登録された予定なし"));
    }
    workItems.forEach((work) => appendWork(details, work));
    if (isComplete(item)) {
      const key = "done:" + item.completed_source;
      details.children[0].setAttribute("data-map-key", key);
      details.append(purposePart("p", "reading-meta", "CAOが目的達成を確認済み · 残作業なし"));
      const history = purposePart("button", "text-button", "履歴で確認");
      history.type = "button";
      history.onclick = () => openWork(item.completed_source, key);
      details.append(history);
      if (canRequest && item.card_ref && /^[a-f0-9]{64}$/.test(item.completion_ref)) {
        const close = purposePart("button", "close-worker", "クローズを依頼");
        close.type = "button";
        close.disabled = ["pending","unconfirmed"].includes(item.request_status) || item.card_action === "finish";
        close.onclick = () => requestDialog([item], "finish");
        details.append(close);
      }
    }
    const technical = disclosure(`worker:${workerKey(item)}`, "接続・モデル詳細", "worker-technical");
    const facts = document.createElement("dl");
    [
      ["接続状態", item.runner_connection_state], ["Runner", item.runner_adapter],
      ["モデル", item.runner_effective_model || item.runner_model],
      ["推論Effort", item.runner_effective_reasoning_effort || item.runner_reasoning_effort],
    ].forEach(([label, value]) => appendKnown(facts, label, value));
    if (item.runner_requested_model !== item.runner_effective_model) {
      appendKnown(facts, "要求モデル", item.runner_requested_model);
    }
    if (item.runner_requested_reasoning_effort !== item.runner_effective_reasoning_effort) {
      appendKnown(facts, "要求Effort", item.runner_requested_reasoning_effort);
    }
    technical.append(facts);
    details.append(technical);
    row.append(details);
    return row;
  }

  const categories = [
    ["user_confirmation", "確認待ち"], ["stopped_or_failed", "停止・異常"],
    ["cao_processing", "CAOが処理中"], ["working", "作業中"],
    ["ready", "待機・再開可能"], ["inactive_workers", "停止済み・移行"],
  ];
  let previousRows = new Map();
  const workerKey = item => item.display_ref || item.card_ref || item.worker_label;

  function jump(label, target, key, inactive = false) {
    const button = purposePart("button", "map-link", label);
    button.type = "button";
    button.setAttribute("data-map-key", key);
    button.onclick = () => {
      if (target.className === "worker-card") {
        navigate(inactive ? "inactive-section" : "current-workers", key);
        const details = Array.from(target.children).find(child => child.className === "worker-details");
        if (details) details.open = true;
      }
      if (inactive) byId("inactive-section").open = true;
      target.focus({preventScroll: true});
      target.scrollIntoView({block: "start"});
    };
    return button;
  }

  // Reused panels must resolve card versions and overlaps from the committed snapshot.
  let goalContext = null;
  function prepareMaps(operator, workerRows, canRequest) {
    const groups = new Map();
    const people = new Map();
    for (const [category, status] of categories) {
      for (const item of operator[category] || []) {
        const name = item.project_label || "未分類";
        if (!groups.has(name)) groups.set(name, []);
        const person = {item, category, status, row: workerRows.get(item)};
        groups.get(name).push(person);
        if (item.display_ref) people.set(item.display_ref, person);
      }
    }
    const panels = [];
    for (const [name, members] of groups) {
      const count = members.filter(m => m.category === "user_confirmation").length;
      const panel = disclosure("project:" + name,
        name + " · " + members.length + "人" + (count ? "　確認待ち " + count : ""), "map-panel");
      for (const {item, category, status, row} of members) {
        const link = jump(item.worker_label, row, "member:" + workerKey(item), category === "inactive_workers");
        link.append(purposePart("span", "map-status " + category, status));
        panel.append(link);
      }
      panels.push(panel);
    }
    const next = new Map();
    const created = [];
    const registrations = new Map();
    const locations = new Map();
    const records = new Map((operator.shared_goals || []).map(g => [g.display_ref, g]));
    // Normalize old, unregistered snapshots before building either paths or nodes.
    const maps = (operator.goal_maps || []).map(board => {
      const root = board.steps.find(s => s.relation === "root");
      const name = board.project_label?.trim();
      const registered = name && !["未分類","所属不明","案件未指定"].includes(name);
      if (registered && root && records.get(root.goal)?.title?.trim()) return board;
      return {...board, project_label:registered ? name : null,
        steps:board.steps.map(s => ({...s, relation:"outside", parent:null}))};
    });
    for (const board of maps) {
      const steps = new Map(board.steps.map(s => [s.goal, s]));
      const work = new Map();
      for (const item of board.instructions) {
        if (!item.goal) continue;
        if (!work.has(item.goal)) work.set(item.goal, []);
        work.get(item.goal).push(item);
      }
      for (const step of board.steps) {
        if (board.project_label) registrations.set(step.goal, board.project_label);
        const path = contributionPath(step, steps, records);
        locations.set(step.goal, {
          path, former:step.has_former, work:work.get(step.goal) || [], board:board.display_ref, outside:step.relation === "outside",
          revision:step.last_met, past:step.past
        });
      }
    }
    try {
      for (const goal of operator.shared_goals || []) {
        const old = goalViews.get(goal.display_ref);
        const members = goal.nodes.flatMap(n => n.links.map(l => people.get(l.worker)));
        const registration = registrations.get(goal.display_ref);
        const location = locations.get(goal.display_ref);
        const signature = JSON.stringify([canRequest, goal, registration, location, members.map(p =>
          p && [p.item.worker_label, p.item.project_label, p.category])]);
        if (old?.signature === signature && members.every((p, i) => p?.row === old.rows[i])) {
          next.set(goal.display_ref, old);
          continue;
        }
        const panel = goalPanel(goal, people, created, canRequest, registration, location);
        let browser;
        if (location) {
          const tools = [];
          if (location.former) tools.push(purposePart("p", "reading-meta", "過去の担当あり（以前の割当は終了）"));
          if (!location.outside) tools.push(purposePart("p", "map-notes", "貢献先と経路 · " + location.path.join(" ／ ")));
          if (!location.outside || !goal.archived) {
            const back = purposePart("button", "text-button", location.outside ? "目標の一覧に戻る" : "関係図のこの枝に戻る");
            back.type = "button";
            back.onclick = () => {
              if (popup) return closeGoal();
              navigate(location.outside ? "goal-inbox" : "shared-goals");
              projectViews.get(location.board)?.focus(goal.display_ref);
            };
            tools.push(back);
          }
          if (location.work.length) {
            browser = workBrowser(goal.display_ref, "この目標の依頼", location.work, old?.position?.());
            tools.push(browser.panel);
          }
          if (location.past?.length) tools.push(pastConditions(goal.display_ref, location.revision, location.past));
          const [summary, ...content] = panel.children;
          panel.replaceChildren(summary, ...tools, ...content);
        }
        next.set(goal.display_ref, {signature, panel, goal, registration, location, position:browser?.position, archived: goal.archived === true, rows: members.map(p => p?.row),
          diagram: created.at(-1), left: old?.diagram.viewport.scrollLeft || 0});
      }
    } catch (error) {
      for (const {observer} of created) observer.disconnect();
      throw error;
    }
    return () => {
      patchList(byId("project-list"), panels);
      if (panels.length) show("projects"); else hide("projects");
      for (const [id, view] of goalViews) {
        if (next.get(id) !== view) view.diagram.observer.disconnect();
      }
      if ([...next.values()].some(view => view.archived)) show("goal-history"); else hide("goal-history");
      const goals = records;
      const boards = [], unplaced = [], updated = new Map();
      const activity = activityIndex(people);
      const choices = maps.filter(m => m.project_label);
      const select = byId("map-project");
      const labels = choices.map(m => [m.display_ref, m.project_label]);
      // A public Worker label can supply a picker option, never a map,
      // membership, contribution or target for an action.
      const mappedNames = new Set(choices.map(m => m.project_label));
      workerOnlyNames = new Map();
      for (const raw of groups.keys()) {
        const name = typeof raw === "string" ? raw.trim() : "";
        if (!name || mappedNames.has(name) || unnamedProjects.has(name.toLowerCase())) continue;
        workerOnlyNames.set("worker-label:" + name, name);
      }
      labels.push(...workerOnlyNames);
      const signature = JSON.stringify(labels);
      if (select.mapSignature !== signature) {
        select.replaceChildren(...labels.map(([ref,label],i) => {
          const duplicate = choices.some(m => m.project_label === label && m.display_ref !== ref);
          const option = purposePart("option","",duplicate ? label+" ("+(i+1)+")" : label);
          option.value = ref;
          return option;
        }));
        select.mapSignature = signature;
        select.onchange = () => selectProject(select.value);
      }
      for (const model of maps) {
        const hasRoot = model.steps.some(s => s.relation === "root");
        const inboxItems = model.instructions.filter(i => !model.project_label || !i.goal);
        const signature = JSON.stringify([model.project_label, model.roadmap, inboxItems, model.steps.map(step => {
          const {goal} = step;
          const g = goals.get(goal);
          return [step, g.title, g.status, g.archived];
        })]);
        const old = projectViews.get(model.display_ref);
        const view = old?.signature === signature ? old : projectMap(model, goals, old);
        view.signature = signature;
        view.refresh(activity, model);
        updated.set(model.display_ref, view);
        if (hasRoot) boards.push(view.section);
        if (view.inbox) unplaced.push(view.inbox);
      }
      place(byId("goal-maps"), boards);
      place(byId("goal-unplaced"), unplaced);
      for (const [key, old] of projectViews) {
        if (updated.get(key) === old) continue;
        old.retire?.();
        old.observer?.disconnect();
      }
      projectViews = updated;
      const retained = labels.some(([ref]) => ref === selectedProject);
      const firstMap = choices.find(m => m.steps.some(s => s.relation === "root"));
      selectProject(retained ? selectedProject : firstMap?.display_ref ?? labels[0]?.[0] ?? null);
      byId("goal-inbox").hidden = !unplaced.length;
      const mapped = new Set((operator.goal_maps || []).flatMap(board =>
        board.steps.map(s => s.goal)));
      if (!next.has(selectedBranch)) selectedBranch = null;
      for (const view of projectViews.values()) view.highlight(selectedBranch);
      mappedGoals = mapped;
      if (labels.length) show("shared-goals"); else hide("shared-goals");
      for (const [id, view] of next) {
        if (goalViews.get(id) !== view) view.diagram.viewport.scrollLeft = view.left;
      }
      goalViews = next;
      // Retire the local bridge only once the server owns the finish status.
      for (const [ref, phase] of goalRequests) {
        const item = people.get(ref)?.item;
        if (phase !== "sending" && item?.card_action === "finish" &&
            ["pending", "handled", "unconfirmed"].includes(item.request_status)) {
          goalRequests.delete(ref);
        }
      }
      const shared = new Set(), seen = new Set();
      for (const g of records.values()) {
        if (g.archived) continue;
        for (const ref of new Set(g.nodes.flatMap(n => n.links.map(l => l.worker)))) {
          if (seen.has(ref)) shared.add(ref);
          seen.add(ref);
        }
      }
      goalContext = {goals: (operator.shared_goals || []).filter(g => !g.archived), people, shared};
      if (popup) {
        const current = goalViews.get(popup.ref);
        if (current?.location?.board !== popup.board || current.archived !== popup.view.archived ||
            current.location.outside !== popup.outside) {
          closeGoal();
        } else if (current !== popup.view || [...shared].some(r => !popup.shared.has(r)) ||
                   shared.size !== popup.shared.size) {
          const dialog = byId("goal-popup");
          const scroll = dialog.scrollTop;
          const key = document.activeElement?.getAttribute?.("data-map-key");
          const fallback = popupContents(current);
          const target = key && Array.from(dialog.querySelectorAll("[data-map-key]"))
            .find(el => el.getAttribute("data-map-key") === key);
          (target || fallback).focus({preventScroll:true});
          dialog.scrollTop = scroll;
        }
      }
      placeHistoryPanels();
      goalReview?.revalidate(goalContext.goals, people, canRequest);
    };
  }

  // Only the geometry depends on inputs. Outcomes come from the snapshot.
  let selectedBranch = null;
  let mappedGoals = new Set();
  function instructions(items, inventory) {
      const list = purposePart("ul", "goal-work", "");
      for (const item of items) {
        const source = !item.goal ? "未整理" : item.source === "cao" ? "CAO指定" : "指示時の関連";
        const row = document.createElement("li");
        const button = purposePart("button", "text-button", source + " · " + item.title + " [" + item.display_ref.slice(0, 8) + "] → 履歴");
        button.type = "button";
        const key = (inventory && item.goal ? "inventory-work:" : "map-work:") + item.display_ref;
        button.setAttribute("data-map-key", key);
        button.onclick = () => openWork(item.display_ref, key);
        row.append(button);
        list.append(row);
      }
      return list;
  }

  const relationLabel = {root:"全体ゴール", requires:"必要", supports:"支援", alternative:"代替", outside:"図外"};

  function pastConditions(id, revision, conditions) {
    const history = disclosure("past:" + id + ":" + revision,
      "達成時の条件を見る · v" + revision, "map-panel");
    for (const node of conditions) {
      history.append(purposePart("p", "map-notes", goalVerdict[node.status] + " · " + node.title));
    }
    return history;
  }

  let projectViews = new Map();

  function workBrowser(key, label, items, previous, inventory = false) {
    const panel = disclosure("requests:" + key, label + " · " + items.length + "件", "map-panel work-browser");
    const query = purposePart("input", "", "");
    query.type = "search";
    query.placeholder = "依頼名・参照で絞り込む";
    query.setAttribute("aria-label", query.placeholder);
    query.setAttribute("data-map-key", "filter:" + key);
    const pageSize = 20;
    const status = purposePart("span", "reading-meta", "");
    status.setAttribute("role", "status");
    const controls = purposePart("div", "work-pages", "");
    const prev = purposePart("button", "text-button", "前の20件");
    const next = purposePart("button", "text-button", "次の20件");
    prev.type = next.type = "button";
    controls.append(prev, status, next);
    const results = document.createElement("div");
    let offset = previous?.offset || 0;
    query.value = previous?.query || "";
    const position = () => ({offset, query:query.value});
    function render() {
      const term = query.value.trim().toLowerCase();
      const matches = term ? items.filter(i =>
        i.title.toLowerCase().includes(term) || i.display_ref.includes(term)) : items;
      offset = Math.min(offset, Math.max(0, Math.ceil(matches.length / pageSize) - 1) * pageSize);
      const end = Math.min(offset + pageSize, matches.length);
      status.textContent = end ? (offset + 1) + "–" + end + " / " + matches.length + "件" : "該当なし";
      prev.disabled = !offset;
      next.disabled = end >= matches.length;
      results.replaceChildren(instructions(matches.slice(offset, end), inventory));
    }
    query.oninput = () => { offset = 0; render(); };
    prev.onclick = () => { offset -= pageSize; render(); };
    next.onclick = () => { offset += pageSize; render(); };
    const toggle = panel.ontoggle;
    panel.ontoggle = () => {
      toggle();
      if (panel.open) render();
      else results.replaceChildren();
    };
    panel.append(query, controls, results);
    if (panel.open) render();
    return {panel, position};
  }

  const unnamedProjects = new Set([
    "未分類","所属不明","案件未指定","未指定","未登録","未設定","未定","未整理","不明",
    "目標名非表示","unknown","unclassified","unassigned"
  ]);
  let workerOnlyNames = new Map();
  let selectedProject = null;
  function selectProject(key) {
    const select = byId("map-project");
    selectedProject = key;
    if (key !== null && select.value !== key) select.value = key;
    for (const [id, view] of projectViews) view.section.hidden = id !== key;
    const current = projectViews.get(key);
    const empty = byId("map-empty");
    const label = workerOnlyNames.get(key);
    byId("overall-goals").hidden = !current?.hasRoot;
    empty.hidden = !label && (!current || current.hasRoot);
    if (!empty.hidden) empty.textContent = label
      ? label + " · 全体ゴール未設定。担当はWorker一覧で確認できます。"
      : current.guidance;
    current?.resume();
  }

  function incoming(step) {
    return step.parent ? [step, ...(step.additional_parents || [])] : [];
  }

  // A joined branch may have exponentially many paths. Visit each edge once.
  function contributionPath(step, steps, goals) {
    const seen = new Set(), path = [];
    const title = id => goals.get(id).title;
    function visit(node) {
      if (seen.has(node.goal)) return;
      seen.add(node.goal);
      if (!node.parent) path.push(relationLabel[node.relation] + " · " + title(node.goal));
      for (const edge of incoming(node)) {
        visit(steps.get(edge.parent));
        path.push(title(edge.parent) + " → " + relationLabel[edge.relation] + " · " + title(node.goal));
      }
    }
    visit(step);
    return path;
  }

  // Only an exact, currently placed Work can indicate activity on this branch.
  function workSignal(w, person) {
    if (["failed","suspended","canceled"].includes(w.state) ||
        ["failed","suspended","canceled"].includes(w.attempt_state)) return "停止";
    if (w.state === "completed") return "作業終了";
    if (w.attention_owner === "user" || ["waiting_user","user_needed"].includes(w.state) ||
        w.attempt_state === "input_required") return "判断待ち";
    if (["connection_required","unscheduled"].includes(w.cao_supervision_state)) return "接続・処理待ち";
    if (w.attention_owner === "cao" || ["waiting_supervisor","waiting_review"].includes(w.state) ||
        ["waiting_supervisor","submitted"].includes(w.attempt_state)) return "CAO確認待ち";
    if (w.trajectory === "stalled" || w.status_request_state === "overdue") return "停滞";
    if (w.attention_owner === "external" || w.attempt_state === "blocked") return "対応待ち";
    if (["drifting","at_risk"].includes(w.trajectory)) return "要確認";
    if (w.attempt_state === "completed") return "作業終了";
    // A blocked sibling can set the card category for every Work. Only
    // worker-wide evidence can override an otherwise live attempt.
    if (person.category === "inactive_workers" ||
        ["stopped","revoked"].includes(person.item.worker_state) ||
        ["failed","missing","stopped","unavailable"].includes(person.item.runner_connection_state)) {
      return "停止・要確認";
    }
    if (w.state === "active" && (w.attempt_state === "working" || w.trajectory === "advancing")) return "進行中";
    return "状況不明";
  }

  function activityIndex(people) {
    const index = new Map();
    for (const person of people.values()) {
      if (!person.item.project_label) continue;
      for (const work of person.item.current_work_items || []) {
        const key = work.history_reference;
        if (!key) continue;
        index.set(key, index.has(key) ? null : {
          project:person.item.project_label, signal:workSignal(work, person)
        });
      }
    }
    return index;
  }

  // The read model owns scores, coordinates and membership. Only project public points.
  function spacePlan(board, steps, root) {
    const plan = board.roadmap;
    if (!root || plan?.root !== root.goal || !Array.isArray(plan.nodes) || !Array.isArray(plan.edges)) return;
    const points = new Map();
    for (const n of plan.nodes) {
      if (!n || typeof n.id !== "string" || !n.id || points.has(n.id) ||
          !["goal","task"].includes(n.kind) || typeof n.title !== "string" || !n.title.trim()) return;
      if (n.kind === "goal" && (!steps.has(n.id) || steps.get(n.id).relation === "outside")) return;
      points.set(n.id,n);
    }
    if (points.get(plan.root)?.kind !== "goal") return;
    for (const n of points.values()) {
      if (n.kind === "task" && points.get(n.owner)?.kind !== "goal") return;
    }
    for (const e of plan.edges) {
      if (!points.has(e?.source) || !points.has(e.target) ||
          !["requires","supports","alternative"].includes(e.relation)) return;
    }
    return points;
  }

  function roadmapSpace(board, points, section, viewport, nodes, previous, focusOutside) {
    const plan = board.roadmap, root = points.get(plan.root);
    const items = [...points.values()];
    const goals = items.filter(n => n.kind === "goal");
    const tasks = items.filter(n => n.kind === "task");
    const part = purposePart;
    // Aggregate coordinates can outgrow the individual scores at a fixed unit.
    const coordinate = v => Number.isFinite(v) && v >= 0;
    const axis = v => coordinate(v) && v <= 100;
    const located = n => Number.isFinite(n.x) && (n===root
      ? coordinate(n.y) && coordinate(n.z) : axis(n.y) && axis(n.z));
    const value = x => Number.isFinite(x) ? String(x) : "未評価";
    // Only format the text. Neither endpoint may be reached by rounding.
    const digits = new Intl.NumberFormat("ja-JP",{maximumFractionDigits:2});
    const percent = x => {
      if (!axis(x)) return "未評価";
      const text=digits.format(x || 0);
      if (x>0 && text==="0") return "0.01%未満";
      if (x<100 && text==="100") return "99.99%超";
      return text+"%";
    };
    const verifying = n => n.status === "verify_outcome";
    const status = n => verifying(n) ? goalVerdict.verify_outcome :
      n.status === "met" ? "確認済み" : n.status === "unmet" ? "未達" : "未確認";
    const actionable = n => n.available === true && !verifying(n) && n.status !== "met";
    const relation = e => e.relation !== "alternative" ? relationLabel[e.relation] :
      "代替・" + (e.selected === true ? "採用" : e.selected === false ? "選外" : "未選択");
    const adopted=e=>e.relation==="requires" || (e.relation==="alternative" && e.selected===true);
    const onRoute=n=>n===root || n.required===true;
    function routeKind(e) {
      const a=points.get(e.source), b=points.get(e.target);
      if (b.status==="met") return "past";
      if (!adopted(e) || !onRoute(b) || (a.status!=="met" && !onRoute(a))) return "reference";
      if (!located(a) || !located(b) || a.x>=b.x) return "required";
      return a.status==="met" ? "current" : "forward";
    }
    const advances=kind=>kind==="current" || kind==="forward";
    const key = (el,id) => el.setAttribute("data-map-key","space:"+board.display_ref+":"+id);
    const button = (title,id,action) => {
      const b = part("button","",title);
      b.type = "button";
      key(b,id);
      b.onclick = action;
      return b;
    };
    const saved = previous?.camera?.();
    const keep = saved?.root === root.id && points.has(saved.selected);
    let selected = keep ? saved.selected : root.id;
    let depth = Boolean(keep && saved.depth);
    let angle = depth ? 90 : 0, frame = null;
    let zoom = saved?.zoom ?? 1;
    let back = keep ? saved.back : null;
    let pending = saved?.offset;
    let ready = false;
    const offset = () => pending || [viewport.scrollLeft || 0,viewport.scrollTop || 0];
    const camera = () => ({root:root.id,selected,depth,zoom,back:depth?back:null,
      offset:!depth && back ? back.offset : offset()});
    const next = tasks.filter(actionable)
      .sort((a,b) => Number(b.required === true)-Number(a.required === true) ||
        (axis(b.z)?b.z:-1)-(axis(a.z)?a.z:-1));
    // Number only coincident XZ points. A point keeps the same mark on both sides
    // of a junction, regardless of which route is highlighted.
    const stacks=new Map(), marks=new Map();
    const positionKey=p=>[p.x,p.z].join(",");
    for (const n of items.filter(located)) {
      const key=positionKey(n);
      if (!stacks.has(key)) stacks.set(key,[]);
      stacks.get(key).push(n);
    }
    for (const stack of stacks.values()) {
      if (stack.length<2) continue;
      for (const n of stack.sort((a,b)=>b.y-a.y)) {
        const index=marks.size;
        marks.set(n.id,index<26 ? String.fromCharCode(65+index) : String(index+1));
      }
    }
    // Reuse junction letters for namesakes. Other tags are local to this map.
    const dense=items.length>=12 || !tasks.length;
    const tags=new Map(), namesakes=new Set();
    for (const group of [goals,tasks]) {
      const counts=new Map();
      for (const n of group) counts.set(n.title,(counts.get(n.title)||0)+1);
      let index=0;
      // Assign existing namesake tags first so compact labels do not renumber them.
      const tag=n=>{
        const kind=n.kind==="task"?"T":"G";
        tags.set(n.id,marks.get(n.id) || (n===root?"終点":kind+(++index)));
      };
      for (const n of group) if (counts.get(n.title)>1) {tag(n); namesakes.add(n.id);}
      for (const n of group) if (!tags.has(n.id)) tag(n);
    }
    const prefix=n=>dense || namesakes.has(n.id)?tags.get(n.id)+" · ":"";
    const named=n=>prefix(n)+n.title;
    const header = part("div","space-summary","");
    const title = part("div","space-destination","");
    title.append(part("small","","目指す未来"),part("strong","",root.title));
    const numbers = part("div","space-numbers","");
    const awaitingGoal = plan.confirmation_pending === true;
    const pendingProof = awaitingGoal || (root.status !== "met" && plan.progress===100);
    const actual = part("strong","","実績 "+(pendingProof?"確認待ち":percent(plan.progress)));
    const estimate = part("span","space-forecast","");
    const track = part("div","space-track","");
    const preview = part("i","",""), complete = part("i","","");
    track.append(preview,complete);
    complete.hidden = pendingProof || !axis(plan.progress);
    if (!complete.hidden) complete.style.width = plan.progress+"%";
    numbers.append(actual,estimate,track,part("span","","残距離 "+(awaitingGoal || (root.status!=="met" && plan.remaining===0)?"確認待ち":value(plan.remaining))+" · "+status(root)));
    header.append(title,numbers);
    const suggestion = part("div","space-next","");
    if (awaitingGoal) {
      suggestion.append(part("strong","","最終ゴールの確認待ち"),part("span","",root.criterion || named(root)));
    } else if (next.length) {
      const first = next[0];
      suggestion.append(button("次の一手　"+named(first),"next",()=>choose(first.id)),
        part("span","space-effect","次の一手の効果　"+(first.effect || "未登録")));
    }
    const controls = part("div","space-tools","");
    const undo = button("← XY に戻る","back",()=>turn(false));
    const plane = part("strong","","");
    const picker = part("select","","");
    picker.setAttribute("aria-label","目標・タスクを選択");
    key(picker,"picker");
    for (const n of [...goals,...tasks]) {
      const op = part("option","",(n.kind==="task" ? "タスク · " : "目標 · ")+named(n)+
        (located(n) ? "" : "（座標未評価）"));
      op.value = n.id;
      picker.append(op);
    }
    picker.onchange = () => choose(picker.value);
    const factor = part("output","","");
    controls.append(plane,undo,picker);
    const zoomTools=part("div","space-tools","");
    zoomTools.append(button("縮小","out",()=>scale(zoom/1.25)),factor,
      button("拡大","in",()=>scale(zoom*1.25)),button("全体表示","fit",()=>scale(0)),
      button("等倍","one",()=>scale(1)));
    const legend = part("div","space-key","");
    legend.append(part("strong","","現在地 → 未来　X"));
    for (const [style,label] of [["requires","必要"],["supports","支援"],["chosen","代替・採用"],
        ["alternative","代替・選外"],["open","代替・未選択"]]) legend.append(part("span",style,label));
    legend.append(part("span","space-guide","現在地からの案内（依存外）"));
    legend.append(part("small","","矢印は右へ進む残経路。矢印のない線の向きは点を選んで確認。"));
    const canvas = part("div","space-world","");
    const detail = part("section","space-detail","");
    detail.setAttribute("aria-live","polite");
    viewport.className = "space-port";
    viewport.replaceChildren(canvas);
    section.className = "space";
    const branch=part("div","space-branch","");
    const branchTitle=part("span","","");
    const readout=part("div","space-readout","");
    const peek=part("div","space-preview","");
    peek.setAttribute("aria-live","polite");
    {
      section.setAttribute("data-overview","true");
      const options=part("details","space-options","");
      options.append(part("summary","","倍率・凡例"),zoomTools,legend);
      const outcomes=part("div","space-outcomes","");
      title.firstChild.textContent="終点";
      outcomes.append(title,branch);
      header.replaceChildren(outcomes,numbers);
      section.replaceChildren(header,suggestion,controls,viewport,peek,readout,options,detail);
    }
    const svg = (tag,parent,attrs={}) => {
      const el = document.createElementNS("http://www.w3.org/2000/svg",tag);
      for (const [k,v] of Object.entries(attrs)) el.setAttribute(k,String(v));
      parent.append(el);
      return el;
    };
    const vector = svg("svg",canvas,{"aria-hidden":"true"});
    const regions = svg("g",vector), paths = svg("g",vector), dots = svg("g",vector);
    // A confirmed result may share the origin. Leave its centre visible and clickable.
    const originRadius=11;
    const origin = svg("circle",dots,{r:originRadius,class:"space-origin","pointer-events":"none"});
    const boxes = new Map(), labels = new Map(), lines = [];
    const point = new Map(), activity = new Map();
    const groups = new Map();
    for (const n of tasks) {
      if (!groups.has(n.owner)) groups.set(n.owner,[]);
      groups.get(n.owner).push(n);
    }
    // Selection is persistent. Layout changes can fire pointerenter under a
    // stationary pointer; only an actual move or keyboard focus previews a point.
    let pointer, hoverPoint, focusPoint;
    function previewPoint(){
      const n=hoverPoint || focusPoint;
      peek.textContent=n && n.id!==selected ? "プレビュー　"+description(n) : "";
    }
    // Prefer intact, distinctive terms over a slice through a shared sentence.
    // Keep the original wording. The full title remains the accessible name.
    const terms=new Map(), frequency=new Map();
    {
      const words=Intl.Segmenter && new Intl.Segmenter("ja",{granularity:"word"});
      const general=/^(状態|今回|重要|状況|現在|目的|目標|内容|結果|対象|対応|作業|確認|必要|問題|課題|方法|改善|予定|実施)$/u;
      for(const n of items){
        const topics=new Set(), matches=new Set();
        // Never offer a detached unit or comparator. Keep a time limit whole
        // or use the topic when the number and qualification cannot both fit.
        const text=n.title.replace(/(?:[\p{N}〇一二三四五六七八九十百千]+(?:[.．][0-9０-９]+)?[ 　]*(?:時間|分|秒|日)[ 　]*)+(?:以内|未満|以下|以上|まで)/gu,
          bound=>{topics.add(bound);return " ";});
        // A final transitive action can name the outcome. Do not lift an
        // assertion about a subject out of its qualifying clause.
        const action=text.match(/(?:^|(?:ため|よう)、)(([\p{Script=Han}ァ-ヴー々]{2,})を(?:[\p{Script=Han}]{2,}する|[\p{Script=Han}][ぁ-ん]{0,4}す))。?$/u);
        if(action && !general.test(action[2])){
          topics.add(action[1]);
          topics.add(action[2]);
        }
        // Keep nominal subjects in reading order, including kana endings.
        // A trailing exception must not turn into a claim about the whole goal.
        for(const [,noun] of text.matchAll(/([\p{Script=Han}ァ-ヴー々]{2,}[ぁ-ん]{0,2})が/gu)){
          if(!general.test(noun)) topics.add(noun);
        }
        for(const {segment,isWordLike} of words?.segment(text)||[]){
          if(!isWordLike || segment.length<2) continue;
          if(/^[\p{Script=Han}ァ-ヴー々A-Za-z]+$/u.test(segment)) matches.add(segment);
        }
        const compounds=text.match(/[\p{Script=Han}々]{2,}|[ァ-ヴー]{2,}/gu)||[];
        const candidates=new Set([...compounds,...matches]);
        for(const word of candidates) if(general.test(word)) candidates.delete(word);
        terms.set(n.id,{topics,candidates});
        for(const word of candidates) frequency.set(word,(frequency.get(word)||0)+1);
      }
    }
    // Shared subjects remain useful even when a second title contains them.
    for(const [id,{topics,candidates}] of terms){
      terms.set(id,[...topics,...[...candidates].sort((a,b)=>frequency.get(a)-frequency.get(b))]);
    }
    function fragment(n,limit){
      const title=n.title.trim();
      if(Array.from(title).length<=limit) return title;
      return terms.get(n.id).find(word=>word.length<=limit) || (n.kind==="goal"?"目標":"作業");
    }
    function bindMarker(b,n){
      b.setAttribute("aria-label",named(n));
      const short=part("span","space-short","");
      b.append(short);
      b.onpointerdown=e=>{ pointer=[e.clientX,e.clientY]; };
      b.onpointermove=e=>{
        if(e.pointerType==="touch" || frame!==null ||
           (pointer && pointer[0]===e.clientX && pointer[1]===e.clientY)) return;
        pointer=[e.clientX,e.clientY];
        if(hoverPoint!==n){hoverPoint=n;previewPoint();}
      };
      b.onpointerleave=()=>{hoverPoint=null;previewPoint();};
      b.onfocus=()=>{hoverPoint=null;focusPoint=n;previewPoint();};
      b.onblur=()=>{focusPoint=null;previewPoint();};
      return short;
    }
    const current = part("span","space-now","現在地");
    canvas.append(current);
    for (const [id,group] of groups) {
      if (group.filter(located).length<2) continue;
      const area = part("div","space-area","");
      area.setAttribute("data-group",id);
      const label = button(named(points.get(id)),"group:"+id,()=>choose(id));
      label.className = "space-caption";
      canvas.append(area,label);
      label.replaceChildren(part("strong","","枠 "+tags.get(id)));
      const short=bindMarker(label,points.get(id));
      boxes.set(id,{area,label,short,leader:svg("line",regions,{class:"space-leader"})});
    }
    for (const n of items) {
      const b = button("","node:"+n.id,()=>choose(n.id));
      b.className = "space-label";
      b.setAttribute("data-kind",n.kind);
      b.setAttribute("data-required",String(n.required===true));
      b.setAttribute("data-met",String(n.status==="met"));
      const note = part("small","","");
      b.append(part("strong","",tags.get(n.id)),note);
      const short=bindMarker(b,n);
      labels.set(n.id,{b,note,short});
      if (n.kind==="goal") nodes.set(n.id,b);
      canvas.append(b);
      const dot = svg("circle",dots,{r:n===root?7:5,"data-point":n.id});
      dot.onclick = () => choose(n.id);
      dot.onpointerdown=b.onpointerdown;
      const leader = svg("line",regions,{class:"space-leader"});
      point.set(n.id,{dot,leader});
    }
    // Paint above coincident points without reordering their hit targets.
    const ring=svg("circle",dots,{class:"space-ring",r:8,"pointer-events":"none",visibility:"hidden"});
    function description(n) {
      const owner=n.kind==="task"?" · 所属 "+named(points.get(n.owner)):"";
      const also=n.kind==="task"?plan.edges.filter(e=>e.source===n.id && adopted(e) &&
        e.target!==n.owner && points.get(e.target).kind==="goal").map(e=>tags.get(e.target)):[];
      return named(n)+owner+(also.length?" · 貢献先 "+also.join("、"):"")+" · "+labels.get(n.id).note.textContent;
    }
    function readPoint(){
      readout.textContent="選択中　"+description(points.get(selected));
      previewPoint();
    }
    for (const e of plan.edges) {
      const style = e.relation!=="alternative" ? e.relation :
        e.selected===true ? "chosen" : e.selected===false ? "alternative" : "open";
      const kind=routeKind(e);
      const line = svg("path",paths,{class:style,"data-route-kind":kind,"data-source":e.source,"data-target":e.target});
      svg("title",line).textContent = named(points.get(e.source))+" → "+relation(e)+" → "+named(points.get(e.target));
      if (kind==="past" && e.relation==="requires") line.setAttribute("stroke-dasharray","5 4");
      const arrow = svg("path",paths,{class:style+" space-tip"});
      lines.push({e,line,arrow,kind,forward:advances(kind)});
    }
    const captions=svg("g",vector);
    for (const item of lines) {
      const {source,target}=item.e;
      item.mark=[marks.get(source),marks.get(target)].filter(Boolean).join(item.forward?"→":"·");
      if (item.mark && !dense) {
        item.badge=svg("text",captions,{"data-route":source+":"+target,
          "text-anchor":"middle","dominant-baseline":"central"});
        item.badge.textContent=item.mark;
      }
    }
    function splitRoutes(routes) {
      const bundles=new Map(), bends=new Map();
      const key=p=>p && [p.x,p.y,p.w,p.h].join(",");
      for (const item of routes) {
        const a=key(item.a), b=key(item.b);
        if (!a || !b) continue;
        const pair=a+"|"+b;
        if (!bundles.has(pair)) bundles.set(pair,[]);
        bundles.get(pair).push(item);
      }
      for (const bundle of bundles.values()) {
        if (bundle.length<2) continue;
        bundle.sort((a,b)=>a.mark.localeCompare(b.mark));
        const spacing=dense?Math.min(36,96/(bundle.length-1)):80;
        bundle.forEach((item,i)=>bends.set(item,(i-(bundle.length-1)/2)*spacing));
      }
      return bends;
    }
    // Keep navigation out of the dependency graph, edge lengths and path selection.
    const inputs = new Map(items.map(n=>[n.id,[]]));
    for (const e of plan.edges) {
      if (adopted(e)) {
        inputs.get(e.target).push(points.get(e.source));
      }
    }
    function firstPoints(includeTasks) {
      const starts=new Set(), seen=new Map();
      function visit(n) {
        if (n.status==="met" || (n!==root && n.required!==true)) return false;
        if (seen.has(n.id)) return seen.get(n.id);
        seen.set(n.id,false);
        let prior=false;
        // Visit every input even when another branch already has a starting point.
        for (const parent of inputs.get(n.id)) if (visit(parent)) prior=true;
        const inPlane=includeTasks || n.kind==="goal";
        const pending=verifying(n) || (!awaitingGoal && (n.status==="unmet" || n.status==="unverified"));
        if (inPlane && !prior && pending && located(n)) starts.add(n.id);
        seen.set(n.id,prior || inPlane);
        return prior || inPlane;
      }
      visit(root);
      return starts;
    }
    const front=firstPoints(false), side=firstPoints(true);
    // Membership identifies the recommended goal. Only real adopted edges
    // can identify its immediate destinations.
    if(!awaitingGoal && next.length){
      const goal=points.get(next[0].owner);
      const ahead=new Set(plan.edges.filter(e=>e.source===goal.id && adopted(e) &&
        points.get(e.target).kind==="goal").map(e=>e.target));
      for(const id of ahead) labels.get(id).b.setAttribute("data-ahead","true");
      const forward=plan.edges.filter(e=>e.source===goal.id && ahead.has(e.target) && advances(routeKind(e)));
      const related=[...ahead].filter(id=>!forward.some(e=>e.target===id));
      const route=tags.get(goal.id)+(forward.length?" → "+forward.map(e=>tags.get(e.target)).join("、"):"")+
        (related.length?" · 関連 "+related.map(id=>tags.get(id)).join("、"):"");
      branchTitle.textContent=goal.title;
      branch.append(part("strong","","推奨の枝　"+route),branchTitle);
    }
    if (!awaitingGoal && !next.length) {
      const check=items.find(n=>side.has(n.id) && verifying(n));
      if (check) {
        suggestion.append(button("利用結果を確認　"+named(check),"next",()=>choose(check.id)),
          part("span","",check.criterion || status(check)));
      } else suggestion.append(part("span","","次の一手は未確定"));
    }
    const guides=[...new Set([...front,...side])].map(id=>{
      const line=svg("path",regions,{class:"space-guide","data-guide":id});
      svg("title",line).textContent="現在地からの案内 · "+named(points.get(id));
      return {id,line,arrow:svg("path",regions,{class:"space-guide space-tip"})};
    });
    const axisLine = svg("path",regions,{class:"space-axis"});
    const set = (el,attrs) => {
      for (const [k,v] of Object.entries(attrs)) el.setAttribute(k,String(v));
    };
    const visible = (el,on) => el.setAttribute("visibility",on?"visible":"hidden");
    const frameRequest = window.requestAnimationFrame?.bind(window);
    const motion = window.matchMedia?.("(prefers-reduced-motion: reduce)");
    const px = n => n+"px";
    const position = (el,x,y) => { el.style.left=px(x); el.style.top=px(y); };
    const world = items.filter(located);
    const minX = Math.min(0,...world.map(n=>n.x)), maxX = Math.max(0,...world.map(n=>n.x));
    const span = Math.max(1,maxX-minX);
    const high = Math.max(1,...world.map(n=>Math.hypot(n.y,n.z)));
    let width, height, unit, unitX, baseline, left, labelWidth;
    const xy = (n,c,s) => ({x:left+n.x*unitX, y:baseline-(n.y*c+n.z*s)*unit});
    function measure() {
      const w = viewport.clientWidth;
      if (!w || !viewport.clientHeight) return;
      // Fit both endpoints independently of the task count.
      width=w-2;
      labelWidth=w<640?40:w<940?64:100;
      unitX=Math.max(1,width-64)/span;
      baseline=viewport.clientHeight-48;
      unit=(baseline-36)/high;
      left = (width-span*unitX)/2-minX*unitX;
      canvas.style.width=px(width);
      canvas.style.zoom=String(zoom);
      for (const {b} of labels.values()) b.style.width=px(labelWidth);
      for (const {label} of boxes.values()) label.style.width=px(labelWidth);
      ready=true;
      draw();
      if (pending) {
        [viewport.scrollLeft,viewport.scrollTop]=pending;
        pending=null;
      }
    }
    // Intersect a ray with the group boundary. Task endpoints always use their own dot.
    function end(a,b,sign) {
      const dx=b.x-a.x, dy=b.y-a.y;
      if (!dx && !dy) return {x:a.x+sign*(a.w || a.r || 6),y:a.y};
      const t=a.w ? Math.min(a.w/Math.abs(dx),a.h/Math.abs(dy)) : (a.r || 6)/Math.hypot(dx,dy);
      return {x:a.x+dx*t,y:a.y+dy*t};
    }
    function link(a,b,bend,occupied,split=false,forward=false) {
      let start=end(a,b,-1), tip=end(b,a,1);
      const dx=tip.x-start.x, dy=tip.y-start.y;
      const length=Math.hypot(dx,dy);
      const k=length<18 && !split ? 36 : bend;
      let cx=(start.x+tip.x)/2-(length?dy/length:0)*k;
      let cy=(start.y+tip.y)/2+(length?dx/length:1)*k;
      // Aim each arrow at the boundary along its own tangent.
      if (split && length) {
        start=end(a,{x:cx,y:cy},-1);
        tip=end(b,{x:cx,y:cy},1);
      }
      if (forward) {
        // Close points and overlapping frames can swap the clipped endpoints.
        // Use parallel rim ports on the side with more room.
        if (start.x>=tip.x) {
          const side=a.y+b.y<baseline ? 1 : -1;
          start={x:a.x,y:a.y+side*(a.h || a.r || 6)};
          tip={x:b.x,y:b.y+side*(b.h || b.r || 6)};
          cy=(side>0?Math.max:Math.min)(start.y,tip.y)+side*18+bend;
        }
        // The two control differences determine dx/dt over the whole curve.
        if (cx<=start.x || cx>=tip.x) cx=(start.x+tip.x)/2;
      }
      // Bound the spacing along the quadratic by its maximum speed. Cover the
      // entire stroke and arrowhead even on a wide, shallow projection.
      {
        const speed=2*Math.max(Math.hypot(cx-start.x,cy-start.y),Math.hypot(tip.x-cx,tip.y-cy));
        const steps=Math.max(1,Math.ceil(speed/8));
        for(let j=0;j<=steps;j++){
          const t=j/steps,u=1-t;
          occupied.push({x:u*u*start.x+2*u*t*cx+t*t*tip.x-8,
            y:u*u*start.y+2*u*t*cy+t*t*tip.y-8,w:16,h:16});
        }
        if(forward) occupied.push({x:tip.x-11,y:tip.y-11,w:22,h:22});
      }
      const theta=Math.atan2(tip.y-cy,tip.x-cx);
      const arm=angle=>[tip.x-8*Math.cos(angle),tip.y-8*Math.sin(angle)].join(" ");
      return ["M "+start.x+" "+start.y+" Q "+cx+" "+cy+" "+tip.x+" "+tip.y,
        "M "+arm(theta-.48)+" L "+tip.x+" "+tip.y+" "+arm(theta+.48),
        {x:(start.x+2*cx+tip.x)/4,y:(start.y+2*cy+tip.y)/4}];
    }
    // Separate hit targets, never the projected coordinates. Penalize slots on
    // routes and exclude all dots, even when several points share a position.
    function placeMarkers(coords,occupied,bounds) {
      const front=angle===0;
      const frontWidth=width<640?Math.min(54,Math.floor((width-9)/6)-4):labelWidth*1.5;
      const slotWidth=Math.max(1,Math.min(front?frontWidth:labelWidth,width-10));
      const slots=[], h=front?40:28;
      const gap=width<640?2:4;
      const row=(y,start=5)=>{
        const band=occupied.filter(r=>y<r.y+r.h && y+h>r.y);
        const cells=[];
        for(let x=start;x+slotWidth<=width-4;x+=slotWidth+gap){
          let cost=0;
          for(const r of band){
            if(x>=r.x+r.w || x+slotWidth<=r.x) continue;
            if(r.w>=20){cost=Infinity;break;}
            cost+=450;
          }
          if(Number.isFinite(cost)) cells.push({x,y,cost});
        }
        return cells;
      };
      for(let y=4;y+h<height-4;y+=h+gap) slots.push(...row(y));
      // A dense row can lose two slots to a single point on a cell boundary.
      // Try other grid origins before pushing labels beyond the viewport.
      if(slots.length<coords.size+bounds.size){
        slots.length=0;
        for(let y=4;y+h<height-4;y+=h+gap){
          let best=row(y);
          for(let x=5+gap;x<5+slotWidth;x+=gap){
            const candidate=row(y,x);
            if(candidate.length>best.length) best=candidate;
          }
          slots.push(...best);
        }
      }
      // A fixed grid can waste a whole row on two dots near its boundaries.
      // Fill the gaps between already placed markers before extending the map.
      const fixed=occupied.filter(r=>r.w>=20);
      function fillGap(w){
        for(let y=3;y+h<=height-3;y+=2) for(let x=3;x+w<=width-3;x+=2){
          if(!fixed.some(r=>x<r.x+r.w && x+w>r.x && y<r.y+r.h && y+h>r.y)){
            slots.push({x,y,cost:0});
            return;
          }
        }
      }
      function place(id,p,b,short,leader,group){
        // Reserve one line for "枠 終点" and two-digit task codes such as
        // "T13›終点". Only the label grows, never its projected anchor.
        const n=points.get(id);
        const terminal=group?id===root.id:n.owner===root.id;
        const w=terminal?Math.max(54,slotWidth):slotWidth;
        let best=-1,score=Infinity;
        slots.forEach(({x,y,cost},i)=>{
          if(w>slotWidth && (x+w>width-3 || fixed.some(r=>
            x<r.x+r.w && x+w>r.x && y<r.y+r.h && y+h>r.y))) return;
          // Prefer a clear slot to any crossing, then minimise leader length.
          const distance=(x+w/2-p.x)**2+(y+h/2-p.y)**2+cost+(cost?width*width+height*height:0);
          if(distance<score){best=i;score=distance;}
        });
        if(best<0){
          best=slots.length;
          fillGap(w);
          if(best===slots.length){
            slots.push({x:5,y:height+4,cost:0});
            height+=h+8;
          }
        }
        const {x,y}=slots.splice(best,1)[0];
        if(w>slotWidth) for(let i=slots.length-1;i>=0;i--){
          const s=slots[i];
          if(s.x<x+w+2 && s.x+slotWidth>x-2 && s.y<y+h+2 && s.y+h>y-2) slots.splice(i,1);
        }
        fixed.push({x:x-2,y:y-2,w:w+4,h:h+4});
        const limit=Math.max(3,Math.floor((w-8)/12))*(front?2:1);
        const text=fragment(n,limit);
        if(short.textContent!==text) short.textContent=text;
        if(!dense && !group && marks.has(id) && n.kind==="goal"){
          const tag=tags.get(id)+(front?"":" ");
          if(b.firstChild.textContent!==tag) b.firstChild.textContent=tag;
        }
        if(n.kind==="task"){
          const code=tags.get(id)+"›"+tags.get(n.owner);
          if(b.firstChild.textContent!==code) b.firstChild.textContent=code;
        }
        const active=id===selected || id===points.get(selected).owner;
        b.setAttribute("data-owner",String(active && n.kind==="goal"));
        if(group) b.setAttribute("data-next",String(!awaitingGoal && id===next[0]?.owner));
        position(b,x,y);
        b.style.width=px(w);
        b.style.height=px(h);
        const from=group?end(p,{x:x+w/2,y:y+h/2},1):p;
        set(leader,{x1:from.x,y1:from.y,x2:Math.max(x,Math.min(x+w,from.x)),y2:Math.max(y,Math.min(y+h,from.y)),
          "data-selected":active,"data-next":b.getAttribute("data-next")});
      }
      for(const [id,p] of coords){
        const {b,short}=labels.get(id);
        place(id,p,b,short,point.get(id).leader,false);
      }
      for(const [id,p] of bounds){
        const {label,short,leader}=boxes.get(id);
        place(id,p,label,short,leader,true);
      }
    }
    function draw() {
      if (!ready) return;
      const rad=angle*Math.PI/180, c=angle===90 ? 0 : Math.cos(rad), s=Math.sin(rad);
      const coords=new Map(), bounds=new Map();
      canvas.setAttribute("data-angle",String(angle));
      set(axisLine,{d:"M "+left+" 22 V "+baseline+" H "+(width-12)});
      set(origin,{cx:left,cy:baseline});
      position(current,Math.max(4,left-60),baseline+15);
      const caption={x:Math.max(0,left-65),y:baseline+5,w:80,h:36};
      const occupied=[caption];
      let historyX=caption.x+caption.w;
      {
        // Every guide starts on the ring. Reserve its first 24px in any
        // direction, plus stroke clearance, in both grid and gap placement.
        const clear=originRadius+24+4;
        occupied.push({x:left-clear,y:baseline-clear,w:2*clear,h:2*clear});
      }
      for (const n of items) {
        const {dot,leader}=point.get(n.id);
        const {b}=labels.get(n.id);
        const show=located(n) && (n.kind==="goal" || angle>0);
        visible(dot,show);
        visible(leader,show);
        b.hidden=!show;
        if (!show) continue;
        const p=xy(n,c,s);
        coords.set(n.id,p);
        set(dot,{cx:p.x,cy:p.y,"data-selected":n.id===selected,"data-met":n.status==="met"});
        occupied.push({x:p.x-10,y:p.y-10,w:20,h:20});
      }
      for (const [id,{area,label,leader}] of boxes) {
        visible(leader,angle>0);
        label.hidden=angle===0;
        area.hidden=angle===0;
        area.title=named(points.get(id));
        if (area.hidden) continue;
        const ps=groups.get(id).map(t=>coords.get(t.id)).filter(Boolean);
        const xs=ps.map(p=>p.x), ys=ps.map(p=>p.y);
        const x=Math.min(...xs)-19,y=Math.min(...ys)-19;
        const w=Math.max(...xs)+19-x,h=Math.max(...ys)+19-y;
        position(area,x,y);
        area.style.width=px(w);
        area.style.height=px(h);
        area.setAttribute("data-active",String(id===(points.get(selected).owner || selected)));
        area.setAttribute("data-next",String(!awaitingGoal && id===next[0]?.owner));
        bounds.set(id,{x:x+w/2,y:y+h/2,w:w/2,h:h/2});
      }
      const fromCurrent=new Set();
      // Resolve endpoints before bundling so split curves use the same ports.
      for (const item of lines) {
        const {source,target}=item.e;
        item.a=item.kind==="current" ? coords.get(source) : bounds.get(source) || coords.get(source);
        item.b=bounds.get(target) || coords.get(target);
        // A hidden task in XY cannot replace the visible goal's guide.
        if (item.kind==="current" && item.a && item.b) fromCurrent.add(target);
        // Task envelopes need not be ordered like their goals.
        if (item.forward && item.a && item.b && item.a.x>=item.b.x) {
          item.a=coords.get(source);
          item.b=coords.get(target);
        }
      }
      // Multiple confirmed prerequisites can share the origin in either plane.
      const bends=splitRoutes(dense || (angle===90 && marks.size) ? lines :
        lines.filter(item=>item.kind==="current"));
      for (const item of lines) {
        const {e,line,arrow,badge,mark}=item;
        const {a,b,forward}=item;
        visible(line,!!(a && b));
        visible(arrow,!!(forward && a && b));
        if (badge) visible(badge,!!(a && b && angle===90));
        if (!a || !b) continue;
        const bend=bends.get(item) ?? (e.relation==="alternative"?(e.selected===false?36:-36):0);
        const [d,tip,mid]=link(a,b,bend,occupied,bends.has(item),forward);
        if (badge && angle===90) {
          const w=mark.length*12+10;
          // A history loop at the origin can put its midpoint over the caption.
          // Reserve adjacent space for the text only, keeping the curve intact.
          if(item.kind==="past" && mid.x+w/2>caption.x && mid.x-w/2<caption.x+caption.w &&
             mid.y+12>caption.y && mid.y-12<caption.y+caption.h){
            mid.x=historyX+w/2;
            mid.y=caption.y+caption.h/2;
            historyX+=w;
          }
          set(badge,mid);
          occupied.push({x:mid.x-w/2,y:mid.y-12,w,h:24});
        }
        set(arrow,{d:tip});
        set(line,{d,
          "data-ends":(a.w?"frame":"point")+"-"+(b.w?"frame":"point")});
      }
      for (const {id,line,arrow} of guides) {
        const show=(angle===0 ? front : side).has(id) && !fromCurrent.has(id);
        visible(line,show);
        const forward=show && coords.get(id).x>left;
        visible(arrow,forward);
        if (!show) continue;
        const [d,tip]=link({x:left,y:baseline,r:originRadius},coords.get(id),-22,occupied,false,forward);
        set(line,{d});
        set(arrow,{d:tip});
      }
      const target=coords.get(selected);
      visible(ring,!!target && points.get(selected).kind==="task");
      if(target) set(ring,{cx:target.x,cy:target.y});
      height=viewport.clientHeight-2;
      placeMarkers(coords,occupied,bounds);
      canvas.style.height=px(height);
      set(vector,{width,height});
    }

    function describe() {
      const n=points.get(selected);
      const owner=n.kind==="task"?n.owner:n.id;
      picker.value=selected;
      plane.textContent=depth?"XZ · ↑ 重要度":"XY · ↑ 必要性";
      undo.disabled=!depth;
      const forecast=n.kind==="task" && axis(n.preview);
      estimate.textContent=n.kind==="task"?"選択中 · "+prefix(n)+"確認後の予測 "+percent(n.preview):"";
      preview.hidden=!forecast;
      if (forecast) preview.style.width=n.preview+"%";
      factor.textContent=Math.round(zoom*100)+"%";
      {
        hoverPoint=focusPoint=null;
        readPoint();
        // Keep the two reference goals fixed even when a different task is selected.
        canvas.setAttribute("data-task",String(n.kind==="task"));
        if(dense && next.length && !awaitingGoal)
          suggestion.firstChild.textContent="次の一手　"+(depth?"":tags.get(next[0].owner)+" › ")+named(next[0]);
      }
      const trail=new Set([selected]);
      // Follow incoming and outgoing paths separately, never turning into a sibling.
      const active=new Set();
      for (const reverse of [false,true]) {
        const seen=new Set([selected]);
        for (const id of seen) for (const {e} of lines) {
          if ((reverse?e.target:e.source)!==id || (dense && !adopted(e))) continue;
          active.add(e);
          const to=reverse?e.source:e.target;
          seen.add(to);
          trail.add(to);
        }
      }
      // At the destination, emphasize required routes from the recommended goal.
      const recommended=new Set();
      if(n===root && next.length && !awaitingGoal){
        const reached=new Set([next[0].owner]);
        for(const id of reached) for(const {e} of lines) {
          if(e.source!==id || !adopted(e)) continue;
          recommended.add(e);
          reached.add(e.target);
        }
      }
      const contacts=new Set();
      for (const {line,arrow,e,badge,forward} of lines) {
        {
          const direct=n===root ? recommended.has(e) :
            adopted(e) && active.has(e) && (e.source===n.id || e.target===n.id);
          if(direct && n.kind==="task") contacts.add(e.source===selected?e.target:e.source);
          const branch=active.has(e) && (n!==root || (!tasks.length && forward));
          for(const el of [line,arrow]) {
            el.setAttribute("data-weight",direct?"focus":branch?"branch":"base");
            if(direct) paths.append(el);
          }
        }
        if (badge) badge.setAttribute("data-path",String(active.has(e)));
        for (const part of [line,arrow]) part.setAttribute("data-path",String(active.has(e)));
      }
      for (const [ref,{b}] of labels) {
        b.setAttribute("aria-pressed",String(ref===selected));
        b.setAttribute("data-path",String(trail.has(ref)));
        {
          const connected=String(contacts.has(ref));
          b.setAttribute("data-contact",connected);
          point.get(ref).leader.setAttribute("data-contact",connected);
          boxes.get(ref)?.area.setAttribute("data-contact",connected);
        }
        b.setAttribute("data-next",String(!awaitingGoal && ref===(depth?next[0]?.id:next[0]?.owner)));
      }
      const headline=part("div","space-heading","");
      headline.append(part("strong","",named(n)),button("担当・条件と記録","people",()=>showGoal(owner)));
      const info=part("div","space-data","");
      info.append(part("span","",status(n)+(n.required===true?" · 必須経路":"")+
        (actionable(n)?" · 着手可能":"")),
        part("span","",n===root ? "終点座標 X "+value(n.x)+"　Y "+value(n.y)+"　Z "+value(n.z) :
          "X "+value(n.x)+"　必要性 Y "+value(n.y)+(n.kind==="task"?"　重要度 Z "+value(n.z):"")),
        part("span","","点距離 "+value(n.distance)+"　残りX "+value(n.remaining_x)));
      if (n.kind==="goal") {
        const owned=groups.get(n.id) || [];
        if (depth && !owned.length) info.append(part("span","","所属タスクなし"));
      }
      if (!located(n)) info.append(part("strong","","座標未評価のため図には配置していません"));
      const facts=part("div","space-facts","");
      for (const [label,body] of [["可能になること",n.effect],["達成条件",n.criterion],
          [n===root?"終点の根拠":n.kind==="task"?"重要度の根拠":"必要性の根拠",n.reason]]) {
        const row=part("div","","");
        row.append(part("small","",label),part("span","",body || "未登録"));
        facts.append(row);
      }
      const links=part("div","space-links","");
      for (const e of plan.edges) if (e.source===selected || e.target===selected) {
        const out=e.source===selected, t=points.get(out?e.target:e.source);
        const kind=routeKind(e);
        const role=advances(kind) || kind==="required" ? (out?"開く先":"前提") :
          e.relation==="alternative" && !e.selected ? (out?"候補先":"候補元") : (out?"貢献先":"貢献元");
        const origin=kind==="past"?" · 履歴":kind==="current"?" · 現在地発":"";
        links.append(button(role+" · "+relation(e)+origin+" · "+named(t)+"（辺長 "+value(e.length)+"）",
          "edge:"+e.source+":"+e.target,()=>choose(t.id)));
      }
      if (depth && n.kind==="goal") {
        for (const task of groups.get(n.id) || []) {
          if (plan.edges.some(e=>e.source===task.id && e.target===n.id)) continue;
          links.append(button("所属タスク · "+named(task),"owned:"+task.id,()=>choose(task.id)));
        }
      }
      if (n.kind==="task") info.append(part("span","","所属目標　"+named(points.get(owner))+
        " · 確認後の予測 "+percent(n.preview)));
      detail.replaceChildren(headline,info,facts,links);
    }

    function scale(value) {
      if (!ready) return;
      const w=viewport.clientWidth, h=viewport.clientHeight;
      const ratio=value ? Math.min(3,Math.max(.25,value)) : Math.min(1,(w-8)/width,(h-8)/height);
      if (!(ratio>0)) return;
      const [x,y]=offset();
      const old=zoom;
      zoom=ratio;
      canvas.style.zoom=String(zoom);
      factor.textContent=Math.round(zoom*100)+"%";
      viewport.scrollLeft=value?(x+w/2)*zoom/old-w/2:0;
      viewport.scrollTop=value?(y+h/2)*zoom/old-h/2:0;
      draw();
    }
    function turn(toDepth) {
      if (toDepth && !depth && !back) back={offset:offset(),zoom,ref:selected};
      depth=toDepth;
      if (!depth && back) {
        selected=points.has(back.ref)?back.ref:root.id;
        zoom=back.zoom;
        canvas.style.zoom=String(zoom);
      }
      if (frame!==null) window.cancelAnimationFrame(frame);
      const from=angle, end=depth?90:0;
      const trigger=document.activeElement;
      describe();
      const finish=()=>{
        frame=null;
        angle=end;
        draw();
        if (!depth && back) {
          [viewport.scrollLeft,viewport.scrollTop]=back.offset;
          back=null;
        }
        const target=labels.get(selected).b;
        if (!section.hidden && !popup && (document.activeElement===trigger ||
            document.activeElement===document.body || !trigger?.isConnected)) {
          (target.hidden?picker:target).focus({preventScroll:true});
        }
      };
      if (from===end || !frameRequest || motion?.matches) return finish();
      let start;
      function tick(now) {
        start ??= now;
        const t=Math.min(1,(now-start)/200);
        if (t===1 || motion?.matches) return finish();
        angle=from+(end-from)*t*t*(3-2*t);
        draw();
        frame=frameRequest(tick);
      }
      frame=frameRequest(tick);
    }
    function choose(id) {
      const n=points.get(id);
      if (!n) return;
      selected=id;
      if (n.kind==="task" && !depth && !back) back={offset:offset(),zoom,ref:n.owner};
      if (n.kind==="goal" && back) back.ref=n.id;
      turn(n!==root);
    }
    section.onkeydown=event=>{
      if (event.key==="Escape" && depth && event.target!==picker) {
        event.preventDefault();
        turn(false);
      }
    };
    viewport.onkeydown=event=>{
      if (event.key==="Escape") return;
      const delta={ArrowRight:1,ArrowDown:1,ArrowLeft:-1,ArrowUp:-1}[event.key];
      if (!delta || event.target===viewport) return;
      const buttons=[...labels.values()].map(l=>l.b).filter(b=>!b.hidden);
      const index=buttons.indexOf(event.target);
      if (index<0) return;
      event.preventDefault();
      buttons[(index+delta+buttons.length)%buttons.length].focus();
    };
    function refresh(records,model) {
      activity.clear();
      for (const i of model.instructions) {
        const a=records.get(i.display_ref);
        if (!i.goal || !a || a.project!==model.project_label) continue;
        if (!activity.has(i.goal)) activity.set(i.goal,new Set());
        activity.get(i.goal).add(a.signal);
      }
      for (const n of items) {
        const label=labels.get(n.id);
        const signals=activity.get(n.id);
        const text=[n===root?"最終":n.kind==="task"?"Z "+value(n.z):"Y "+value(n.y),
          n.required===true?"必須":"",status(n),actionable(n)?"着手可能":"",
          ...signals || []].filter(Boolean).join(" · ");
        if (label.note.textContent!==text) label.note.textContent=text;
      }
      readPoint();
    }
    const observer=new ResizeObserver(measure);
    observer.observe(viewport);
    for (const {b} of labels.values()) observer.observe(b);
    for (const {label} of boxes.values()) observer.observe(label);
    describe();
    return {camera,zoom:()=>zoom,positionInMap:offset,refresh,observer,
      restoreFocus:()=>{const b=labels.get(selected).b; (b.hidden?picker:b).focus({preventScroll:true});},
      resume:()=>{if (!ready || pending) measure();},
      highlight:()=>{},
      focus:id=>{
        if (!points.has(id)) return focusOutside(id);
        selectProject(board.display_ref);
        const chosen=points.get(selected);
        const b=(chosen.owner || selected)===id ? labels.get(selected).b : nodes.get(id);
        if (b) (b.hidden?picker:b).focus({preventScroll:true});
      },
      retire:()=>{if(frame!==null) window.cancelAnimationFrame(frame);}
    };
  }

  function projectMap(board, goals, previous) {
    const section = purposePart("section", "goal-tree", "");
    const nodes = new Map(), children = new Map(), steps = new Map();
    const badges = new Map();
    const pending = board.instructions.filter(i => !i.goal);
    const inbox = purposePart("section", "goal-tree", "");
    const name = board.project_label || "案件未指定";
    section.append(purposePart("h4", "", name));
    inbox.append(purposePart("h4", "", name + " · 未整理 " + pending.length + "件"));
    const outside = disclosure("outside:" + board.display_ref,
      board.project_label ? "図外の目標" : "所属確認待ちの個別目標", "map-panel");
    const root = board.steps.find(s => s.relation === "root");
    if (!root) inbox.append(purposePart("p", "", board.project_label ? "到達点を確認してください" : "所属を確認してください"));
    const viewport = purposePart("div", "branch-viewport", "");
    viewport.tabIndex = 0;
    viewport.setAttribute("role", "region");
    viewport.setAttribute("aria-label", name + "の目標の関係図");
    const canvas = purposePart("div", "branch-grid", "");
    viewport.append(canvas);
    const svg = tag => document.createElementNS("http://www.w3.org/2000/svg", tag);
    const lines = svg("svg");
    lines.setAttribute("aria-hidden", "true");
    for (const step of board.steps) {
      steps.set(step.goal, step);
      for (const {parent} of incoming(step)) {
        if (!children.has(parent)) children.set(parent, []);
        children.get(parent).push(step.goal);
      }
    }
    function focus(id) {
      const node = nodes.get(id);
      if (!node) return;
      if (steps.get(id).relation === "outside") outside.open = true;
      else selectProject(board.display_ref);
      node.focus({preventScroll:true});
      node.scrollIntoView({block:"nearest", inline:"center"});
    }
    function makeNode(id, depth) {
      const step = steps.get(id), goal = goals.get(id);
      const button = purposePart("button", goal.archived ? "goal-history-link" : "goal-step", "");
      const key = (goal.archived ? "history-goal:" : "branch:") + id;
      button.type = "button";
      button.setAttribute("data-map-key", key);
      const relation = relationLabel[step.relation];
      button.append(
        purposePart("span", "branch-label", (depth ? "第" + depth + "段 · " : "") + relation),
        purposePart("strong", "", goal.title),
        purposePart("span", "branch-status", (goal.archived ? "履歴 · " : "") + goalVerdict[goal.status] +
          (step.last_met && goal.status !== "met" ? " · 達成履歴あり" : "")));
      button.setAttribute("aria-haspopup", "dialog");
      if (depth && !goal.archived) {
        const badge = purposePart("span","branch-activity","");
        badges.set(id, badge);
        button.append(badge);
      }
      button.onclick = () => showGoal(id);
      button.onkeydown = event => {
        const peers = children.get(step.parent) || [];
        const index = peers.indexOf(id);
        const target = {ArrowUp:step.parent, ArrowDown:children.get(id)?.[0],
          ArrowLeft:peers[index-1], ArrowRight:peers[index+1]}[event.key];
        if (target && !event.altKey && !event.metaKey && !event.ctrlKey) { event.preventDefault(); focus(target); }
      };
      nodes.set(id, button);
      return button;
    }
    // Longest-path ranks keep every arrow descending. A private blank grid
    // cell carries a long edge through each intervening rank, clear of cards.
    const layers = [], routes = [], cells = new Map();
    function cell(rank, element) {
      const layer = layers[rank] ||= [];
      const point = {rank, element, above:[], below:[], index:layer.length};
      layer.push(point);
      return point;
    }
    function assign(step) {
      if (cells.has(step.goal)) return cells.get(step.goal);
      const parents = incoming(step).map(edge => assign(steps.get(edge.parent)));
      const rank = Math.max(-1, ...parents.map(p => p.rank)) + 1;
      const child = cell(rank, makeNode(step.goal, rank+1));
      cells.set(step.goal, child);
      incoming(step).forEach((edge, i) => {
        const points = [parents[i]];
        for (let level = parents[i].rank+1; level < rank; level++) {
          points.push(cell(level, purposePart("div", "edge-lane", "")));
        }
        points.push(child);
        for (let j=1; j<points.length; j++) {
          points[j-1].below.push(points[j]);
          points[j].above.push(points[j-1]);
        }
        const path = svg("path");
        path.setAttribute("data-parent", edge.parent);
        path.setAttribute("data-child", step.goal);
        path.setAttribute("data-relation", edge.relation);
        routes.push({points, path, child:step.goal});
        lines.append(path);
      });
      return child;
    }
    function portFraction(index, count) {
      return (index+1)/(count+1);
    }
    function layout() {
      for (const step of board.steps) if (step.relation !== "outside") assign(step);
      // Sort neighbours around their mean position in the adjacent rank.
      for (const direction of ["above","below","above"]) {
        for (const layer of direction === "above" ? layers : [...layers].reverse()) {
          for (const point of layer) {
            const group = point[direction];
            point.center = group.reduce((sum,p) => sum+p.index, 0) / (group.length || 1);
          }
          layer.sort((a,b) => a.center-b.center);
          layer.forEach((p,i) => { p.index = i; });
        }
      }
      // Freeze port order before producing either labels or SVG paths.
      for (const layer of layers) for (const p of layer) {
        for (const side of [p.above,p.below]) side.sort((a,b) => a.index-b.index);
      }
      for (const [ref,p] of cells) {
        if (p.above.length < 2) continue;
        const strip = purposePart("span","join-labels","");
        const incomingRoutes = routes.filter(r => r.child === ref);
        for (const [i,parent] of p.above.entries()) {
          const edge = incomingRoutes.find(r => r.points.at(-2) === parent);
          const label = relationLabel[edge.path.getAttribute("data-relation")];
          const caption = purposePart("span","",label);
          caption.style.left = (100*portFraction(i,p.above.length))+"%";
          strip.append(caption);
        }
        p.element.children[0].textContent = "第" + (p.rank+1) + "段 · 合流";
        p.element.replaceChildren(strip, ...Array.from(p.element.children));
      }
      const widest = Math.max(...layers.map(layer => layer.length));
      const ports = Math.max(...[...cells.values()].map(p => Math.max(p.above.length, p.below.length)));
      if (ports > 4) canvas.style.gridAutoColumns = Math.max(8, (ports+1)*1.4)+"rem";
      for (const layer of layers) for (const p of layer) {
        p.element.style.gridColumn = (1+widest-layer.length+p.index*2) + " / span 2";
        p.element.style.gridRow = String(p.rank+1);
        canvas.append(p.element);
      }
    }
    let observer;
    let drawn = false;
    // Read offsets before detaching the previous canvas.
    let saved = previous?.hasRoot ? previous.positionInMap() : null;
    const positionInMap = () => saved || [viewport.scrollLeft,viewport.scrollTop];
    let zoom = previous?.zoom() || 1;
    const controls = purposePart("div","map-tools","");
    const percent = purposePart("output","","");
    function setZoom(value) {
      zoom = Math.min(3, Math.max(.001, value));
      canvas.style.zoom = String(zoom);
      percent.textContent = (zoom*100).toFixed(zoom < .1 ? 1 : 0) + "%";
    }
    function scale(factor) {
      const {scrollLeft:x,scrollTop:y,clientWidth:w,clientHeight:h} = viewport;
      const old = zoom;
      setZoom(factor === 1 ? 1 : factor ? zoom*factor : Math.min(1,
        (w-24)/canvas.offsetWidth, (h-24)/canvas.offsetHeight));
      viewport.scrollLeft = factor ? (x+w/2)*zoom/old-w/2 : 0;
      viewport.scrollTop = factor ? (y+h/2)*zoom/old-h/2 : 0;
      draw();
    }
    function draw() {
      const {width} = canvas.getBoundingClientRect();
      if (!width) return;
      if (saved) {
        [viewport.scrollLeft, viewport.scrollTop] = saved;
        saved = null;
      } else if (!drawn) {
        viewport.scrollLeft = Math.max(0, (width - viewport.clientWidth)/2);
      }
      drawn = true;
      // Measure the canvas and nodes in the same post-scroll coordinate space.
      const rect = canvas.getBoundingClientRect();
      const boxes = new Map();
      for (const layer of layers) for (const p of layer) {
        const b = p.element.getBoundingClientRect();
        boxes.set(p, {x:(b.left-rect.left)/zoom, y:(b.top-rect.top)/zoom,
          w:b.width/zoom, h:b.height/zoom});
      }
      const port = (p, side, peer) => {
        const b = boxes.get(p);
        return b.x + b.w*portFraction(side.indexOf(peer),side.length);
      };
      for (const {points, path} of routes) {
        let d = "";
        for (let j=1; j<points.length; j++) {
          const a = points[j-1], b = points[j], box = boxes.get(a);
          const x = port(a,a.below,b), y = box.y+box.h;
          const end = port(b,b.above,a), top = boxes.get(b).y-2;
          const bend = (top-y)*.42;
          d += (j===1 ? "M " : " L ") + [x,y].join(" ") + " C " +
            [x,y+bend,end,top-bend,end,top].join(" ");
        }
        path.setAttribute("d", d + " m -5 -8 l 5 8 5 -8");
      }
    }
    function resume() {
      if (!root || section.hidden) return;
      if (saved) [viewport.scrollLeft, viewport.scrollTop] = saved;
      if (!drawn && canvas.offsetWidth) draw();
    }
    function highlight(id) {
      const trail = new Set();
      function trace(key) {
        if (trail.has(key) || !steps.has(key)) return;
        trail.add(key);
        for (const edge of incoming(steps.get(key))) trace(edge.parent);
      }
      trace(id);
      for (const [key, node] of nodes) {
        node.setAttribute("aria-pressed", String(key === id));
        node.setAttribute("data-trail", String(trail.has(key)));
      }
      for (const route of routes) route.path.setAttribute("data-trail", String(trail.has(route.child)));
    }
    function refresh(activity, model) {
      const states = new Map();
      for (const item of model.instructions) {
        const record = activity.get(item.display_ref);
        if (!item.goal || !record || record.project !== model.project_label) continue;
        if (!states.has(item.goal)) states.set(item.goal, new Set());
        states.get(item.goal).add(record.signal);
      }
      for (const [key, badge] of badges) {
        const signals = states.get(key);
        const labels = [...(signals || [])];
        const summary = labels.join(" · ") || "現在の作業情報なし";
        if (badge.textContent !== summary) badge.textContent = summary;
        badge.setAttribute("data-current", String(labels.some(s => s !== "状況不明")));
      }
    }
    const points = spacePlan(board, steps, root);
    const space = points && roadmapSpace(board, points, section, viewport, nodes, previous, focus);
    if (root && !space) {
      layout();
      setZoom(zoom);
      for (const [label,factor] of [["縮小",.8],["拡大",1.25],["等倍",1],["全体表示",0]]) {
        const button = purposePart("button","",label);
        button.type = "button";
        button.setAttribute("data-map-key","zoom:"+board.display_ref+":"+label);
        button.onclick = () => scale(factor);
        controls.append(button);
      }
      controls.append(percent);
      canvas.append(lines);
      section.append(controls,viewport);
      observer = new ResizeObserver(draw);
      observer.observe(canvas);
      for (const node of nodes.values()) observer.observe(node);
    }
    for (const step of board.steps) {
      if (step.relation === "outside" && !goals.get(step.goal)?.archived) outside.append(makeNode(step.goal, 0));
    }
    if (outside.children.length > 1) inbox.append(outside);
    const unresolved = board.project_label ? pending : board.instructions;
    const browser = unresolved.length ? workBrowser("pending:" + board.display_ref,
      board.project_label ? "未整理の依頼" : "所属確認待ちの依頼",
      unresolved, previous?.position?.(), true) : null;
    if (browser) inbox.append(browser.panel);
    const guidance = name + " · 全体ゴール未設定。担当はWorker一覧、個別目標は履歴で確認できます。";
    return {section, nodes, positionInMap, refresh, resume, guidance, hasRoot:Boolean(root), zoom:()=>zoom, inbox:inbox.children.length > 1 ? inbox : null, viewport, observer, highlight, focus, position:browser?.position, ...space};
  }

  let popup = null;
  let detailRef = null;

  function positionOf(view) {
    const port = projectViews.get(view.location.board).viewport;
    return {ref:view.goal.display_ref, board:view.location.board, outside:view.location.outside,
      left:port.scrollLeft, top:port.scrollTop, x:window.scrollX, y:window.scrollY};
  }

  function restoreMap(position, focus) {
    const board = projectViews.get(position.board);
    if (!board) return;
    if (focus && board.restoreFocus && !position.outside) board.restoreFocus();
    else if (focus) board.nodes.get(position.ref)?.focus({preventScroll:true});
    board.viewport.scrollLeft = position.left;
    board.viewport.scrollTop = position.top;
    if (window.scrollX !== position.x || window.scrollY !== position.y) window.scrollTo(position.x, position.y);
  }

  function placeHistoryPanels() {
    const active = [], history = [];
    for (const [ref, view] of goalViews) {
      view.panel.hidden = !view.archived && mappedGoals.has(ref) && ref !== detailRef;
      (view.archived ? history : active).push(view.panel);
    }
    place(byId("goal-list"), active);
    place(byId("archived-goals"), history);
  }

  function closeGoal(focus = true) {
    if (!popup) return;
    const position = popup;
    popup = null;
    const dialog = byId("goal-popup");
    dialog.close();
    dialog.replaceChildren();
    if (window.history?.state?.goalPopup) window.history.replaceState(null, "");
    if (focus) restoreMap(position, true);
  }

  function canVisit(person, registration) {
    return Boolean(person?.row && registration?.trim() && !["未分類", "所属不明", "案件未指定"].includes(registration) &&
      person.category !== "inactive_workers" &&
      person.item.project_label === registration);
  }

  function popupContents(view) {
    const {goal, registration} = view;
    const dialog = byId("goal-popup");
    const bar = purposePart("div", "popup-bar", "");
    const close = purposePart("button", "", "閉じる");
    close.type = "button";
    close.autofocus = true;
    close.onclick = () => closeGoal();
    dialog.oncancel = event => { event.preventDefault(); closeGoal(); };
    bar.append(purposePart("strong", "", "担当"), close);
    // Keep task bodies on the Worker card.
    const heading = purposePart("button", "text-button", goal.title + " › 条件・記録");
    heading.type = "button";
    heading.id = "popup-title";
    const routeKey = "goal-record:" + goal.display_ref;
    heading.setAttribute("data-map-key", routeKey);
    heading.onclick = () => {
      if (popup?.view !== view || !heading.isConnected) return;
      navigate(view.archived ? "goal-history" : "goal-list", routeKey);
      revealGoal(goal.display_ref, view.archived);
    };
    const people = purposePart("div", "popup-summary", "");
    const assignments = new Set(goal.nodes.flatMap(node => node.links.map(link => link.worker)));
    if (!assignments.size) people.append(purposePart("p", "", "現在の担当なし"));
    for (const ref of assignments) {
      const person = goalContext.people.get(ref);
      if (canVisit(person, registration)) {
        const label = person.item.worker_label;
        const key = "assignee:" + goal.display_ref + ":" + ref;
        const link = jump(label, person.row, key);
        const visit = link.onclick;
        if (goalContext.shared.has(ref)) {
          link.title = "兼務";
          link.setAttribute("aria-label", label + "（兼務）");
        }
        link.onclick = event => {
          const current = goalContext.people.get(ref);
          if (popup?.view !== view || !link.isConnected || !canVisit(current, registration) ||
              current.row !== person.row || !current.row.isConnected) return;
          visit.call(link, event);
        };
        people.append(link);
      } else {
        const reason = person?.category === "inactive_workers" ? "停止済み" : "所属確認待ち";
        people.append(purposePart("p", "", (person?.item.worker_label || "担当情報なし") + " · " + reason));
      }
    }
    dialog.replaceChildren(bar, heading, people);
    popup.view = view;
    popup.shared = goalContext.shared;
    return close;
  }

  function showGoal(ref, position) {
    const view = goalViews.get(ref);
    if (!view?.location || !projectViews.get(view.location.board)?.nodes.has(ref)) return false;
    if (position && (position.board !== view.location.board || position.outside !== view.location.outside)) return false;
    if (popup) closeGoal(false);
    if (!view.location.outside) selectProject(view.location.board);
    selectedBranch = ref;
    for (const board of projectViews.values()) board.highlight(ref);
    popup = position ? {...position} : positionOf(view);
    popupContents(view);
    const dialog = byId("goal-popup");
    dialog.showModal();
    dialog.scrollTop = position?.scroll || 0;
    restoreMap(popup, false);
    return true;
  }

  // A record link opens the single history panel. A restore receipt returns to the map.
  function revealGoal(ref, archived, fromReceipt = false) {
    const selected = goalViews.get(ref);
    if (!selected || selected.archived !== archived) return false;
    if (fromReceipt && !archived && selected.location && showGoal(ref)) return true;
    detailRef = ref;
    selectedBranch = ref;
    for (const view of projectViews.values()) view.highlight(ref);
    for (const [id, view] of goalViews) {
      view.panel.hidden = !view.archived && mappedGoals.has(id) && id !== ref;
      view.panel.open = id === ref;
      view.panel.ontoggle();
    }
    const heading = selected.panel.children[0];
    heading.focus({preventScroll:true});
    (fromReceipt ? selected.panel : heading).scrollIntoView({block:"start"});
    return true;
  }

  let goalViews = new Map();
  function goalDiagram(goal, buttons, key, diagrams) {
    const viewport = purposePart("div", "goal-viewport", "");
    viewport.tabIndex = 0;
    viewport.setAttribute("role", "region");
    viewport.setAttribute("aria-label", "条件の関係図 · 左右にスクロールできます");
    viewport.setAttribute("data-map-key", key + ":diagram");
    const canvas = purposePart("div", "goal-canvas", "");
    viewport.append(canvas);
    const ranks = new Map();
    function rank(n) {
      if (!ranks.has(n)) {
        ranks.set(n, 0);
        const inputs = goal.nodes[n - 1].inputs;
        ranks.set(n, inputs.length ? 1 + Math.max(...inputs.map(rank)) : 0);
      }
      return ranks.get(n);
    }
    const depth = Math.max(...buttons.map((_, i) => rank(i + 1)));
    const rows = Array.from({length: depth + 1}, () => purposePart("div", "goal-level", ""));
    buttons.forEach((button, i) => rows[rank(i + 1)].append(button));
    const edges = [];
    const ports = goal.nodes.map((node, i) => {
      const incoming = [];
      node.inputs.forEach(source => {
        // A dedicated empty slot keeps long paths clear of intervening nodes.
        const stops = [buttons[source - 1]];
        for (let r = rank(source) + 1; r < rank(i + 1); r++) {
          const via = purposePart("span", "goal-via", "");
          rows[r].append(via);
          stops.push(via);
        }
        stops.push(buttons[i]);
        const edge = {source, target:i + 1, stops};
        incoming.push(edge);
        edges.push(edge);
      });
      return incoming;
    });
    const svg = tag => document.createElementNS("http://www.w3.org/2000/svg", tag);
    const lines = svg("svg");
    lines.setAttribute("aria-hidden", "true");
    canvas.append(...rows, lines);
    function draw() {
      const origin = canvas.getBoundingClientRect();
      if (!origin.width) return;
      // Keep arrowheads in the same left-to-right order as their approach.
      for (const group of ports) {
        const approach = edge => edge.stops.at(-2).getBoundingClientRect().left;
        group.sort((a, b) => approach(a) - approach(b));
        group.forEach((edge, i) => { edge.fraction = (i + 1) / (group.length + 1); });
      }
      const paths = edges.map(({source, target, stops, fraction}) => {
        let x, y, d;
        stops.forEach((stop, i) => {
          const rect = stop.getBoundingClientRect();
          const end = i === stops.length - 1;
          const cx = rect.left - origin.left + rect.width * (end ? fraction : .5);
          const top = rect.top - origin.top;
          if (i) {
            const mid = (y + top) / 2;
            d += ` C ${x} ${mid} ${cx} ${mid} ${cx} ${end ? top - 3 : top}`;
          }
          x = cx;
          y = rect.bottom - origin.top;
          if (!i) d = "M " + x + " " + y;
          else if (!end) d += " V " + y;
          else d += " m -4 -5 l 4 6 4 -6";
        });
        const path = svg("path");
        path.setAttribute("d", d);
        path.setAttribute("data-input", source + "-" + target);
        return path;
      });
      lines.replaceChildren(...paths);
    }
    const observer = new ResizeObserver(draw);
    for (const el of [canvas, ...rows, ...buttons]) observer.observe(el);
    diagrams.push({observer, viewport, key});
    return viewport;
  }

  let visibilityPending = false;
  async function moveGoal(goal, button) {
    if (visibilityPending || !state.canRequest || !button.isConnected) return;
    const restore = goal.archived === true;
    const destination = restore ? "個別目標の一覧に戻す" : "ゴールの履歴へ移す";
    const subject = "「" + goal.title + "」";
    if (!window.confirm(subject + "を" + destination + "操作です。\nゴールの表示場所だけが変わります。担当はクローズされず、判定と根拠も残ります。")) return;
    if (popup) closeGoal();
    const onHistory = !byId("history-page").hidden;
    const result = byId(onHistory ? "restore-result" : "goal-result");
    hide(onHistory ? "goal-result" : "restore-result");
    result.hidden = false;
    result.textContent = subject + "の表示場所を変更中…";
    if (document.activeElement === button) result.focus();
    visibilityPending = true;
    button.disabled = true;
    const unknown = "結果を確認できません。再読み込みして全体ゴールと履歴を確認してください。";
    try {
      const response = await fetchWithDeadline("/dashboard/api/requests", {
        method:"POST", credentials:"same-origin", headers:{"Content-Type":"application/json"},
        body:JSON.stringify({action:restore ? "restore_goal" : "archive_goal",
          display_ref:goal.display_ref, archive_ref:goal.archive_ref})
      });
      if (response.status === 204) {
        result.textContent = subject + (restore ? "を個別目標の一覧に戻しました。" : "をゴールの履歴へ移しました。");
        const jump = purposePart("button", "text-button", restore ? "復元した目標を表示" : "ゴールの履歴を表示");
        jump.type = "button";
        jump.onclick = () => {
          const location = goalViews.get(goal.display_ref)?.location;
          navigate(!restore ? "goal-history" : location?.outside ? "goal-inbox" : "shared-goals");
          if (restore && location) projectViews.get(location.board)?.focus(goal.display_ref);
          // Resolve after refresh. Never reuse a stale summary or match by title.
          if (!revealGoal(goal.display_ref, !restore, true)) {
            byId(restore ? "board-title" : "history-title").focus();
          }
        };
        result.append(jump);
      } else if (response.status === 409) {
        result.textContent = subject + "の状態または操作条件が変わったため変更しませんでした。最新の表示を確認してください。";
      } else if ([401, 403].includes(response.status)) {
        result.textContent = subject + "を変更する権限がありません。";
      } else {
        result.textContent = subject + unknown;
      }
    } catch (_) {
      result.textContent = subject + unknown;
    } finally {
      visibilityPending = false;
      button.disabled = false;
      requestRefresh();
    }
  }

  function goalPanel(goal, people, diagrams, canRequest, registration, location) {
    const verdict = goalVerdict;
    const role = goalRole;
    const effect = {enables:"可能にする", improves:"改善", conflicts:"競合", degrades:"悪化"};
    const key = "goal:" + goal.display_ref;
    const links = goal.nodes.flatMap(node => node.links);
    const projects = new Set(links.map(link => people.get(link.worker)?.item.project_label || "未分類"));
    if (!links.length) projects.add(registration || "未分類");
    const panel = disclosure(key, "", "map-panel");
    const summary = panel.children[0];
    summary.append(purposePart("span", "goal-projects", [...projects].join(" ／ ")),
      purposePart("span", "goal-name", goal.title));
    const status = purposePart("span", "purpose-verdict " + goal.status, verdict[goal.status]);
    if (!goal.archived && goal.status === "met" && canRequest && /^[a-f0-9]{64}$/.test(goal.finish_ref)) {
      const cleanup = purposePart("span", "goal-cleanup", "");
      const button = purposePart("button", "goal-finish", "片付け");
      button.type = "button";
      button.title = "関連ワーカーのクローズを依頼";
      button.setAttribute("data-map-key", "finish-goal:" + goal.display_ref);
      button.onclick = event => {
        event.preventDefault();
        event.stopPropagation();
        if (!button.isConnected) return;
        const {goals, people: latest} = goalContext;
        const current = goals.find(g => g.display_ref === goal.display_ref);
        if (current?.finish_ref === goal.finish_ref) {
          requestDialog(finishCandidates(current, goals, latest), "finish", current);
        }
      };
      cleanup.append(status, button);
      summary.append(cleanup);
    } else {
      summary.append(status);
    }
    if (goal.status === "met" && canRequest && /^[a-f0-9]{64}$/.test(goal.archive_ref)) {
      const button = purposePart("button", "goal-visibility", goal.archived ? "一覧に戻す" : "履歴へ移す");
      button.type = "button";
      button.setAttribute("data-map-key", "visibility:" + goal.display_ref);
      button.onclick = event => {
        event.preventDefault();
        event.stopPropagation();
        return moveGoal(goal, button);
      };
      summary.append(button);
    }
    summary.append(
      purposePart("span", "goal-action", (links.length ? "" : "担当なし · ") + "関係図を開く"),
      purposePart("span", "goal-action close-map", "関係図を閉じる"));
    const ruleLabel = node => ({observe:"観測", all:"すべて", any:"いずれか",
      sum:"合計 " + node.total + " / 基準 " + node.threshold})[node.rule];
    const boxes = goal.nodes.map((node, index) => {
      const box = document.createElement("section");
      box.className = "map-node";
      box.tabIndex = -1;
      box.setAttribute("data-map-key", key + ":node:" + index);
      const title = (index + 1 === goal.root ? "最終条件 " : "") + (index + 1) + "　" + node.title;
      box.append(purposePart("h5", "", title),
        purposePart("span", "purpose-verdict " + node.status,
          verdict[node.status] + (node.recheck ? " · 再確認が必要" : "")));
      return box;
    });
    const root = jump("最終条件 " + goal.root + " へ", boxes[goal.root - 1], key + ":root");
    const buttons = boxes.map((box, i) => {
      const node = goal.nodes[i];
      const button = jump("", box, key + ":condition:" + i);
      if (i + 1 === goal.root) button.className += " goal-root";
      button.append(purposePart("span", "goal-rule", ruleLabel(node)),
        purposePart("strong", "", box.children[0].textContent),
        purposePart("span", box.children[1].className, box.children[1].textContent));
      return button;
    });
    panel.append(root, purposePart("p", "goal-guide",
      "実線 ↓ 入力から利用先へ · 左右にスクロールし、条件を選ぶと詳細と担当へ移動" +
      (goal.influences.length ? " ／ 破線 ⇢ 参考の影響（判定外）" : "")),
      goalDiagram(goal, buttons, key, diagrams));
    goal.nodes.forEach((node, index) => {
      const box = boxes[index];
      const prefix = key + ":" + index;
      const inputs = purposePart("div", "map-inputs", ruleLabel(node) + (node.inputs.length ? " ← 入力" : ""));
      for (const source of node.inputs) {
        inputs.append(jump("条件 " + source + " · " + verdict[goal.nodes[source - 1].status], boxes[source - 1], prefix + ":input:" + source));
      }
      box.append(inputs);
      if (!node.links.some(link => link.role !== "use")) {
        box.append(purposePart("p", "reading-meta", "実施・検証は未割当"));
      }
      for (const link of node.links) {
        const person = people.get(link.worker);
        if (!person) continue;
        const {item, row, category} = person;
        if (location && !canVisit(person, registration)) {
          box.append(purposePart("p", "reading-meta", role[link.role] + " · " + item.worker_label + "（一覧への移動なし）"));
          continue;
        }
        box.append(jump(role[link.role] + " → " + item.worker_label + (item.project_label ? " · " + item.project_label : ""), row,
          prefix + ":" + link.role + ":" + link.worker, category === "inactive_workers"));
      }
    });

    if (goal.influences.length) {
      const notes = purposePart("div", "map-notes", "参考 · 判定に使わない影響");
      goal.influences.forEach((edge, index) => {
        const line = document.createElement("div");
        for (const end of ["source", "target"]) {
          line.append(jump(boxes[edge[end] - 1].children[0].textContent, boxes[edge[end] - 1], key + ":note:" + index + end));
          if (end === "source") line.append(purposePart("span", "goal-effect", effect[edge.effect]));
        }
        notes.append(line);
      });
      panel.append(notes);
    }
    boxes.forEach((box, i) => box.append(jump("関係図に戻る", buttons[i], key + ":back:" + i)));
    panel.append(...boxes);
    return panel;
  }

  // The detached builders produce plain text and trusted attributes only.
  // Match within the parent, including optional siblings and repeated labels.
  function identity(node) {
    return JSON.stringify([node.nodeName, node.patchKey ?? node.getAttribute?.("data-reading-key")
      ?? node.getAttribute?.("data-map-key") ?? node.classList?.[0]]);
  }

  function place(parent, nodes) {
    if (!parent.insertBefore) return parent.replaceChildren(...nodes);
    const wanted = new Set(nodes);
    for (const child of Array.from(parent.childNodes)) if (!wanted.has(child)) child.remove();
    let at = parent.firstChild;
    for (const node of nodes) {
      if (node !== at) {
        if (parent.moveBefore && node.isConnected && parent.isConnected) parent.moveBefore(node, at);
        else parent.insertBefore(node, at);
      }
      at = node.nextSibling;
    }
  }

  function patchList(parent, nodes) {
    if (!parent.childNodes) return parent.replaceChildren(...nodes);
    const pool = new Map();
    for (const child of parent.childNodes) {
      const key = identity(child);
      if (!pool.has(key)) pool.set(key, []);
      pool.get(key).push(child);
    }
    place(parent, nodes.map(node => {
      const current = pool.get(identity(node))?.shift();
      if (!current) return node;
      patchNode(current, node);
      return current;
    }));
  }

  function patchNode(current, node) {
    if (current.nodeType === 3) {
      if (current.data !== node.data) current.data = node.data;
      return;
    }
    for (const name of current.getAttributeNames()) {
      if (name !== "open" && !node.hasAttribute(name)) current.removeAttribute(name);
    }
    for (const {name, value} of node.attributes) {
      if (name !== "open" && current.getAttribute(name) !== value) current.setAttribute(name, value);
    }
    if ("disabled" in node && current.disabled !== node.disabled) current.disabled = node.disabled;
    if (node.type === "checkbox" && current.checked !== node.checked) current.checked = node.checked;
    for (const name of ["onclick", "onchange", "ondragstart", "ondragend"]) {
      if (node[name] || current[name]) current[name] = node[name];
    }
    patchList(current, Array.from(node.childNodes));
  }

  const lanes = [
    ["ready", "待機・再開可能", "ready"],
    ["working", "Worker作業中", "working"],
    ["stopped_or_failed", "停止・異常", "attention"],
    ["user_confirmation", "あなたの確認待ち", "confirmation"],
    ["cao_processing", "CAOが処理中", "processing"],
    ["completed_workers", "完了", "done"],
  ];
  let boards = new Map();
  function newBoard(primary) {
    const root = document.createElement("section");
    root.className = "project-board";
    const heading = document.createElement("h3");
    heading.tabIndex = -1;
    const grid = document.createElement("div");
    grid.className = "lanes";
    grid.tabIndex = 0;
    grid.setAttribute("role", "region");
    root.append(heading, grid);
    const columns = new Map();
    for (const [key, label, style] of lanes) {
      const id = key.replaceAll("_", "-");
      const legacy = primary && style !== "done";
      const section = legacy ? byId(id + "-section") : document.createElement("section");
      section.className = "worker-group " + style;
      const title = document.createElement("h3");
      title.tabIndex = -1;
      if (legacy) title.id = id + "-title";
      const list = legacy ? byId(id) : document.createElement("ul");
      const empty = purposePart("p", "lane-empty", "該当なし");
      section.replaceChildren(title, empty, list);
      grid.append(section);
      columns.set(key, {section, title, list, empty, label});
    }
    return {root, heading, grid, columns};
  }

  function boardGroups(operator) {
    const ready = operator.ready || [];
    return {...operator, ready:ready.filter(item => !isComplete(item)),
      completed_workers:ready.filter(isComplete)};
  }

  function renderBoards(operator, rows) {
    const projects = new Map();
    for (const [key] of lanes) {
      for (const item of operator[key] || []) {
        const name = item.project_label || "未分類";
        if (!projects.has(name)) projects.set(name, new Map());
        const group = projects.get(name);
        if (!group.has(key)) group.set(key, []);
        group.get(key).push(rows.get(item));
      }
    }
    const names = [...projects.keys()].sort((a, b) =>
      Number(a === "未分類") - Number(b === "未分類") || a.localeCompare(b, "ja"));
    const next = new Map();
    // Keep the original fragment IDs on the first board. Other boards follow project identity.
    state.primaryBoard ??= newBoard(true);
    const primary = state.primaryBoard;
    for (const [index, name] of names.entries()) {
      const old = boards.get(name);
      const board = index === 0 ? primary : old && old !== primary ? old : newBoard(false);
      if (old !== board) board.grid.scrollLeft = 0;
      next.set(name, board);
      const group = projects.get(name);
      const count = lanes.reduce((n,[key]) => n + (group.get(key)?.length || 0), 0);
      setText(board.heading, name + " · " + count + "人");
      board.grid.setAttribute("aria-label", name + "の担当");
      for (const [key, column] of board.columns) {
        const nodes = group.get(key) || [];
        setText(column.title, column.label + " " + nodes.length + "人");
        column.empty.hidden = nodes.length > 0;
        column.section.setAttribute("data-board-project", name);
        place(column.list, nodes);
      }
    }
    if (!names.length) {
      for (const column of primary.columns.values()) place(column.list, []);
    }
    primary.root.hidden = !names.length;
    place(byId("boards"), names.length ? Array.from(next.values(), b => b.root) : [primary.root]);
    boards = next;
    const menu = byId("project-jump");
    const signature = JSON.stringify(names);
    if (menu.names !== signature) {
      menu.names = signature;
      menu.replaceChildren(...["選択してください", ...names].map(name => purposePart("option", "", name)));
      menu.disabled = !names.length;
      menu.onchange = () => {
        const board = boards.get(names[menu.selectedIndex - 1]);
        menu.selectedIndex = 0;
        board?.heading.focus();
        board?.heading.scrollIntoView({block:"start"});
      };
    }
  }

  const pageLinks = [
    ["workers", "current-workers"], ["board", "project-board"], ["history", "history-page"],
  ];

  function pageStart() {
    window.scrollTo({top: 0, left: 0, behavior: "instant"});
  }

  // Keep auxiliary records addressable without mixing them into the Work index.
  // Snapshot updates own the children. Only navigation changes their containers.
  const historyContexts = [
    ["inbox-context", "未整理の記録", ["goal-inbox", "goal-unplaced"]],
    ["project-context", "担当の索引", ["projects", "project-list"]],
    ["goal-context", "目標の記録", ["goal-list", "goal-history", "archived-goals", "restore-result"]],
    ["inactive-context", "過去の担当", ["inactive-section", "inactive-workers", "inactive-actions"]],
    ["runtime-context", "システムの記録", ["runtime-section", "runtime-summary"]],
    ["event-context", "変更の記録", ["history-section", "history"]],
  ];

  function route() {
    const hash = window.location?.hash.slice(1) || "";
    const work = /^work-reader\/([a-f0-9]{64})$/.exec(hash)?.[1];
    const lane = lanes.find(([key]) => hash === key.replaceAll("_","-") + "-section");
    const context = historyContexts.find(([, , ids]) => ids.includes(hash));
    const history = Boolean(work || context)
      || /^(history|inactive|runtime|recently-completed|work-reader|reader-)/.test(hash);
    const workers = !hash || lane || /^(current-workers|worker-|ready|working|cao-processing|user-confirmation|stopped-or-failed|request-tools)/.test(hash);
    byId("project-board").hidden = !!(history || workers);
    byId("current-workers").hidden = !workers;
    byId("history-page").hidden = !history;
    for (const [id] of historyContexts) byId(id).hidden = context?.[0] !== id;
    byId("recently-completed-section").hidden = Boolean(context);
    setText(byId("history-title"), context?.[1] || "作業の履歴");
    for (const [tab] of pageLinks) {
      const link = byId(tab + "-tab");
      if (tab === (history ? "history" : workers ? "workers" : "board")) link.setAttribute("aria-current","page");
      else link.removeAttribute("aria-current");
    }
    if (context?.[0] === "inactive-context") {
      byId("inactive-actions").append(byId("request-tools"), byId("drop-dock"));
    } else if (workers) {
      byId("worker-actions").append(byId("request-tools"), byId("drop-dock"));
    }
    if (work && state.readerSelection !== work) selectHistoryWork(work);
    const saved = window.history?.state;
    if (saved?.goalPopup && saved.hash === hash && showGoal(saved.goalPopup.ref, saved.goalPopup)) {
      const dialog = byId("goal-popup");
      const link = Array.from(dialog.querySelectorAll("[data-map-key]")).find(el =>
        el.getAttribute("data-map-key") === saved.returnKey && el.getClientRects().length);
      link?.focus({preventScroll:true});
      return;
    }
    if (popup) closeGoal(false);
    const returnKey = window.history?.state?.returnKey;
    if (returnKey && document.querySelectorAll && window.history?.state?.hash === hash) {
      for (const el of document.querySelectorAll("[data-map-key]")) {
        if (el.getAttribute("data-map-key") === returnKey && el.getClientRects().length) {
          el.focus();
          return;
        }
      }
    }
    if (!hash || pageLinks.some(([, id]) => hash === id)) {
      pageStart();
      return;
    }
    if (hash && window.location) {
      const column = lane && Array.from(boards.values(), b => b.columns.get(lane[0]))
        .find(c => c.list.children.length);
      const target = column?.section || byId(work ? "work-reader" : hash);
      const disclosure = target?.closest?.("details");
      if (disclosure) disclosure.open = true;
      else if (target?.tagName === "DETAILS") target.open = true;
      if (column) column.title.focus?.({preventScroll:true});
      target?.scrollIntoView?.({block:"start"});
    }
  }

  function navigate(hash, originKey) {
    if (window.location && window.location.hash !== "#" + hash) {
      const returnKey = originKey || document.activeElement?.getAttribute?.("data-map-key");
      let goalPopup;
      if (popup) {
        goalPopup = {...positionOf(popup.view), scroll:byId("goal-popup").scrollTop};
        closeGoal(false);
      }
      if (returnKey) window.history.replaceState({returnKey, hash:window.location.hash.slice(1), goalPopup}, "");
      window.history.pushState(null, "", "#" + hash);
    }
    route();
  }

  function openWork(reference, originKey) {
    if (window.location && /^[a-f0-9]{64}$/.test(reference)) {
      if (state.readerSelection === reference) selectHistoryWork(reference);
      navigate("work-reader/" + reference, originKey);
    } else selectHistoryWork(reference);
    byId("work-reader").focus?.({preventScroll:true});
  }

  function prepareRows(operator, canRequest) {
    const rows = new Map();
    const next = new Map();
    const edits = [];
    const anonymous = new Map();
    for (const [key] of categories) {
      const items = operator[key] || [];
      for (const item of items) {
        const signature = JSON.stringify([canRequest, item]);
        // Legacy read-only entries may lack both references. Never bind actions by name.
        let id = item.display_ref || item.card_ref;
        if (!id) {
          const occurrence = anonymous.get(signature) || 0;
          anonymous.set(signature, occurrence + 1);
          id = occurrence + ":" + signature;
        }
        const old = previousRows.get(id);
        let row = old?.row;
        if (old?.signature !== signature) {
          const fresh = workerCard(item, canRequest);
          if (row?.childNodes) edits.push(() => patchNode(row, fresh));
          else row = fresh;
        }
        if (next.has(id)) throw new Error("duplicate worker reference");
        next.set(id, {signature, row});
        rows.set(item, row);
      }
    }
    const maps = prepareMaps(operator, rows, canRequest);
    return () => {
      edits.forEach(apply => apply());
      place(byId("inactive-workers"), (operator.inactive_workers || []).map(item => rows.get(item)));
      renderBoards(boardGroups(operator), rows);
      maps();
      previousRows = next;
    };
  }

  function renderWorkerGroup(operator, key, sectionId, listId) {
    const workers = Array.isArray(operator[key]) ? operator[key] : [];
    setText(byId(listId + "-count"), String(workers.length));
    const link = byId(listId + "-link");
    if (workers.length) {
      if (link.getAttribute?.("href") !== "#" + sectionId) link.setAttribute("href", "#" + sectionId);
      link.onclick = event => {
        if (window.location?.hash === "#" + sectionId && !event.metaKey && !event.ctrlKey) {
          event.preventDefault();
          route();
        }
      };
    } else {
      link.removeAttribute("href");
      link.onclick = null;
    }
    return workers.length;
  }

  async function bootstrapFromFragment() {
    const fragment = new URLSearchParams(window.location.hash.slice(1));
    const secret = fragment.get("dashboard_bootstrap");
    if (!secret) return false;
    window.history.replaceState(null, "", window.location.pathname);
    const response = await fetchWithDeadline("/dashboard/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      body: JSON.stringify({ secret }),
    });
    if (!response.ok) {
      setConnection("一回限りのアクセスリンクを確認できませんでした。", true);
      return false;
    }
    return true;
  }

  function renderSnapshot(body) {
    const selection = window.getSelection?.();
    const range = selection?.anchorNode && selection.focusNode && !selection.isCollapsed && [selection.anchorNode, selection.anchorOffset,
      selection.focusNode, selection.focusOffset];
    const active = document.activeElement;
    const targetKey = document.activeElement?.getAttribute?.("data-map-key");
    const top = active?.getBoundingClientRect?.().top;
    const focused = document.activeElement && document.activeElement.closest
      ? document.activeElement.closest("details[data-reading-key]") : null;
    const focusedKey = focused ? focused.getAttribute("data-reading-key") : null;
    if (document.querySelectorAll) {
      for (const details of document.querySelectorAll("details[data-reading-key]")) {
        const key = details.getAttribute("data-reading-key");
        if (details.open) state.expanded.add(key);
        else state.expanded.delete(key);
      }
    }
    const authority = body && body.authority || {};
    const operator = body && body.operator || {};
    const delivery = operator.runtime_delivery || {};
    const cursor = text(body && body.cursor, "");
    const applyRows = prepareRows(operator, body.can_request === true);
    applyRows();
    state.canRequest = body.can_request === true;
    const caoProcessing = renderWorkerGroup(
      operator, "cao_processing", "cao-processing-section", "cao-processing"
    );
    const userConfirmation = renderWorkerGroup(
      operator, "user_confirmation", "user-confirmation-section", "user-confirmation"
    );
    const stoppedOrFailed = renderWorkerGroup(
      operator, "stopped_or_failed", "stopped-or-failed-section", "stopped-or-failed"
    );
    const working = renderWorkerGroup(operator, "working", "working-section", "working");
    const groups = boardGroups(operator);
    const ready = renderWorkerGroup(groups, "ready", "ready-section", "ready");
    const completed = renderWorkerGroup(groups, "completed_workers", "completed-workers-section", "completed-workers");
    setupRequests(state.canRequest ? operator : {});
    show("pages");
    byId("inbox-link").hidden = byId("goal-inbox").hidden;
    byId("archived-link").hidden = byId("goal-history").hidden;
    byId("empty-board").hidden = !byId("shared-goals").hidden;
    if (!state.routed) {
      state.routed = true;
      for (const [tab, id] of pageLinks) {
        // Native fragment scrolling can run after route() and hide the header.
        byId(tab + "-tab").onclick = event => {
          if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button > 0) return;
          event.preventDefault();
          if (window.location.hash === "#" + id || (!window.location.hash && id === "current-workers")) {
            pageStart();
            return;
          }
          window.history.pushState(null, "", "#" + id);
          route();
        };
      }
      window.addEventListener?.("hashchange", route);
      route();
    }
    const total = caoProcessing + userConfirmation + stoppedOrFailed + working + ready + completed;
    setText(byId("worker-count"), String(total));
    if (!total) {
      show("empty-current");
    }
    else hide("empty-current");

    if (!state.readerLoaded && !state.readerLoading) {
      state.readerItems = Array.isArray(operator.recently_completed) ? operator.recently_completed : [];
      renderWorkIndex();
    }
    if (state.readerLoaded && state.readerCursor !== cursor) show("history-refresh");

    const inactive = Array.isArray(operator.inactive_workers) ? operator.inactive_workers : [];

    if (inactive.length) show("inactive-section");
    else hide("inactive-section");

    const runtime = document.createElement("dl");
    appendDefinition(runtime, "Authority", authority.mode);
    appendDefinition(runtime, "Generation", authority.generation);
    appendDefinition(runtime, "Runtime sessions", delivery.runtime_count || 0);
    appendDefinition(runtime, "Queued deliveries", delivery.queued_deliveries || 0);
    appendDefinition(runtime, "Unknown delivery outcomes", delivery.unknown_delivery_outcomes || 0);
    appendDefinition(runtime, "Dead deliveries", delivery.dead_deliveries || 0);
    appendDefinition(
      runtime,
      "Effects",
      Object.entries(delivery.effects_by_state || {})
        .map(([key, value]) => `${key}: ${value}`)
        .join(", ") || "none"
    );
    patchList(byId("runtime-summary"), Array.from(runtime.children));
    show("runtime-section");
    if (active?.isConnected) {
      if (document.activeElement !== active) active.focus({ preventScroll: true });
      if (targetKey && top != null && top >= 0 && top < window.innerHeight) {
        const delta = active.getBoundingClientRect().top - top;
        if (delta) window.scrollBy(0, delta);
      }
    } else if (!active?.isConnected && targetKey && document.querySelectorAll) {
      for (const target of document.querySelectorAll("[data-map-key]")) {
        if (target.getAttribute("data-map-key") === targetKey) {
          target.focus({ preventScroll: true });
          if (top != null) window.scrollBy(0, target.getBoundingClientRect().top - top);
          break;
        }
      }
    } else if (!active?.isConnected && focusedKey && document.querySelectorAll) {
      for (const details of document.querySelectorAll("details[data-reading-key]")) {
        if (details.getAttribute("data-reading-key") === focusedKey) {
          details.children[0].focus({ preventScroll: true });
          if (top != null) window.scrollBy(0, details.children[0].getBoundingClientRect().top - top);
          break;
        }
      }
    }
    if (range && range[0].isConnected && range[2].isConnected &&
        range[0].length >= range[1] && range[2].length >= range[3] &&
        (selection.anchorNode !== range[0] || selection.focusNode !== range[2] ||
         selection.anchorOffset !== range[1] || selection.focusOffset !== range[3])) {
      selection.setBaseAndExtent(...range);
    }
    state.cursor = cursor;
    state.snapshotDigest = text(body.snapshot_digest, "");
  }

  const exchangeLabel = (kind) => ({
    goal: "CAO · 今回の指示", instruction: "CAO · 指示", review: "CAO · レビュー",
    requester_decision: "依頼者 · 判断", decision: "CAO · 判断",
    progress: "Worker · 進捗報告", question: "Worker · 質問", blocker: "Worker · 停止要因",
    artifact: "Worker · 成果物報告", completion_claim: "Worker · 完了申告",
    worker_output: "Worker · 自動回収した回答（未検証）",
  }[kind] || "記録");
  const outcomeLabel = (value) => ({
    ok: "確認済み", "needs-work": "修正が必要", accepted: "受理", rejected: "差し戻し",
    accept: "完了を確認", continue: "継続", correct: "修正して継続", pause: "中断",
    wait_user: "依頼者に確認", escalate: "エスカレーション", close: "終了", cancel: "取り消し",
  }[value] || null);

  function renderWorkIndex() {
    const focusedReference = document.activeElement && document.activeElement.getAttribute
      ? document.activeElement.getAttribute("data-history-reference") : null;
    const query = (byId("history-search").value || "").trim().toLocaleLowerCase();
    const items = state.readerItems.filter((item) =>
      `${item.work_title || ""} ${item.worker_label || ""}`.toLocaleLowerCase().includes(query));
    patchList(byId("recently-completed"), items.map((item) => {
      const row = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      row.patchKey = item.history_reference;
      button.className = "history-choice";
      button.setAttribute("aria-pressed", String(item.history_reference === state.readerSelection));
      button.setAttribute("data-history-reference", item.history_reference || "");
      const title = document.createElement("span");
      title.className = "history-choice-title";
      title.textContent = text(item.work_title, "作業の記録");
      const meta = document.createElement("span");
      meta.className = "reading-meta";
      meta.textContent = [item.worker_label, item.completed_at ? "CAOレビュー済み" : "作業の記録",
        localTimestamp(item.completed_at)].filter(Boolean).join(" · ");
      button.append(title, meta);
      const returnKey = "history-choice:" + item.history_reference;
      button.setAttribute("data-map-key", returnKey);
      button.onclick = () => openWork(item.history_reference, returnKey);
      row.append(button);
      return row;
    }));
    byId("history-count").textContent = `${items.length}件を表示`;
    const empty = !state.readerItems.length && !state.readerSelection;
    byId("history-empty").hidden = !state.readerLoaded || items.length > 0 || (!query && !empty);
    setText(byId("history-empty"), query ? "該当する作業はありません。" : "作業の履歴はまだありません。");
    byId("work-reader").hidden = empty;
    byId("history-count").hidden = empty;
    byId("recently-completed-title").hidden = empty;
    byId("history-more").hidden = !state.readerNext;
    if (focusedReference && document.querySelectorAll) {
      for (const button of document.querySelectorAll("[data-history-reference]")) {
        if (button.getAttribute("data-history-reference") === focusedReference) button.focus({ preventScroll: true });
      }
    }
  }

  async function historyRequest(params) {
    const response = await fetchWithDeadline(`/dashboard/api/work-history?${new URLSearchParams(params)}`,
      { credentials: "same-origin" }, HISTORY_REQUEST_DEADLINE_MS);
    if (!response.ok) throw new Error("history unavailable");
    return response.json();
  }

  async function loadWorkIndex(more = false) {
    if (state.readerLoading) return;
    state.readerLoading = true;
    const cursor = state.cursor;
    byId("history-status").textContent = "履歴を読み込み中…";
    byId("history-more").disabled = true;
    byId("history-refresh").disabled = true;
    try {
      const body = await historyRequest({ limit: "20", ...(more ? { before: state.readerNext } : {}) });
      const items = Array.isArray(body.items) ? body.items : [];
      state.readerItems = more
        ? [...state.readerItems, ...items.filter((item) => !state.readerItems.some(
          (old) => old.history_reference === item.history_reference))] : items;
      state.readerNext = body.has_more ? body.next_before : "";
      state.readerLoaded = true;
      state.readerCursor = cursor;
      byId("history-status").textContent = "";
      hide("history-refresh");
      renderWorkIndex();
      if (!state.readerSelection && state.readerItems.length) {
        await selectHistoryWork(state.readerItems[0].history_reference);
      }
    } catch (_) {
      byId("history-status").textContent = "履歴を読み込めませんでした。もう一度お試しください。";
      show("history-refresh");
    } finally {
      state.readerLoading = false;
      byId("history-more").disabled = false;
      byId("history-refresh").disabled = false;
    }
  }

  async function selectHistoryWork(reference, older = false) {
    if (!reference) return;
    const request = ++state.readerRequest;
    const sessionLink = byId("reader-session");
    sessionLink.hidden = true;
    sessionLink.removeAttribute("href");
    const previousSelection = state.readerSelection;
    state.readerSelection = reference;
    renderWorkIndex();
    const reader = byId("work-reader");
    const previousTop = reader.scrollTop;
    const previousHeight = reader.scrollHeight;
    if (!older && previousSelection !== reference) {
      byId("reader-content").replaceChildren();
      state.readerEntries = [];
      state.readerBefore = "";
      hide("reader-older");
    }
    byId("reader-status").textContent = "読み込み中…";
    byId("reader-older").disabled = true;
    try {
      const body = await historyRequest({ work: reference, limit: "30",
        ...(older ? { before: state.readerBefore } : {}) });
      if (request !== state.readerRequest) return;
      state.readerEntries = older
        ? [...body.entries, ...state.readerEntries.filter((entry) => !body.entries.some(
          (old) => old.reference === entry.reference))] : body.entries;
      state.readerBefore = body.has_more ? body.next_before : "";
      const content = byId("reader-content");
      content.replaceChildren();
      // Keep the current instruction, progress and plan on the live card.
      const owners = [...(goalContext?.people.values() || [])].filter(person =>
        person.category !== "inactive_workers" &&
        person.item.current_work_items?.some(item => item.history_reference === reference));
      if (owners.length === 1 && canVisit(owners[0], owners[0].item.project_label)) {
        const owner = owners[0];
        const link = jump(owner.item.worker_label, owner.row, "history-owner:" + reference);
        const visit = link.onclick;
        link.onclick = () => {
          const current = goalContext.people.get(owner.item.display_ref);
          if (current?.row === owner.row && canVisit(current, owner.item.project_label) &&
              current.item.current_work_items?.some(item => item.history_reference === reference)) visit();
        };
        content.append(purposePart("h5", "", body.work.work_title), link);
      } else if (!owners.length) {
        appendWork(content, body.work, { completed: Boolean(body.work.completed_at), historyLink: false });
      } else content.append(purposePart("h5", "", body.work.work_title));
      const timeline = document.createElement("ol");
      timeline.className = "exchange-timeline";
      state.readerEntries.forEach((entry) => {
        const row = document.createElement("li");
        row.className = `exchange exchange-${entry.kind}`;
        appendReadable(row, exchangeLabel(entry.kind), entry.text, `entry:${entry.reference}`,
          [outcomeLabel(entry.outcome), localTimestamp(entry.occurred_at)].filter(Boolean).join(" · "));
        timeline.append(row);
      });
      if (state.readerEntries.length) {
        const heading = document.createElement("h3");
        heading.className = "timeline-title";
        heading.textContent = "やり取りの記録";
        content.append(heading, timeline);
      }
      byId("reader-status").textContent = `${state.readerEntries.length}件の記録 · 古い順`;
      if (navigator.platform.startsWith("Mac") && !(navigator.maxTouchPoints > 1)
          && body.work.history_reference === reference && /^[a-f0-9]{64}$/.test(reference)) {
        const labels = new Map([
          ["ready", "このセッションを開く"],
          ["assigned", "担当Workerの会話を開く"],
          ["worker_busy", "回答後にこのセッションを開く"],
          ["assigned_busy", "回答後に担当Workerの会話を開く"],
        ]);
        // The preceding server version serves the same local link without an availability field.
        const availability = body.session_availability === undefined ? "ready" : body.session_availability;
        if (labels.has(availability)) {
          sessionLink.textContent = labels.get(availability);
          if (availability.startsWith("assigned")) {
            byId("reader-status").textContent += " · この指示の回答はまだありません";
          }
          sessionLink.setAttribute("href", `cao-session://work/${reference}`);
          sessionLink.hidden = false;
        } else {
          const reason = {
            pending: "この作業の会話はまだ記録されていません",
            missing: "このMacに元の会話履歴がありません",
            other_terminal: "別のターミナルで会話を使用中です",
          }[body.session_availability] || "この作業の元の会話を特定できません";
          byId("reader-status").textContent += ` · ${reason}`;
        }
      }
      byId("reader-older").hidden = !state.readerBefore;
      reader.scrollTop = older ? previousTop + reader.scrollHeight - previousHeight
        : (previousSelection === reference ? previousTop : 0);
    } catch (_) {
      if (request === state.readerRequest) {
        byId("reader-status").textContent = "記録を読み込めませんでした。作業を選び直して再試行できます。";
      }
    } finally {
      if (request === state.readerRequest) byId("reader-older").disabled = false;
    }
  }

  function setupReader() {
    byId("history-search").oninput = renderWorkIndex;
    byId("history-more").onclick = () => loadWorkIndex(true);
    byId("history-refresh").onclick = () => {
      loadWorkIndex();
      if (state.readerSelection) selectHistoryWork(state.readerSelection);
    };
    byId("reader-older").onclick = () => selectHistoryWork(state.readerSelection, true);
  }

  function renderHistory() {
    const list = byId("history");
    const rows = state.history.slice(-20).reverse().map((event) => {
      const row = document.createElement("li");
      row.textContent = `${text(event.type)} · ${text(localTimestamp(event.occurred_at))}`;
      row.patchKey = row.textContent;
      return row;
    });
    patchList(list, rows);
    if (state.history.length) show("history-section");
    else hide("history-section");
  }

  async function loadHistory() {
    const response = await fetchWithDeadline("/dashboard/api/history?limit=20", {
      credentials: "same-origin",
    }, REQUEST_DEADLINE_MS, true);
    if (!response.ok) throw new Error("history unavailable");
    const body = response.body;
    if (state.history.length) return;
    state.history = Array.isArray(body.items)
      ? body.items
        .map((item) => item.event || {})
        .filter((event) => event && typeof event === "object")
      : [];
    renderHistory();
  }

  async function reportRendered() {
    if (!state.cursor || !/^[0-9a-f]{64}$/.test(state.snapshotDigest)) return false;
    const response = await fetchWithDeadline("/dashboard/session/rendered", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      body: JSON.stringify({ cursor: state.cursor, snapshot_digest: state.snapshotDigest }),
    });
    if (response.status === 401 || response.status === 403) return false;
    if (!response.ok) throw new Error("render observation unavailable");
    return true;
  }

  async function refresh(resync = false) {
    const revision = state.snapshotRevision;
    if (revision > state.completedRevision) {
      state.phase = "取得";
      const response = await fetchWithDeadline("/dashboard/api/snapshot",
        { credentials: "same-origin" }, SNAPSHOT_DEADLINE_MS, true);
      if (response.status === 401 || response.status === 403) return false;
      if (!response.ok) throw new Error("snapshot unavailable");
      const body = response.body;
      if (body?.format !== "cao-dashboard-read-model/v1" || typeof body.cursor !== "string" || !body.cursor ||
          typeof body.snapshot_digest !== "string" ||
          !/^[0-9a-f]{64}$/.test(body.snapshot_digest) || !body.operator ||
          !categories.every(([key]) => Array.isArray(body.operator[key])) ||
          !Array.isArray(body.operator.recently_completed)) {
        throw new Error("invalid snapshot");
      }
      state.phase = "描画";
      renderSnapshot(body);
      // Only observation remains for this revision. A newer barrier still needs a read.
      if (state.snapshotRevision === revision) {
        state.snapshotRevision = 0;
        goalReview?.selection();
      }
      if (!state.historyStarted) {
        state.historyStarted = true;
        void loadHistory().catch(() => { state.historyStarted = false; });
      }
      if (!state.readerLoaded && !state.readerLoading) {
        setupReader();
        void loadWorkIndex();
      }
    }
    state.phase = "表示確認";
    if (!await reportRendered()) return false;
    setConnection(resync ? "再同期しました。接続中…" : "接続済み");
    byId("dashboard").setAttribute("aria-busy", "false");
    return true;
  }

  function clearRetry() {
    if (state.retryTimer !== null) window.clearTimeout(state.retryTimer);
    state.retryTimer = null;
    state.retryDelayMs = 250;
  }

  function scheduleRetry() {
    if (state.retryTimer !== null || state.completedRevision >= state.pendingRevision) return;
    const delay = state.retryDelayMs;
    state.retryDelayMs = Math.min(state.retryDelayMs * 2, 5000);
    state.retryTimer = window.setTimeout(() => {
      state.retryTimer = null;
      enqueueRefreshAttempt(state.pendingRevision);
    }, delay);
  }

  function enqueueRefreshAttempt(revision) {
    if (state.refreshQueued || state.retryTimer !== null || revision <= state.completedRevision) return;
    state.refreshQueued = true;
    state.updateQueue = state.updateQueue
      .then(async () => {
        const targetRevision = state.pendingRevision;
        const shouldReconnect = state.reconnectAfterRefresh;
        if (!await refresh(shouldReconnect)) {
          state.source?.close();
          state.source = null;
          state.canRequest = false;
          setupRequests({});
          goalReview?.revalidate([], new Map(), false);
          show("bootstrap");
          setConnection("ダッシュボードへのアクセスが必要です。", true);
          byId("dashboard").setAttribute("aria-busy", "false");
          state.authRequired = true;
          return;
        }
        if (state.reconnectAfterRefresh && targetRevision === state.pendingRevision) {
          connect();
          state.reconnectAfterRefresh = false;
        }
        state.completedRevision = targetRevision;
        clearRetry();
      })
      .catch(() => {
        const retry = state.snapshotRevision ? "同じ更新を再取得しています。" : "再試行しています。";
        setConnection("更新の" + state.phase + "に失敗しました。" + retry, true);
        scheduleRetry();
      })
      .finally(() => {
        state.refreshQueued = false;
        if (!state.authRequired) enqueueRefreshAttempt(state.pendingRevision);
      });
  }

  function requestRefresh({ reconnect = false, observeOnly = false } = {}) {
    if (state.authRequired) return;
    state.pendingRevision += 1;
    if (!observeOnly) {
      state.snapshotRevision = state.pendingRevision;
      goalReview?.selection();
    }
    state.reconnectAfterRefresh = state.reconnectAfterRefresh || reconnect;
    enqueueRefreshAttempt(state.pendingRevision);
  }

  function enqueueUpdate(event) {
    const eventId = event.lastEventId;
    if (!eventId || eventId === state.lastEventId) return;

    let body;
    try {
      body = JSON.parse(event.data);
    } catch (_) {
      state.lastEventId = eventId;
      setConnection("更新データを確認できませんでした。最新状態を再取得しています。", true);
      requestRefresh();
      return;
    }

    state.lastEventId = eventId;
    state.history.push(body?.event || {});
    if (state.history.length > 20) state.history.splice(0, state.history.length - 20);
    renderHistory();
  }

  function enqueueSync(event) {
    const eventId = event.lastEventId;
    if (!eventId) {
      setConnection("同期位置を確認できませんでした。最新状態を再取得しています。", true);
      requestRefresh();
      return;
    }
    state.lastEventId = eventId;
    if (eventId !== state.cursor) {
      requestRefresh();
      return;
    }
    if (state.pendingRevision === state.completedRevision) requestRefresh({observeOnly: true});
  }

  function enqueueResync(source) {
    if (state.source !== source) return;
    source.close();
    state.source = null;
    requestRefresh({ reconnect: true });
  }

  function connect() {
    if (state.source) state.source.close();
    const query = state.cursor ? `?after=${encodeURIComponent(state.cursor)}` : "";
    const source = new EventSource(`/dashboard/api/stream${query}`);
    state.source = source;
    state.lastEventId = state.cursor;
    const current = handler => event => {
      if (state.source === source) handler(event);
    };
    source.addEventListener("dashboard-update", current(enqueueUpdate));
    source.addEventListener("dashboard-synced", current(enqueueSync));
    source.addEventListener("resync-required", () => enqueueResync(source));
    source.onopen = () => {
      if (state.source !== source) return;
      setConnection("同期を確認しています…");
    };
    source.onerror = () => {
      if (state.source !== source) return;
      setConnection("接続が中断しました。最新状態を再取得しています。", true);
      enqueueResync(source);
    };
  }

  (async () => {
    try {
      await bootstrapFromFragment();
      requestRefresh({ reconnect: true });
    } catch (_) {
      byId("dashboard").setAttribute("aria-busy", "false");
      setConnection("ダッシュボードを一時的に利用できません。", true);
    }
  })();
})();
