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
    const compact = container.className === "worker-card" || container.className === "work-summary compact";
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
    work.className = container.className === "worker-card" ? "work-summary compact" : "work-summary";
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
      appendKnown(current, "次の予定", item.next_boundary_summary);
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
        show("recently-completed-section");
        selectHistoryWork(item.history_reference);
        byId("work-reader").scrollIntoView({ block: "start", behavior: "smooth" });
      };
      work.append(button);
    }
    container.append(work);
  }

  const selected = new Set();
  const actions = {start:"着手", wait:"待機", finish:"クローズ",
    high:"優先度を上げる", normal:"通常優先度", low:"優先度を下げる", comment:"コメント"};
  let dragging = null;
  let submitting = false;
  let available = new Map();
  const currentTarget = card => {
    const live = available.get(card.card_ref);
    return live && live.display_ref === card.display_ref && live.worker_label === card.worker_label;
  };

  const goalRole = {produce:"実施", verify:"検証", use:"利用"};
  const goalVerdict = {met:"達成", unmet:"未達", unverified:"未確認", verify_outcome:"利用結果の確認待ち"};
  const requestLimit = 50; // CardRequest.cards
  let goalReview = null;
  // A 202 can precede the snapshot that rotates this card's reference.
  const acceptedGoalRefs = new Set();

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
        pending:item?.request_status === "pending" || acceptedGoalRefs.has(item?.card_ref),
        others:others.get(ref) || [], workReason:remainingWorkReason(person)};
    });
  }

  function prepareGoalSelection(goal, cards) {
    const list = byId("goal-candidates");
    const count = byId("goal-count");
    const send = byId("request-send");
    const checks = cards.map(card => {
      const label = document.createElement("label");
      const check = document.createElement("input");
      check.type = "checkbox";
      check.disabled = !card.card_ref || card.pending;
      check.checked = !check.disabled && !card.others.length;
      check.onchange = selection;
      const name = card.worker_label + (card.project ? " · " + card.project : "");
      const detail = purposePart("span", "", name);
      detail.append(purposePart("small", "goal-roles", card.roles.join(" ／ ")));
      if (check.disabled) detail.append(purposePart("small", "", card.pending ? "依頼中" : "依頼不可"));
      for (const [, title, status] of card.others) {
        detail.append(purposePart("small", "", "兼務 · " + title + "（" + goalVerdict[status] + "）"));
      }
      if (!check.disabled && card.workReason) {
        detail.append(purposePart("small", "goal-roles", "絞り込み対象外 · " + card.workReason));
      }
      label.append(check, detail);
      list.append(label);
      return check;
    });
    let stale = false;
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
      const chosen = cards.filter((card, i) => checks[i].checked && card.card_ref && !card.pending);
      const size = chosen.length;
      const unavailable = checks.every(check => check.disabled);
      all.disabled = excludeShared.disabled = clear.disabled = unavailable;
      const updating = state.snapshotRevision > state.completedRevision;
      const reason = stale ? "対象が変わりました。閉じて再確認してください。"
        : updating ? "更新中です。完了後に再確認してください。"
        : !cards.length ? "関連ワーカーはいません。"
        : unavailable ? "依頼できる担当はいません。"
        : !size ? "担当を選択してください。"
        : size > requestLimit ? "一度に50件までです。選択を減らしてください。" : "";
      setText(count, `関連 ${cards.length}件 · 選択 ${size}件　` + reason);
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
    const expected = JSON.parse(JSON.stringify([goal, cards]));
    // A locally accepted row was already disabled when this dialog opened.
    // Adopt its server-pending reference once, without relaxing any other comparison.
    function revalidate(goals, people, canRequest) {
      const current = goals.find(g => g.display_ref === goal.display_ref);
      const latest = current && finishCandidates(current, goals, people);
      expected[1].forEach((card, i) => {
        const next = latest?.[i];
        if (card.pending && acceptedGoalRefs.has(card.card_ref) &&
            next?.pending && next.card_ref && next.display_ref === card.display_ref) {
          card.card_ref = next.card_ref;
        }
      });
      if (!canRequest || !current || JSON.stringify([current, latest]) !== JSON.stringify(expected)) {
        stale = true;
        for (const check of checks) check.disabled = true;
      }
      selection();
    }
    selection();
    return {selection, revalidate, firstEnabled: checks.find(check => !check.disabled)};
  }

  function requestDialog(cards, action, goal = null) {
    if ((!cards.length && !goal) || submitting || !state.canRequest) return;
    if (!goal && !cards.every(currentTarget)) return;
    byId("goal-candidates").replaceChildren();
    byId("goal-selection").hidden = !goal;
    byId("goal-candidates").hidden = byId("goal-count").hidden = !goal;
    byId("request-send").disabled = false;
    const dialog = byId("request-dialog");
    const choice = byId("request-choice");
    choice.replaceChildren(...Object.entries(actions).map(([key, label]) => new Option(label, key)));
    choice.value = action;
    choice.disabled = Boolean(goal);
    const note = byId("request-note");
    note.value = "";
    byId("request-title").textContent = cards.length > 1 ? `CAOへの一括依頼（${cards.length}件）` : "CAOへの依頼";
    byId("request-names").textContent = cards.map(c => c.worker_label).join("、");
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
        finish:"CAOにこの担当の終了を依頼します。未完了の作業も終了対象です。履歴は残ります。",
        start:"中断している場合は、CAOに再開を依頼します。",
        comment:"選んだWorkerについて、CAOにコメントを送ります。",
        high:"この担当の業務を優先するようCAOに依頼します。",
        normal:"この担当の業務を通常の優先度に戻すよう依頼します。",
        low:"この担当の業務の優先度を下げるよう依頼します。"
      })[choice.value] || "選択した担当についてCAOに伝えます。";
    };
    choice.onchange();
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
        const list = byId("goal-list");
        const trigger = list.querySelector(`[data-map-key="finish-goal:${goal.display_ref}"]`);
        const panel = list.querySelector(`[data-reading-key="goal:${goal.display_ref}"]`);
        (trigger || panel?.children[0] || byId("current-workers-title")).focus();
      }
    };
    byId("request-form").onsubmit = async event => {
      event.preventDefault();
      if (consumed || submitting || (note.required && !note.value.trim())) return;
      if (!dialog.open || review !== goalReview) return;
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
      if (goal) payload.goal_finish_ref = goal.finish_ref;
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
        if (response.status === 202) {
          if (goal) {
            for (const card of targets) acceptedGoalRefs.add(card.card_ref);
          } else {
            for (const card of targets) selected.delete(card.card_ref);
            for (const input of document.querySelectorAll?.(".worker-heading input") || []) {
              input.checked = selected.has(input.getAttribute("data-map-key").slice(7));
            }
            updateCount();
          }
          result.className = "accepted";
          result.textContent = "CAOへの依頼を記録しました。カードは実際の状態に合わせて移動します。";
        } else if (response.status === 409) {
          result.textContent = goal
            ? "対象が変わったため依頼は記録されませんでした。最新のゴールで担当を再確認してください。"
            : "対象が変わったため送信しませんでした。最新のカードを確認してください。";
        } else if (response.status === 403) {
          result.textContent = "本人認証が必要です。";
        } else throw new Error();
      } catch {
        result.textContent = "受付を確認できません。再送前に依頼状況を確認してください。";
      } finally {
        dismiss.hidden = false;
        submitting = false;
        requestRefresh();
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

  function cardControls(row, heading, item, canRequest) {
    if (!item.card_ref || !canRequest) {
      row.append(heading);
      return;
    }
    const bar = document.createElement("div");
    bar.className = "card-controls";
    const check = document.createElement("input");
    check.type = "checkbox";
    check.setAttribute("data-map-key", "select:" + item.card_ref);
    check.disabled = item.request_status === "pending";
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
    title.append(check, heading, bar);
    row.append(title);
    for (const key of ["start","wait","comment","finish"]) {
      const button = document.createElement("button");
      button.type = "button";
      button.setAttribute("data-map-key", key + ":" + item.card_ref);
      button.className = "request-" + key;
      button.textContent = key === "finish" ? "×" : key === "comment" ? "その他" : actions[key];
      button.title = key === "comment" ? "優先度・コメント" : actions[key];
      button.setAttribute("aria-label", item.worker_label + " " + button.title);
      button.disabled = check.disabled;
      button.onclick = () => requestDialog([item], key);
      bar.append(button);
    }
    if (actions[item.card_action]) {
      const status = document.createElement("small");
      status.textContent = actions[item.card_action] + " · " +
        ({pending:"CAO対応待ち", handled:"CAO処理済み", unconfirmed:"配送未確認"}[item.request_status] || "未確認");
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
    return [byId(id + "-section"), byId(id + "-link"), byId(id + "-drop")];
  }

  function setupRequests(operator) {
    const cards = ["working","ready","user_confirmation","cao_processing","stopped_or_failed","inactive_workers"]
      .flatMap(k => operator[k] || []).filter(c => c.card_ref);
    available = new Map(cards.filter(c => c.request_status !== "pending").map(c => [c.card_ref, c]));
    for (const ref of acceptedGoalRefs) if (!available.has(ref)) acceptedGoalRefs.delete(ref);
    if (!cards.length) {
      selected.clear();
      if (dragging) clearDrag();
      hide("request-tools");
      return;
    }
    show("request-tools");
    if (dragging && !currentTarget(dragging)) clearDrag();
    for (const ref of selected) if (!available.has(ref)) selected.delete(ref);
    updateCount();
    byId("request-batch").onclick = () => requestDialog(cards.filter(c => selected.has(c.card_ref)), "start");
    for (const [id, key] of [["working", "start"], ["ready", "wait"]]) {
      for (const zone of dropZones(id)) {
        zone.ondragover = event => {
          if (!dragging) return;
          event.preventDefault();
          zone.setAttribute("data-drop", "true");
        };
        zone.ondragleave = event => {
          if (!zone.contains(event.relatedTarget)) zone.removeAttribute("data-drop");
        };
        zone.ondrop = event => {
          if (!dragging) return;
          event.preventDefault();
          const item = dragging;
          clearDrag();
          requestDialog([item], key);
        };
      }
    }
  }

  function clearDrag() {
    dragging = null;
    byId("current-workers").removeAttribute("data-dragging");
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
    const count = card.conditions.filter(c => c.verdict === "met").length;
    const header = purposePart("h5", "purpose-heading", "達成条件");
    header.append(purposePart("span", "purpose-count", count + " / " + card.conditions.length + " 達成"));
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
    cardControls(row, heading, item, canRequest);
    if (item.project_label) row.append(purposePart("p", "reading-meta", item.project_label));
    const purposeNext = {
      pending: "次の作業をCAOが判断する必要があります。",
      waiting: "目的の継続は、記録された観測時刻を待っています。",
      user_needed: "目的の継続には、具体的な入力・権限・予算の確認が必要です。",
      achieved: "固定した目的の達成条件を検証済みです。",
      paused: "依頼者の明示指示により、目的の継続を休止しています。",
      invalid: "目的の継続記録を確認できません。CAOの対応が必要です。",
    }[item.purpose_supervision_state];
    appendPurpose(row, item, purposeNext);
    if (item.purpose_supervision_state === "waiting" && item.purpose_resume_at) {
      appendReadable(row, "次の観測時刻", localTimestamp(item.purpose_resume_at),
        `worker:${workerKey(item)}:purpose-resume`);
    }
    const attentionText = attentionReasonLabel(item.attention_reason);
    if (attentionText) {
      const attention = document.createElement("p");
      attention.className = "attention-reason";
      attention.textContent = attentionText;
      row.append(attention);
    }
    const workItems = Array.isArray(item.current_work_items) ? item.current_work_items : [];
    workItems.forEach((work) => appendWork(row, work));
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
    row.append(technical);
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
    try {
      for (const goal of operator.shared_goals || []) {
        const old = goalViews.get(goal.display_ref);
        const members = goal.nodes.flatMap(n => n.links.map(l => people.get(l.worker)));
        const signature = JSON.stringify([canRequest, goal, members.map(p =>
          p && [p.item.worker_label, p.item.project_label, p.category])]);
        if (old?.signature === signature && members.every((p, i) => p?.row === old.rows[i])) {
          next.set(goal.display_ref, old);
          continue;
        }
        const panel = goalPanel(goal, people, created, canRequest);
        next.set(goal.display_ref, {signature, panel, rows: members.map(p => p?.row),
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
      place(byId("goal-list"), Array.from(next.values(), v => v.panel));
      if (next.size) show("shared-goals"); else hide("shared-goals");
      for (const [id, view] of next) {
        if (goalViews.get(id) !== view) view.diagram.viewport.scrollLeft = view.left;
      }
      goalViews = next;
      goalContext = {goals: operator.shared_goals || [], people};
      goalReview?.revalidate(goalContext.goals, people, canRequest);
    };
  }

  // Only the geometry depends on inputs. Outcomes come from the snapshot.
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

  function goalPanel(goal, people, diagrams, canRequest) {
    const verdict = goalVerdict;
    const role = goalRole;
    const effect = {enables:"可能にする", improves:"改善", conflicts:"競合", degrades:"悪化"};
    const key = "goal:" + goal.display_ref;
    const links = goal.nodes.flatMap(node => node.links);
    const projects = new Set(links.map(link => people.get(link.worker)?.item.project_label || "未分類"));
    if (!links.length) projects.add("未分類");
    const panel = disclosure(key, "", "map-panel");
    const summary = panel.children[0];
    summary.append(purposePart("span", "goal-projects", [...projects].join(" ／ ")),
      purposePart("span", "goal-name", goal.title));
    const status = purposePart("span", "purpose-verdict " + goal.status, verdict[goal.status]);
    if (goal.status === "met" && canRequest && /^[a-f0-9]{64}$/.test(goal.finish_ref)) {
      const cleanup = purposePart("span", "goal-cleanup", "");
      const button = purposePart("button", "goal-finish", "片付け");
      button.type = "button";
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
    if (node.type === "checkbox" && current.checked !== node.checked) current.checked = node.checked;
    for (const name of ["onclick", "onchange", "ondragstart", "ondragend"]) {
      if (node[name] || current[name]) current[name] = node[name];
    }
    patchList(current, Array.from(node.childNodes));
  }

  function prepareRows(operator, canRequest) {
    const rows = new Map();
    const next = new Map();
    const edits = [];
    const groups = new Map();
    const anonymous = new Map();
    for (const [key] of categories) {
      const items = operator[key] || [];
      groups.set(key, items.map(item => {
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
        return row;
      }));
    }
    const maps = prepareMaps(operator, rows, canRequest);
    return () => {
      edits.forEach(apply => apply());
      for (const [key, group] of groups) place(byId(key.replaceAll("_", "-")), group);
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
      show(sectionId);
    } else {
      link.removeAttribute("href");
      hide(sectionId);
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
    const ready = renderWorkerGroup(operator, "ready", "ready-section", "ready");
    setupRequests(state.canRequest ? operator : {});
    show("current-workers");
    const total = caoProcessing + userConfirmation + stoppedOrFailed + working + ready;
    setText(byId("worker-count"), String(total));
    if (!total) {
      show("empty-current");
    }
    else hide("empty-current");

    show("recently-completed-section");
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
      button.onclick = () => selectHistoryWork(item.history_reference);
      row.append(button);
      return row;
    }));
    byId("history-count").textContent = `${items.length}件を表示`;
    byId("history-empty").hidden = items.length > 0;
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
      appendWork(content, body.work, { completed: Boolean(body.work.completed_at), historyLink: false });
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
