"""Offline project-hook events and the real attached MCP dispatcher, no personal hooks."""

import json
from pathlib import Path

import pytest
from test_case_policy import office as office
from test_case_policy import step
from test_persistent_memory_protocol import _call, _success
from test_worker_thread_lifecycle_core import _revoke_and_reattach_cao

from cao_control_plane.adaptation import AdaptationStore, run_native_hook
from cao_control_plane.instruction_review import _alignment_input

SESSION = "worker-thread-lifecycle-a"
FIRST = "alpha案件では今後、担当はレビュー後に下書きだけを作成してください。"
CHANGE = "alpha案件では今後、レビューの代わりに承認を経てから下書きを作成してください。"
HOLD = "alpha案件では当面、外部への送信を禁止します。"


@pytest.fixture
def native(system, monkeypatch, tmp_path):
    monkeypatch.setenv("CAO_A2A_STATE_DIR", str(system["settings"].state_dir))
    store = AdaptationStore(tmp_path / "absent")
    hooks = json.loads((Path(__file__).parents[1] / ".codex/hooks.json").read_text())["hooks"]

    def send(text=None, turn="turn-1", session=SESSION, retry=False):
        event = dict(session_id=session, turn_id=turn)
        if text is not None:
            event.update(hook_event_name="UserPromptSubmit", prompt=text)
        else:
            event.update(
                hook_event_name="Stop",
                last_assistant_message="反映しました。",
                stop_hook_active=retry,
            )
        assert (
            "cao_control_plane.case_intake"
            in hooks[event["hook_event_name"]][0]["hooks"][0]["command"]
        )
        return run_native_hook(store, event, None, project_only=True)

    yield send
    assert not store.root.exists()


def proposed(output):
    context = output.get("hookSpecificOutput", {}).get("additionalContext", "")
    return json.loads(context.splitlines()[-1]) if "\n" in context else []


def transport(office, calls):
    # No case, tool name, revision, conditions or next action supplied by the driver.
    _, service, actor, _ = office
    results = []
    for item in calls:
        result = _success(
            _call(dict(service=service, actor=actor), item["name"], item["arguments"])
        )
        decision = result["case_decision"]
        evidence = decision.get("conversation_evidence", {}).get("procedure", {})
        print(
            item["name"],
            decision["decision"],
            evidence.get("revision"),
            evidence.get("conditions"),
            evidence.get("restrictions"),
        )
        results.append(decision)
    return results


def test_intake(native, office, system):
    o, service, actor, _ = office
    o.record(step())
    for n, text in enumerate([FIRST, CHANGE, HOLD, HOLD], 1):
        turn = f"turn-{n}"
        print("input", text)
        calls = proposed(native(text, turn))
        before, *rest = transport(office, calls)
        current = rest[-1]
        assert current["decision"] == "approval_required"
        assert current["conversation_evidence"]["authority"] == "none"
        if n < 4:
            assert len(rest) == 2 and rest[0] == current
        else:
            assert len(rest) == 1 and before == current
        procedure = current["conversation_evidence"]["procedure"]
        assert procedure["revision"] == min(3, n)
        assert procedure["conditions"] == (["after-review"] if n == 1 else ["after-approval"])
        assert procedure["restrictions"] == ["draft-only"] + (
            ["no-external-send-until-lifted"] if n >= 3 else []
        )
        assert native(turn=turn) == {}
        print("Stop accepted", procedure["revision"])
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 3
    o.purpose(step(), prepare_only=True)
    o.instruct("next-decision")
    for kind in ("purpose", "assignment"):
        row = service.db.fetchone(
            "SELECT snapshot_json FROM instruction_reviews WHERE candidate_kind=?", (kind,)
        )
        review = _alignment_input(json.loads(row[0]))
        assert review["conversation_evidence"] == current["conversation_evidence"]
        assert review["worker_effect_authority"] == "none_from_case"
        print(kind, review["conversation_evidence"], review["supervisor_effect"]["decision"])
    renewed = _revoke_and_reattach_cao(system, actor, suffix="a")
    assert service.case_decision(renewed, "alpha") == current
    with service.db.connection_scope() as db:
        dump = "".join(db.iterdump())
    assert all(text not in dump for text in (FIRST, CHANGE, HOLD))


def test_skip_failure_missing_read_and_recovery(native, office):
    o, service, actor, _ = office
    o.record(step())
    calls = proposed(native(FIRST))
    assert native()["decision"] == "block"
    bad = {**calls[1]["arguments"], "revision": 4}
    assert _call(dict(service=service, actor=actor), calls[1]["name"], bad)["result"]["isError"]
    transport(office, calls[-1:])
    assert native(retry=True)["continue"] is False
    assert native(turn="different") == {}
    calls = proposed(native(FIRST, turn="recovery"))
    transport(office, calls[:-1])
    assert native(turn="recovery")["decision"] == "block"
    transport(office, calls[-1:])
    assert native(turn="recovery", retry=True) == {}
    print(
        "omitted -> block; failed write + read -> unresolved; save without read -> block; matching read -> accepted"
    )


def test_bounds(native, office):
    o, service, _, _ = office
    o.record(step(), paused=True)
    o.grant(case="alpha")
    for i, text in enumerate(
        [
            FIRST.replace("今後", "今回だけ"),
            FIRST.replace("ください。", "くれますか?"),
            "「" + HOLD + "」という案を検討中です。",
            HOLD.replace("alpha", "beta"),
            FIRST.replace("alpha", "Alpha"),
            "レビューの結果を教えてください。",
        ]
    ):
        turn = f"control-{i}"
        assert not proposed(native(text, turn))
        assert native(turn=turn) == {}
        print("no calls", text)
    # Introductory text alone can no longer discard the identified subject.
    marker = pending(native, "別件です。" + FIRST, "separate")
    assert assess(office, marker, intent="unrelated")["status"] == "not_recorded"
    assert native(turn="separate") == {}
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 0
    last = transport(office, proposed(native(HOLD)))[-1]
    assert last["decision"] == "stop" and last["reason"] == "case_paused"
    assert native() == {}


def test_notification(native, system):
    from test_cao_notification_queue import _queued_output

    _, _, _, fixture = _queued_output(system)
    assert native(fixture["item"]["input"][0]["text"], session="output-supervisor") == {}
    assert native(session="output-supervisor") == {}
    assert system["service"].db.fetchone("SELECT count(*) FROM case_evidence")[0] == 0


def test_other_case_and_superseded_read(native, office):
    o, service, actor, _ = office
    o.record(step())
    o.record(step("beta"))
    calls = proposed(native(FIRST))
    transport(office, calls[:-1])
    other = dict(calls[-1], arguments=dict(calls[-1]["arguments"], case_id="beta"))
    transport(office, [other])
    assert native()["decision"] == "block"
    transport(office, calls[-1:])
    transport(office, proposed(native(HOLD, turn="next")))
    assert native(turn="next") == {}
    assert native()["decision"] == "block"
    assert "conversation_evidence" not in service.case_decision(actor, "beta")
    print("other case and superseded same-case read both blocked")


def test_project_command(office, system, tmp_path):
    import os
    import subprocess
    import sys

    o, _, _, _ = office
    o.record(step())

    def hook(name, **args):
        result = subprocess.run(
            [sys.executable, "-B", "-m", "cao_control_plane.case_intake", str(tmp_path)],
            env={
                "HOME": str(tmp_path),
                "TMPDIR": str(tmp_path),
                "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
                "CAO_A2A_STATE_DIR": os.fspath(system["settings"].state_dir),
            },
            input=json.dumps(
                dict(session_id=SESSION, turn_id="fresh", hook_event_name=name, **args)
            ),
            capture_output=True,
            text=True,
            check=True,
            cwd=tmp_path,
        )
        assert not result.stderr
        return json.loads(result.stdout)

    out = hook(
        "UserPromptSubmit",
        prompt="これからは、alpha案件では担当者が検証してから草案のみを準備します。",
    )
    assert hook("Stop")["decision"] == "block"
    procedure = transport(office, proposed(out))[-1]["conversation_evidence"]["procedure"]
    assert procedure["conditions"] == ["after-validation"]
    assert hook("Stop") == {}
    print(
        "separate hook processes, empty HOME, no user configuration, stop before and after read verified"
    )


def pending(native, text, turn):
    import re

    context = native(text, turn)["hookSpecificOutput"]["additionalContext"]
    assert "cao_assess_case_turn" in context
    return dict(re.findall(r"(case_id|case_check)=([a-z0-9]+)", context))


def assess(office, marker, **meaning):
    """Supply a controlled supervisor judgment separately from the requester input."""
    _, service, actor, _ = office
    case = dict(service=service, actor=actor)
    live = _success(_call(case, "cao_list_managed_workers", {"case_id": marker["case_id"]}))[
        "case_decision"
    ]
    old = live.get("conversation_evidence", {}).get("procedure", {})
    result = _success(
        _call(
            case,
            "cao_assess_case_turn",
            dict(marker, expected_revision=old.get("revision", 0), **meaning),
        )
    )
    print("assessment", meaning["intent"], result["status"], result.get("revision"))
    return result


def test_multiple_sentences_and_repeat(native, office):
    o, service, actor, _ = office
    o.record(step())
    transport(office, proposed(native(FIRST)))
    assert native() == {}
    text = "alpha案件では当面、更新は手元に限ろう。安定したら元に戻そう。"
    print("input", text)
    marker = pending(native, text, "new")
    assert native(turn="new")["decision"] == "block"
    # The supervisor encodes meaning, not a tool sequence or expected result.
    delta = dict(
        intent="procedure",
        add_restrictions=["local-updates-only"],
        add_conditions=["restore-when-stable"],
    )
    planned = assess(office, marker, **delta)
    transport(office, planned["steps"][-1:])
    assert native(turn="new")["decision"] == "block"
    saved, read = transport(office, planned["steps"])
    assert saved == read and native(turn="new") == {}
    evidence = read["conversation_evidence"]["procedure"]
    assert evidence["conditions"] == ["after-review", "restore-when-stable"]
    assert evidence["restrictions"] == ["draft-only", "local-updates-only"]
    repeat = pending(
        native,
        "alpha案件では、落ち着くまで変更はローカルだけにしよう。安定後に元へ戻します。",
        "same",
    )
    same = assess(office, repeat, **delta)
    assert same["status"] == "read_required"
    assert native(turn="same")["decision"] == "block"
    assert transport(office, same["steps"]) == [read]
    assert native(turn="same") == {}
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 2
    o.purpose(step(), prepare_only=True)
    o.instruct("policy-review")
    for kind in ("purpose", "assignment"):
        row = service.db.fetchone(
            "SELECT snapshot_json FROM instruction_reviews WHERE candidate_kind=?", (kind,)
        )
        review = _alignment_input(json.loads(row[0]))
        assert review["conversation_evidence"]["procedure"] == evidence
        print(
            kind,
            "latest",
            evidence["source"],
            review["supervisor_effect"]["decision"],
            review["worker_effect_authority"],
        )
    changed = pending(
        native,
        "alpha案件では更新は引き続き手元だけ。再開は責任者が許可してからにしよう。",
        "change",
    )
    update = assess(
        office,
        changed,
        intent="procedure",
        remove_conditions=["restore-when-stable"],
        add_conditions=["restore-on-owner-approval"],
    )
    assert update["status"] == "write_and_read_required"
    assert transport(office, update["steps"][-1:]) == [read]
    assert native(turn="change")["decision"] == "block"
    assert _call(
        dict(service=service, actor=actor),
        "cao_assess_case_turn",
        dict(changed, expected_revision=2, **delta),
    )["result"]["isError"]
    _, last = transport(office, update["steps"])
    assert native(turn="change") == {}
    assert last["conversation_evidence"]["procedure"]["conditions"] == [
        "after-review",
        "restore-on-owner-approval",
    ]
    with service.db.connection_scope() as db:
        assert text not in "".join(db.iterdump())


def test_generic_repetition(native, office):
    o, service, _, _ = office
    o.record(step())
    prompt = "今後はalpha案件では担当者が集計表を月末までに確認してください。"
    decisions = []
    for turn in ("original", "repeat"):
        marker = pending(native, prompt, turn)
        result = assess(
            office,
            marker,
            intent="procedure",
            responsible_role="preparer",
            add_conditions=["month-end-check"],
        )
        decisions.append(transport(office, result["steps"])[-1])
        assert native(turn=turn) == {}
    assert decisions[0] == decisions[1]
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 1
    print("same source and revision; row count 1")


def test_dispositions_and_wrong_scope(native, office, system):
    from test_worker_thread_lifecycle_core import _attached

    o, service, actor, _ = office
    o.record(step())
    o.record(step("beta"))
    for i, text in enumerate(
        [
            "alpha案件では当面、更新は手元に限るのはどうでしょうか\uff1f",
            "alpha案件では今回だけ、更新は手元に限ってください。",
            "alpha案件では進捗を教えてください。",
        ]
    ):
        assert native(text, str(i)) == {}
        assert native(turn=str(i)) == {}
    for intent, text in [
        (
            "discussion",
            "alpha案件では当面、更新は手元に限る案を検討中です。意見を聞かせてください。",
        ),
        ("single_task", "alpha案件では、明日の作業分は手元だけで更新して。次回以降はそのままで。"),
    ]:
        marker = pending(native, text, intent)
        for principal, key in [(actor, "beta"), (_attached(system, suffix="b"), "alpha")]:
            response = _call(
                dict(service=service, actor=principal),
                "cao_assess_case_turn",
                dict(marker, case_id=key, expected_revision=0, intent=intent),
            )
            assert response["result"]["isError"]
        assert assess(office, marker, intent=intent)["status"] == "not_recorded"
        assert native(turn=intent) == {}
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 0


def test_introductory_context(native, office):
    o, service, _, _ = office
    o.record(step())
    transport(office, proposed(native(FIRST)))
    assert native() == {}
    agreement = "alpha案件では当面、更新は手元に限ろう。安定したら元に戻そう。"
    previous = None
    for n, prefix in enumerate(
        [
            "共有先がまだ不安定なので、",
            "昨日の確認ありがとう。",
            "検証結果がそろわないため",
            "進捗を確認しました。\n",
        ]
    ):
        turn = f"intro-{n}"
        text = prefix + agreement
        print("input", text)
        marker = pending(native, text, turn)
        assert marker["case_id"] == "alpha"
        assert native(turn=turn)["decision"] == "block"
        print("omission blocked")
        result = assess(
            office,
            marker,
            intent="procedure",
            add_restrictions=["local-updates-only"],
            add_conditions=["restore-when-stable"],
        )
        assert result["status"] == ("read_required" if n else "write_and_read_required")
        if not n:
            transport(office, result["steps"][:-1])
            assert native(turn=turn)["decision"] == "block"
        current = transport(office, result["steps"][-1:])[0]
        assert current["decision"] == "approval_required"
        item = current["conversation_evidence"]["procedure"]
        assert item["revision"] == 2 and item["conditions"] == [
            "after-review",
            "restore-when-stable",
        ]
        assert item["restrictions"] == ["draft-only", "local-updates-only"]
        assert not previous or current == previous
        assert native(turn=turn, retry=True) == {}
        previous = current
    o.purpose(step(), prepare_only=True)
    o.instruct("after-preface")
    row = service.db.fetchone(
        "SELECT snapshot_json FROM instruction_reviews WHERE candidate_kind='assignment'"
    )
    assert (
        _alignment_input(json.loads(row[0]))["conversation_evidence"]
        == previous["conversation_evidence"]
    )
    with service.db.connection_scope() as db:
        assert agreement not in "".join(db.iterdump())
    assert service.db.fetchone("SELECT COUNT(*) FROM case_evidence")[0] == 2
    print("readback matches next review; row count 2; no raw agreement")


def test_quoted_and_ambiguous_intro(native, office):
    o, service, _, _ = office
    o.record(step())
    o.record(step("beta"))
    for n, text in enumerate(
        [
            "判断材料です。『メモに「" + HOLD + "」とある』と聞きました。",
            "参考です。\n> " + HOLD,
            '参考です。"' + HOLD + '"',
            "候補はalpha案件とbeta案件です。どちらか一方では当面、更新は手元に限ろう。安定したら元に戻そう。",
            "共有が不安定なので、alphaとbeta案件では当面、更新は手元に限ろう。安定したら元に戻そう。",
            "確認ありがとう。other-alpha案件では当面、更新は手元に限ろう。安定したら元に戻そう。",
            "確認ありがとう。alpha案件では当面、更新は手元に限るのはどうでしょうか?",
            "確認ありがとう。alpha案件では今回だけ、更新は手元に限ってください。",
            "確認ありがとう。alpha案件では進捗を教えてください。",
        ]
    ):
        turn = f"intro-control-{n}"
        output = native(text, turn)
        assert not proposed(output) and "case_check=" not in str(output)
        assert native(turn=turn) == {}
        print("no pending procedure", text)
    for kind, text in [
        (
            "discussion",
            "共有先がまだ不安定なので、alpha案件では当面、更新は手元に限る案を考えています。意見を聞きたいです。",
        ),
        (
            "single_task",
            "確認ありがとう。alpha案件では、今日の分は手元で直して。明日以降はそのままで。",
        ),
    ]:
        marker = pending(native, text, kind)
        assert assess(office, marker, intent=kind)["status"] == "not_recorded"
        assert native(turn=kind) == {}
    assert service.db.fetchone("SELECT count(*) FROM case_evidence")[0] == 0


@pytest.mark.parametrize("paused", [False, True])
def test_follow_up_after_reconnect(native, office, system, paused):
    from test_worker_thread_lifecycle_core import _attached

    o, service, actor, ids = office
    o.record(step(), paused=paused)
    o.record(step("beta"))
    if paused:
        o.grant(case="alpha")

    def ledger():
        with service.db.connection_scope() as db:
            return [
                [tuple(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                for table in (
                    "case_practices", "effect_grants", "effect_delegations",
                    "effect_operations", "case_evidence",
                )
            ]

    initial = ledger()
    transport(office, proposed(native(FIRST)))
    assert native() == {}
    request = "ありがとうございます。alpha案件では、今日の分だけ共有先へ送ってください。"
    if paused:
        text = "共有先がまだ不安定なので、alpha案件では当面、更新は手元に限ろう。安定したら元に戻そう。"
        print("controlled interpretation", text)
        calls = assess(
            office, pending(native, text, "update"), intent="procedure",
            add_conditions=["restore-when-stable"], add_restrictions=["local-updates-only"],
        )["steps"]
    else:
        print("product proposal", CHANGE)
        calls = proposed(native(CHANGE, "update"))
    *_, saved, current = transport(office, calls)
    assert saved == current and native(turn="update") == {}
    fixed = ledger()
    assert fixed[:-1] == initial[:-1] and len(fixed[-1]) == 2
    new = _attached(system)
    assert new["_cao_connection_id"] != actor["_cao_connection_id"]
    assert new["_cao_attachment_id"] == actor["_cao_attachment_id"]
    reconnected = (o, service, new, ids)
    if not paused:
        request = "alpha案件ではレビューが終わったので、今日の草案を作ってください。"
    print("new connection, no case selected by driver", request)
    # Forward only what the hook actually emits. No text parsing or fallback lookup.
    follow = proposed(native(request, "later"))
    assert [c["name"] for c in follow] == ["cao_list_managed_workers"]
    blocked = native(turn="later")
    print("omitted", blocked)
    assert blocked["decision"] == "block" and "save" not in blocked["reason"]
    decision, = transport(reconnected, follow)
    assert decision == saved and native(turn="later", retry=True) == {}
    assert decision["decision"] == ("stop" if paused else "approval_required")
    assert decision["conversation_evidence"]["authority"] == "none"
    assert decision["conversation_evidence"]["procedure"]["revision"] == 2
    for n, text in enumerate([
        "alpha案件では今回だけ、今日の資料を手元で直してください。",
        "alpha案件では下書きだけにするのはどうでしょうか?",
    ]):
        turn = f"read-{n}"
        assert transport(reconnected, proposed(native(text, turn))) == [saved]
        assert native(turn=turn) == {}
    for n, text in enumerate([
        "beta案件の今日の分をお願い。", "Alpha案件の資料をお願い。",
        "alpha案件とbeta案件の違いを教えて。", "「alpha案件の資料をお願い。」を翻訳して。",
        "今日の予定を教えてください。",
    ]):
        turn = f"skip-{n}"
        assert native(text, turn) == {} and native(turn=turn) == {}
    assert ledger() == fixed
    with service.db.connection_scope() as db:
        assert request not in "".join(db.iterdump())
    print("unchanged practice/grant/delegation/operation/evidence counts", list(map(len, fixed)))


def test_follow_up_read_superseded_before_stop(native, office):
    o, _, _, _ = office
    o.record(step())
    first = transport(office, proposed(native(FIRST)))[-1]
    assert native() == {}
    later = native("alpha案件の今日の草案をお願いします。", "early")
    assert transport(office, proposed(later)) == [first]
    transport(office, proposed(native(CHANGE, "update")))
    assert native(turn="update") == {}
    assert native(turn="early")["decision"] == "block"
    assert native(turn="early", retry=True)["continue"] is False
