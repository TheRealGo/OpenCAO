import json
import subprocess
from pathlib import Path

import pytest
from test_dashboard_read_model import _dashboard_app
from test_goal_graph import node, roster, verdict
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.card_requests import CardRequest, submit
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _edge_snapshot
from cao_control_plane.goal_graph import GoalUpdate
from cao_control_plane.mcp import _conversation_message_projection
from cao_control_plane.models import AckInput


def test_owner_request(system):
    actor = _attached(system)
    ids = _seed_managed_thread(system, actor, ordinal=1)
    app, token = _dashboard_app(system)
    service = app.state.service
    sender = service.authenticate(token)["id"]
    path = service.settings.state_dir / "maintenance/hourly/state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            dict(
                current_cao_thread_id="worker-thread-lifecycle-a",
                requester_thread_id="other",
                project_digest="a" * 64,
            )
        )
    )

    def snapshot():
        op = _edge_snapshot(DashboardReadModel(service).snapshot())["operator"]
        return [
            (k, item)
            for k in (
                "working",
                "ready",
                "user_confirmation",
                "cao_processing",
                "stopped_or_failed",
                "inactive_workers",
            )
            for item in op[k]
            if item.get("card_ref")
        ]

    [(group, card)] = snapshot()
    req = CardRequest(cards=[card["card_ref"]], action="wait", comment="次回")
    assert not submit(
        service, sender, CardRequest(cards=[card["card_ref"], "invalid"], action="finish")
    )
    assert submit(service, sender, req)
    assert not submit(service, sender, req)
    [(after, updated)] = snapshot()
    assert group == after and updated["request_status"] == "pending"
    [msg] = [
        i
        for i in service.get_inbox(actor)["items"]
        if i["payload"].get("action") == "dashboard_request"
    ]
    detail = service.get_inbox(actor, message_id=msg["id"])["items"][0]
    payload = _conversation_message_projection(detail)["payload"]
    assert payload["worker_thread_id"] == ids["thread_id"]
    assert payload["comment"] == "次回"
    from cao_control_plane.projection import verify_projection

    assert not [v for v in verify_projection(service.db).violations if "delivery." in str(v)]
    assert not submit(service, sender, CardRequest(cards=[updated["card_ref"]], action="finish"))
    (service.settings.state_dir / "dashboard-requests.disabled").touch()
    assert not snapshot()


@pytest.mark.parametrize(
    "case",
    ["start", "finish", "unmet", "removed", "overlap", "unverified", "verify_outcome", "unrelated", "work_change",
     "sequence", "sequence_unique", "sequence_archive", "visibility_zero", "visibility_shared", "completion"],
)
def test_owner_web_path(system, monkeypatch, case):
    from dataclasses import replace
    from types import SimpleNamespace

    import httpx
    from fastapi.testclient import TestClient
    from test_dashboard_edge import _settings

    from cao_control_plane import cloudflare_access, dashboard_credentials
    from cao_control_plane.dashboard_edge import create_dashboard_edge

    actor = _attached(system)
    preset = case in {"unrelated", "work_change"}
    guarded = case not in {"start", "finish", "completion"}
    action = "start" if case == "start" else "finish"
    count = 4 if guarded else 2
    workers = [_seed_managed_thread(system, actor, ordinal=i) for i in range(1, count + 1)]
    if guarded:
        bindings = [
            dict(
                node="entry",
                worker_thread_id=w["thread_id"],
                purpose_version=1,
                criterion_id="reliability",
                role=role,
            )
            for w, role in zip(workers[:3], ["produce", "verify", "use"], strict=True)
        ]
        definition = dict(root="entry", future=roster()["future"], conditions=[node("entry")])
        system["service"].decide_shared_goal(
            actor,
            GoalUpdate(
                goal_id="doors",
                expected_revision=0,
                definition=definition,
                judgments=[verdict("entry")],
                bindings=bindings,
                observed_use="The attendee presented a pass twice. Only the first entry succeeded.",
            ),
        )
    sequence = case.startswith("sequence")
    if sequence:
        unique = {**bindings[1], "worker_thread_id": workers[3]["thread_id"], "role": "produce"}
        overlap = bindings[0] if case != "sequence_unique" else {**bindings[1], "role": "produce"}
        system["service"].decide_shared_goal(
            actor,
            GoalUpdate(
                goal_id="second", expected_revision=0, definition=definition,
                judgments=[verdict("entry")], bindings=[overlap, unique, bindings[2]],
                observed_use="An anonymous sequence reached the second goal.",
            ),
        )
    if case == "visibility_zero":
        from test_worker_thread_lifecycle_core import _command

        for i, worker in enumerate(workers):
            system["service"].finish_worker_thread(actor, _command(worker, 1, f"finish-visibility-{i}"))
    if preset or case == "visibility_shared":
        # Exercise the preset against a real anonymous overlap before the unrelated update.
        system["service"].decide_shared_goal(
            actor,
            GoalUpdate(
                goal_id="remaining",
                expected_revision=0,
                definition=definition,
                judgments=[verdict("entry", "unmet")],
                bindings=[bindings[0]],
            ),
        )
    settings = system["settings"]
    path = settings.state_dir / "maintenance/hourly/state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            dict(
                current_cao_thread_id="worker-thread-lifecycle-a",
                requester_thread_id="other",
                project_digest="a" * 64,
            )
        )
    )
    system["settings"] = replace(
        settings, dashboard_credentials_file=settings.state_dir / "fixture.json"
    )
    app, token = _dashboard_app(system)

    class Validator:
        async def authorized(self, assertion):
            return assertion == "fixture"

    access = cloudflare_access.CloudflareAccessSettings(
        "cao-team.cloudflareaccess.com", "a" * 64, "owner@example.test"
    )
    monkeypatch.setattr(
        dashboard_credentials,
        "load_dashboard_credentials",
        lambda path: SimpleNamespace(cloudflare_access=access),
    )
    monkeypatch.setattr(
        cloudflare_access, "CloudflareAccessJWTValidator", lambda settings: Validator()
    )
    origin = "https://cao.example.test"
    edge = create_dashboard_edge(
        _settings(
            [],
            public_origin=origin,
            dashboard_bearer=token,
            cloudflare_access=access,
            cloudflare_access_validator=Validator(),
            transport=httpx.ASGITransport(app=app),
        )
    )
    headers = {"origin": origin, "cf-access-jwt-assertion": "fixture"}
    with TestClient(edge, base_url=origin) as client:
        url = "/dashboard/api/requests"
        assert client.post(url, json={}).status_code == 403
        assert (
            client.post(
                url, json={}, headers={**headers, "origin": "https://other.test"}
            ).status_code
            == 403
        )

        def read():
            return client.get("/dashboard/api/snapshot", headers=headers).json()

        if case == "completion":
            return _completion_case(system, actor, client, url, headers, read)
        if case.startswith("visibility_"):
            _visibility(system, client, url, headers, read, actor, definition, case == "visibility_zero")
            return
        if sequence:
            archive = workers[0]["thread_id"] if case == "sequence_archive" else None
            _sequence(client, url, headers, read, actor, app.state.service, archive)
            return
        live = read()
        snapshot = live["operator"]
        refs = [
            item["card_ref"]
            for k in (
                "working",
                "ready",
                "cao_processing",
                "stopped_or_failed",
                "user_confirmation",
                "inactive_workers",
            )
            for item in snapshot[k]
            if item.get("card_ref")
        ]
        assert len(refs) == count
        assert (
            client.post(url, json=dict(cards=refs, action="delete"), headers=headers).status_code
            == 400
        )
        data = dict(cards=refs, action=action)
        if guarded:
            (goal,) = [g for g in snapshot["shared_goals"] if g["status"] == "met"]
            assert goal["status"] == "met"
            cards = {w["display_ref"]: w["card_ref"] for w in snapshot["ready"]}
            refs = [cards[link["worker"]] for link in goal["nodes"][0]["links"]]
            (outsider,) = set(cards.values()) - set(refs)
            tests = Path(__file__).parent
            rendered = subprocess.run(
                [
                    "node",
                    str(tests / "dashboard_reading_runtime.mjs"),
                    str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
                    "--goal-finish",
                ],
                input=json.dumps(dict(refs=refs, live=live, stale=case != "unrelated", preset=preset)),
                text=True,
                capture_output=True,
                check=False,
            )
            assert rendered.returncode == 0, rendered.stderr
            *checks, payload = rendered.stdout.splitlines()
            print(*checks, sep="\n")
            data = json.loads(payload)
            assert data == dict(
                cards=refs[1:], action="finish", comment="", goal_finish_ref=goal["finish_ref"]
            )
            for invalid_request in [
                dict(data, cards=[refs[1], outsider]),
                dict(data, goal_finish_ref="0" * 64),
                dict(data, goal_finish_ref=None),
                dict(data, action="start"),
            ]:
                assert client.post(url, json=invalid_request, headers=headers).status_code == 409
            for invalid in ([refs[0], refs[0]], [refs[0], "invalid"]):
                assert (
                    client.post(url, json=dict(data, cards=invalid), headers=headers).status_code
                    == 409
                )
            assert client.post(url, json=data).status_code == 403
            # Commit after confirmation, without delivering a redraw to the client.
            if preset:
                # Change either the last selected Worker or a nonmember without a redraw.
                index = 2 if case == "work_change" else 3
                service = system["service"]
                with service.db.transaction() as connection:
                    service._event(
                        connection, "worker.purpose_continuation_required",
                        "purpose_continuation", "pcn_" + "1" * 32, actor["id"],
                        dict(worker_thread_id=workers[index]["thread_id"], purpose_version=1,
                             attachment_id=actor["_cao_attachment_id"]),
                        operator_scope="production",
                    )
            if case == "work_change":
                assert client.post(url, json=data, headers=headers).status_code == 409
                assert not any(
                    m["payload"].get("action") == "dashboard_request"
                    for m in service.get_inbox(actor)["items"]
                )
                updated = read()["operator"]
                (pending,) = updated["cao_processing"]
                assert pending["purpose_supervision_state"] == "pending"
                assert pending["card_ref"] in data["cards"]
                assert {w["display_ref"]: w["card_ref"] for w in [*updated["ready"], pending]} == cards
                (fresh,) = [g for g in updated["shared_goals"] if g["status"] == "met"]
                assert fresh["finish_ref"] != goal["finish_ref"]
                assert {**fresh, "finish_ref": goal["finish_ref"]} == goal
                print("Unseen pending decision, unchanged cards and goal diagram, 409, zero notices")
                return
            if case == "unmet":
                change = GoalUpdate(
                    goal_id="doors", expected_revision=1, judgments=[verdict("entry", "unmet")]
                )
            elif case == "removed":
                change = GoalUpdate(goal_id="doors", expected_revision=1, bindings=bindings[:2])
            else:
                other = (
                    bindings[2]
                    if case != "unrelated"
                    else {**bindings[2], "worker_thread_id": workers[3]["thread_id"]}
                )
                status = {"unverified": "unverified", "verify_outcome": "met"}.get(case, "unmet")
                change = GoalUpdate(
                    goal_id="other",
                    expected_revision=0,
                    definition=definition,
                    judgments=[verdict("entry", status)],
                    bindings=[other],
                )
            system["service"].decide_shared_goal(actor, change)
            result = client.post(url, json=data, headers=headers)
            latest = read()["operator"]
            if case != "unrelated":
                assert result.status_code == 409
                assert {w["display_ref"]: w["card_ref"] for w in latest["ready"]} == cards
                assert not any(
                    m["payload"].get("action") == "dashboard_request"
                    for m in app.state.service.get_inbox(actor)["items"]
                )
                refreshed = next(
                    g for g in latest["shared_goals"] if g["display_ref"] == goal["display_ref"]
                )
                assert refreshed.get("finish_ref") != goal["finish_ref"]
                if case in {"overlap", "unverified", "verify_outcome"}:
                    other_goal = next(g for g in latest["shared_goals"] if g != refreshed)
                    assert other_goal["status"] == ("unmet" if case == "overlap" else case)
                print(case, "unchanged cards, stale POST 409, zero notices")
                if case == "unmet":
                    assert "finish_ref" not in refreshed
                    return
                data["goal_finish_ref"] = refreshed["finish_ref"]
                if case == "removed":
                    assert client.post(url, json=data, headers=headers).status_code == 409
                    data["cards"] = refs[:2]
                result = client.post(url, json=data, headers=headers)
            else:
                print("unrelated goal and nonmember decision do not invalidate confirmation")
        else:
            result = client.post(url, json=data, headers=headers)
        assert result.status_code == 202
        assert client.post(url, json=data, headers=headers).status_code == 409
        service = app.state.service
        received = [
            service.get_inbox(actor, message_id=m["id"])["items"][0]["payload"]
            for m in service.get_inbox(actor)["items"]
            if m["payload"].get("action") == "dashboard_request"
        ]
        assert sorted(p["card_ref"] for p in received) == sorted(data["cards"])
        assert all(p["request"] == action for p in received)
        assert len({p["worker_thread_id"] for p in received}) == 2
        print(action, "202, repeat 409, exactly two selected recipients")


def test_finish_status_tracks_candidate_work_without_report_noise():
    from cao_control_plane.dashboard_projects import _bind_finish_status

    def reference(tasks):
        goal = {"finish_ref": "a" * 64, "nodes": [{"links": [{"worker": "member"}]}]}
        groups = {"working": [{"display_ref": "member", "current_work_items": tasks}]}
        _bind_finish_status([goal], groups)
        return goal["finish_ref"]

    task = dict(state="active", pending_supervisor_boundary=False)
    other = dict(state="open")
    initial = reference([task, other])
    assert reference([other, dict(task, latest_report_text="new", updated_at="later")]) == initial
    assert reference([dict(task, pending_supervisor_boundary=True), other]) != initial
    assert reference([dict(task, state="waiting_review"), other]) != initial


def _sequence(client, url, headers, read, actor, service, archive):
    tests = Path(__file__).parent
    initial = read()["operator"]
    first, second = sorted(initial["shared_goals"], key=lambda g: not any(
        link["role"] == "verify" for link in g["nodes"][0]["links"]
    ))
    cards = {w["display_ref"]: w["card_ref"] for w in initial["ready"]}
    current = {g["display_ref"]: g for g in initial["shared_goals"]}
    expected = [(first, 0), (second, 1), (second, 2)]
    sent = []
    print("sequence", "shared" if first["nodes"][0]["links"][0]["worker"] ==
          second["nodes"][0]["links"][0]["worker"] else "unique")
    with subprocess.Popen(
        ["node", str(tests / "dashboard_sync.mjs"),
         str(tests.parent / "src/cao_control_plane/static/dashboard.js"), "--sequence"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    ) as proc:
        try:
            for line in proc.stdout:
                message = json.loads(line)
                if "request" in message:
                    data = message["request"]
                    goal, index = expected[len(sent)]
                    ref = cards[goal["nodes"][0]["links"][index]["worker"]]
                    assert data == dict(cards=[ref], action="finish", comment="",
                                        goal_finish_ref=current[goal["display_ref"]]["finish_ref"])
                    assert ref not in sent
                    assert client.post(url, json=data, headers=headers).status_code == 202
                    sent.append(ref)
                    assert client.post(url, json=data, headers=headers).status_code == 409
                    inbox = [m["payload"] for m in service.get_inbox(actor)["items"]
                             if m["payload"].get("action") == "dashboard_request"]
                    assert sorted(m["card_ref"] for m in inbox) == sorted(
                        sent[1:] if archive and len(sent) > 1 else sent
                    )
                    assert all(m["request"] == "finish" for m in inbox)
                    if archive and len(sent) == 1:
                        message = next(m for m in service.get_inbox(actor)["items"]
                                       if m["payload"].get("card_ref") == ref)
                        service.acknowledge(actor, AckInput(message_ids=[message["id"]]))
                        service.mark_message_handled(actor, message["id"], evidence="Fixture processed.")
                    if archive and len(sent) == 2:
                        # Simulate archived roster in the disposable database, no lifecycle call.
                        with service.db.transaction() as db:
                            db.execute(
                                "UPDATE managed_worker_threads SET state='archived' WHERE id=?", (archive,)
                            )
                body = read()
                pending = sum(w.get("request_status") == "pending" for w in body["operator"]["ready"])
                current = {g["display_ref"]: g for g in body["operator"]["shared_goals"]}
                assert pending == len(sent) - int(bool(archive and sent))
                if archive and sent:
                    links = current[second["display_ref"]]["nodes"][0]["links"]
                    assert len(links) == (3 if len(sent) == 1 else 2)
                    if len(sent) == 1:
                        assert any(w.get("request_status") == "handled" for w in body["operator"]["ready"])
                    else:
                        assert current[second["display_ref"]]["finish_ref"] != second["finish_ref"]
                    print("handled first, remaining links", len(links))
                print("ASGI accepted, pending, duplicate rejected", len(sent), pending, len(sent), flush=True)
                print(json.dumps(body), file=proc.stdin, flush=True)
            assert proc.wait(timeout=10) == 0
            assert len(sent) == 3
        finally:
            proc.stdin.close()


def _visibility(system, client, url, headers, read, actor, definition, zero):
    service = system["service"]
    tests = Path(__file__).parent

    def target(snapshot):
        return next(g for g in snapshot["operator"]["shared_goals"] if g["status"] == "met")

    def post(data):
        return client.post(url, json=data, headers=headers).status_code

    def unchanged():
        return [
            [tuple(row) for row in service.db.fetchall("SELECT * FROM " + table)]
            for table in (
                "events WHERE aggregate_type='futura'", "managed_worker_threads",
                "worker_purpose_revisions", "managed_worker_specs", "work_items", "messages",
            )
        ]

    def drive(before, after, status, restore=False):
        result = subprocess.run(
            ["node", str(tests / "dashboard_sync.mjs"),
             str(tests.parent / "src/cao_control_plane/static/dashboard.js"), "--visibility"],
            input=json.dumps(dict(snapshot=before, after=after, status=status, zero=zero,
                                  restore=restore, title=target(before)["title"])),
            text=True, capture_output=True, timeout=15,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    before = read()
    goal = target(before)
    assert bool(goal["nodes"][0]["links"]) != zero
    archive = dict(action="archive_goal", display_ref=goal["display_ref"], archive_ref=goal["archive_ref"])
    assert client.post(url, json=archive, headers={"origin": headers["origin"]}).status_code == 403
    assert client.post(url, json=archive, headers={**headers, "origin": "https://wrong.test"}).status_code == 403
    assert post(dict(archive, cards=[])) == 400
    assert post(dict(archive, action="restore_goal")) == 409
    disabled = service.settings.state_dir / "dashboard-requests.disabled"
    disabled.touch()
    assert post(archive) == 409
    assert "archive_ref" not in target(read())
    disabled.unlink()
    if not zero:
        other = next(g for g in before["operator"]["shared_goals"] if g["status"] == "unmet")
        assert "archive_ref" not in other
        assert post(dict(archive, display_ref=other["display_ref"])) == 409
        assert other["nodes"][0]["links"][0] in goal["nodes"][0]["links"]
    service.decide_shared_goal(actor, GoalUpdate(
        goal_id="unrelated", expected_revision=0, definition=definition,
        judgments=[verdict("entry", "unmet")],
    ))
    frozen = unchanged()
    assert post(archive) == 204
    assert post(archive) == 409
    history = read()
    saved = target(history)
    assert saved["archived"] and "finish_ref" not in saved
    assert saved["nodes"] == goal["nodes"]
    assert drive(before, history, 204) == archive
    restore = dict(archive, action="restore_goal", archive_ref=saved["archive_ref"])
    assert drive(history, history, 403, True) == restore
    assert post(restore) == 204
    restored = read()
    assert drive(history, restored, 204, True) == restore
    assert {**target(restored), "archive_ref": goal["archive_ref"]} == goal
    assert post(restore) == post(archive) == 409
    assert frozen == unchanged()
    print("closed-all" if zero else "shared-worker", "archive/restore 204, replay 409, unchanged evidence, workers, work, messages and goals")
    stale = dict(archive, archive_ref=target(restored)["archive_ref"])
    service.decide_shared_goal(actor, GoalUpdate(
        goal_id="doors", expected_revision=1, judgments=[verdict("entry")],
        observed_use="A new anonymous observation reconfirmed the original entry.",
    ))
    assert post(stale) == 409
    current = read()
    fresh = dict(archive, archive_ref=target(current)["archive_ref"])
    if zero:
        assert post(fresh) == 204
        assert target(read())["archived"]
    service.decide_shared_goal(actor, GoalUpdate(
        goal_id="doors", expected_revision=2, judgments=[verdict("entry", "unmet")],
    ))
    assert post(fresh) == 409
    reopened = read()
    assert all(not g.get("archived") and "archive_ref" not in g for g in reopened["operator"]["shared_goals"])
    assert drive(current, reopened, 409) == fresh
    if not zero:
        # Even a real reference obtained when the route covered project B
        # must not authorize a request once the route is back on A.
        second = _attached(system, suffix="b")
        _seed_managed_thread(system, second, ordinal=80)
        service.decide_shared_goal(second, GoalUpdate(
            goal_id="doors", expected_revision=0, definition=definition,
            judgments=[verdict("entry")], observed_use="A different project admitted one visitor.",
        ))
        route = service.settings.state_dir / "maintenance/hourly/state.json"
        original = route.read_bytes()
        route.write_text(json.dumps(dict(current_cao_thread_id="worker-thread-lifecycle-b",
                                         requester_thread_id="other", project_digest="b"*64)))
        foreign = target(read())
        route.write_bytes(original)
        assert "archive_ref" not in target(read())
        assert post(dict(archive, display_ref=foreign["display_ref"],
                         archive_ref=foreign["archive_ref"])) == 409
        assert not target(read()).get("archived")
        print("same goal key, wrong project denied, 409")
    print("unrelated accepted, same-status revision and stale pre-refresh submission rejected, reopened visible")


def _completion_case(system, actor, client, url, headers, read):
    from test_dashboard_read_model import _production_worker
    from test_dashboard_snapshot_performance import _settle

    from cao_control_plane.models import WorkAssignment

    service = system["service"]
    _production_worker(system)
    other = _attached(system, suffix="b")
    for i in range(21):
        foreign = i == 19
        work = service.assign_work(system["cao"], WorkAssignment(
            worker_id=system["worker"]["id"], title=f"Task {i}", objective="Check the result",
            acceptance=["Verified"], supervisor_project_digest=("b" if foreign else "a") * 64,
            supervisor_attachment_id=(other if foreign else actor)["_cao_attachment_id"],
            idempotency_key=f"completed-work-{i}",
        ))
        _settle({**system, "cao": other if foreign else actor}, work)
        service.db.execute("UPDATE work_items SET updated_at=? WHERE id=?",
                           (f"2026-01-01T00:00:{i:02d}Z", work["id"]))

    def post(body):
        return client.post(url, json=body, headers=headers).status_code

    def retained():
        return [list(map(tuple, service.db.fetchall(f"SELECT * FROM {table} ORDER BY id")))
                for table in ("work_items", "attempts", "reviews", "principals", "managed_worker_threads")]

    before = read()["operator"]
    items = before["recently_completed"]
    assert len(items) == 20 and all(w["work_title"] != "Task 0" for w in items)
    assert "dismiss_ref" not in next(w for w in items if w["work_title"] == "Task 19")
    item = next(w for w in items if w["work_title"] == "Task 20")
    assert item["latest_report_summary"] == "Verified result"
    assert item["attempt_state"] == "completed" and item["latest_cao_review_decision"] == "ok"
    assert item["state"] in {"waiting_user", "completed"}
    assert not item["pending_supervisor_boundary"] and not item["recovery_action"]
    assert item["requester_decision"] != "ok"
    ref = item["history_reference"]
    body = dict(action="dismiss_completion", history_reference=ref, dismiss_ref=item["dismiss_ref"])
    assert client.post(url, json=body).status_code == 403
    assert post({**body, "cards": []}) == 400
    assert post({**body, "history_reference": items[-1]["history_reference"]}) == 409
    service.db.execute("UPDATE work_items SET updated_at=? WHERE id=?", ("2026-01-01T00:00:21Z", work["id"]))
    assert post(body) == 409
    service.db.execute("UPDATE work_items SET updated_at=? WHERE id=?", ("2026-01-01T00:00:20Z", work["id"]))
    disabled = system["settings"].state_dir / "dashboard-requests.disabled"
    disabled.touch()
    assert post(body) == 409
    disabled.unlink()
    assert read()["operator"] == before
    records = retained()
    history_url = "/dashboard/api/work-history?work=" + ref
    history = client.get(history_url, headers=headers).json()
    assert history["work"]["work_title"] == "Task 20"
    assert post(body) == 204
    assert post(body) == 409
    expected = {**before, "recently_completed": [w for w in items if w != item]}
    assert read()["operator"] == read()["operator"] == expected
    assert retained() == records
    assert service.db.fetchone("SELECT count(*) FROM events WHERE event_type='completion.dismissed'")[0] == 1
    assert any(w["history_reference"] == ref for w in
               client.get("/dashboard/api/work-history", headers=headers).json()["items"])
    assert client.get(history_url, headers=headers).json() == history
