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
     "sequence", "sequence_unique"],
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
    guarded = case not in {"start", "finish"}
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
    sequence = case in {"sequence", "sequence_unique"}
    if sequence:
        unique = {**bindings[1], "worker_thread_id": workers[3]["thread_id"], "role": "produce"}
        overlap = bindings[0] if case == "sequence" else {**bindings[1], "role": "produce"}
        system["service"].decide_shared_goal(
            actor,
            GoalUpdate(
                goal_id="second", expected_revision=0, definition=definition,
                judgments=[verdict("entry")], bindings=[overlap, unique, bindings[2]],
                observed_use="An anonymous sequence reached the second goal.",
            ),
        )
    if preset:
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

        if sequence:
            _sequence(client, url, headers, read, actor, app.state.service)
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


def _sequence(client, url, headers, read, actor, service):
    tests = Path(__file__).parent
    initial = read()["operator"]
    first, second = sorted(initial["shared_goals"], key=lambda g: not any(
        link["role"] == "verify" for link in g["nodes"][0]["links"]
    ))
    cards = {w["display_ref"]: w["card_ref"] for w in initial["ready"]}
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
                                        goal_finish_ref=goal["finish_ref"])
                    assert ref not in sent
                    assert client.post(url, json=data, headers=headers).status_code == 202
                    sent.append(ref)
                    assert client.post(url, json=data, headers=headers).status_code == 409
                    inbox = [m["payload"] for m in service.get_inbox(actor)["items"]
                             if m["payload"].get("action") == "dashboard_request"]
                    assert sorted(m["card_ref"] for m in inbox) == sorted(sent)
                    assert all(m["request"] == "finish" for m in inbox)
                body = read()
                pending = sum(w.get("request_status") == "pending" for w in body["operator"]["ready"])
                assert pending == len(sent)
                print("ASGI accepted, pending, notices",len(sent),pending,len(sent),flush=True)
                print(json.dumps(body), file=proc.stdin, flush=True)
            assert proc.wait(timeout=10) == 0
            assert len(sent) == 3
        finally:
            proc.stdin.close()
