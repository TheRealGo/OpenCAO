"""One authenticated conversation, two exact project registrations, no live runner."""

import json
import subprocess
from html.parser import HTMLParser
from pathlib import Path

import pytest
from conftest import business_purpose_contract
from test_dashboard_read_model import _dashboard_app
from test_goal_graph import choice, roster, verdict
from test_worker_thread_lifecycle_core import _attached, _command, _revoke_and_reattach_cao

from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.database import Database
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.service import ControlPlane


@pytest.mark.parametrize("merge", [False, True], ids=["tree", "dag"])
def test_map_history(system, tmp_path, monkeypatch, merge):
    from dataclasses import replace
    from types import SimpleNamespace

    import httpx
    from fastapi.testclient import TestClient
    from test_dashboard_edge import _settings

    from cao_control_plane import cloudflare_access, dashboard_credentials
    from cao_control_plane.dashboard_edge import create_dashboard_edge

    service = system["service"]
    actor = _attached(system)
    server = MCPServer(service)

    def call(tool, **args):
        return server.call_tool(actor, "cao_" + tool, args)

    def board(product, **args):
        return call("project_goal_map", project_label=product, **args)

    def send(worker, title, **args):
        return call(
            "instruct_worker_thread",
            worker_thread_id=worker,
            title=title,
            instruction="Verify admission using the assigned condition.",
            expected_purpose_version=1,
            prediction="Only the first entry succeeds.",
            completion_contract="no_artifact_expected",
            idempotency_key=title,
            **args,
        )["task"]

    tmp_path = tmp_path / "registered"
    tmp_path.mkdir()
    workers = {}
    trees = {}
    observed = dict(
        judgments=[verdict(k) for k in ("roster", "backup", "east", "west", "atomic")],
        observed_use="The attendee presented the same pass at both gates. Only the first entry succeeded.",
    )
    for k in ("a", "b"):
        product = "製品" + k.upper()
        worker = call(
            "new_worker_thread",
            project_label=product,
            working_directory=str(tmp_path),
            name="受付担当",
            idempotency_key="new" + k,
        )["worker_thread_id"]
        workers[product] = worker
        call(
            "set_worker_purpose",
            worker_thread_id=worker,
            contract=business_purpose_contract(),
            purpose="Maintain admission quality.",
            reason="Responsible for admission checks.",
            expected_purpose_version=0,
            idempotency_key="purpose" + k,
        )
        for name in ("root", "branch"):
            definition = roster()
            definition["future"]["observable_result"] = (
                product + "の入場確認" if name == "root" else "同名の受付確認"
            )
            bindings = (
                []
                if name == "root" and k == "a"
                else [
                    dict(
                        node="roster",
                        worker_thread_id=worker,
                        purpose_version=1,
                        criterion_id="reliability",
                        role="produce",
                    )
                ]
            )
            call(
                "decide_shared_goal",
                goal_id=k + name,
                definition=definition,
                expected_revision=0,
                bindings=bindings,
                **(observed if k == "a" and name == "root" else {}),
                allocations=[choice("roster", "today")],
            )
        trees[product] = dict(
            root=k + "root",
            branches=[dict(parent=k + "root", child=k + "branch", relation="requires")],
        )

    first, second = workers
    call(
        "decide_shared_goal",
        goal_id="sibling",
        definition=roster(),
        expected_revision=0,
        allocations=[choice("roster", "today")],
    )
    trees[first]["branches"].append(dict(parent="aroot", child="sibling", relation="supports"))
    if merge:
        extra = dict(parent="sibling", child="abranch", relation="alternative")
        trees[first]["branches"].append(extra)
        for bad in (
            extra, dict(extra, relation="requires"),
            dict(parent="abranch", child="sibling", relation="supports"),
            dict(extra, parent="broot"),
        ):
            with pytest.raises(ControlPlaneError):
                board(first, expected_revision=0, tree=dict(
                    root="aroot", branches=[*trees[first]["branches"], bad]
                ))
        assert board(first)["revision"] == 0
    board(second, expected_revision=0, tree=trees[second])
    from test_managed_worker_command_admission import _enroll_current_runtime

    from cao_control_plane.models import ReportInput

    reporter, _ = _enroll_current_runtime(service, workers[second])
    task = send(workers[second], "依頼B", map_goal_id="bbranch")
    work_b = service.get_work(task["work_item_id"])
    attempt = work_b["current_attempt"]
    service.report(
        reporter,
        attempt["id"],
        ReportInput(
            kind="progress",
            expected_goal_version=work_b["goal_version"],
            expected_goal_packet_digest=attempt["goal_packet_digest"],
            expected_task_packet_digest=attempt["task_packet_digest"],
            expected_generation=work_b["generation"],
            summary="受付の集計を確認中",
            next_boundary="午後の照合を行う",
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

        def public(data, label):
            return next(m for m in data["operator"]["goal_maps"] if m["project_label"] == label)

        def target(data, ref):
            return next(g for g in data["operator"]["shared_goals"] if g["display_ref"] == ref)

        def move(g, action="archive_goal"):
            return dict(action=action, display_ref=g["display_ref"], archive_ref=g["archive_ref"])

        def post(data):
            return client.post(url, json=data, headers=headers).status_code

        def unchanged():
            return [
                [tuple(row) for row in service.db.fetchall("SELECT * FROM " + table)]
                for table in (
                    "events WHERE aggregate_type='futura'",
                    "managed_worker_threads",
                    "worker_purpose_revisions",
                    "managed_worker_specs",
                    "work_items",
                    "messages",
                )
            ]

        old = next(g for g in read()["operator"]["shared_goals"] if g["status"] == "met")
        board(first, expected_revision=0, tree=trees[first])
        assert post(move(old)) == 409
        assert "archive_ref" not in target(read(), old["display_ref"])
        assert "finish_ref" not in target(read(), old["display_ref"])
        send(workers[first], "依頼A", map_goal_id="abranch")
        call("decide_shared_goal", goal_id="abranch", expected_revision=1, **observed)
        simultaneous = read()
        work_ref = public(simultaneous, second)["instructions"][0]["display_ref"]
        response = client.get(
            "/dashboard/api/work-history",
            params={"work": work_ref, "limit": 30},
            headers=headers,
        )
        assert response.status_code == 200
        live_reader = response.json()
        assert live_reader["work"]["history_reference"] == work_ref
        service.finish_worker_thread(actor, _command({"thread_id": workers[first]}, 1, "finish-A"))
        before = read()
        a = public(before, first)
        work = a["instructions"][0]
        ref = work["goal"]
        goal = target(before, ref)
        assert goal["status"] == "met" and not any(n["links"] for n in goal["nodes"])

        def graph():
            return next(
                g for g in call("list_managed_workers")["shared_goals"] if g["goal_id"] == "abranch"
            )

        prior = graph()
        assert prior["inactive_bindings"][0]["worker_thread_id"] == workers[first]
        assert prior["observed_use"] == observed["observed_use"]
        assert prior["states"]["roster"]["observation"]["evidence"] == "Observed roster met"

        def history():
            return DashboardReadModel(service).work_history(work=work["display_ref"])

        def read_work():
            response = client.get(
                "/dashboard/api/work-history",
                params={"work": work["display_ref"], "limit": 30},
                headers=headers,
            )
            assert response.status_code == 200
            reader = response.json()
            assert reader["work"]["work_title"] == "依頼A"
            assert reader["work"]["history_reference"] == work["display_ref"]
            return reader

        reader = read_work()
        detail = history()
        assert "依頼A" in json.dumps(detail, ensure_ascii=False)
        saved = unchanged()
        b = board(second)
        original = board(first)
        assert post(move(goal)) == 204 and post(move(goal)) == 409
        archived = read()
        assert target(archived, ref)["archived"]
        with pytest.raises(ControlPlaneError):
            board(first, expected_revision=1, tree=dict(root="abranch", branches=[]))
        actor = _revoke_and_reattach_cao(system, actor, suffix="a")
        service = ControlPlane(Database(settings), settings)
        server = MCPServer(service)
        again = read()
        assert again["operator"]["shared_goals"] == archived["operator"]["shared_goals"]
        assert [g["goal_id"] for g in board(first)["goals"] if g["archived"]] == ["abranch"]
        assert board(first)["tree"] == original["tree"] == trees[first]
        if merge:
            for snapshot in (before, archived, again):
                steps = public(snapshot, first)["steps"]
                assert len({s["goal"] for s in steps}) == len(steps) == 3
                child = next(s for s in steps if s["goal"] == ref)
                sibling = next(s for s in steps if s["relation"] == "supports")
                assert child["relation"] == "requires" and child["parent"] == sibling["parent"]
                assert child["additional_parents"] == [
                    dict(parent=sibling["goal"], relation="alternative")
                ]
            print("DAG: 3 nodes, 3 typed edges after archive and reconnect, invalid edits rejected")
        assert (
            board(second) == b and graph() == prior and history() == detail and unchanged() == saved
        )
        archived_reader = read_work()
        assert archived_reader["work"] == reader["work"]
        restore = move(target(again, ref), "restore_goal")
        assert post(restore) == 204 and post(restore) == 409
        restored = read()
        assert read_work()["work"] == reader["work"]
        assert board(first) == original and board(second) == b
        assert graph() == prior and history() == detail and unchanged() == saved
        for data in (archived, again, restored):
            assert data["operator"]["goal_maps"] == before["operator"]["goal_maps"]
            for g in before["operator"]["shared_goals"]:
                current = target(data, g["display_ref"])
                if g == goal:
                    assert bool(current.get("archived")) == (data is not restored)
                    current = {**current, "archive_ref": goal["archive_ref"]}
                    current.pop("archived", None)
                assert current == g
        print(
            "MCP + owner ASGI: root stale archive 409, closed A branch 204/replay 409, archived promotion refused, reconnect, restore 204/replay 409. B and sibling unchanged."
        )
        print(
            "Exact Futura events, observation evidence, inactive assignment, Worker, Work history, messages, map steps and instruction preserved."
        )

        tests = Path(__file__).parent

        def drive(script, flag, payload):
            result = subprocess.run(
                [
                    "node",
                    str(tests / script),
                    str(tests.parent / "src/cao_control_plane/static/dashboard.js"),
                    flag,
                ],
                input=json.dumps(payload),
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert result.returncode == 0, result.stderr
            return result.stdout

        class Layout(HTMLParser):
            """Collect page ancestors from the served template for the Node double."""

            def __init__(self):
                super().__init__()
                self.stack = []
                self.ids = {}

            def handle_starttag(self, tag, attrs):
                if tag in {"section", "div", "main", "aside", "nav", "ul", "p"}:
                    key = dict(attrs).get("id")
                    if key:
                        assert key not in self.ids
                        self.ids[key] = [
                            next((k for k in reversed(self.stack) if k), None),
                            "hidden" in dict(attrs),
                        ]
                    self.stack.append(key)

            def handle_endtag(self, tag):
                if tag in {"section", "div", "main", "aside", "nav", "ul", "p"}:
                    self.stack.pop()

        layout = Layout()
        html = (tests.parent / "src/cao_control_plane/static/dashboard.html").read_text()
        assert '<dialog id="goal-popup" aria-labelledby="popup-title">' in html
        layout.feed(html)
        print(
            drive(
                "dashboard_sync.mjs",
                "--visibility",
                dict(pair=True, snapshot=simultaneous, after=before, layout=layout.ids, reader=live_reader),
            )
        )
        if merge:
            print(drive(
                "dashboard_sync.mjs",
                "--visibility",
                dict(pair=True, activity=True, snapshot=simultaneous, layout=layout.ids),
            ))
        for start, end, expected in [(before, archived, move(goal)), (again, restored, restore)]:
            posted = drive(
                "dashboard_sync.mjs",
                "--visibility",
                dict(
                    snapshot=start,
                    layout=layout.ids,
                    reader=archived_reader if start is again else reader,
                    after=end,
                    status=204,
                    zero=True,
                    restore=start is again,
                    title=goal["title"],
                ),
            )
            assert json.loads(posted) == expected
            print(
                "Three-page DOM:",
                "history" if start is again else "active",
                "A former vs none, B shared → exact Worker → popup, history record → Work → record → popup, cancel and close → origin, scroll 295/147/91, confirmed move → exact target",
            )
        print(
            drive(
                "dashboard_reading_runtime.mjs",
                "--map-history",
                [before["operator"], [x["operator"] for x in (archived, again, restored)]],
            )
        )
