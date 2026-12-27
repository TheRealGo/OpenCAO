import json

from test_dashboard_read_model import _dashboard_app
from test_worker_thread_lifecycle_core import _attached, _seed_managed_thread

from cao_control_plane.card_requests import CardRequest, submit
from cao_control_plane.dashboard import DashboardReadModel
from cao_control_plane.dashboard_edge import _edge_snapshot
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


def test_owner_web_path(system, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace

    import httpx
    from fastapi.testclient import TestClient
    from test_dashboard_edge import _settings

    from cao_control_plane import cloudflare_access, dashboard_credentials
    from cao_control_plane.dashboard_edge import create_dashboard_edge

    actor = _attached(system)
    for i in (1, 2):
        _seed_managed_thread(system, actor, ordinal=i)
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
        snapshot = client.get("/dashboard/api/snapshot", headers=headers).json()["operator"]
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
        assert len(refs) == 2
        assert (
            client.post(url, json=dict(cards=refs, action="delete"), headers=headers).status_code
            == 400
        )
        data = dict(cards=refs, action="start")
        assert client.post(url, json=data, headers=headers).status_code == 202
        assert client.post(url, json=data, headers=headers).status_code == 409
        assert (
            len(
                [
                    m
                    for m in app.state.service.get_inbox(actor)["items"]
                    if m["payload"].get("action") == "dashboard_request"
                ]
            )
            == 2
        )
