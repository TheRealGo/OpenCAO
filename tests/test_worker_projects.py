import asyncio
import json
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest
from conftest import (
    attach_cao_session_with_peer,
    business_purpose_contract,
    current_cao_session_attachment,
)
from test_owner_private_launch_integration import _runner_program
from test_worker_control_backend import _attached, _instruct, _thread_rows

from cao_control_plane.database import Database
from cao_control_plane.errors import ControlPlaneError
from cao_control_plane.mcp import MCPServer
from cao_control_plane.models import SetWorkerPurposeInput
from cao_control_plane.runtime import CodexAppServerAdapter, Dispatcher
from cao_control_plane.service import ControlPlane


def new(service, actor, key, directory=None, label="製品A", **extra):
    args = {"idempotency_key": key, **extra}
    if directory is not None:
        args["working_directory"] = str(directory)
    if label is not None:
        args["project_label"] = label
    return MCPServer(service).call_tool(actor, "cao_new_worker_thread", args)


def launch(service, actor, worker, root, folder):
    thread_id = worker["worker_thread_id"]
    _, spec, _ = _thread_rows(service, thread_id)
    service.set_worker_purpose(
        actor,
        SetWorkerPurposeInput(
            contract=business_purpose_contract(),
            worker_thread_id=thread_id,
            purpose="Maintain the quality of the service as requirements evolve.",
            reason="The requester entrusts this continuing responsibility to the Worker.",
            expected_purpose_version=0,
            idempotency_key=f"purpose-{folder}",
        ),
    )
    objective = f"Perform the assigned checks only in the relative subfolder {folder}."
    task = _instruct(service, actor, thread_id, key=folder, objective=objective)["task"]
    message = service.db.fetchone(
        "SELECT * FROM messages WHERE work_item_id=? AND kind='assignment'", (task["work_item_id"],)
    )
    delivery = service.db.fetchone(
        "SELECT * FROM message_deliveries WHERE message_id=?", (message["id"],)
    )
    assert delivery["recipient_id"] == spec["principal_id"]
    dispatcher = Dispatcher(service, service.settings)
    gate, _ = dispatcher._prepare_owner_private_launch_gate(
        dict(delivery),
        {
            "id": spec["runtime_session_id"],
            "adapter": spec["adapter"],
            "metadata": {},
            "managed_worker_spec": dict(spec),
        },
        dict(message),
        launch_generation=1,
    )
    assert gate is not None
    program = _runner_program("codex").replace(
        'elif method == "thread/start":',
        'elif method == "thread/start":\n        pathlib.Path(".start").write_text(json.dumps(request["params"]))',
    )
    result = asyncio.run(
        CodexAppServerAdapter(service.settings).dispatch(
            {
                "metadata": {"command": [sys.executable, "-c", program]},
                "_owner_private_launch_gate": gate,
            },
            {"kind": "instruction", "payload": {"message": objective}},
        )
    )
    assert result.success
    assert (root / ".cao-test-cwd").read_text() == str(root.resolve())
    assert "cwd" not in json.loads((root / ".start").read_text())
    (root / ".start").unlink()
    (root / ".cao-test-cwd").unlink()
    return task["work_item_id"]


def test_project_reopen_and_launch(system, tmp_path):
    service = system["service"]
    actor = _attached(service, system["cao"], suffix="alpha")
    root = tmp_path / "private-root"
    (root / "check").mkdir(parents=True)
    (root / "build").mkdir()
    first = new(service, actor, "one", root)
    assert first["project_label"] == "製品A"
    assert str(root) not in json.dumps(first)
    launch(service, actor, first, root, "check")

    settings = system["settings"]
    service = ControlPlane(Database(settings), settings)
    attachment = attach_cao_session_with_peer(
        service,
        current_cao_session_attachment(
            native_thread_id="fresh-conversation", project_digest=actor["_cao_project_digest"]
        ),
    )
    other = service.authenticate(attachment["context_token"])
    second = new(service, other, "two")
    assert second["project_label"] == first["project_label"]
    assert second["worker_thread_id"] != first["worker_thread_id"]
    assert new(service, other, "two") == second
    launch(service, other, second, root, "build")
    legacy = new(service, other, "legacy", root / "check", None)
    assert "project_label" not in legacy
    assert new(service, other, "legacy", root / "check", None) == legacy
    from cao_control_plane.worker_projects import project_labels_tx

    with service.db.transaction() as conn:
        ids = [first["worker_thread_id"], second["worker_thread_id"]]
        before = conn.total_changes
        assert project_labels_tx(
            conn, [*ids, legacy["worker_thread_id"], "unknown"]
        ) == dict.fromkeys(ids, "製品A")
        assert project_labels_tx(conn, []) == {}
        assert conn.total_changes == before


def test_project_isolation_and_retries(system, tmp_path):
    service = system["service"]
    actor = _attached(service, system["cao"], suffix="alpha")
    other = _attached(service, system["cao"], suffix="beta")
    root = tmp_path / "private-root"
    sub = root / "sub"
    sub.mkdir(parents=True)
    first = new(service, actor, "one", root)
    for who, key, directory, label in [
        (actor, "internal", root, first["worker_thread_id"]),
        (other, "two", None, "製品A"),
        (actor, "two", None, "製品B"),
        (actor, "sub", sub, "製品A"),
        (actor, "one", root, "製品B"),
        (actor, "one", None, "製品A"),
        (actor, "one", root, None),
        (actor, "bad", root, str(root)),
        (actor, "bad", root, "bad\nlabel"),
    ]:
        with pytest.raises(ControlPlaneError) as error:
            new(service, who, key, directory, label)
        assert str(root) not in str(error.value)
    with pytest.raises(ControlPlaneError):
        new(service, actor, "claude", root, runner="claude")
    for who, label in [(other, "製品A"), (actor, "製品B")]:
        new(service, who, "two", sub, label)
        worker = new(service, who, "three", None, label)
        _, spec, _ = _thread_rows(service, worker["worker_thread_id"])
        assert (
            service._dynamic_worker_policy_edge().resolve_workspace(
                spec["workspace_ref"], runner="codex"
            )
            == sub.resolve()
        )
    new(service, actor, "same", root)
    root.rename(tmp_path / "removed")
    root.mkdir()
    assert new(service, actor, "one", root) == first
    for directory in [None, root]:
        with pytest.raises(ControlPlaneError):
            new(service, actor, "lost", directory)


def test_competing_first_roots(system, tmp_path):
    service = system["service"]
    actor = _attached(service, system["cao"], suffix="alpha")

    def attempt(key):
        root = tmp_path / key
        root.mkdir()
        try:
            return new(service, actor, key, root)
        except ControlPlaneError:
            return None

    with ThreadPoolExecutor(2) as pool:
        winners = list(filter(None, pool.map(attempt, ("left", "right"))))
    assert len(winners) == 1
    again = new(service, actor, "again")
    refs = [
        _thread_rows(service, worker["worker_thread_id"])[1]["workspace_ref"]
        for worker in [*winners, again]
    ]
    assert refs[0] == refs[1]


def test_project_policy_and_registry_fail_closed(system, tmp_path):
    from dataclasses import replace

    from test_owner_private_launch_integration import _write_policy

    root, denied = tmp_path / "root", tmp_path / "denied"
    root.mkdir()
    denied.mkdir()
    policy = _write_policy(tmp_path, claude_allow=root, codex_deny=denied, workspaces={})
    settings = replace(system["settings"], owner_private_policy_file=policy)
    service = ControlPlane(system["service"].db, settings)
    actor = _attached(service, system["cao"], suffix="alpha")
    new(service, actor, "one", root)
    registry = settings.owner_private_workspace_registry_path
    before = registry.read_bytes()
    alternate = tmp_path / "other"
    alternate.mkdir()
    with pytest.raises(ControlPlaneError):
        new(service, actor, "different", alternate)
    assert registry.read_bytes() == before
    _write_policy(tmp_path, claude_allow=root, codex_deny=root, workspaces={}, version="2")
    with pytest.raises(ControlPlaneError):
        new(service, actor, "blocked")
    registry.write_text("{}")
    with pytest.raises(ControlPlaneError):
        new(service, actor, "broken")
    assert len(service.db.fetchall("SELECT thread_id FROM worker_project_members")) == 1


def test_project_stale_actor_and_label_filter(system, tmp_path):
    from cao_control_plane.worker_projects import project_labels_tx

    service = system["service"]
    actor = _attached(service, system["cao"], suffix="alpha")
    root = tmp_path / "root"
    root.mkdir()
    first = new(service, actor, "one", root)
    fresh = _attached(service, system["cao"], suffix="alpha")
    with pytest.raises(ControlPlaneError):
        new(service, actor, "stale")
    second = new(service, fresh, "next")
    with service.db.transaction() as conn:
        ids = [first["worker_thread_id"]]
        assert project_labels_tx(conn, ids) == {ids[0]: "製品A"}
        assert second["worker_thread_id"] not in project_labels_tx(conn, ids)
        conn.execute("UPDATE worker_project_roots SET label=?", (str(root),))
        assert project_labels_tx(conn, ids) == {}


def test_new_schema_accepts_legacy_and_reuse_only():
    from jsonschema import Draft202012Validator

    from cao_control_plane.mcp import CONVERSATION_NEW_WORKER_THREAD_TOOL
    from cao_control_plane.models import NewWorkerThreadInput

    validator = Draft202012Validator(CONVERSATION_NEW_WORKER_THREAD_TOOL["inputSchema"])
    key = {"idempotency_key": "key"}
    assert not validator.is_valid(key)
    assert validator.is_valid(dict(key, project_label="A"))
    assert validator.is_valid(dict(key, working_directory="directory"))
    for fields in [
        {},
        {"working_directory": None, "project_label": "A"},
        {"project_label": "A", "runner": "claude"},
    ]:
        with pytest.raises(ValueError):
            NewWorkerThreadInput.model_validate({**key, **fields})
