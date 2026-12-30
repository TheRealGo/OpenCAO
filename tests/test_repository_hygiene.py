from __future__ import annotations

import runpy
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "source, rejected",
    [
        ("import sqlite3\nwith sqlite3.connect('test.db') as connection: pass", True),
        ("import sqlite3 as sql\nwith sql.connect('test.db') as connection: pass", True),
        ("from sqlite3 import connect as db\nwith db('test.db') as connection: pass", True),
        (
            "import sqlite3\nfrom contextlib import closing\n"
            "with closing(sqlite3.connect('test.db')) as connection, connection: pass",
            False,
        ),
        ("with database.connection_scope() as connection: pass", False),
        ("import sqlite3\nwith connection: pass", False),
    ],
)
def test_sqlite_ownership_guard_recognizes_transaction_only_contexts(
    tmp_path: Path, source: str, rejected: bool
) -> None:
    check = runpy.run_path(
        str(Path(__file__).resolve().parents[1] / "tools" / "check_repository_hygiene.py")
    )["_sqlite_resource_errors"]
    fixture = tmp_path / "fixture.py"
    fixture.write_text(source, encoding="utf-8")
    errors = check([fixture])
    assert bool(errors) is rejected
    if rejected:
        assert "does not close the connection" in errors[0]


def test_repository_has_no_unreachable_or_orphaned_surfaces() -> None:
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(root / "tools" / "check_repository_hygiene.py")],
        cwd=root,
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


HOOKS = (
    ("runtime", "dispatch", "launch_env", "EDIT_CHECK", "EDIT_PYTHON", "claude_edit"),
    ("claude_update", "inject", "env", "UPDATE_HOOK", "UPDATE_PYTHON", "claude_update_hook"),
)


@pytest.mark.parametrize("source, variable, target", [(h[0], h[3], h[5]) for h in HOOKS])
def test_hook_reachability(tmp_path: Path, source: str, variable: str, target: str) -> None:
    checker = Path("tools/check_repository_hygiene.py")
    (tmp_path / "tools").mkdir()
    shutil.copyfile(Path(__file__).resolve().parents[1] / checker, tmp_path / checker)
    (tmp_path / "README.md").touch()
    (tmp_path / "pyproject.toml").touch()
    package = tmp_path / "src/cao_control_plane"
    package.mkdir(parents=True)
    main = package / "__main__.py"
    main.write_text("from . import runtime, claude_update")
    for launcher, function, mapping, key, interpreter, script in HOOKS:
        (package / f"{script}.py").touch()
        (package / f"{launcher}.py").write_text(
            f"def {function}():\n"
            f'    {mapping}.update(CAO_WORK_{key}=str(Path(__file__).with_name("{script}.py")))\n'
            f"""    hooks.append({{"type": "command", "command": 'exec "$CAO_WORK_{interpreter}" -I -S "$CAO_WORK_{key}"'}})\n"""
        )

    def check(status: int, expected: str = "") -> None:
        result = subprocess.run(
            [sys.executable, str(checker)], cwd=tmp_path, capture_output=True, text=True
        )
        assert result.returncode == status, result.stdout + result.stderr
        assert expected in result.stderr

    check(0)
    launcher_path = package / f"{source}.py"
    original = launcher_path.read_text()
    launcher_path.write_text(original.replace(f"{target}.py", "other.py") + f"# {target}.py")
    check(1, f"unreachable from an entry point: {target}")
    launcher_path.write_text(original.replace(f"$CAO_WORK_{variable}", "$OTHER"))
    with launcher_path.open("a") as stream:
        stream.write(f"from . import {target}\n")
    check(1, f"missing hook reference: {source} -> {target}")
    launcher_path.write_text(original)
    main.write_text("from . import " + ("runtime" if source == "claude_update" else "claude_update"))
    check(1, "unreachable from an entry point: " + ", ".join(sorted([target, source])))
    main.write_text("from . import runtime, claude_update")
    (package / "unused.py").touch()
    check(1, "unreachable from an entry point: unused")
    (package / "unused.py").unlink()
    (package / f"{target}.py").unlink()
    check(1, f"missing hook module: {source} -> {target}")
