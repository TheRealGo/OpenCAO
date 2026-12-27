from __future__ import annotations

import hashlib
import importlib.util
import json
import subprocess
import zipfile
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "publication_check", Path(__file__).resolve().parents[1] / "tools" / "check_publication.py"
)
assert _SPEC and _SPEC.loader
publication = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(publication)


def commit_source(root):
    subprocess.run(["git", "add", "."], cwd=root, check=True)
    subprocess.run(
        ["git", "-c", "user.name=Fixture", "-c", "user.email=test@example.test",
         "commit", "-qm", "Reviewed source"],
        cwd=root, check=True,
    )


@pytest.fixture
def source_repo(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "README.md").write_text("Public example.\n")
    (tmp_path / ".gitignore").write_text(".cao/\n.venv/\n*.log\n/PUBLICATION-MANIFEST.json\n")
    commit_source(tmp_path)
    return tmp_path


def test_archive_excludes_private_ignored_state_and_seals_every_source(source_repo, monkeypatch):
    (source_repo / ".cao").mkdir()
    (source_repo / ".cao" / "credentials.json").write_text("private runtime fixture")
    (source_repo / "run.log").write_text("private execution fixture")
    archive = source_repo / "export.zip"
    monkeypatch.setattr(publication, "ROOT", source_repo)
    assert publication.main(["--archive", str(archive)]) == 0
    with zipfile.ZipFile(archive) as package:
        assert set(package.namelist()) == {
            "OpenCAO/README.md",
            "OpenCAO/.gitignore",
            "OpenCAO/PUBLICATION-MANIFEST.json",
        }
        manifest = json.loads(package.read("OpenCAO/PUBLICATION-MANIFEST.json"))
        assert all(
            hashlib.sha256(package.read(f"OpenCAO/{name}")).hexdigest() == digest
            for name, digest in manifest.items()
        )
        extracted = source_repo.parent / (source_repo.name + "-extracted")
        package.extractall(extracted)
    restored = extracted / "OpenCAO"
    subprocess.run(["git", "init", "-q", str(restored)], check=True)
    payloads, errors = publication.checked_source(restored)
    assert not errors
    assert set(payloads) == set(manifest)


def test_publication_rejects_credentials_even_when_force_staged_without_echoing_values(
    source_repo, monkeypatch, capsys
):
    secret = "ghp_" + "A" * 36
    (source_repo / "README.md").write_text("accidental credential: " + secret)
    private_log = source_repo / "run.log"
    private_log.write_text("private log")
    subprocess.run(["git", "add", "--force", "run.log"], cwd=source_repo, check=True)
    monkeypatch.setattr(publication, "ROOT", source_repo)
    archive = source_repo / "blocked.zip"
    assert publication.main(["--archive", str(archive)]) == 1
    output = capsys.readouterr().err
    assert "possible GitHub credential" in output
    assert "run.log: not a distributable source file" in output
    assert secret not in output
    assert not archive.exists()


def test_publication_rejects_external_symlinks_and_preserves_existing_archive(
    source_repo, monkeypatch
):
    (source_repo / "docs").mkdir()
    (source_repo / "docs" / "private.md").symlink_to(source_repo / "README.md")
    _, errors = publication.checked_source(source_repo)
    assert errors == ["docs/private.md: not a distributable source file"]
    (source_repo / "docs" / "private.md").unlink()
    archive = source_repo.parent / "existing.zip"
    archive.write_bytes(b"existing artifact")
    monkeypatch.setattr(publication, "ROOT", source_repo)
    with pytest.raises(FileExistsError):
        publication.main(["--archive", str(archive)])
    assert archive.read_bytes() == b"existing artifact"


def test_publication_rejects_tracked_files_beneath_a_replaced_directory(source_repo):
    docs = source_repo / "docs"
    docs.mkdir()
    (docs / "guide.md").write_text("public guide")
    subprocess.run(["git", "add", "docs/guide.md"], cwd=source_repo, check=True)
    outside = source_repo.parent / (source_repo.name + "-outside")
    docs.rename(outside)
    docs.symlink_to(outside, target_is_directory=True)
    payloads, errors = publication.checked_source(source_repo)
    assert "docs/guide.md: not a distributable source file" in errors
    assert "docs/guide.md" not in payloads


def test_publication_allows_only_named_runtime_hooks_and_checks_their_content(source_repo):
    hook = source_repo / "src/cao_control_plane/runtime_hooks/git/pre-commit"
    hook.parent.mkdir(parents=True)
    hook.write_text("#!/bin/sh\nexit 0\n")
    payloads, errors = publication.checked_source(source_repo)
    assert not errors
    assert str(hook.relative_to(source_repo)) in payloads
    unknown = hook.with_name("unreviewed-hook")
    unknown.write_text("#!/bin/sh\nexit 0\n")
    _, errors = publication.checked_source(source_repo)
    assert any("unreviewed-hook: not a distributable source file" in error for error in errors)
    unknown.unlink()
    hook.write_text("ghp_" + "A" * 36)
    _, errors = publication.checked_source(source_repo)
    assert any("possible GitHub credential" in error for error in errors)


def test_source_archive_preserves_runtime_hook_executable_mode(source_repo, monkeypatch):
    hook = source_repo / "src/cao_control_plane/runtime_hooks/git/pre-commit"
    hook.parent.mkdir(parents=True)
    hook.write_text("#!/bin/sh\nexit 0\n")
    hook.chmod(0o755)
    commit_source(source_repo)
    hook.chmod(0o644)
    monkeypatch.setattr(publication, "ROOT", source_repo)
    archive = source_repo.parent / "executable-source.zip"
    assert publication.main(["--archive", str(archive)]) == 0
    with zipfile.ZipFile(archive) as package:
        entry = package.getinfo("OpenCAO/" + str(hook.relative_to(source_repo)))
        assert (entry.external_attr >> 16) & 0o777 == 0o755


def test_archive_uses_only_committed_bytes_and_paths(source_repo, monkeypatch):
    monkeypatch.setattr(publication, "ROOT", source_repo)
    docs = source_repo / "docs"
    docs.mkdir()
    (docs / "pending.md").write_text("pending addition")
    (source_repo / "README.md").write_text("staged edit")
    subprocess.run(["git", "add", "."], cwd=source_repo, check=True)
    (docs / "local.md").write_text("private note")
    (source_repo / ".gitignore").write_text("working edit")
    (source_repo / "README.md").chmod(0o755)
    assert publication.main([]) == 0
    archive = source_repo / "export.zip"
    assert publication.main(["--archive", str(archive)]) == 0
    with zipfile.ZipFile(archive) as package:
        manifest = json.loads(package.read("OpenCAO/PUBLICATION-MANIFEST.json"))
        assert set(manifest) == {"README.md", ".gitignore"}
        assert len(package.infolist()) == 3
        assert package.read("OpenCAO/README.md") == b"Public example.\n"
        assert package.getinfo("OpenCAO/README.md").external_attr >> 16 == 0o100644
        assert package.read("OpenCAO/.gitignore").startswith(b".cao/\n")


@pytest.mark.parametrize("case", ["secret", "link", "path", "mode"])
def test_archive_checks_head_even_when_working_copy_is_safe(source_repo, monkeypatch, capsys, case):
    monkeypatch.setattr(publication, "ROOT", source_repo)
    target = source_repo / "README.md"
    secret = "ghp_" + "B" * 36
    if case == "secret":
        target.write_text(secret)
    elif case == "link":
        target.unlink()
        target.symlink_to(".gitignore")
    elif case == "path":
        target = source_repo / "unexpected.md"
        target.write_text("unexpected")
    else:
        target = source_repo / "src/cao_control_plane/runtime_hooks/git/pre-commit"
        target.parent.mkdir(parents=True)
        target.write_text("exit 0")
    commit_source(source_repo)
    target.unlink()
    if case in {"secret", "link"}:
        target.write_text("safe")
    subprocess.run(["git", "add", "-A"], cwd=source_repo, check=True)
    assert publication.main([]) == 0
    archive = source_repo / "blocked.zip"
    assert publication.main(["--archive", str(archive)]) == 1
    error = capsys.readouterr().err
    assert target.name in error and secret not in error
    assert not archive.exists()


def test_export_requires_a_commit(tmp_path, monkeypatch):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "README.md").write_text("local only")
    monkeypatch.setattr(publication, "ROOT", tmp_path)
    archive = tmp_path / "blocked.zip"
    assert publication.main(["--archive", str(archive)]) == 1
    assert not archive.exists()
