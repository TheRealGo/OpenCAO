import importlib.util
import io
import json
import tarfile
import zipfile
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "distribution", Path(__file__).with_name("check_distribution.py")
)
dist = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dist)
pub = dist.publication


@pytest.mark.parametrize(
    "prefix",
    [
        "case_id",
        "approval_id",
        "approved_by",
        "運用記録",
        "案件名",
        "api_key",
        "password",
        "Bearer ",
        "/Users/",
        "/home/",
        "C:" + "\\Users\\",
        "ghp_",
    ],
)
def test_private_data(tmp_path, monkeypatch, capsys, prefix):
    marker = "Synthetic" + "9" * 34
    data = prefix + ("" if prefix.endswith((" ", "/", "\\", "_")) else ": ") + marker
    (tmp_path / "README.md").write_text(data)
    monkeypatch.setattr(pub, "ROOT", tmp_path)
    monkeypatch.setattr(pub, "source_files", lambda _: ["README.md"])
    monkeypatch.setattr(pub, "git_bytes", lambda *_: b"")
    assert pub.main([]) == 1
    out, err = capsys.readouterr()
    assert "README.md:1:" in err and marker not in out + err


def test_examples_and_private_paths():
    assert not pub.content_errors(
        "docs/example.md",
        b"/Users/example/dev\napi_key: ${API_KEY}\ncase_id: example\nApproval workflow",
    )
    for path in ("docs/cases/hidden.json", "docs/approvals/hidden.md", "docs/ops-log/hidden.md"):
        assert not pub.allowed_path(path)
        assert "hidden" not in pub.display(path)


def test_committed_record(monkeypatch):
    def git(_, op, *args):
        if op == "ls-tree":
            return b"100644 blob abc\tREADME.md\0"
        return json.dumps({"approval_" + "id": "Synthetic42"}).encode()

    monkeypatch.setattr(pub, "git_bytes", git)
    _, errors = pub.committed_source(pub.ROOT)
    assert errors and "Synthetic42" not in str(errors)


@pytest.mark.parametrize("kind", ["zip", "wheel", "sdist"])
@pytest.mark.parametrize(
    "effect", ["clean", "extra", "secret", "mode", "changed", "missing", "metadata"]
)
def test_archives(tmp_path, monkeypatch, capsys, kind, effect):
    source = {
        str(f.relative_to(pub.ROOT)): (
            0o100755 if f.stat().st_mode & 0o100 else 0o100644,
            f.read_bytes(),
        )
        for f in (pub.ROOT / "src/cao_control_plane").rglob("*")
        if f.is_file() and "__pycache__" not in f.parts and f.suffix != ".pyc"
    }
    for name in ("README.md", "pyproject.toml", "setup.py", *dist.LICENSES):
        source[name] = (0o100644, (pub.ROOT / name).read_bytes())
    monkeypatch.setattr(pub, "committed_source", lambda _: (source, []))
    marker = "Synthetic42"
    for current, filename in (
        ("zip", "source.zip"),
        ("wheel", "sample.whl"),
        ("sdist", "sample.tar.gz"),
    ):
        expected, _, _ = dist.distribution_layout(source, current)
        entries = dict(expected)
        if current == "zip":
            metadata = "PUBLICATION-MANIFEST.json"
            payload = json.dumps(
                {n: dist.hashlib.sha256(v).hexdigest() for n, (_, v) in entries.items()}
            ).encode()
        else:
            metadata = (
                next(n.split("licenses/")[0] + "METADATA" for n in entries if "licenses/" in n)
                if current == "wheel"
                else "PKG-INFO"
            )
            payload = (
                b"License-Expression: Apache-2.0 AND MIT\nLicense-File: LICENSE\nLicense-File: THIRD_PARTY_NOTICES.txt\n\n"
                + source["README.md"][1]
            )
        entries[metadata] = (0o100644, payload)
        if current == kind:
            target = next(n for n in entries if "/runtime_hooks/" in n)
            mode, data = entries[target]
            if effect == "extra":
                entries["docs/" + marker + ".md"] = (0o100644, b"innocent")
            elif effect == "secret":
                entries["note.md"] = (0o100644, ("case_id: " + marker).encode())
            elif effect == "mode":
                entries[target] = (0o100644, data)
            elif effect == "changed":
                entries[target] = (mode, data + b"x")
            elif effect == "missing":
                del entries[target]
            elif effect == "metadata":
                entries[metadata] = (0o100644, ("approved_by: " + marker + "\n").encode() + payload)
        if current == "sdist":
            with tarfile.open(tmp_path / filename, "w:gz") as tar:
                for n, (mode, data) in entries.items():
                    entry = tarfile.TarInfo("sample/" + n)
                    entry.mode = mode & 0o777
                    entry.size = len(data)
                    tar.addfile(entry, io.BytesIO(data))
        else:
            with zipfile.ZipFile(tmp_path / filename, "w") as z:
                for n, (mode, data) in entries.items():
                    info = zipfile.ZipInfo(("OpenCAO/" if current == "zip" else "") + n)
                    info.external_attr = mode << 16
                    z.writestr(info, data)
    assert dist.main(tmp_path) == int(effect != "clean")
    out, err = capsys.readouterr()
    assert marker not in out + err
    if effect != "clean":
        assert kind in err


def test_fixed_working_and_committed_snapshot(tmp_path, monkeypatch):
    # Exercise the actual source ZIP exporter without creating Git history.
    root = tmp_path / "tree"
    root.mkdir()
    file = root / "README.md"
    file.write_text("staged edits")
    monkeypatch.setattr(pub, "ROOT", root)
    monkeypatch.setattr(pub, "source_files", lambda _: ["README.md"])
    data = b"reviewed"

    def git(_, op, *args):
        return {"rev-parse": b"", "ls-tree": b"100644 blob abc\tREADME.md\0", "cat-file": data}[op]

    monkeypatch.setattr(pub, "git_bytes", git)
    path = tmp_path / "source.zip"
    assert pub.main(["--archive", str(path)]) == 0
    with zipfile.ZipFile(path) as z:
        assert z.read("OpenCAO/README.md") == data
    with pytest.raises(FileExistsError):
        pub.main(["--archive", str(path)])
    file.unlink()
    file.symlink_to(path)
    assert pub.main([]) == 1


def test_safe_diagnostics_for_private_path(tmp_path, monkeypatch, capsys):
    marker = "ghp_" + "X" * 38
    name = "docs/" + marker + ".md"
    (tmp_path / "docs").mkdir()
    (tmp_path / name).write_text("ok")
    monkeypatch.setattr(pub, "ROOT", tmp_path)
    monkeypatch.setattr(pub, "source_files", lambda _: [name])
    monkeypatch.setattr(pub, "git_bytes", lambda *_: b"")
    assert pub.main([]) == 1
    out, err = capsys.readouterr()
    assert "path-id=" in err and marker not in out + err


def test_dashboard_test_extension():
    assert pub.allowed_path("tests/dashboard_goal_finish.mjs")
    assert not pub.allowed_path("tests/dashboard_goal_finish.cjs")


@pytest.mark.parametrize("directory", [False, True])
@pytest.mark.parametrize(
    "field, value, header",
    [
        ("uname", "synthetic", "raw"),
        ("gname", "synthetic", "raw"),
        ("uid", 17, "raw"),
        ("gid", 23, "raw"),
        ("uid", 17, "masked"),
        ("gid", 23, "masked"),
        ("uname", "synthetic", "masked"),
        ("gname", "synthetic", "masked"),
        ("uname", "synthetic", "local"),
        ("gname", "synthetic", "local"),
        ("uid", "0", "local"),
        ("gid", "0", "local"),
        ("uid", "17", "global"),
        ("gname", "synthetic", "global"),
        ("SCHILY.acl.access", "synthetic", "local"),
        ("mtime", "1.5", "clean"),
    ],
)
def test_sdist_ownership(tmp_path, monkeypatch, directory, field, value, header):
    path = tmp_path / "sample.tar.gz"
    entry = tarfile.TarInfo("sample" if directory else "sample/item")
    if directory:
        entry.type = tarfile.DIRTYPE
    if header in {"raw", "masked"}:
        setattr(entry, field, value)
    if header == "masked":
        entry.pax_headers[field] = "0" if field in {"uid", "gid"} else ""
    if header in {"local", "clean"}:
        entry.pax_headers[field] = value
    global_headers = {field: value} if header == "global" else {}
    with tarfile.open(path, "w:gz", pax_headers=global_headers) as archive:
        archive.addfile(entry)
    monkeypatch.setattr(dist, "distribution_layout", lambda *_: ({"item": (0, b"")}, set(), set()))
    monkeypatch.setattr(dist, "check", lambda *_: None)
    if header == "clean":
        dist.verify(path, "sdist", {})
    else:
        with pytest.raises(dist.DistributionError) as error:
            dist.verify(path, "sdist", {})
        if header in {"raw", "masked"}:
            assert str(error.value) == "sdist ownership metadata"
        else:
            assert str(error.value) == "sdist unexpected extended metadata"
