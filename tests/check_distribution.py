"""Check built distributions against reviewed license texts and source files."""

import hashlib
import json
import stat
import sys
import tarfile
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import check_publication as publication  # noqa: E402


class DistributionError(ValueError):
    pass


EXPRESSION = "Apache-2.0 AND MIT"
LICENSES = {
    "LICENSE": "a6cba85bc92e0cff7a450b1d873c0eaa2e9fc96bf472df0247a26bec77bf3ff9",
    "THIRD_PARTY_NOTICES.txt": "8f875e871e29ec0c5f1ae254dcfcc782b7ad1cba18676db12b3146671c0e88b3",
}
MODULE = "cao_control_plane/memora_builder.py"


def check(files, kind):
    wheel = kind == "wheel"
    prefix = ""
    readme = (ROOT / "README.md").read_bytes()
    assert EXPRESSION.encode() in readme and b"THIRD_PARTY_NOTICES.txt" in readme
    if not wheel:
        assert files["README.md"] == readme
        assert files["pyproject.toml"] == (ROOT / "pyproject.toml").read_bytes()
        project = tomllib.loads(files["pyproject.toml"].decode())["project"]
        assert project["license"] == EXPRESSION
        assert project["license-files"] == list(LICENSES)
    if kind == "zip":
        manifest = json.loads(files.pop("PUBLICATION-MANIFEST.json"))
        assert manifest == {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}
    else:
        if wheel:
            (metadata,) = [name for name in files if name.endswith(".dist-info/METADATA")]
            prefix = metadata.removesuffix("METADATA") + "licenses/"
        else:
            metadata = "PKG-INFO"
        message = BytesParser().parsebytes(files[metadata])
        assert message.get_all("License-Expression") == [EXPRESSION]
        assert sorted(message.get_all("License-File")) == sorted(LICENSES)
        assert files[metadata].rstrip().endswith(readme.rstrip())
    for name, digest in LICENSES.items():
        data = files[prefix + name]
        assert data == (ROOT / name).read_bytes()
        assert hashlib.sha256(data).hexdigest() == digest
    module = files[MODULE if wheel else "src/" + MODULE]
    assert module == (ROOT / "src" / MODULE).read_bytes()
    notice = files[prefix + "THIRD_PARTY_NOTICES.txt"]
    assert module.splitlines()[1] in notice
    for line in notice[notice.index(b"MIT License") :].splitlines():
        assert (b"# " + line).rstrip() in module.splitlines()


def inspect_entry(files, name, data, mode, expected, generated, kind):
    key = hashlib.sha256(name.encode()).hexdigest()[:16]
    if name in files or (name not in expected and name not in generated):
        raise DistributionError(f"{kind} duplicate or unexpected path-id={key}")
    if name in expected:
        source_mode, source_data = expected[name]
        if data != source_data or mode & 0o111 != source_mode & 0o111:
            raise DistributionError(f"{kind} content or execute mismatch path-id={key}")
    elif mode & 0o111 or publication.content_errors(name, data):
        raise DistributionError(f"{kind} unsafe metadata path-id={key}")
    files[name] = data


def distribution_layout(source, kind):
    if kind == "zip":
        return source, {"PUBLICATION-MANIFEST.json"}, set(source)
    project = tomllib.loads(source["pyproject.toml"][1].decode())["project"]
    package = project["name"].replace("-", "_")
    version = project["version"]
    modules = {n: item for n, item in source.items() if n.startswith("src/cao_control_plane/")}
    if kind == "wheel":
        info = f"{package}-{version}.dist-info/"
        expected = {n.removeprefix("src/"): item for n, item in modules.items()}
        expected.update({info + "licenses/" + n: source[n] for n in LICENSES})
        generated = {
            info + n for n in ("METADATA", "WHEEL", "RECORD", "entry_points.txt", "top_level.txt")
        }
        return expected, generated, set(expected)
    expected = {n: source[n] for n in (*LICENSES, "pyproject.toml", "README.md", "setup.py")}
    expected.update(modules)
    required = set(expected)
    expected.update({n: v for n, v in source.items() if Path(n).match("tests/test*.py")})
    generated = {"setup.cfg", "PKG-INFO"}
    generated.update(
        f"src/{package}.egg-info/{n}"
        for n in (
            "PKG-INFO",
            "SOURCES.txt",
            "dependency_links.txt",
            "entry_points.txt",
            "requires.txt",
            "top_level.txt",
        )
    )
    return expected, generated, required


class AnonymousMember(tarfile.TarInfo):
    def _proc_member(self, archive):
        # CPython can decode via _frombuf without calling frombuf. Both paths
        # dispatch each physical header here before applying local or global PAX.
        if self.uid or self.gid or self.uname or self.gname:
            raise DistributionError("sdist ownership metadata")
        return super()._proc_member(archive)


def verify(path, kind, source):
    expected, generated, required = distribution_layout(source, kind)
    files = {}
    if kind == "sdist":
        with tarfile.open(path, tarinfo=AnonymousMember) as archive:
            prefix = path.name.removesuffix(".tar.gz")
            for entry in archive:
                # Allow only structural and timestamp PAX fields. This also rejects
                # global, vendor-specific and empty ownership overrides.
                if entry.pax_headers.keys() - {"path", "size", "mtime"}:
                    raise DistributionError("sdist unexpected extended metadata")
                if entry.isdir() and (
                    entry.name == prefix
                    or any(
                        (prefix + "/" + n).startswith(entry.name + "/")
                        for n in expected.keys() | generated
                    )
                ):
                    continue
                if not entry.isfile() or not entry.name.startswith(prefix + "/"):
                    raise DistributionError("sdist invalid member")
                inspect_entry(
                    files,
                    entry.name[len(prefix) + 1 :],
                    archive.extractfile(entry).read(),
                    entry.mode,
                    expected,
                    generated,
                    kind,
                )
    else:
        prefix = "OpenCAO/" if kind == "zip" else ""
        with zipfile.ZipFile(path) as archive:
            if archive.comment:
                raise DistributionError(f"{kind} unexpected comment")
            for entry in archive.infolist():
                if entry.comment:
                    raise DistributionError(f"{kind} unexpected member comment")
                mode = entry.external_attr >> 16
                if (
                    not entry.filename.startswith(prefix)
                    or entry.orig_filename != entry.filename
                    or entry.is_dir()
                    or stat.S_IFMT(mode) not in (0, stat.S_IFREG)
                ):
                    raise DistributionError(f"{kind} invalid member")
                inspect_entry(
                    files,
                    entry.filename[len(prefix) :],
                    archive.read(entry),
                    mode,
                    expected,
                    generated,
                    kind,
                )
    missing = required - files.keys()
    if missing:
        key = hashlib.sha256(min(missing).encode()).hexdigest()[:16]
        raise DistributionError(f"{kind} missing path-id={key}")
    check(files, kind)


def main(dist):
    source, errors = publication.committed_source(ROOT)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    (wheel,) = dist.glob("*.whl")
    (sdist,) = dist.glob("*.tar.gz")
    for path, kind in [(dist / "source.zip", "zip"), (wheel, "wheel"), (sdist, "sdist")]:
        try:
            verify(path, kind, source)
        except DistributionError as error:
            print(error, file=sys.stderr)
            return 1
        except Exception:
            print(f"{kind} invalid archive, metadata, manifest or license", file=sys.stderr)
            return 1
    print("License and source checks passed for source ZIP, wheel and sdist.")
    return 0


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without optimization to enable assertions.")
    try:
        sys.exit(main(Path(sys.argv[1])))
    except Exception:
        sys.exit("Cannot read committed sources or identify distributions.")
