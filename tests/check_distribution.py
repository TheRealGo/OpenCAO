"""Check built distributions against reviewed license texts and source files."""

import hashlib
import json
import sys
import tarfile
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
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
    for line in notice[notice.index(b"MIT License"):].splitlines():
        assert (b"# " + line).rstrip() in module.splitlines()


def main(dist):
    (wheel,) = dist.glob("*.whl")
    (sdist,) = dist.glob("*.tar.gz")
    for path, kind in [(dist / "source.zip", "zip"), (wheel, "wheel")]:
        with zipfile.ZipFile(path) as archive:
            files = {}
            for entry in archive.infolist():
                name = entry.filename.removeprefix("OpenCAO/")
                if "/runtime_hooks/" in name and not entry.is_dir():
                    assert (entry.external_attr >> 16) & 0o111
                files[name] = archive.read(entry)
            check(files, kind)
    with tarfile.open(sdist) as archive:
        files = {}
        for entry in archive:
            if entry.isfile():
                if "/runtime_hooks/" in entry.name:
                    assert entry.mode & 0o111
                files[entry.name.split("/", 1)[1]] = archive.extractfile(entry).read()
        check(files, "sdist")
    print("License checks passed for source ZIP, wheel and sdist.")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without optimization to enable assertions.")
    main(Path(sys.argv[1]))
