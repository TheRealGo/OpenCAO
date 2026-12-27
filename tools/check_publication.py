"""Check and optionally archive only the reviewed source files of this checkout."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ROOT_FILES = frozenset(
    {
        ".gitignore",
        ".codex/config.example.toml",
        ".codex/hooks.json",
        "src/cao_control_plane/macos/session-opener.applescript",
        "AGENTS.md",
        "LICENSE",
        "THIRD_PARTY_NOTICES.txt",
        "README.md",
        "pyproject.toml",
        "config.example.toml",
        "uv.lock",
    }
)
SOURCE_DIRS = frozenset({"src", "tests", "docs", "tools", ".github"})
SOURCE_EXTENSIONS = frozenset(
    {".py", ".js", ".mjs", ".css", ".html", ".md", ".json", ".toml", ".yml", ".yaml", ".typed"}
)
RUNTIME_HOOKS = frozenset(
    {
        'src/cao_control_plane/runtime_hooks/bin/gh',
        'src/cao_control_plane/runtime_hooks/worker-claude/claude',
        'src/cao_control_plane/runtime_hooks/worker-codex/codex',
        'src/cao_control_plane/runtime_hooks/git/applypatch-msg',
        'src/cao_control_plane/runtime_hooks/git/commit-msg',
        'src/cao_control_plane/runtime_hooks/git/fsmonitor-watchman',
        'src/cao_control_plane/runtime_hooks/git/p4-changelist',
        'src/cao_control_plane/runtime_hooks/git/p4-post-changelist',
        'src/cao_control_plane/runtime_hooks/git/p4-pre-submit',
        'src/cao_control_plane/runtime_hooks/git/p4-prepare-changelist',
        'src/cao_control_plane/runtime_hooks/git/post-applypatch',
        'src/cao_control_plane/runtime_hooks/git/post-checkout',
        'src/cao_control_plane/runtime_hooks/git/post-commit',
        'src/cao_control_plane/runtime_hooks/git/post-index-change',
        'src/cao_control_plane/runtime_hooks/git/post-merge',
        'src/cao_control_plane/runtime_hooks/git/post-receive',
        'src/cao_control_plane/runtime_hooks/git/post-rewrite',
        'src/cao_control_plane/runtime_hooks/git/post-update',
        'src/cao_control_plane/runtime_hooks/git/pre-applypatch',
        'src/cao_control_plane/runtime_hooks/git/pre-auto-gc',
        'src/cao_control_plane/runtime_hooks/git/pre-commit',
        'src/cao_control_plane/runtime_hooks/git/pre-merge-commit',
        'src/cao_control_plane/runtime_hooks/git/pre-push',
        'src/cao_control_plane/runtime_hooks/git/pre-rebase',
        'src/cao_control_plane/runtime_hooks/git/pre-receive',
        'src/cao_control_plane/runtime_hooks/git/prepare-commit-msg',
        'src/cao_control_plane/runtime_hooks/git/proc-receive',
        'src/cao_control_plane/runtime_hooks/git/push-to-checkout',
        'src/cao_control_plane/runtime_hooks/git/reference-transaction',
        'src/cao_control_plane/runtime_hooks/git/sendemail-validate',
        'src/cao_control_plane/runtime_hooks/git/update',
    }
)
FORBIDDEN_NAME = re.compile(
    r"(?i)(?:^\.env(?:\.|$)|\.sqlite(?:3)?(?:-|$)|\.db$|\.log$|\.pid$|"
    r"access[-_]token|credentials\.json$|tunnel[-_]token|bootstrap-tokens|"
    r"managed-worker-(?:workspaces|dynamic-policy))"
)
PATTERNS = {
    "private key": re.compile(
        r"-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----"
        r"[\s\S]{40,}?-----END (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----"
    ),
    "GitHub credential": re.compile(
        r"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})\b"
    ),
    "provider credential": re.compile(r"\bsk-(?:proj-|ant-)?[A-Za-z0-9_-]{24,}"),
    "AWS access key": re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"),
    "JWT": re.compile(r"\beyJ[A-Za-z0-9_-]{12,}\.eyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}"),
    "CAO credential": re.compile(
        r"\bcao\.(?:prn|rtc|csc|cab)_[A-Za-z0-9]{12,}\.[A-Za-z0-9_-]{24,}"
    ),
    "Slack credential": re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{16,}"),
    "owner home path": re.compile(
        r"/(?:Users|home)/(?!owner(?:/|\b)|example(?:/|\b)|alice(?:/|\b))[^\s\"'/]+"
    ),
    "personal email": re.compile(
        r"\b[A-Za-z0-9._%+-]+@(?![A-Za-z0-9.-]*example\.(?:com|test|invalid)\b)[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"
    ),
}


def source_files(root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=root,
        check=True,
        capture_output=True,
    )
    return sorted(set(result.stdout.decode().strip("\0").split("\0")) - {""})


def allowed_path(name: str) -> bool:
    relative = Path(name)
    return not (
        relative.is_absolute()
        or not relative.parts
        or relative.as_posix() != name
        or "\\" in name
        or ".." in relative.parts
        or any(part.startswith(".") for part in relative.parts[1:])
        or FORBIDDEN_NAME.search(relative.name)
        or (
            name not in ROOT_FILES
            and (
                relative.parts[0] not in SOURCE_DIRS
                or (relative.suffix not in SOURCE_EXTENSIONS and name not in RUNTIME_HOOKS)
            )
        )
    )


def content_errors(name: str, data: bytes) -> list[str]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return [f"{name}: unexpected binary content"]
    errors = []
    for label, pattern in PATTERNS.items():
        for match in pattern.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            errors.append(f"{name}:{line}: possible {label}; inspect locally")
    return errors


def git_bytes(root: Path, *args: str) -> bytes:
    return subprocess.run(
        ["git", "--no-replace-objects", *args], cwd=root, check=True, capture_output=True
    ).stdout


def committed_source(root: Path) -> tuple[dict[str, tuple[int, bytes]], list[str]]:
    # Resolve HEAD once. Read each blob by its immutable ID, never via the checkout.
    files: dict[str, tuple[int, bytes]] = {}
    errors: list[str] = []
    tree = git_bytes(root, "ls-tree", "-rz", "HEAD")
    for record in tree.rstrip(b"\0").split(b"\0"):
        if not record:
            continue
        metadata, raw_name = record.split(b"\t", 1)
        mode, kind, oid = metadata.decode("ascii").split()
        name = raw_name.decode("utf-8")
        if kind != "blob" or mode not in {"100644", "100755"} or not allowed_path(name):
            errors.append(f"{name}: not a distributable source file")
            continue
        if name in RUNTIME_HOOKS and mode != "100755":
            errors.append(f"{name}: runtime hook must be executable in Git")
        data = git_bytes(root, "cat-file", "blob", oid)
        errors.extend(content_errors(name, data))
        files[name] = (int(mode, 8), data)
    if not files:
        errors.append("no committed source files found")
    return files, errors


def checked_source(root: Path) -> tuple[dict[str, bytes], list[str]]:
    payloads: dict[str, bytes] = {}
    errors: list[str] = []
    for name in source_files(root):
        relative = Path(name)
        path = root / relative
        if (
            path.is_symlink()
            or path.resolve() != path.absolute()
            or not path.is_file()
            or not allowed_path(name)
        ):
            errors.append(f"{name}: not a distributable source file")
            continue
        data = path.read_bytes()
        errors.extend(content_errors(name, data))
        payloads[name] = data
    if not payloads:
        errors.append("no distributable source files found")
    return payloads, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="check the working tree and archive only committed HEAD files")
    args = parser.parse_args(argv)
    try:
        if git_bytes(ROOT, "rev-parse", "--show-prefix").strip():
            parser.error("run from a Git checkout with this project at its root")
        payloads, errors = checked_source(ROOT)
        files: dict[str, tuple[int, bytes]] = {}
        if args.archive and not errors:
            files, errors = committed_source(ROOT)
    except (OSError, subprocess.CalledProcessError, UnicodeDecodeError):
        print("Cannot read source. Check Git, checkout, HEAD and UTF-8 paths.", file=sys.stderr)
        return 1
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    if args.archive:
        manifest = {name: hashlib.sha256(data).hexdigest() for name, (_, data) in files.items()}
        with zipfile.ZipFile(args.archive, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, (mode, data) in files.items():
                entry = zipfile.ZipInfo(f"OpenCAO/{name}")
                entry.create_system = 3
                entry.compress_type = zipfile.ZIP_DEFLATED
                entry.external_attr = mode << 16
                archive.writestr(entry, data)
            archive.writestr("OpenCAO/PUBLICATION-MANIFEST.json", json.dumps(manifest, indent=2) + "\n")
        print(f"Archived {len(files)} committed files from HEAD.")
    print(
        f"Publication source check passed: {len(payloads)} working tree files."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
