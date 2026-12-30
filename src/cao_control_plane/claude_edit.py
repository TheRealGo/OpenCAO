"""Exact single-file Edit permission check for a managed Claude print launch."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path


def matches(event: dict[str, object], expected: str) -> bool:
    data = event.get("tool_input")
    if event.get("tool_name") != "Edit" or not isinstance(data, dict):
        return False
    if set(data) - {"file_path", "old_string", "new_string", "replace_all"}:
        return False
    if data.get("replace_all", False) is not False:
        return False
    if not all(isinstance(data.get(key), str) for key in ("file_path", "old_string", "new_string")):
        return False
    path = Path(data["file_path"])
    root = Path.cwd()
    if (
        not data["old_string"]
        or not path.is_absolute()
        or path.resolve(strict=True) != path
        or not path.is_relative_to(root)
        or any(part.startswith(".") for part in path.relative_to(root).parts)
        or not path.is_file()
        or path.stat().st_nlink != 1
    ):
        return False
    # This module also runs as an isolated stdlib-only script.
    encoded = json.dumps(["Edit", data], sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest() == expected


if __name__ == "__main__":
    try:
        allowed = matches(json.load(sys.stdin), os.environ["CAO_WORK_EDIT_DIGEST"])
    except (AttributeError, KeyError, OSError, RuntimeError, ValueError):
        allowed = False
    print(
        json.dumps(
            {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "allow" if allowed else "deny",
                }
            }
        )
    )
