"""Isolated Claude PreToolUse client. No provider access or reusable authority."""

import json
import os
import socket
import sys

if __name__ == "__main__":
    allow = False
    try:
        event = json.load(sys.stdin)
        name = event.get("tool_name")
        with socket.socket(socket.AF_UNIX) as peer:
            peer.settimeout(5)
            peer.connect(os.environ["CAO_WORK_UPDATE_SOCKET"])
            data = event.get("tool_input") if str(name).startswith("mcp__") else None
            peer.sendall(json.dumps([name, data]).encode() + b"\n")
            allow = peer.recv(1) == b"1"
    except (AttributeError, OSError, ValueError, KeyError):
        pass
    print(
        json.dumps(
            {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "allow" if allow else "deny",
                }
            }
        )
    )
