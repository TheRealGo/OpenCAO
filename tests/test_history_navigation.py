"""Exercise the served template ancestry with the dashboard's anonymous DOM harness."""
import json
import subprocess
from html.parser import HTMLParser
from pathlib import Path

import pytest


class HistoryLayout(HTMLParser):
    def __init__(self):
        super().__init__()
        self.stack = []
        self.layout = {}
        self.headings = 0

    def handle_starttag(self, tag, attrs):
        node = dict(attrs)
        key = node.get("id")
        if tag == "h2" and "history-page" in self.stack:
            self.headings += 1
        if key:
            assert key not in self.layout
            self.layout[key] = [next(filter(None, reversed(self.stack)), None),
                                "hidden" in node, tag.upper(), ""]
        if tag not in {"input", "link", "meta", "br", "hr", "img"}:
            self.stack.append(key)

    def handle_data(self, data):
        if self.stack and self.stack[-1] in {"history-title", "history-tab", "history-empty"}:
            self.layout[self.stack[-1]][3] += data.strip()

    def handle_endtag(self, tag):
        self.stack.pop()


def check_navigation(static, width, *, baseline=False):
    parser = HistoryLayout()
    parser.feed((static / "dashboard.html").read_text())
    assert not parser.stack
    result = subprocess.run(
        ["node", str(Path(__file__).with_name("dashboard_sync.mjs")),
         str(static / "dashboard.js"), "--history", str(width)],
        input=json.dumps(dict(layout=parser.layout, headings=parser.headings, baseline=baseline)),
        text=True, capture_output=True, timeout=15,
    )
    print(result.stdout)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("width", [320, 1100])
def test_history_navigation(width):
    check_navigation(Path(__file__).parents[1] / "src/cao_control_plane/static", width)
