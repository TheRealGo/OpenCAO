"""Regression checks for the CI split and the existing required test jobs."""

import json
import runpy
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_ci_partition_and_failure_gate(monkeypatch):
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    matrix = json.loads(workflow.split("shard: ", 1)[1].splitlines()[0])
    count = int(workflow.split("--ci-count ", 1)[1].splitlines()[0])
    assert matrix == list(range(count))
    assert workflow.count('python-version: ["3.11", "3.13"]') == 2
    assert "--ci-shard ${{ matrix.shard }}" in workflow
    assert "  test:\n    needs: [pytest, dashboard-browser]\n    if: always()" in workflow
    assert 'run: test "${{ needs.pytest.result }}" = success' in workflow
    assert workflow.count("run: node tests/dashboard_browser.mjs") == 1
    assert 'run: test "${{ needs.dashboard-browser.result }}" = success' in workflow
    assert "continue-on-error" not in workflow

    partition = runpy.run_path(str(ROOT / "tools/ci_shard.py"))["partition"]
    assert "uv run python tools/run_ci_shard.py --ci-shard" in workflow
    runner = runpy.run_path(str(ROOT / "tools/run_ci_shard.py"))
    lanes = runner["lanes"]
    items = [SimpleNamespace(nodeid=str(i)) for i in range(count * 3 + 1)]
    seen = Counter()
    for index in matrix:
        keep, drop = partition(items, index, count)
        assert keep == list(reversed(partition(items[::-1], index, count)[0]))
        assert len(keep) + len(drop) == len(items)
        split = [
            item.nodeid
            for lane, total in lanes(index, count)
            for item in partition(items, lane, total)[0]
        ]
        assert Counter(split) == Counter(item.nodeid for item in keep)
        seen.update(split)
    assert seen == Counter(item.nodeid for item in items)
    for index in (-1, count):
        with pytest.raises(pytest.UsageError):
            partition(items, index, count)
    with pytest.raises(pytest.UsageError):
        partition(items + items, 0, count)

    monkeypatch.setattr(sys, "argv", ["ci", "--ci-shard", "0", "--ci-count", str(count)])
    for failure in (None, 0, count):
        calls = []

        def execute(command, *, env, stdout, check, fail=failure, observed=calls):
            index = int(command[command.index("--ci-shard") + 1])
            observed.append((index, env["HOME"], env["TMPDIR"]))
            return SimpleNamespace(returncode=int(index == fail), stdout=b"")

        monkeypatch.setattr("subprocess.run", execute)
        assert runner["main"]() == int(failure is not None)
        assert sorted(index for index, _, _ in calls) == [0, count]
        assert len({home for _, home, _ in calls}) == 2
        assert len({tmp for _, _, tmp in calls}) == 2
