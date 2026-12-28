"""Regression checks for the CI split and the existing required test jobs."""

import json
import runpy
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_ci_partition_and_failure_gate():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    matrix = json.loads(workflow.split("shard: ", 1)[1].splitlines()[0])
    count = int(workflow.split("--ci-count ", 1)[1].splitlines()[0])
    assert matrix == list(range(count))
    assert workflow.count('python-version: ["3.11", "3.13"]') == 2
    assert "--ci-shard ${{ matrix.shard }}" in workflow
    assert "  test:\n    needs: pytest\n    if: always()" in workflow
    assert 'run: test "${{ needs.pytest.result }}" = success' in workflow
    assert "continue-on-error" not in workflow

    partition = runpy.run_path(str(ROOT / "tools/ci_shard.py"))["partition"]
    items = [SimpleNamespace(nodeid=str(i)) for i in range(count * 3 + 1)]
    seen = Counter()
    for index in matrix:
        keep, drop = partition(items, index, count)
        assert keep == list(reversed(partition(items[::-1], index, count)[0]))
        assert len(keep) + len(drop) == len(items)
        seen.update(item.nodeid for item in keep)
    assert seen == Counter(item.nodeid for item in items)
    for index in (-1, count):
        with pytest.raises(pytest.UsageError):
            partition(items, index, count)
    with pytest.raises(pytest.UsageError):
        partition(items + items, 0, count)
