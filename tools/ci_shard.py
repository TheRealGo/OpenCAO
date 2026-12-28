"""Opt-in pytest plugin for GitHub's independent runners."""

import pytest


def pytest_addoption(parser):
    parser.addoption("--ci-shard", type=int, required=True)
    parser.addoption("--ci-count", type=int, required=True)


def partition(items, index, count):
    if not 0 <= index < count:
        raise pytest.UsageError("invalid CI shard")
    ids = sorted(item.nodeid for item in items)
    if len(set(ids)) != len(ids):
        raise pytest.UsageError("duplicate pytest node IDs")
    # Spread neighbouring parametrizations evenly, preserving execution order.
    selected = set(ids[index::count])
    keep, drop = [], []
    for item in items:
        (keep if item.nodeid in selected else drop).append(item)
    return keep, drop


def pytest_collection_modifyitems(config, items):
    keep, drop = partition(items, config.getoption("--ci-shard"), config.getoption("--ci-count"))
    config.hook.pytest_deselected(items=drop)
    items[:] = keep
