"""Smoke test for metricq-grafana.

Expects the stack from docker-compose.yml to be up (see run.sh): a source publishes
`smoke.metric`, metricq-db-hta stores it, metricq-grafana is queried over HTTP the
way the Grafana datasource and the webview do.
"""

from __future__ import annotations

import math
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, TypeVar

import pytest
import requests

BASE_URL = os.environ.get("SMOKE_GRAFANA_URL", "http://127.0.0.1:24000")
METRIC = "smoke.metric"
TIMEOUT = float(os.environ.get("SMOKE_TIMEOUT", "180"))

T = TypeVar("T")


def eventually(check: Callable[[], T], what: str, timeout: float = TIMEOUT) -> T:
    """Call `check` until it returns something truthy; fail with the last error otherwise.

    The stack needs a while to come up (clients restart until the manager is ready, the
    first values have to travel source -> db before they can be read back).
    """
    deadline = time.monotonic() + timeout
    last: BaseException | str | None = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
            last = f"returned {result!r}"
        except (requests.RequestException, AssertionError, KeyError, ValueError) as e:
            last = e
        time.sleep(3)
    pytest.fail(f"timed out waiting for {what}; last: {last!r}")


def post(path: str, payload: dict[str, Any]) -> requests.Response:
    return requests.post(f"{BASE_URL}{path}", json=payload, timeout=30)


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def history_request(functions: list[str], seconds: int = 120) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    return {
        "targets": [{"metric": METRIC, "functions": functions}],
        "range": {"from": iso(now - timedelta(seconds=seconds)), "to": iso(now)},
        "maxDataPoints": 30,
    }


def test_grafana_is_up():
    def up() -> bool:
        return requests.get(f"{BASE_URL}/", timeout=10).status_code == 200

    eventually(up, "metricq-grafana to answer on /")


def test_search_finds_the_metric():
    def found() -> bool:
        response = post("/search", {"target": "smoke"})
        assert response.status_code == 200, response.text
        return METRIC in response.json()

    eventually(found, f"/search to list {METRIC}")


def test_metadata_says_the_metric_is_stored():
    def metadata() -> dict[str, Any] | None:
        response = post("/metadata", {"target": METRIC})
        assert response.status_code == 200, response.text
        data = response.json()[METRIC]
        # `historic` is set by the manager as soon as a database stores the metric
        return data if data.get("historic") else None

    data = eventually(metadata, f"{METRIC} to be marked as historic")
    assert data["source"] == "smoke-source"
    assert data["unit"] == "kittens"


def test_history_of_the_stored_metric():
    """source -> manager -> db-hta -> history request -> grafana's response format."""

    def history() -> list[dict[str, Any]] | None:
        response = post("/query", history_request(["avg", "min", "max"]))
        assert response.status_code == 200, response.text
        series = response.json()
        if len(series) != 3:
            return None
        # wait until the database answers with real points for every series
        return series if all(_values(s) for s in series) else None

    series = eventually(history, f"/query to return stored values for {METRIC}")

    assert {s["target"] for s in series} == {f"{METRIC}/{f}" for f in ("avg", "min", "max")}

    now_ms = time.time() * 1000
    for s in series:
        points = _values(s)
        values = [v for v, _ in points]
        timestamps = [t for _, t in points]
        assert all(math.isfinite(v) for v in values)
        # the source publishes a counter: 0, 1, 2, ...
        assert values == sorted(values), f"{s['target']} is not increasing: {values}"
        assert values[0] >= 0
        assert timestamps == sorted(timestamps)
        # within the requested range (plus some slack), timestamps are milliseconds
        assert now_ms - 180_000 < timestamps[0] and timestamps[-1] < now_ms + 60_000

    by_function = {s["target"].rsplit("/", 1)[1]: _values(s) for s in series}
    # min <= avg <= max for every interval that all three answered
    for (lo, t_lo), (avg, t_avg), (hi, t_hi) in zip(
        by_function["min"], by_function["avg"], by_function["max"]
    ):
        if t_lo == t_avg == t_hi:
            assert lo <= avg + 1e-9 and avg <= hi + 1e-9


def test_history_of_an_unknown_metric_has_no_data():
    now = datetime.now(timezone.utc)
    request = {
        "targets": [{"metric": "smoke.does-not-exist"}],
        "range": {"from": iso(now - timedelta(seconds=60)), "to": iso(now)},
        "maxDataPoints": 30,
    }
    response = post("/query", request)
    # either "not found" or an empty answer is fine, as long as it does not crash
    assert response.status_code in (200, 404), response.text
    if response.status_code == 200:
        assert all(not _values(s) for s in response.json())


def _values(series: dict[str, Any]) -> list[tuple[float, float]]:
    """The non-null datapoints of a grafana series as (value, timestamp_ms)."""
    return [(v, t) for v, t in series["datapoints"] if v is not None]
