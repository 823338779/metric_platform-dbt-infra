from datetime import UTC, datetime

import pytest

from dbt_metricflow_service.execution.embedded import create_output, engine_environment
from dbt_metricflow_service.execution.logs import EngineLog
from dbt_metricflow_service.storage.artifacts import _check_paths, _relative


@pytest.mark.parametrize("bad", ["", "../a", "/etc/passwd", r"a\b", "a/./b", "a//b", "a\x00b", "C:a"])
def test_artifact_relative_rejects_traversal_and_absolute_paths(bad):
    with pytest.raises(ValueError):
        _relative(bad)


def test_artifact_relative_allows_normal_paths():
    assert _relative("models/orders.sql").as_posix() == "models/orders.sql"
    assert _relative("models/con").as_posix() == "models/con"


def test_artifact_check_paths_rejects_parent_conflict_only():
    with pytest.raises(ValueError):
        _check_paths(["models", "models/orders.sql"])
    _check_paths(["models/Orders.sql", "models/orders.sql"])


def test_engine_environment_redacts_message_paths_and_secrets(monkeypatch):
    monkeypatch.setenv("DBT_ENV_SECRET_API_KEY", "top-secret-token")
    captured: list[EngineLog] = []
    output = create_output(4096)
    with engine_environment({"DBT_PROJECT_DIR": "/tmp/run/project"}, output, captured.append) as capture:
        capture(
            EngineLog(
                event_time=datetime.now(UTC),
                level="info",
                message="reading /tmp/run/project/models/a.sql with top-secret-token",
                event_name="DbtEvent",
                thread_name="main",
            )
        )
    assert len(captured) == 1
    assert captured[0].message == "reading [runtime]/models/a.sql with ***"
    assert captured[0].level == "info"
    assert captured[0].event_name == "DbtEvent"
