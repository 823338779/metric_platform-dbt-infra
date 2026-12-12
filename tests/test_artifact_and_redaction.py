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


def test_artifact_files_rejects_linked_root_and_linked_config(tmp_path, monkeypatch):
    from dbt_metricflow_service.storage import artifacts

    project = tmp_path / "proj"
    project.mkdir()
    config = project / "dbt_project.yml"
    config.write_text("name: demo\n", encoding="utf-8")

    monkeypatch.setattr(artifacts, "_is_link", lambda path: path == project)
    with pytest.raises(ValueError, match="regular directory"):
        artifacts._files(project, "SOURCE", 1024 * 1024)

    monkeypatch.setattr(artifacts, "_is_link", lambda path: path == config)
    with pytest.raises(ValueError, match="cannot be linked"):
        artifacts._files(project, "SOURCE", 1024 * 1024)


def test_artifact_files_rejects_symlink_escape(tmp_path):
    from dbt_metricflow_service.storage import artifacts

    outside = tmp_path / "secret.sql"
    outside.write_text("select 1", encoding="utf-8")
    project = tmp_path / "proj"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: demo\n", encoding="utf-8")
    escaped = project / "models" / "escaped.sql"
    try:
        escaped.symlink_to(outside)
    except OSError:
        pytest.skip("symlinks require elevated privileges on this Windows host")
    with pytest.raises(ValueError, match="escapes"):
        artifacts._files(project, "SOURCE", 1024 * 1024)


def test_execution_log_view_keeps_extra_forbid():
    from pydantic import ValidationError

    from dbt_metricflow_service.models.builds import ExecutionLogView

    assert ExecutionLogView.model_config.get("extra") == "forbid"
    with pytest.raises(ValidationError):
        ExecutionLogView.model_validate({"logId": "1", "unexpected": True})
