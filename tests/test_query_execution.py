import asyncio
import hashlib
import json
import threading
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from metricflow.engine.metricflow_engine import OutputColumnOrderMode
from pydantic import TypeAdapter

from dbt_metricflow_service.application.errors import ServiceError
from dbt_metricflow_service.engines.models import DataQueryResult, DimensionQueryResult, NativeDimension
from dbt_metricflow_service.execution.embedded import ENGINE_LOCK, run_serialized
from dbt_metricflow_service.execution.query import QueryExecutor
from dbt_metricflow_service.models.queries import DatasetPolicyContext, QueryRequest


def test_project_environment_excludes_service_credential(monkeypatch):
    import os

    from dbt_metricflow_service.execution.embedded import create_output, engine_environment
    from dbt_metricflow_service.settings import DBT_SERVICE_TOKEN

    monkeypatch.setenv(DBT_SERVICE_TOKEN, "fixture-only")
    with engine_environment({}, create_output(1024)):
        assert DBT_SERVICE_TOKEN not in os.environ
    assert os.environ[DBT_SERVICE_TOKEN] == "fixture-only"


def test_available_dimensions_reads_saved_manifest_each_request_without_workspace(monkeypatch, settings):
    calls = []
    build = SimpleNamespace(build_id="build", build_status="SUCCEEDED", output_set_id="saved-output")

    class Artifacts:
        def read_file(self, set_id, path):
            calls.append((set_id, path))
            return b"saved-manifest"

    class Client:
        def __init__(self, manifest):
            assert manifest == b"saved-manifest"

        def available_dimensions(self, metrics):
            assert metrics == ("revenue",)
            return DimensionQueryResult()

    def forbidden(*args, **kwargs):
        pytest.fail("dimension discovery must not materialize a workspace or profile")

    monkeypatch.setattr("dbt_metricflow_service.execution.query.MetricFlowClient", Client)
    monkeypatch.setattr("dbt_metricflow_service.execution.query.materialized_workspace", forbidden)
    monkeypatch.setattr("dbt_metricflow_service.execution.query.materialized_profile", forbidden)
    executor = QueryExecutor(settings, Artifacts())
    executor.available_dimensions(build, ("revenue",))
    executor.available_dimensions(build, ("revenue",))
    assert calls == [("saved-output", "target/manifest.json")] * 2


def test_dimension_query_uses_one_context_and_one_client(monkeypatch, settings):
    build = SimpleNamespace(build_id="00000000-0000-0000-0000-000000000001",
                            config_snapshot=SimpleNamespace(schema_name="analytics"))
    option_id = hashlib.sha256(json.dumps([build.build_id, ["revenue"], "order__status"],
                                          separators=(",", ":")).encode()).hexdigest()
    request = TypeAdapter(QueryRequest).validate_python({
        "mode": "QUERY", "metrics": ["revenue"], "groupBy": [{"optionId": option_id}],
    })
    calls = []

    @contextmanager
    def context(*args, **kwargs):
        calls.append("enter")
        try:
            yield b"manifest", settings.temp_root, settings.temp_root
        finally:
            calls.append("exit")

    class Client:
        def __init__(self, *args, **kwargs):
            calls.append("client")

        def available_dimensions(self, metrics):
            calls.append("discover")
            return DimensionQueryResult(dimensions=[NativeDimension(token="order__status", name="status")])

        def query(self, request):
            calls.append("execute")
            assert request.group_by == ["order__status"]
            assert not hasattr(request, "run_id")
            return DataQueryResult(rows=[["paid"]])

    executor = QueryExecutor(settings, object())
    monkeypatch.setattr(executor, "_engine_context", context)
    monkeypatch.setattr("dbt_metricflow_service.execution.query.MetricFlowClient", Client)
    policy = DatasetPolicyContext(build_id=build.build_id, row_rules=[], column_rules=[])
    assert executor.execute_query(build, request, policy).rows == [["paid"]]
    assert calls == ["enter", "client", "discover", "execute", "exit"]


@pytest.mark.asyncio
async def test_serialized_exception_propagates_without_result_wrapper():
    error = ServiceError("TEST_ERROR", "expected", 422)

    def invoke():
        raise error

    with pytest.raises(ServiceError) as caught:
        await run_serialized(invoke)
    assert caught.value is error
    assert not ENGINE_LOCK.locked()


@pytest.mark.asyncio
async def test_cancellation_waits_for_engine_thread_before_unlocking():
    started, release, exited = threading.Event(), threading.Event(), threading.Event()

    def invoke():
        started.set()
        try:
            assert release.wait(5)
        finally:
            exited.set()

    task = asyncio.create_task(run_serialized(invoke))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert ENGINE_LOCK.locked()
        assert not exited.is_set()
        assert not task.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert exited.is_set()
    assert not ENGINE_LOCK.locked()


def test_workspace_damage_is_a_service_error_without_private_details(monkeypatch, settings):
    called = []

    @contextmanager
    def broken_workspace(*args):
        called.append(True)
        raise ValueError("private database path")
        yield

    monkeypatch.setattr("dbt_metricflow_service.execution.query.materialized_workspace", broken_workspace)
    build = SimpleNamespace(
        build_id="00000000-0000-0000-0000-000000000001", build_status="SUCCEEDED", output_set_id="sealed",
    )
    executor = QueryExecutor(settings, object())
    with pytest.raises(ServiceError) as caught:
        executor.execute_query(build, TypeAdapter(QueryRequest).validate_python({"mode": "PREVIEW", "selector": "x"}))
    assert called == [True]
    assert caught.value.status == 503
    assert "private" not in caught.value.error.model_dump_json()
    assert not ENGINE_LOCK.locked()


def test_executor_calls_one_native_query_for_bound_request(monkeypatch, settings):
    from dbt_metricflow_service.application.query_plan import resolve_dimensions
    from dbt_metricflow_service.engines.metricflow import MetricFlowClient
    from dbt_metricflow_service.models.queries import MetricQueryRequest

    build = SimpleNamespace(build_id="00000000-0000-0000-0000-000000000001")
    native_dimensions = DimensionQueryResult(dimensions=[
        NativeDimension(token="buyer__country", type="categorical"),
    ])
    metrics = ["revenue", "refunds"]
    bindings = {metric: {"optionId": next(iter(resolve_dimensions(build.build_id, [metric], native_dimensions)))}
                for metric in metrics}
    common_id = next(iter(resolve_dimensions(build.build_id, metrics, native_dimensions)))
    request = MetricQueryRequest.model_validate({
        "mode": "QUERY", "metrics": metrics, "limit": 1,
        "groupBy": [{"name": "country", "bindings": bindings}, {"optionId": common_id},
                    {"name": "other_country", "bindings": bindings}],
        "orderBy": [{"fieldId": common_id, "direction": "DESC"}],
    })
    calls = []

    class Engine:
        def query(self, native):
            calls.append(native)
            return SimpleNamespace(result_df=SimpleNamespace(
                column_descriptions=[SimpleNamespace(column_name="country", column_type=str)],
                rows=[("CN",), ("US",)],
            ))

    client = MetricFlowClient(b"{}")
    client.__dict__["_engine"] = Engine()
    monkeypatch.setattr(client, "available_dimensions", lambda metrics: native_dimensions)
    monkeypatch.setattr("dbt_metricflow_service.execution.query.MetricFlowClient", lambda *a, **k: client)
    executor = QueryExecutor(settings, object())

    @contextmanager
    def context(*args):
        yield b"{}", settings.temp_root, settings.temp_root

    monkeypatch.setattr(executor, "_engine_context", context)
    policy = DatasetPolicyContext(build_id=build.build_id, row_rules=[], column_rules=[])
    result = executor.execute_query(build, request, policy)
    assert result.rows == [["CN"]] and result.truncated
    assert len(calls) == 1
    native = calls[0]
    assert native.limit == 2 and native.order_by_names == ["-buyer__country"]
    assert native.output_column_order_mode is OutputColumnOrderMode.INPUT_ORDER
    assert not native.group_by_names
    first, shared, last = native.bound_group_by
    assert first.name == "country" and last.name == "other_country"
    assert [(item.metric_name, item.parameter.name) for item in first.bindings] == [
        ("revenue", "buyer__country"), ("refunds", "buyer__country"),
    ]
    assert shared.name == "buyer__country"
    assert "optionId" not in repr(native.bound_group_by)


def test_old_group_by_still_uses_old_native_parameters():
    from dbt_metricflow_service.engines.metricflow import MetricFlowClient
    from dbt_metricflow_service.engines.models import CompiledQuery
    from dbt_metricflow_service.models.queries import QueryMode

    calls = []

    class Engine:
        def explain(self, request):
            calls.append(request)
            return SimpleNamespace(sql_statement=SimpleNamespace(sql="select 1"))

    client = MetricFlowClient(b"{}")
    client.__dict__["_engine"] = Engine()
    result = client.query(CompiledQuery(mode=QueryMode.EXPLAIN, metrics=["revenue"],
                                        group_by=["buyer__country"], limit=3))
    assert result.sql == "select 1"
    assert len(calls) == 1
    assert calls[0].group_by_names == ["buyer__country"]
    assert calls[0].bound_group_by is None
    assert calls[0].output_column_order_mode is OutputColumnOrderMode.LEGACY_TYPE_GROUPED
    assert calls[0].limit == 4


@pytest.mark.parametrize("status", ["QUEUED", "RUNNING", "FAILED"])
def test_incomplete_build_returns_409_catalog_not_ready(settings, status):
    from uuid import UUID

    from dbt_metricflow_service.application.builds import BuildService
    from dbt_metricflow_service.application.queries import QueryService
    from dbt_metricflow_service.models.queries import SqlQueryRequest

    build_id = "00000000-0000-0000-0000-000000000002"
    build = SimpleNamespace(
        build_id=build_id,
        build_status=status,
        output_set_id=None,
        branch_name="main",
        repository="https://example.com/repo.git",
        environment=build_id,
        config_snapshot=SimpleNamespace(
            connection=SimpleNamespace(type="duckdb", instance_id="missing", host="localhost", port=9030),
            credential_ref="missing",
            business_timezone="UTC",
        ),
    )
    executor = QueryExecutor(settings, object())
    sql_request = SqlQueryRequest(
        sql="SELECT 1",
        allowedDatasetNodeIds=["model.orders"],
        policy={"buildId": build_id, "rowRules": [], "columnRules": []},
    )
    preview_request = TypeAdapter(QueryRequest).validate_python({"mode": "PREVIEW", "selector": "orders"})
    for call in (
        lambda: executor.available_dimensions(build, ("revenue",)),
        lambda: executor.execute_query(build, preview_request),
        lambda: executor.execute_sql(build, sql_request),
    ):
        with pytest.raises(ServiceError) as caught:
            call()
        assert (caught.value.status, caught.value.error.code) == (409, "CATALOG_NOT_READY")

    builds = BuildService(
        SimpleNamespace(get=lambda _: build, db=None), "toolchain", settings,
        deployments=SimpleNamespace(current=lambda _: None), logs=SimpleNamespace(),
    )
    service = QueryService(builds, executor, 1024)
    with pytest.raises(ServiceError) as caught:
        service.submit_sql(UUID(build_id), sql_request)
    assert (caught.value.status, caught.value.error.code) == (409, "CATALOG_NOT_READY")
