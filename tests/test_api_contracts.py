from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from dbt_metricflow_service.api.app import create_app
from dbt_metricflow_service.engines.models import DataQueryResult, DimensionQueryResult
from dbt_metricflow_service.storage.records import StoredBuild

BUILD_ID = "00000000-0000-0000-0000-000000000002"
ENVIRONMENT = "00000000-0000-0000-0000-000000000001"


@pytest.fixture
def api(monkeypatch, settings, build_request):
    now = datetime.now(UTC)
    build = StoredBuild(
        build_id=BUILD_ID, project_id="project", input_set_id="input", project_digest=None,
        repository=build_request.repository,
        branch_name="main", environment=ENVIRONMENT, environment_id=ENVIRONMENT,
        toolchain_version="test", caller="service",
        idempotency_key=str(build_request.idempotency_key),
        request_json=build_request,
        commit_sha="b" * 40, build_status="SUCCEEDED", phase="COMPLETE", output_set_id="output", error_code=None,
        version=1, created_at=now, updated_at=now, finished_at=now,
    )
    queries = SimpleNamespace(execute_query=Mock(return_value=DataQueryResult(rows=[["中文"]], sql="select 1")),
                              execute_sql=Mock(return_value=DataQueryResult(rows=[[3]], columns=[
                                  {"name": "count", "type": "LONG"}])),
                              available_dimensions=lambda *args: DimensionQueryResult(),
                              lineage=lambda *args: [{"unique_id": "model.orders"}])
    artifacts = SimpleNamespace(read_file=lambda *args, **kwargs: b"{}" if kwargs else b"source")
    runtime = SimpleNamespace(db=SimpleNamespace(check=lambda: None), artifacts=artifacts,
                              toolchain="test", queries=queries)
    monkeypatch.setattr("dbt_metricflow_service.api.app.Runtime", lambda _: runtime)
    monkeypatch.setattr("dbt_metricflow_service.storage.builds.BuildStore.get",
                        lambda self, identity: build if str(identity) == BUILD_ID else None)
    monkeypatch.setattr("dbt_metricflow_service.storage.builds.BuildStore.accept", lambda *args, **kwargs: build)
    monkeypatch.setattr("dbt_metricflow_service.storage.builds.BuildStore.list",
                        lambda *args, **kwargs: ([build], None))
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.initial", lambda *args: None)
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.initials", lambda *args: {})
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.current", lambda *args: None)
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.list",
                        lambda *args: ([], None))
    monkeypatch.setattr("dbt_metricflow_service.storage.execution_logs.ExecutionLogStore.list",
                        lambda *args: ([], "poll-cursor", False))
    monkeypatch.setattr("dbt_metricflow_service.engines.dbt.DbtClient.resource",
                        lambda *args: {"unique_id": "model.orders"})
    monkeypatch.setattr("dbt_metricflow_service.engines.dbt.DbtClient.source_path", lambda *args: "models/orders.sql")
    app = create_app(replace(settings, service_token="fixture-policy-token"))
    return TestClient(app), app, queries


@pytest.mark.parametrize("method,path,body,status,key", [
    ("POST", "/builds", "build", 202, "execution"),
    ("GET", f"/builds?environmentId={ENVIRONMENT}", None, 200, "items"),
    ("GET", f"/builds/{BUILD_ID}", None, 200, "execution"),
    ("GET", f"/builds/{BUILD_ID}/execution-logs", None, 200, "nextCursor"),
    ("GET", f"/builds/{BUILD_ID}/catalog", None, 200, None),
    ("GET", f"/builds/{BUILD_ID}/resources/model.orders", None, 200, "source"),
    ("GET", f"/builds/{BUILD_ID}/lineage?selector=orders", None, 200, None),
    ("GET", f"/deployments?repository=repo&environmentId={ENVIRONMENT}", None, 200, "items"),
    ("GET", f"/deployments/current?repository=repo&environmentId={ENVIRONMENT}&branchName=main", None, 200, "version"),
    ("POST", f"/query/available-dimensions?build_id={BUILD_ID}", {"metrics": ["revenue"]}, 200, "dimensions"),
    ("POST", f"/query?build_id={BUILD_ID}", {"query": {"mode": "QUERY", "metrics": ["revenue"]},
        "policy": {"buildId": BUILD_ID, "rowRules": [], "columnRules": []}}, 200, "rows"),
    ("GET", "/health/live", None, 200, "status"),
    ("GET", "/health/ready", None, 200, "status"),
    ("GET", "/versions", None, 200, "dbt-core"),
])
def test_all_http_operations(api, build_request, monkeypatch, method, path, body, status, key):
    client, _, _ = api
    monkeypatch.setattr("shutil.which", lambda *args: None)
    payload = build_request.model_dump(mode="json", by_alias=True) if body == "build" else body
    response = client.request(method, path, json=payload, headers={"Authorization": "Bearer fixture-policy-token"})
    assert response.status_code == status, response.text
    if key:
        assert key in response.json()
    else:
        assert isinstance(response.json(), list)


@pytest.mark.parametrize("payload,headers,status", [
    ({"mode": "QUERY", "metrics": ["revenue"]}, {}, 422),
    ({"query": {"mode": "QUERY", "metrics": ["revenue"]},
      "policy": {"buildId": BUILD_ID, "rowRules": [], "columnRules": []}}, {}, 401),
])
def test_metric_queries_require_authenticated_policy(api, payload, headers, status):
    client, _, queries = api
    response = client.post(f"/query?build_id={BUILD_ID}", json=payload, headers=headers)
    assert response.status_code == status
    queries.execute_query.assert_not_called()


@pytest.mark.parametrize("policy", [
    {"buildId": ENVIRONMENT, "rowRules": [], "columnRules": []},
    {"buildId": BUILD_ID, "rowRules": []},
    {"buildId": BUILD_ID, "rowRules": [{"nodeId": "orders", "columnName": "store", "columnType": "INT",
                                        "operator": "IN", "values": [101]}] * 2, "columnRules": []},
    {"buildId": BUILD_ID, "rowRules": [], "columnRules": [{"nodeId": "orders", "columns": ["cost", "cost"]}]},
])
def test_invalid_policy_never_runs_executor(api, policy):
    client, _, queries = api
    response = client.post(f"/query?build_id={BUILD_ID}", headers={"Authorization": "Bearer fixture-policy-token"},
                           json={"query": {"mode": "QUERY", "metrics": ["sales"]}, "policy": policy})
    assert response.status_code == 422
    queries.execute_query.assert_not_called()


SQL_BODY = {"sql": "SELECT COUNT(*) AS count FROM orders", "allowedDatasetNodeIds": ["model.orders"],
            "policy": {"buildId": BUILD_ID, "rowRules": [], "columnRules": []}}
SQL_URL = f"/query/sql?build_id={BUILD_ID}"
TRUSTED = {"Authorization": "Bearer fixture-policy-token"}


def test_sql_endpoint_authenticates_binds_build_and_requires_active_deployment(api, monkeypatch):
    client, _, queries = api
    assert client.post(SQL_URL, json=SQL_BODY).status_code == 401
    assert client.post(SQL_URL, json={**SQL_BODY, "policy": {**SQL_BODY["policy"], "buildId": ENVIRONMENT}},
                       headers=TRUSTED).status_code == 422
    assert client.post(SQL_URL, json=SQL_BODY, headers=TRUSTED).status_code == 409
    queries.execute_sql.assert_not_called()
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.current",
                        lambda *_: SimpleNamespace(active_build_id=BUILD_ID))
    result = client.post(SQL_URL, json=SQL_BODY, headers=TRUSTED)
    assert result.status_code == 200, result.text
    assert result.json() == {"buildId": BUILD_ID, "commitSha": "b" * 40,
                             "columns": [{"name": "count", "type": "LONG"}], "rows": [[3]], "resultTruncated": False}
    assert queries.execute_sql.call_args.args[1].limit == 1000


@pytest.mark.parametrize("overrides,removed", [
    ({}, "policy"), ({}, "allowedDatasetNodeIds"), ({"sql": "   "}, None), ({"sql": "x" * 65537}, None),
    ({"limit": 0}, None), ({"limit": 10001}, None), ({"limit": True}, None), ({"limit": "5"}, None),
    ({"allowedDatasetNodeIds": [7]}, None), ({"mode": "QUERY"}, None),
])
def test_invalid_sql_request_fails_before_execution(api, overrides, removed):
    client, _, queries = api
    body = {**SQL_BODY, **overrides}
    if removed:
        del body[removed]
    assert client.post(SQL_URL, json=body, headers=TRUSTED).status_code == 422
    queries.execute_sql.assert_not_called()


def test_sql_request_body_limit_precedes_json_parsing(api):
    client, _, queries = api
    response = client.post(SQL_URL, content=b"{", headers={**TRUSTED, "Content-Length": str(9 * 1024 * 1024)})
    assert response.status_code == 413
    queries.execute_sql.assert_not_called()


def test_build_requires_uuid_idempotency_key(api, build_request):
    client, app, _ = api
    field = app.openapi()["components"]["schemas"]["BuildRequest"]["properties"]["idempotencyKey"]
    assert field["format"] == "uuid"
    body = build_request.model_dump(mode="json", by_alias=True)
    assert client.post("/builds", json={**body, "idempotencyKey": "build-1"}).status_code == 422


def test_openapi_describes_modes_and_system_responses(api):
    _, app, _ = api
    paths = app.openapi()["paths"]
    assert sum(method in {"get", "post"} for item in paths.values() for method in item) == 16
    search = paths["/builds/{build_id}/catalog/search"]["get"]
    assert {p["name"] for p in search["parameters"]} == {
        "build_id", "keyword", "resourceId", "resourceType", "cursor", "limit"}
    catalog_content = paths["/builds/{build_id}/catalog"]["get"]["responses"]["200"]["content"]
    assert catalog_content["application/json"]["schema"]["type"] == "array"
    schema = paths["/query"]["post"]["requestBody"]["content"]["application/json"]["schema"]
    envelope, flat = schema["anyOf"]
    assert envelope["$ref"].endswith("/MetricQueryEnvelope")
    assert flat["discriminator"]["propertyName"] == "mode"
    assert set(flat["discriminator"]["mapping"]) == {"EXPLAIN", "PREVIEW", "DIMENSION_VALUES"}
    for path in ["/health/live", "/health/ready", "/versions"]:
        assert paths[path]["get"]["responses"]["200"]["content"]["application/json"]["schema"]


@pytest.mark.parametrize("params,observations", [({}, 0), ({"refreshSource": "false"}, 0),
                                                ({"refreshSource": "true"}, 1)])
def test_current_reads_authoritative_pointer_without_implicit_git(api, monkeypatch, params, observations):
    client, _, _ = api
    target = SimpleNamespace(repository="repo", environment=ENVIRONMENT, branch_name="main", version=3,
                             desired_generation=1, active_build_id=BUILD_ID, observed_head_sha="a" * 40,
                             head_observed_at=datetime.now(UTC), source_state="AHEAD")
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.current", lambda *_: target)
    monkeypatch.setattr("dbt_metricflow_service.storage.deployments.DeploymentStore.attempt", lambda *_: None)
    observe = Mock(return_value=target)
    monkeypatch.setattr("dbt_metricflow_service.application.deployments.DeploymentService._observe", observe)
    response = client.get("/deployments/current", params={"repository": "repo", "environmentId": ENVIRONMENT,
                                                          "branchName": "main", **params})
    assert response.status_code == 200, response.text
    assert response.json()["activeBuildId"] == BUILD_ID
    assert response.json()["observedHeadSha"] == "a" * 40
    assert observe.call_count == observations


@pytest.mark.parametrize("path", ["", "/catalog", "/resources/model.orders", "/lineage?selector=orders",
                                  "/execution-logs"])
def test_missing_build_errors(api, path):
    client, _, _ = api
    response = client.get(f"/builds/00000000-0000-0000-0000-000000000003{path}")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "BUILD_NOT_FOUND"


@pytest.mark.parametrize("body", [
    {"mode": "PREVIEW", "selector": "orders", "metrics": []},
    {"mode": "QUERY", "metrics": ["revenue"], "filters": [{"optionId": "d", "operator": "IN", "value": 3}]},
])
def test_invalid_queries_do_not_start_engine(api, body):
    client, _, queries = api
    response = client.post(f"/query?build_id={BUILD_ID}", json=body)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "INVALID_REQUEST"
    queries.execute_query.assert_not_called()


@pytest.mark.parametrize("threshold", [1e-5, 1e-7])
@pytest.mark.parametrize("suffix", ["lineage?selector=orders", "catalog"])
def test_resource_list_limit_matches_http_json_bytes(api, settings, threshold, suffix):
    _, _, queries = api
    queries.lineage = lambda *args: [{"config": {"meta": {"threshold": threshold, "label": "中文"}}}]
    path = f"/builds/{BUILD_ID}/{suffix}"
    response = TestClient(create_app(settings)).get(path)
    assert response.status_code == 200
    actual_size = len(response.content)
    for limit, expected_status in [(actual_size, 200), (actual_size - 1, 422)]:
        client = TestClient(create_app(replace(settings, max_result_bytes=limit)))
        limited = client.get(path)
        assert limited.status_code == expected_status, limited.text
        if expected_status == 422:
            assert limited.json()["error"]["code"] == "RESULT_TOO_LARGE"
