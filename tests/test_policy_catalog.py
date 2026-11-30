import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from dbt_metricflow_service.platform.policy_catalog import PolicyCatalog, read_policy_catalog


def model(alias, schema="warehouse", materialized="table"):
    return {"resource_type": "model", "alias": alias, "schema": schema, "database": None,
            "relation_name": f"`{schema}`.`{alias}`", "language": "sql",
            "config": {"materialized": materialized}, "columns": {"declared": "text"}}


def capture(nodes, columns):
    target = SimpleNamespace(catalog="default_catalog", connection=SimpleNamespace(type="starrocks"))
    inventory = Mock(return_value=columns)
    result = PolicyCatalog.for_build(json.dumps({"nodes": nodes}).encode(), inventory, target)
    return result


def test_historical_build_uses_its_own_column_inventory():
    builds = {}
    for output, alias, column_type in (("b1", "old_orders", "int"), ("b2", "orders", "varchar(20)")):
        catalog = capture({"model.p.orders": model(alias)}, [("Store_ID", column_type), ("Cost", "bigint")])
        builds[output] = catalog
    artifacts = Mock()
    artifacts.read_file.side_effect = lambda output, path, **kwargs: builds[output]
    for output, alias, column_type in (("b1", "old_orders", "int"), ("b2", "orders", "varchar(20)")):
        assert read_policy_catalog(artifacts, output) == {
            "model.p.orders": {"catalog": "default_catalog", "schema": "warehouse", "identifier": alias,
                               "columns": {"Store_ID": column_type, "Cost": "bigint"}}}


@pytest.mark.parametrize("nodes,columns", [
    ({"one": model("orders", schema=None)}, [("store", "int")]),
    ({"one": model("orders"), "two": model("Orders")}, [("store", "int")]),
    ({"one": model("orders", materialized="ephemeral")}, [("store", "int")]),
    ({"one": model("orders")}, []),
    ({"one": model("orders")}, [("Store", "int"), ("store", "int")]),
])
def test_incomplete_or_ambiguous_evidence_is_unavailable(nodes, columns):
    assert capture(nodes, columns) == b"{}"


def test_legacy_project_file_cannot_provide_inventory(database, tmp_path):
    from dbt_metricflow_service.platform.policy_catalog import POLICY_PATH
    from dbt_metricflow_service.storage.artifacts import EXECUTION, ArtifactStore

    # 旧工程可通过 docs-paths 把同名文件带进输出；只有数据库中的服务端格式标记区分其来源。
    (tmp_path / "dbt_project.yml").write_text("name: fake\ndocs-paths: [target]\n", encoding="utf-8")
    (tmp_path / "target").mkdir()
    forged = capture({"model.fake.orders": model("orders")}, [("Cost", "int")])
    (tmp_path / POLICY_PATH).write_bytes(forged)
    artifacts = ArtifactStore(database)
    output = artifacts.capture("test", tmp_path, kind=EXECUTION)
    assert artifacts.read_file(output, POLICY_PATH) == forged
    assert read_policy_catalog(artifacts, output) == {}


def test_resource_returns_only_trusted_columns(monkeypatch):
    from uuid import uuid4

    from dbt_metricflow_service.application.catalog import CatalogService

    identity = uuid4()
    build = SimpleNamespace(build_status="SUCCEEDED", output_set_id="b1", input_set_id=None)
    dbt = Mock()
    dbt.resource.return_value = {"columns": {"declared": "text"}}
    dbt.source_path.return_value = None
    monkeypatch.setattr("dbt_metricflow_service.application.catalog.DbtClient", lambda _: dbt)
    artifacts = Mock()
    artifacts.read_file.side_effect = [b"{}", capture({"orders": model("orders")}, [("Store_ID", "int")])]
    service = CatalogService(SimpleNamespace(get=lambda _: build), artifacts, Mock(), 4096)
    view = service.resource(identity, "orders").model_dump(by_alias=True)
    assert view["policyColumns"] == {"Store_ID": "int"}
