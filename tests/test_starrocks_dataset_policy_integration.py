"""真实 StarRocks 和 MetricFlow 查询；通过 DBT_SERVICE_TEST_STARROCKS_HOST 指向专用实例。"""

import json
import logging
import os
from types import SimpleNamespace
from uuid import uuid4

import mysql.connector
import pytest
import yaml
from test_sdk_integration import write_project

from dbt_metricflow_service.application.errors import ServiceError
from dbt_metricflow_service.engines.dbt import DbtClient
from dbt_metricflow_service.engines.metricflow import MetricFlowClient
from dbt_metricflow_service.engines.models import CompiledQuery, QueryMode
from dbt_metricflow_service.execution.query import QueryExecutor
from dbt_metricflow_service.models.configuration import ExecutionCredential, ExecutionInstance
from dbt_metricflow_service.models.execution import ExecutionSnapshot
from dbt_metricflow_service.models.queries import DatasetPolicyContext, SqlQueryRequest
from dbt_metricflow_service.platform.manifest_capture import ManifestCapture
from dbt_metricflow_service.platform.policy_catalog import POLICY_FORMAT, POLICY_PATH, capture_policy_catalog

ORDERS = "model.api_review.orders"
DAILY = "model.api_review.daily"
SPECIAL_ID = "001'\\policy-value"
BUILD = uuid4()


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    host = os.environ.get("DBT_SERVICE_TEST_STARROCKS_HOST")
    if not host:
        pytest.skip("requires DBT_SERVICE_TEST_STARROCKS_HOST")
    config = {
        "host": host,
        "port": int(os.getenv("DBT_SERVICE_TEST_STARROCKS_PORT", "9030")),
        "user": os.getenv("DBT_SERVICE_TEST_STARROCKS_USER", "root"),
        "password": os.getenv("DBT_SERVICE_TEST_STARROCKS_PASSWORD", ""),
    }
    schema = "policy_test_" + uuid4().hex
    with mysql.connector.connect(**config) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE {schema}")
        try:
            # 隔离库仅包含当前 fixture 的合成数据；建表真实物化日报，验证其与底表独立管控。
            cursor.execute(
                f"CREATE TABLE {schema}.orders (id INT, status VARCHAR(50), ds DATE, "
                "amount INT, cost INT, dept INT, token VARCHAR(50)) DUPLICATE KEY(id) "
                'DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")'
            )
            cursor.executemany(
                f"INSERT INTO {schema}.orders VALUES (%s,%s,%s,%s,%s,%s,%s)",
                [
                    (1, "101", "2024-01-01", 10, 5, 7, SPECIAL_ID),
                    (2, "102", "2024-01-01", 20, 8, 7, "else"),
                    (3, "103", "2024-01-01", 40, 9, 8, "else"),
                ],
            )
            cursor.execute(
                f"CREATE TABLE {schema}.daily (id INT, amount INT) DUPLICATE KEY(id) "
                'DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")'
            )
            cursor.execute(f"INSERT INTO {schema}.daily SELECT 1, SUM(amount) FROM {schema}.orders")
            project = tmp_path_factory.mktemp("starrocks-policy")
            write_project(project)
            (project / "profiles.yml").write_text(
                yaml.safe_dump(
                    {
                        "execution": {
                            "target": "test",
                            "outputs": {
                                "test": {
                                    "type": "starrocks",
                                    "schema": schema,
                                    "threads": 1,
                                    "catalog": "default_catalog",
                                    "host": host,
                                    "port": config["port"],
                                    "username": config["user"],
                                    "password": config["password"],
                                }
                            },
                        }
                    }
                ),
                encoding="utf-8",
            )
            (project / "models/daily.sql").write_text("select 1 as id, 70 as amount", encoding="utf-8")
            path = project / "models/semantic.yml"
            specification = yaml.safe_load(path.read_text(encoding="utf-8"))
            specification["semantic_models"][0]["measures"].append({"name": "cost", "agg": "sum", "expr": "cost"})
            specification["metrics"].append(
                {"name": "cost", "label": "Cost", "type": "simple", "type_params": {"measure": "cost"}}
            )
            path.write_text(yaml.safe_dump(specification), encoding="utf-8")
            parsed = DbtClient().invoke(["parse", "--project-dir", str(project), "--profiles-dir", str(project)])
            assert parsed.success, parsed.exception
            capture = ManifestCapture(64 * 1024 * 1024)
            capture(parsed.result)
            target = ExecutionSnapshot(
                environmentId=uuid4(),
                credentialRef="fixture",
                catalog="default_catalog",
                schema=schema,
                connection={"type": "starrocks", "instanceId": "fixture", "host": host, "port": config["port"]},
            )
            credential = ExecutionCredential(user=config["user"], password=config["password"])
            catalog = json.loads(capture_policy_catalog(capture.content, target, credential))
            assert ORDERS in catalog and DAILY in catalog
            yield project, capture.content, catalog, schema
        finally:
            cursor.execute(f"DROP DATABASE {schema}")


def client_for(warehouse, stores=None, denied=(), *, row_column="status", dept=None):
    project, manifest, catalog, _ = warehouse
    row_rules = []
    for field, values in ((row_column, stores), ("dept", dept)):
        if values is not None:
            row_rules.append(
                {
                    "nodeId": ORDERS,
                    "columnName": field,
                    "columnType": catalog[ORDERS]["columns"][field],
                    "operator": "IN",
                    "values": values,
                }
            )
    policy = DatasetPolicyContext(
        buildId=BUILD, rowRules=row_rules, columnRules=[{"nodeId": ORDERS, "columns": denied}] if denied else []
    )
    return MetricFlowClient(manifest, project=project, profiles=project, policy=policy, policy_catalog=catalog)


def test_raw_sql_on_sealed_catalog(warehouse, settings, caplog, capsys):
    project, _, catalog, schema = warehouse
    profile = yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8"))["execution"]["outputs"]["test"]
    target = ExecutionSnapshot(environmentId=uuid4(), credentialRef="sr", catalog="default_catalog", schema=schema,
                               connection={"type": "starrocks", "instanceId": "sr", "host": profile["host"],
                                           "port": profile["port"]})
    settings = settings.model_copy(update={
        "execution_instances": {
            "sr": ExecutionInstance(type="starrocks", hosts=[profile["host"]], port=profile["port"]),
        },
        "execution_credentials": {
            "sr": ExecutionCredential(user=profile["username"], password=profile["password"]),
        },
    })
    build = SimpleNamespace(
        build_id=str(BUILD), build_status="SUCCEEDED", config_snapshot=target, output_set_id="output",
    )

    def read_file(set_id, path, *, required_format):
        assert (set_id, path, required_format) == ("output", POLICY_PATH, POLICY_FORMAT)
        return json.dumps(catalog).encode()

    executor = QueryExecutor(settings, SimpleNamespace(read_file=read_file))
    policy = client_for(warehouse, ["101", "102"], ["cost"])._policy

    def query(sql, *, allowed=(ORDERS, DAILY), rules=policy, limit=1000):
        request = SqlQueryRequest(sql=sql, allowedDatasetNodeIds=list(allowed), policy=rules, limit=limit)
        return executor.execute_sql(build, request)

    sql = "SELECT o.amount, d.amount AS total FROM orders o CROSS JOIN daily d ORDER BY o.amount"
    result = query(sql, limit=1)
    assert [field.name for field in result.columns] == ["amount", "total"]
    assert result.rows == [[10, 70]] and result.truncated
    assert query(sql).rows == [[10, 70], [20, 70]]
    assert query("SELECT status, ds FROM orders ORDER BY id LIMIT 1").rows == [["101", "2024-01-01"]]
    limited = query(sql + " LIMIT 1 OFFSET 1")
    assert limited.rows == [[20, 70]] and not limited.truncated
    assert query(sql, rules=client_for(warehouse, [])._policy).rows == []
    assert query(sql, rules=client_for(warehouse)._policy).rows == [[10, 70], [20, 70], [40, 70]]
    with pytest.raises(ServiceError) as forbidden:
        query(sql, allowed=(ORDERS,))
    assert forbidden.value.error.code == "DATASET_ACCESS_DENIED"
    with pytest.raises(ServiceError) as forbidden:
        query("SELECT amount FROM orders WHERE cost > 0")
    assert forbidden.value.error.code == "COLUMN_ACCESS_DENIED"
    with caplog.at_level(logging.DEBUG):
        assert query("SELECT amount FROM orders WHERE token = 'rawSqlPrivacyMarker'").rows == []
    streams = capsys.readouterr()
    assert "rawSqlPrivacyMarker" not in caplog.text + streams.out + streams.err


def test_metricflow_totals_grouping_and_account_changes(warehouse):
    def query(stores=None, metrics=("revenue",), group=(), denied=(), dept=None):
        return client_for(warehouse, stores, denied, dept=dept).query(
            CompiledQuery(mode=QueryMode.QUERY, metrics=list(metrics), group_by=list(group))
        )

    assert query().rows == [[70]]
    assert query(["101", "102"]).rows == [[30]]
    assert query(["103"]).rows == [[40]]
    assert sorted(query(["101", "102"], group=["order__status"]).rows) == [["101", 10], ["102", 20]]
    assert query(["103"], group=["order__status"]).rows == [["103", 40]]
    assert query(["101", "102", "103"], dept=[7]).rows == [[30]]
    assert query([], group=["order__status"]).rows == []
    assert query(["103"], metrics=["cost", "revenue"]).rows == [[9, 40]]
    with pytest.raises(ServiceError) as denied:
        query(["103"], metrics=["cost"], denied=["cost"])
    assert denied.value.error.code == "COLUMN_ACCESS_DENIED"


def test_policy_only_columns_and_driver_log_privacy(warehouse, caplog, capsys):
    # 打开上游调试日志，并同时覆盖成功、业务拒绝和数据库错误。
    client = client_for(warehouse, [SPECIAL_ID], ["token"], row_column="token")
    with caplog.at_level(logging.DEBUG):
        result = client.query(CompiledQuery(mode=QueryMode.QUERY, metrics=["revenue"]))
        assert result.rows == [[10]]
        schema = warehouse[-1]
        raw = client._sql_client
        with pytest.raises(ServiceError) as denied:
            raw.query(f"SELECT amount FROM {schema}.orders WHERE token IS NOT NULL")
        assert denied.value.error.code == "COLUMN_ACCESS_DENIED"
        with pytest.raises(ServiceError) as db_error:
            raw.query(f"SELECT amount, SUM(cost) FROM {schema}.orders")
        assert db_error.value.__context__ is None
    outputs = capsys.readouterr()
    observed = caplog.text + outputs.out + outputs.err + str(db_error.value)
    assert SPECIAL_ID not in observed
    assert "SELECT amount" not in observed
    assert "SUM(cost)" not in observed


def test_dialect_outer_join_window_and_materialized_daily(warehouse):
    schema = warehouse[-1]
    client = client_for(warehouse, ["101"], ["cost"])._sql_client
    orders, daily = f"default_catalog.{schema}.orders", f"default_catalog.{schema}.daily"
    # 引擎不自然生成的 SQL 形状用独立方言样例补充。
    assert client.query(f"SELECT amount FROM {daily}").rows == ((70,),)
    assert client.query(f"WITH orders AS (SELECT amount FROM {orders}) SELECT amount FROM orders").rows == ((10,),)
    assert client.query(
        f"SELECT a.amount, b.amount AS right_amount FROM {daily} a LEFT JOIN {orders} b ON a.amount=b.amount"
    ).rows == ((70, None),)
    assert client.query(f"SELECT SUM(a.amount+b.amount) FROM {orders} a JOIN {orders} b ON a.id=b.id").rows == ((20,),)
    assert client.query(f"SELECT ROW_NUMBER() OVER(ORDER BY amount), amount FROM {orders} WHERE amount >= 10").rows == (
        (1, 10),
    )


def test_metricflow_bound_dimension_and_filter_denial(warehouse):
    # 多指标绑定的标签仅出现在生成的分组节点，原始查询的所有业务引用仍受检。
    binding = {
        "name": "store",
        "paths": {
            metric: {"token": "order__status", "dimension_type": "categorical"} for metric in ("revenue", "cost")
        },
    }
    grouped = CompiledQuery(mode=QueryMode.QUERY, metrics=["revenue", "cost"], bound_group_by=[binding])
    allowed = client_for(warehouse, ["103"])
    assert allowed.query(grouped).rows == [["103", 40, 9]]
    denied = client_for(warehouse, ["103"], ["status"])
    for request in [
        grouped,
        CompiledQuery(
            mode=QueryMode.QUERY,
            metrics=["revenue"],
            filters=[{"field": "order__status", "operator": "=", "value": "103"}],
        ),
    ]:
        with pytest.raises(ServiceError) as failure:
            denied.query(request)
        assert failure.value.error.code == "COLUMN_ACCESS_DENIED"


def test_changed_row_column_type_cannot_use_warehouse_coercion(warehouse):
    # 历史证据认为门店为 INT，现表为 VARCHAR；数据库本可把字符串门店隐式转为整数。
    project, manifest, catalog, schema = warehouse
    historical = {**catalog, ORDERS: {**catalog[ORDERS], "columns": {**catalog[ORDERS]["columns"], "status": "INT"}}}
    client = client_for((project, manifest, historical, schema), [101])
    with pytest.raises(ServiceError) as rejected:
        client.query(CompiledQuery(mode=QueryMode.QUERY, metrics=["revenue"]))
    assert rejected.value.error.code == "DATASET_POLICY_UNVERIFIABLE"


def test_empty_policy_does_not_publish_business_sql_to_dbt_events(warehouse, caplog, capsys):
    from dbt_common.events.event_manager_client import get_event_manager

    client = client_for(warehouse)
    # 完成 adapter 初始化后在现有事件路径上观察真实 SQLQuery 事件。
    engine = client._engine
    assert engine is not None
    events = []
    manager = get_event_manager()
    manager.add_callback(events.append)
    caplog.set_level(logging.DEBUG)
    try:
        result = client.query(
            CompiledQuery(
                mode=QueryMode.QUERY,
                metrics=["revenue"],
                filters=[{"field": "order__status", "operator": "=", "value": "fixtureBusinessMarker"}],
            )
        )
        assert result.rows == [[None]]
        assert all("fixtureBusinessMarker" not in str(event) for event in events)
        streams = capsys.readouterr()
        assert "fixtureBusinessMarker" not in caplog.text + streams.out + streams.err
    finally:
        manager.callbacks.remove(events.append)


def test_row_type_is_checked_in_prepared_statement(warehouse):
    from dbt_metricflow_service.engines.sql_policy import analyze_business_sql, apply_row_rules

    # 模拟预检后、语句执行前的一次类型切换：即使跳过预检，库内也必须拒绝隐式数值比较。
    project, manifest, catalog, schema = warehouse
    historic = {**catalog, ORDERS: {**catalog[ORDERS], "columns": {**catalog[ORDERS]["columns"], "status": "int"}}}
    client = client_for((project, manifest, historic, schema), [101])
    policy = client._policy
    sql = f"SELECT amount FROM default_catalog.{schema}.orders"
    statement = apply_row_rules(analyze_business_sql(sql, historic, policy), policy)
    config = yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8"))["execution"]["outputs"]["test"]
    with mysql.connector.connect(host=config["host"], port=config["port"], user=config["username"],
                                 password=config["password"]) as connection:
        with connection.cursor(prepared=True) as cursor, pytest.raises(mysql.connector.Error):
            cursor.execute(statement.sql, statement.parameters)
            cursor.fetchall()
