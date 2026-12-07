from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final

import mysql.connector
from dbt.adapters.base import BaseAdapter
from dbt_metricflow.cli.dbt_connectors.adapter_backed_client import AdapterBackedSqlClient
from metricflow.data_table.mf_table import MetricFlowDataTable
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.duckdb_renderer import DuckDbSqlExpressionRenderer, DuckDbSqlPlanRenderer
from metricflow.sql.render.expr_renderer import SqlExpressionRenderResult
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet
from metricflow_semantics.sql.sql_exprs import SqlGenerateUuidExpression
from mysql.connector.abstracts import MySQLConnectionAbstract, MySQLCursorAbstract
from mysql.connector.constants import FieldType
from sqlglot import ErrorLevel, exp

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.application.errors import ServiceError
from dbt_metricflow_service.engines.models import DataQueryResult
from dbt_metricflow_service.engines.results import json_cell
from dbt_metricflow_service.engines.sql_policy import (
    CheckedQuery,
    SecuredQuery,
    analyze_business_sql,
    apply_row_rules,
    unverifiable,
)
from dbt_metricflow_service.models.configuration import ExecutionCredential
from dbt_metricflow_service.models.execution import ExecutionSnapshot
from dbt_metricflow_service.models.queries import DatasetPolicyContext, ResultColumn, SqlQueryRequest
from dbt_metricflow_service.platform.policy_catalog import PolicyRelation

POLICY_CONNECTION: Final = "metricflow_policy_query"
DRIVER_C_EXT: Final = "mysql.connector.connection_cext"
DRIVER_MODULES: Final = {"mysql.connector.connection", DRIVER_C_EXT}
EMPTY_BINDS: Final = SqlBindParameterSet()
STARROCKS_ADAPTER_REQUIRED_MESSAGE: Final[str] = '此客户端只接受 StarRocks adapter'

STARROCKS_ADAPTER = strings.STARROCKS_ADAPTER
STARROCKS_UUID_SQL: Final[str] = 'UUID()'


@contextmanager
def _policy_cursor(
    handle: MySQLConnectionAbstract, checked: CheckedQuery, query: SecuredQuery,
) -> Iterator[MySQLCursorAbstract]:
    # 跟踪包装器可能对驱动异常自动取栈并上报，受管执行只接受原生驱动。
    if type(handle).__module__ not in DRIVER_MODULES:
        raise unverifiable()
    # 在同一连接核对封存列的当前类型。历史字段改名、类型变化不得走数据库隐式转换。
    relations = {read.node_id: read.relation for read in checked.reads}
    with handle.cursor() as metadata:
        for relation in relations.values():
            table_name = exp.table_(relation["identifier"], db=relation["schema"],
                                    catalog=relation["catalog"], quoted=True)
            metadata.execute(exp.Describe(this=table_name).sql(
                dialect=STARROCKS_ADAPTER, unsupported_level=ErrorLevel.RAISE))
            actual = {row[0]: row[1].upper() for row in metadata.fetchall()}
            if any(actual.get(n) != t.upper() for n, t in relation["columns"].items()):
                raise unverifiable()
    # Linux C 扩展的 buffered=False 无法覆盖 dbt 连接的 buffered=True；
    # 用公开的 cursor_class 参数选择二进制预编译游标，纯 Python 驱动可直接覆盖。
    if type(handle).__module__ == DRIVER_C_EXT:
        from mysql.connector.cursor_cext import CMySQLCursorPrepared

        prepared = handle.cursor(cursor_class=CMySQLCursorPrepared)
    else:
        prepared = handle.cursor(prepared=True, buffered=False)
    with prepared as cursor:
        cursor.execute(query.sql, query.parameters)
        yield cursor


def query_sql(request: SqlQueryRequest, catalog: dict[str, PolicyRelation], target: ExecutionSnapshot,
              credential: ExecutionCredential) -> DataQueryResult:
    if target.connection.type != STARROCKS_ADAPTER:
        raise unverifiable()
    checked = analyze_business_sql(
        request.sql, catalog, request.policy, default_catalog=target.catalog, default_schema=target.schema_name,
        allowed_node_ids=set(request.allowed_dataset_node_ids),
    )
    # 在已验证的顶层 AST 限制返回行数，保留用户的 OFFSET 和更小的 LIMIT。
    fetch_limit = request.limit + 1
    original_limit = checked.tree.args.get("limit")
    if original_limit is not None:
        count = original_limit.expression
        if not isinstance(count, exp.Literal) or not count.is_int:
            raise unverifiable()
        try:
            fetch_limit = min(fetch_limit, int(count.this))
        except ValueError:
            raise unverifiable() from None
    checked.tree.set("limit", exp.Limit(expression=exp.Literal.number(fetch_limit)))
    query = apply_row_rules(checked, request.policy)
    try:
        with mysql.connector.connect(host=target.connection.host, port=target.connection.port, user=credential.user,
                                     password=credential.password, connection_timeout=5, read_timeout=10) as handle:
            with _policy_cursor(handle, checked, query) as cursor:
                columns = [ResultColumn(name=field[0], type=FieldType.get_info(field[1]) or str(field[1]))
                           for field in cursor.description]
                rows = cursor.fetchmany(request.limit + 1)
                return DataQueryResult(columns=columns, rows=[[json_cell(cell) for cell in row]
                                                              for row in rows[:request.limit]],
                                       truncated=len(rows) > request.limit)
    except ServiceError:
        raise
    except Exception:
        pass
    raise ServiceError(strings.COMMAND_FAILED, "SQL 查询执行失败", 503)


class StarRocksExpressionRenderer(DuckDbSqlExpressionRenderer):
    """漏斗的购买事件去重需要 StarRocks 的原生 UUID 函数。"""

    def visit_generate_uuid_expr(self, node: SqlGenerateUuidExpression) -> SqlExpressionRenderResult:
        return SqlExpressionRenderResult(sql=STARROCKS_UUID_SQL, bind_parameter_set=SqlBindParameterSet())


class StarRocksPlanRenderer(DuckDbSqlPlanRenderer):
    EXPR_RENDERER = StarRocksExpressionRenderer()


class StarRocksSqlClient(AdapterBackedSqlClient):
    """通过 dbt-starrocks 执行 MetricFlow 的标准聚合 SQL。"""

    def __init__(self, adapter: BaseAdapter, *, policy: DatasetPolicyContext | None = None,
                 catalog: dict[str, PolicyRelation] | None = None) -> None:
        # MetricFlow 0.213.0 没有 StarRocks 枚举；DuckDB 渲染器用于本项目验证过的聚合与时间分组。
        if adapter.type() != STARROCKS_ADAPTER:
            raise ValueError(STARROCKS_ADAPTER_REQUIRED_MESSAGE)
        # 策略和固定构建目录只在当前请求持有。
        self._policy = policy
        self._catalog = catalog or {}
        self._adapter = adapter
        self._sql_engine_type = SqlEngine.DUCKDB
        self._sql_plan_renderer = StarRocksPlanRenderer()

    def query(
        self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS,
    ) -> MetricFlowDataTable:
        if self._policy is None:
            return super().query(stmt, sql_bind_parameter_set)
        if sql_bind_parameter_set.param_dict:
            raise unverifiable()
        # 先完成全部业务字段与行过滤检查，再向本请求的 adapter 获取物理连接。
        credentials = self._adapter.config.credentials
        checked = analyze_business_sql(stmt, self._catalog, self._policy,
                                       default_catalog=credentials.catalog, default_schema=credentials.schema)
        query = apply_row_rules(checked, self._policy)
        try:
            with self._adapter.connection_named(POLICY_CONNECTION):
                manager = self._adapter.connections
                handle = manager.get_thread_connection().handle
                with _policy_cursor(handle, checked, query) as cursor:
                    table = manager.get_result_from_cursor(cursor, limit=None)
                return MetricFlowDataTable.create_from_rows(table.column_names, [row.values() for row in table.rows])
        except ServiceError:
            raise
        except Exception:
            pass
        # 驱动错误可能携带语句、绑定值或数据；丢弃异常链后提供稳定错误。
        raise ServiceError(strings.COMMAND_FAILED, "指标查询执行失败", 503)

    def execute(self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS) -> None:
        if self._policy is not None:
            raise unverifiable()
        super().execute(stmt, sql_bind_parameter_set)

    def dry_run(self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS) -> None:
        if self._policy is not None:
            raise unverifiable()
        super().dry_run(stmt, sql_bind_parameter_set)
