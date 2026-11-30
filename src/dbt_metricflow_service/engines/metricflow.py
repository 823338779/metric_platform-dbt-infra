from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from datetime import date, datetime
from decimal import Decimal
from functools import cached_property
from pathlib import Path
from threading import get_ident
from typing import Final, cast

from dbt.adapters.base import BaseAdapter
from dbt.adapters.factory import get_adapter_by_type
from dbt_common.events.event_manager import EventManager, IEventManager
from dbt_common.events.event_manager_client import ctx_set_event_manager, get_event_manager
from dbt_metricflow.cli.dbt_connectors.adapter_backed_client import AdapterBackedSqlClient
from dbt_metricflow.cli.dbt_connectors.dbt_config_accessor import dbtProjectMetadata
from metricflow.engine.metricflow_engine import (
    MetricFlowEngine,
    MetricFlowQueryRequest,
    MetricFlowQueryType,
    OutputColumnOrderMode,
)
from metricflow_semantic_interfaces.type_enums.time_granularity import TimeGranularity
from metricflow_semantics.errors.error_classes import (
    DimensionValueMappingError,
    InformativeUserError,
    InvalidQueryException,
)
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.naming.linkable_spec_name import StructuredLinkableSpecName
from metricflow_semantics.protocols.query_parameter import GroupByQueryParameter
from metricflow_semantics.specs.bound_group_by_parameter import BoundGroupByParameter, MetricGroupByBinding
from metricflow_semantics.specs.query_param_implementations import DimensionOrEntityParameter, TimeDimensionParameter
from pydantic import JsonValue

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.adapters.starrocks import STARROCKS_ADAPTER, StarRocksSqlClient
from dbt_metricflow_service.application.errors import ServiceError
from dbt_metricflow_service.engines import InvalidDimensionsRequest
from dbt_metricflow_service.engines.dbt import DbtClient
from dbt_metricflow_service.engines.models import (
    CompiledQuery,
    DataQueryResult,
    DimensionQueryResult,
    NativeDimension,
    NativeTimeDimension,
    QueryMode,
    ResolvedBoundPath,
)

from ..models.queries import DatasetPolicyContext
from ..platform.policy_catalog import PolicyRelation
from .planning import PlanningSqlClient
from .results import serialize_rows
from .sql_policy import unverifiable

FILTER_VALUE_UNSUPPORTED_MESSAGE: Final[str] = '筛选值类型不支持'
IN_FILTER_LIMIT_MESSAGE: Final[str] = 'IN 筛选值超限'
INVALID_METRICS_DIMENSIONS_MESSAGE: Final[str] = 'invalid metrics or dimensions'
METRICFLOW_RESULT_MISSING_MESSAGE: Final[str] = 'MetricFlow 未返回结果集'
QUERY_CONTEXT_REQUIRED_MESSAGE: Final[str] = 'query execution requires project and profiles'

PATH_SEPARATOR: Final[str] = "__"


def _literal(value: JsonValue | Decimal | date | datetime) -> str:
    """只接受可安全序列化的标量值，SQL 字符串按 SQL 标准转义。"""

    if isinstance(value, bool):
        return strings.TRUE if value else strings.FALSE
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, (str, date, datetime)):
        return "'" + str(value).replace("'", "''") + "'"
    raise ValueError(FILTER_VALUE_UNSUPPORTED_MESSAGE)


def _where_constraints(request: CompiledQuery) -> list[str]:
    constraints = []
    for item in request.filters:
        if item.operator == strings.IN:
            if not isinstance(item.value, list) or not 1 <= len(item.value) <= 100:
                raise ValueError(IN_FILTER_LIMIT_MESSAGE)
            literal = "(" + ", ".join(_literal(value) for value in item.value) + ")"
        else:
            literal = _literal(item.value)
        # 分组 token 可含完整路径，筛选须将前置角色放入 entity_path；原生解析保留时间粒度后缀。
        links = StructuredLinkableSpecName.from_name(item.field, custom_granularity_names=()).entity_link_names
        dimension = f"Dimension('{item.field}')"
        if len(links) > 1:
            local_name = item.field.split(PATH_SEPARATOR, len(links) - 1)[-1]
            dimension = f"Dimension('{local_name}', entity_path={list(links[:-1])!r})"
        constraints.append(f"{{{{ {dimension} }}}} {item.operator} {literal}")
    return constraints


def _group_by_parameter(path: ResolvedBoundPath) -> GroupByQueryParameter:
    if path.dimension_type == strings.TIME_DIMENSION_TYPE:
        return TimeDimensionParameter(name=path.token, grain=path.grain)
    return DimensionOrEntityParameter(name=path.token)


PRIVATE_LOG_NAMES: Final = ("metricflow", "dbt", "mysql", "sqlglot")


@contextmanager
def _private_query_logs() -> Iterator[None]:
    # 上游在 SQL client 之前记录原始查询计划。在处理器上只屏蔽当前线程的引擎记录。
    thread_id = get_ident()

    def permit(record: logging.LogRecord) -> bool:
        return record.thread != thread_id or not record.name.startswith(PRIVATE_LOG_NAMES)

    loggers = list(logging.Logger.manager.loggerDict.values())
    handlers = {handler for logger in [logging.getLogger(), *loggers] if isinstance(logger, logging.Logger)
                for handler in logger.handlers}
    for handler in handlers:
        handler.addFilter(permit)
    try:
        yield
    finally:
        for handler in handlers:
            handler.removeFilter(permit)


class MetricFlowClient:
    def __init__(self, manifest: bytes, *, project: Path | None = None, profiles: Path | None = None,
                 policy: DatasetPolicyContext | None = None, policy_catalog: dict[str, PolicyRelation] | None = None,
                 ) -> None:
        # 两项上下文来自同一请求；构建证据在待执行 SQL 的实际 adapter 上解释。
        self._policy = policy
        self._policy_catalog = policy_catalog
        self._dbt = DbtClient(manifest)
        self._project = project
        self._profiles = profiles

    @cached_property
    def _semantic_context(self) -> SemanticManifestLookup:
        # 维度发现和执行共享同一份原生上下文；模型定义只来自传入的构建快照。
        return SemanticManifestLookup(self._dbt.semantic_manifest())

    @cached_property
    def _adapter(self) -> BaseAdapter:
        if self._project is None or self._profiles is None:
            raise ValueError(QUERY_CONTEXT_REQUIRED_MESSAGE)
        # 只加载执行配置和 adapter，不调用读取磁盘 semantic_manifest 的 CLI 产物加载器。
        metadata = dbtProjectMetadata.load_from_paths(profiles_path=self._profiles, project_path=self._project)
        return get_adapter_by_type(metadata.profile.credentials.type)

    @cached_property
    def _sql_client(self) -> AdapterBackedSqlClient:
        adapter = self._adapter
        # StarRocks 复用 dbt adapter 执行查询；其他 adapter 保持上游 MetricFlow 客户端。
        if self._policy is not None and (self._policy.row_rules or self._policy.column_rules):
            if adapter.type() != STARROCKS_ADAPTER:
                raise unverifiable()
            return StarRocksSqlClient(adapter, policy=self._policy, catalog=self._policy_catalog)
        return (
            StarRocksSqlClient(adapter) if adapter.type() == STARROCKS_ADAPTER else AdapterBackedSqlClient(adapter)
        )

    @cached_property
    def _engine(self) -> MetricFlowEngine:
        return MetricFlowEngine(semantic_manifest_lookup=self._semantic_context, sql_client=self._sql_client)

    @cached_property
    def _dimension_engine(self) -> MetricFlowEngine:
        # 每个客户端只使用传入的构建快照，不写 semantic_manifest 或读取项目目录。
        return MetricFlowEngine(
            semantic_manifest_lookup=self._semantic_context,
            sql_client=PlanningSqlClient(self._dbt.adapter_type),
        )

    def available_dimensions(self, metrics: tuple[str, ...]) -> DimensionQueryResult:
        """读取所选指标的可用维度；仅目录校验错误转换为可公开的业务错误。"""
        with _private_query_logs() if self._policy is not None else nullcontext():
            engine = self._dimension_engine
            try:
                return available_dimensions(engine, metrics)
            except ValueError:
                pass
            raise InvalidDimensionsRequest(INVALID_METRICS_DIMENSIONS_MESSAGE)

    def query(self, request: CompiledQuery) -> DataQueryResult:
        if self._policy is None:
            return self._query(request)
        with _private_query_logs():
            try:
                return self._query(request)
            except ServiceError:
                raise
            except (InvalidDimensionsRequest, DimensionValueMappingError):
                failure = ServiceError(strings.INVALID_QUERY, "指标查询参数无效", 422)
            except Exception:
                failure = ServiceError(strings.COMMAND_FAILED, "指标查询执行失败", 503)
            # 规划异常可能带用户表达式或原 SQL，离开异常处理块后再交付安全错误。
            raise failure

    def _query(self, request: CompiledQuery) -> DataQueryResult:
        engine = self._engine
        mf_request = MetricFlowQueryRequest.create(
            metric_names=request.metrics,
            group_by_names=request.group_by if request.bound_group_by is None else None,
            bound_group_by=(None if request.bound_group_by is None else [
                _group_by_parameter(next(iter(binding.paths.values()))) if binding.name is None else
                BoundGroupByParameter(name=binding.name, bindings=tuple(
                    MetricGroupByBinding(metric_name=metric, parameter=_group_by_parameter(path))
                    for metric, path in binding.paths.items()
                ))
                for binding in request.bound_group_by
            ]),
            limit=request.limit + 1,
            time_constraint_start=request.start_time,
            time_constraint_end=request.end_time,
            where_constraints=_where_constraints(request),
            order_by_names=request.order_by,
            output_column_order_mode=(
                OutputColumnOrderMode.LEGACY_TYPE_GROUPED
                if request.bound_group_by is None else OutputColumnOrderMode.INPUT_ORDER
            ),
            query_type=(
                MetricFlowQueryType.DIMENSION_VALUES
                if request.mode is QueryMode.DIMENSION_VALUES else MetricFlowQueryType.METRIC
            ),
        )
        try:
            if request.mode is QueryMode.EXPLAIN:
                explained = engine.explain(mf_request)
                return DataQueryResult(sql=explained.sql_statement.sql)
            if self._policy is None:
                result = engine.query(mf_request)
            else:
                # 空策略沿用原 adapter，也会发出带 SQL 的 dbt 事件。初始化后在引擎串行槽内隔离回调。
                original_events = get_event_manager()
                ctx_set_event_manager(cast(IEventManager, EventManager()))
                try:
                    result = engine.query(mf_request)
                finally:
                    ctx_set_event_manager(original_events)
        except InformativeUserError as error:
            raise InvalidDimensionsRequest(INVALID_METRICS_DIMENSIONS_MESSAGE) from error
        if result.result_df is None:
            raise ValueError(METRICFLOW_RESULT_MISSING_MESSAGE)
        return serialize_rows(result.result_df, limit=request.limit)


METRIC_SELECTION_INVALID_MESSAGE: Final[str] = '指标不存在或为空'

ALLOWED_OPERATORS = frozenset({"=", "!=", ">", ">=", "<", "<=", strings.IN})
TIME_TYPE = strings.TIME_DIMENSION_TYPE
METRIC_TIME = strings.METRIC_TIME
PATH_SEPARATOR = "__"


def _verified_grains(engine: MetricFlowEngine, metrics: tuple[str, ...], base: str) -> dict[str, str]:
    # 对当前指标集合逐一 explain，不能把某个日期字段的能力套到其他 join 路径。
    tokens = {}
    for granularity in TimeGranularity:
        token = PATH_SEPARATOR.join((base, granularity.value))
        request = MetricFlowQueryRequest.create(metric_names=list(metrics), group_by_names=[token])
        try:
            engine.explain(request)
        except (InvalidQueryException, ValueError):
            continue
        tokens[granularity.value] = token
    return tokens


def available_dimensions(engine: MetricFlowEngine, metrics: tuple[str, ...]) -> DimensionQueryResult:
    """按 MetricFlow 原生语义返回多指标可组合维度与经 explain 核实的时间 token。"""

    available = {metric.name for metric in engine.list_metrics(include_dimensions=False)}
    if not metrics or not set(metrics) <= available:
        raise ValueError(METRIC_SELECTION_INVALID_MESSAGE)
    dimensions = [NativeDimension(
        token=dimension.dunder_name, name=dimension.name,
        semantic_model_name=(
            dimension.semantic_model_reference.semantic_model_name
            if dimension.semantic_model_reference is not None else None
        ),
        type=getattr(dimension.type, strings.VALUE_FIELD, str(dimension.type)),
    ) for dimension in engine.list_dimensions(metric_names=list(metrics))]
    verified = {METRIC_TIME: _verified_grains(engine, metrics, METRIC_TIME)}
    for dimension in dimensions:
        if dimension.type != TIME_TYPE:
            continue
        base = dimension.token
        prefix, _, suffix = base.rpartition(PATH_SEPARATOR)
        # 原生 metric_time 带默认粒度；字段自身名为 day 时不能误删字段名。
        if suffix != dimension.name and suffix in {grain.value for grain in TimeGranularity}:
            base = prefix
        if base not in verified:
            verified[base] = _verified_grains(engine, metrics, base)
        dimension.grain_tokens = verified[base]
    time_dimensions = [NativeTimeDimension(token=token, granularity=grain)
                       for grain, token in verified[METRIC_TIME].items()]
    return DimensionQueryResult(
        dimensions=dimensions,
        time_dimensions=time_dimensions, allowed_filters=sorted(ALLOWED_OPERATORS),
    )


