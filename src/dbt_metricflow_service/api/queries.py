"""实时维度与同步查询 HTTP 边界；结果仅在本次响应中返回。"""

from __future__ import annotations

from hmac import compare_digest
from uuid import UUID

from fastapi import APIRouter, Header

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.application.queries import QueryService

from ..application.errors import ServiceError
from ..models.queries import (
    AvailableDimensionsRequest,
    AvailableDimensionsView,
    MetricQueryEnvelope,
    OtherQuery,
    QueryResult,
    SqlQueryRequest,
    TabularResult,
)

BEARER_PREFIX = "Bearer "
CREDENTIAL_REQUIRED = "CREDENTIAL_REQUIRED"


def router(service: QueryService, service_token: str | None) -> APIRouter:
    routes = APIRouter(prefix=strings.ROUTE_QUERY)

    def require_credential(authorization: str | None) -> None:
        expected = BEARER_PREFIX + (service_token or "")
        if not service_token or not compare_digest((authorization or "").encode(), expected.encode()):
            raise ServiceError(CREDENTIAL_REQUIRED, "service credential required", 401)

    @routes.post("/sql", response_model=TabularResult, summary="执行受数据集权限约束的 StarRocks 查询")
    def submit_sql(
        request: SqlQueryRequest, build_id: UUID, authorization: str | None = Header(default=None),
    ) -> TabularResult:
        require_credential(authorization)
        return service.submit_sql(build_id, request)

    @routes.post(strings.ROUTE_AVAILABLE_DIMENSIONS, response_model=AvailableDimensionsView,
                 summary="发现指标组合的可用维度")
    def available_dimensions(
        request: AvailableDimensionsRequest, build_id: UUID,
    ) -> AvailableDimensionsView:
        """在 URL 中指定 `build_id`，在请求体的 `metrics` 中传入指标名称列表。
        返回该组合可用的维度、时间粒度及过滤运算符。后续查询使用相同构建和指标组合的 `optionId` 指定维度。
        """
        return service.available_dimensions(build_id, request)

    @routes.post("", response_model=QueryResult, summary="执行指标查询、生成 SQL 或预览数据")
    def submit(
        request: MetricQueryEnvelope | OtherQuery, build_id: UUID, authorization: str | None = Header(default=None),
    ) -> QueryResult:
        """在 URL 中指定 `build_id`，按请求体的 `mode` 同步返回本次结果。

        - `QUERY` 要求平台 Bearer 凭据，body 为 {query, policy}，包含与 URL 匹配的构建权限。
        - `EXPLAIN` 根据同样的指标查询条件生成 SQL，供检查查询逻辑。
        - `PREVIEW` 用 dbt `selector` 选中一个非 seed 节点，返回样例行。
        - `DIMENSION_VALUES` 按指标和 `dimensionOptionId` 查询该维度的取值。

        表格结果包含 `columns`、`rows` 和截断标志 `resultTruncated`。指标查询的时间范围按构建业务时区解释。
        """
        # 策略只能由持有服务凭据的平台提供，并且必须对应 URL 指定的构建。
        if isinstance(request, MetricQueryEnvelope):
            require_credential(authorization)
            if request.policy.build_id != build_id:
                raise ServiceError(strings.INVALID_REQUEST, "policy build mismatch", 422)
            return service.submit(build_id, request.query, request.policy)
        return service.submit(build_id, request)

    return routes
