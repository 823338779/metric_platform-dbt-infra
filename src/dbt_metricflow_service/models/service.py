"""Service health, version and error response contracts."""

from typing import Literal
from uuid import UUID

from pydantic import Field

from .contracts import Contract


class ErrorView(Contract):
    code: str = Field(description="稳定错误码")
    message: str = Field(description="不含凭据或本地路径的诊断")
    retryable: bool = Field(default=False, description="能否以同请求重试")
    phase: str | None = Field(default=None, description="失败执行阶段")
    build_id: UUID | None = Field(default=None, description="已有构建身份")


class HealthView(Contract):
    status: Literal["ok", "ready"]


class VersionsView(Contract):
    service: str
    dbt_core: str = Field(alias="dbt-core")
    dbt_starrocks: str = Field(alias="dbt-starrocks")
    dbt_duckdb: str = Field(alias="dbt-duckdb")
    dbt_metricflow: str = Field(alias="dbt-metricflow")
    metricflow: str


class ErrorResponse(Contract):
    error: ErrorView
