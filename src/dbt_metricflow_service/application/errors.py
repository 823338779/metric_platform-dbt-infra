"""可由 HTTP 或管理命令解释的稳定用例错误。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pydantic import TypeAdapter

from .. import constants as strings
from ..models.contracts import Contract, JsonObject
from ..models.service import ErrorView

if TYPE_CHECKING:
    from ..storage.records import StoredBuild

_JSON_OBJECTS = TypeAdapter(list[JsonObject])


class ServiceError(Exception):
    """状态码是边界提示，不依赖任何 HTTP 框架。"""

    def __init__(
        self,
        code: str,
        message: str,
        status: int = 422,
        *,
        retryable: bool = False,
        phase: str | None = None,
        build_id: str | None = None,
    ) -> None:
        super().__init__(message)
        # 结构化错误仅包含可公开信息，不包裹驱动异常文本。
        self.status = status
        self.error = ErrorView(code=code, message=message, retryable=retryable, phase=phase, build_id=build_id)


def require_build_output(build: StoredBuild) -> str:
    """统一校验构建是否已成功且封存产物仍可用。"""
    if build.build_status != strings.SUCCEEDED:
        raise ServiceError(
            strings.CATALOG_NOT_READY, "complete catalog is not available", 409, build_id=build.build_id,
        )
    if not build.output_set_id:
        raise ServiceError(
            strings.ARTIFACT_UNAVAILABLE, "sealed build output has been retired", 410, build_id=build.build_id,
        )
    return build.output_set_id


def check_result_size(value: Contract | list[JsonObject], maximum: int, build_id: str) -> None:
    """按最终公开 JSON 约束查询、维度和血缘的响应大小。"""
    if isinstance(value, Contract):
        size = len(value.model_dump_json(by_alias=True).encode())
    else:
        size = len(_JSON_OBJECTS.dump_json(value, by_alias=True))
    if size > maximum:
        raise ServiceError(strings.RESULT_TOO_LARGE, "query response exceeds the size limit", 422, build_id=build_id)
