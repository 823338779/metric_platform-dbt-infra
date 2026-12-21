"""直接读取固定构建的 Manifest，不重建资源模型或推导依赖。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Final
from uuid import UUID

from dbt_common.exceptions import DbtInternalError

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.engines.dbt import BUSINESS_RESOURCE_TYPES, DbtClient
from dbt_metricflow_service.models.catalog import ResourceSourceView, ResourceSummary, ResourceView
from dbt_metricflow_service.models.contracts import JsonObject, Page
from dbt_metricflow_service.platform.manifest_capture import ManifestCapture
from dbt_metricflow_service.platform.policy_catalog import read_policy_catalog
from dbt_metricflow_service.storage.artifacts import ArtifactStore
from dbt_metricflow_service.storage.builds import BuildStore
from dbt_metricflow_service.storage.paging import page, write_cursor
from dbt_metricflow_service.storage.records import StoredBuild

from .catalog_index import CatalogIndexCache
from .errors import ServiceError, check_result_size, require_build_output

RESOURCE_BUILD_CONFLICT_MESSAGE: Final = "resource does not belong to this build"
UNAVAILABLE_SOURCE_MESSAGE: Final = "sealed source is unavailable"
UNREADABLE_CATALOG_MESSAGE: Final = "sealed manifest cannot be read"


class CatalogService:
    def __init__(
        self, builds: BuildStore, artifacts: ArtifactStore,
        execute_lineage: Callable[[StoredBuild, str, bytes], list[JsonObject]], max_result_bytes: int,
    ) -> None:
        self.builds = builds
        self.artifacts = artifacts
        self.execute_lineage = execute_lineage
        self.max_result_bytes = max_result_bytes
        self._indexes = CatalogIndexCache()

    def lineage(self, build_id: UUID | str, selector: str) -> list[JsonObject]:
        build, manifest = self.read(build_id)
        result = self.execute_lineage(build, selector, manifest)
        check_result_size(result, self.max_result_bytes, build.build_id)
        return result

    def read(self, build_id: UUID | str) -> tuple[StoredBuild, bytes]:
        build = self._build(build_id)
        return build, self.read_build(build)

    def _build(self, build_id: UUID | str) -> StoredBuild:
        build = self.builds.get(str(build_id))
        if not build:
            raise ServiceError(strings.BUILD_NOT_FOUND, "build does not exist", 404)
        return build

    def read_build(self, build: StoredBuild) -> bytes:
        """存储层负责解压和摘要校验，JSON 字段与封存内容保持一致。"""
        try:
            # 输出集合包含本次 dbt build 的 Manifest，先检查构建已成功并取得 output_set_id。
            manifest = ManifestCapture.read(self.artifacts, require_build_output(build))
        except (ValueError, KeyError) as error:
            raise ServiceError(strings.ARTIFACT_UNAVAILABLE, UNREADABLE_CATALOG_MESSAGE, 503) from error
        return manifest

    def list(self, build_id: UUID | str) -> list[JsonObject]:
        # 复用 dbt 原生 ls，以封存 Manifest 为上下文列出白名单内的业务资源。
        return self.lineage(build_id, "*")

    def search(self, build_id: UUID, keyword: str | None, resource_id: str | None, resource_type: str | None,
               cursor: str | None, limit: int) -> Page[ResourceSummary]:
        term = (keyword or "").strip().casefold()
        if (keyword is None) == (resource_id is None) or (keyword is not None and not term):
            raise ServiceError(strings.INVALID_REQUEST, "provide a keyword or an exact resource ID")
        if resource_type is not None and resource_type not in BUSINESS_RESOURCE_TYPES:
            raise ServiceError(strings.INVALID_REQUEST, "unsupported resource type")
        # 热缓存也必须读取当前构建状态，回收后的构建不能通过旧缓存访问。
        build = self._build(build_id)
        output = require_build_output(build)
        try:
            index = self._indexes.get((str(build_id), output), lambda: self.read_build(build))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise ServiceError(strings.ARTIFACT_UNAVAILABLE, UNREADABLE_CATALOG_MESSAGE, 503) from error
        if resource_id is not None:
            exact = index.find(resource_id, resource_type)
            if exact is None:
                raise ServiceError(strings.RESOURCE_NOT_FOUND, RESOURCE_BUILD_CONFLICT_MESSAGE, 404)
            matches = [exact]
        else:
            matches = index.match(term, resource_type)
        scope = [str(build_id), term, resource_type, resource_id]
        try:
            selected, following = page(matches, scope=scope, cursor=cursor, limit=limit,
                                       identity=lambda item: item.resource_id)
        except ValueError as error:
            raise ServiceError(strings.INVALID_CURSOR, "invalid cursor") from error
        while True:
            result = Page[ResourceSummary](items=selected, next_cursor=following)
            try:
                check_result_size(result, self.max_result_bytes, str(build_id))
                return result
            except ServiceError:
                if len(selected) <= 1:
                    raise
                selected.pop()
                following = write_cursor(scope, selected[-1].resource_id)

    def resource(self, build_id: UUID | str, resource_id: str) -> ResourceView:
        # 用同一条构建记录定位两份快照，确保节点和源码对应同一次构建。
        build, manifest = self.read(build_id)
        # 从 EXECUTION 中的 Manifest 还原 dbt 资源图，无需访问临时工程目录。
        client = DbtClient(manifest)
        try:
            # resource 返回 dbt 解析后的节点，模型的 raw_code 可能已去除文件首尾空白。
            resource = client.resource(resource_id)
            # 用节点的 original_file_path 定位原文件。多个资源可以指向同一个 YAML 文件。
            path = client.source_path(resource_id)
        except DbtInternalError as error:
            raise ServiceError(strings.RESOURCE_NOT_FOUND, RESOURCE_BUILD_CONFLICT_MESSAGE, 404) from error
        except Exception as error:
            raise ServiceError(strings.ARTIFACT_UNAVAILABLE, UNREADABLE_CATALOG_MESSAGE, 503) from error

        # 没有源码路径或输入快照时，仍返回资源节点，source 保持为空。
        source = None
        if path and build.input_set_id:
            try:
                # 从 SOURCE 读取整个文件，保留 Git 中的注释、模板和换行，即使远端分支变化也不受影响。
                content = self.artifacts.read_file(build.input_set_id, path).decode("utf-8")
            except (ValueError, KeyError) as error:
                # 已有快照却读不到文件时报告错误，用 raw_code 回填会掩盖文件缺失或损坏。
                raise ServiceError(strings.SOURCE_UNAVAILABLE, UNAVAILABLE_SOURCE_MESSAGE, 503) from error
            # source.path 和 source.content 分别返回工程相对路径和完整的 UTF-8 文本。
            source = ResourceSourceView(path=path, content=content)
        # 物理字段权限只接受同一已封存集合的服务端清单，不使用节点声明的列定义。
        try:
            relation = read_policy_catalog(self.artifacts, require_build_output(build)).get(resource_id)
        except (ValueError, KeyError) as error:
            raise ServiceError(strings.ARTIFACT_UNAVAILABLE, UNREADABLE_CATALOG_MESSAGE, 503) from error
        return ResourceView(build_id=build_id, resource_id=resource_id, resource=resource, source=source,
                            policy_columns=relation["columns"] if relation else None)
