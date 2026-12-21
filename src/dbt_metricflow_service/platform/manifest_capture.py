"""dbt Manifest 的捕获、持久化与原文字节传递。"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Final

from dbt.artifacts.resources.v1.config import list_str
from dbt_common.utils.encoding import JSONEncoder

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.models.native import load_dbt_project
from dbt_metricflow_service.platform.policy_catalog import POLICY_FORMAT, POLICY_PATH
from dbt_metricflow_service.storage.records import ArtifactMetadata

if TYPE_CHECKING:
    from dbt.contracts.graph.manifest import Manifest

    from dbt_metricflow_service.storage.artifacts import ArtifactStore

MANIFEST_UNAVAILABLE: Final[str] = "dbt manifest is unavailable"
MANIFEST_TOO_LARGE: Final[str] = "manifest exceeds artifact file size limit"
ARTIFACT_CONTEXT: Final[str] = "artifact"
RUNTIME_PATH_FIELDS: Final = ("root_path", "compiled_path", "build_path")
SPARSE_EDGE_MAPS: Final = "_dbt_service_sparse_edge_maps"
# WritableManifest v12 的这些顶层字段是映射；即使为空，部分字段仍是 SDK 构造函数的必填参数。
MANIFEST_MAPS: Final = (
    "nodes", "sources", "macros", "docs", "exposures", "metrics", "groups", "selectors", "disabled",
    "parent_map", "child_map", "group_map", "saved_queries", "semantic_models", "unit_tests", "functions",
)


def _omit_empty_defaults(native: object, data: object) -> None:
    """只省略 dbt 能按默认值还原的字段。字典条目和列表元素是业务数据，保留其键与位置。"""
    if isinstance(data, dict) and is_dataclass(native):
        for field in fields(native):
            key = field.metadata.get("alias", field.name)
            if key not in data:
                continue
            value = data[key]
            if isinstance(value, (list, dict)):
                member = getattr(native, field.name)
                _omit_empty_defaults(member, value)
                # 先精简子项，再判断当前字段能否整个省略。保留能区分显式空值的字段。
                if ((value == {} and field.default_factory in (dict, type(member)))
                        or (value == [] and field.default_factory in (list, list_str))):
                    del data[key]
            elif value is None and field.default is None:
                del data[key]
    elif isinstance(data, dict) and isinstance(native, Mapping):
        for key, item in native.items():
            value = data.get(key)
            if isinstance(value, (dict, list)):
                _omit_empty_defaults(item, value)
    elif isinstance(data, list) and isinstance(native, (list, tuple)):
        for item, value in zip(native, data, strict=False):
            _omit_empty_defaults(item, value)


class ManifestCapture:
    def __init__(self, max_file_bytes: int) -> None:
        self.max_file_bytes = max_file_bytes
        self._content: bytes | None = None
        self._manifest: Manifest | None = None

    def __call__(self, manifest: Manifest) -> None:
        # 每次命令使用独立实例；失败的捕获不保留旧快照。
        self._content, self._manifest = None, None
        # 把 result.manifest 转成 dbt 的可序列化结构，保留模型节点的源码路径和代码字段。
        writable = manifest.writable_manifest()
        # 按 dbt 产物格式导出字典，先保留显式空值，再根据字段默认值精简。
        payload = writable.to_dict(
            omit_none=False, context={ARTIFACT_CONTEXT: True},
        )
        # 仅清理产物节点的运行路径，不递归删除 meta/config 中用户定义的同名字段。
        resources = chain(
            payload["nodes"].values(), payload["functions"].values(),
            chain.from_iterable((payload.get("disabled") or {}).values()),
        )
        # 只在序列化副本中移除临时路径，保留 original_file_path 供资源详情定位原文。
        for resource in resources:
            for field in RUNTIME_PATH_FIELDS:
                resource.pop(field, None)
        # 省略可以按默认值恢复的空字段，保留 meta 等用户字典中的键和列表元素。
        _omit_empty_defaults(writable, payload)
        # dbt 从资源 ID 和组名生成这三张索引，空列表的键可在读取时精确补回。
        for key in ("parent_map", "child_map", "group_map"):
            edges = payload.get(key)
            if edges:
                populated = {name: links for name, links in edges.items() if links}
                if len(populated) != len(edges):
                    payload[key] = populated
                    # 记录稀疏存储标记，DbtClient 读取时据此补回无关联资源的空列表。
                    payload[SPARSE_EDGE_MAPS] = True
        # 子项全部省略后，继续省略已变空的顶层映射。
        for key in MANIFEST_MAPS:
            if payload.get(key) == {}:
                del payload[key]
        # 将精简后的 Manifest 编码成 UTF-8 字节，大小限制按压缩前的内容计算。
        content = json.dumps(payload, cls=JSONEncoder, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(content) > self.max_file_bytes:
            raise ValueError(MANIFEST_TOO_LARGE)
        # 分别保留 SDK 对象和待入库的 JSON 字节，后续字段采集和持久化共用同一份内容。
        self._manifest = manifest
        self._content = content

    @property
    def manifest(self) -> Manifest:
        if self._manifest is None:
            raise ValueError(MANIFEST_UNAVAILABLE)
        return self._manifest

    @property
    def content(self) -> bytes:
        if self._content is None:
            raise ValueError(MANIFEST_UNAVAILABLE)
        return self._content

    def persist(
        self, artifacts: ArtifactStore, project_id: str, project: Path, *,
        producer_attempt_id: str | None = None, metadata: ArtifactMetadata | None = None,
        policy_catalog: bytes | None = None,
    ) -> str:
        """将内存快照和工程作为同一产物集合保存，不读取磁盘 Manifest。"""
        # 取出本次调用生成的 Manifest 字节，避免使用工程目录里残留的旧版本。
        content = self.content
        # 根据执行副本的 dbt_project.yml 计算集合内的相对路径。
        config = load_dbt_project(project)
        target = config.target_path or strings.TARGET_DIRECTORY
        path = f"{target}/manifest.json"
        # 以相对路径传入内存文件，ArtifactStore.capture 遇到同名磁盘文件时优先使用这里的字节。
        memory_files = {path: content}
        # 将服务端采集的物理字段清单与 Manifest 放在同一个输出集合。
        if policy_catalog is not None:
            memory_files[POLICY_PATH] = policy_catalog
            # 记录字段清单的格式版本，读取时用它区分服务端采集的清单和普通工程文件。
            metadata = (metadata or ArtifactMetadata()).model_copy(update={"format_version": POLICY_FORMAT})
        # project 提供磁盘上的模型等工程文件，memory_files 补入本次构建的内存产物。
        return artifacts.capture(
            project_id, project, producer_attempt_id=producer_attempt_id, kind=strings.EXECUTION,
            metadata=metadata, memory_files=memory_files,
        )

    @staticmethod
    def read(artifacts: ArtifactStore, set_id: str) -> bytes:
        """仅传递已解压并校验完整性的原文，不解析 Manifest 内容。"""
        # 使用构建的 output_set_id 定位封存的 target/manifest.json，解压和完整性校验由存储层完成。
        return artifacts.read_file(set_id, strings.MANIFEST_PATH)
