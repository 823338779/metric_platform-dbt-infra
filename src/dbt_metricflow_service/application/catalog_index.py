"""从封存 Manifest 派生目录索引并按构建复用。"""

import json
from collections import Counter, OrderedDict, defaultdict
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Lock
from typing import Final

from dbt_metricflow_service.engines.dbt import BUSINESS_RESOURCE_TYPES
from dbt_metricflow_service.models.catalog import ResourceSummary

_SECTIONS: Final = ("nodes", "sources", "metrics", "semantic_models", "saved_queries", "exposures")
_METRIC: Final = "metric"
_ENTRY_LIMIT: Final = 8
_WEIGHT_LIMIT: Final = 32 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class _Entry:
    summary: ResourceSummary
    search_fields: tuple[str, ...]


class CatalogIndex:
    def __init__(self, entries: dict[str, _Entry]) -> None:
        self._entries = entries
        self._by_type: dict[str, list[_Entry]] = defaultdict(list)
        self._metric_names: Counter[str] = Counter()
        for entry in entries.values():
            summary = entry.summary
            self._by_type[summary.resource_type].append(entry)
            if summary.resource_type == _METRIC:
                self._metric_names[summary.name] += 1

    @classmethod
    def from_manifest(cls, content: bytes) -> "CatalogIndex":
        # 只保留搜索字段，原生节点和源码继续使用各自的读取入口。
        manifest = json.loads(content)
        entries = {}
        for section in _SECTIONS:
            for uid, node in manifest.get(section, {}).items():
                kind = node["resource_type"]
                if kind not in BUSINESS_RESOURCE_TYPES:
                    continue
                name, label, description = node["name"], node.get("label"), node.get("description") or ""
                summary = ResourceSummary(resource_id=uid, name=name, resource_type=kind,
                                          label=label, description=description)
                fields = tuple(field.casefold() for field in (uid, name, label or "", description))
                entries[uid] = _Entry(summary, fields)
        return cls(entries)

    def find(self, resource_id: str, resource_type: str | None) -> ResourceSummary | None:
        entry = self._entries.get(resource_id)
        if entry is None or resource_type and entry.summary.resource_type != resource_type:
            return None
        summary = entry.summary.model_copy()
        if summary.resource_type == _METRIC:
            summary.query_name_unique = self._metric_names[summary.name] == 1
        return summary

    def match(self, term: str, resource_type: str | None) -> list[ResourceSummary]:
        entries = self._by_type.get(resource_type, ()) if resource_type else self._entries.values()
        return [entry.summary.model_copy() for entry in entries if any(term in field for field in entry.search_fields)]


class CatalogIndexCache:
    def __init__(self, *, max_entries: int = _ENTRY_LIMIT, max_weight: int = _WEIGHT_LIMIT) -> None:
        self._max_entries, self._max_weight = max_entries, max_weight
        self._entries: OrderedDict[tuple[str, str], tuple[CatalogIndex, int]] = OrderedDict()
        self._loading: dict[tuple[str, str], Future[CatalogIndex]] = {}
        self._weight = 0
        self._lock = Lock()

    def get(self, key: tuple[str, str], load: Callable[[], bytes]) -> CatalogIndex:
        # 同键只读一次产物，网络和数据库 I/O 不占用缓存锁。
        with self._lock:
            cached = self._entries.get(key)
            if cached is not None:
                self._entries.move_to_end(key)
                return cached[0]
            pending = self._loading.get(key)
            if pending is None:
                future: Future[CatalogIndex] = Future()
                self._loading[key] = future
        if pending is not None:
            return pending.result()

        try:
            content = load()
            index, weight = CatalogIndex.from_manifest(content), len(content)
            with self._lock:
                if weight <= self._max_weight and self._max_entries > 0:
                    self._entries[key] = index, weight
                    self._weight += weight
                    while len(self._entries) > self._max_entries or self._weight > self._max_weight:
                        _, (_, removed) = self._entries.popitem(last=False)
                        self._weight -= removed
                future.set_result(index)
                del self._loading[key]
            return index
        except BaseException as error:
            with self._lock:
                future.set_exception(error)
                del self._loading[key]
            raise
