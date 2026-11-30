"""固定构建的物理列证据；仅封存通过仓库连接实际读取的关系。"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable, Iterable
from itertools import chain
from typing import Final

import mysql.connector
from pydantic import TypeAdapter
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError
from typing_extensions import TypedDict

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.models.configuration import ExecutionCredential
from dbt_metricflow_service.models.execution import ExecutionSnapshot
from dbt_metricflow_service.storage.artifacts import ArtifactFormatMismatch, ArtifactStore

POLICY_PATH: Final = "target/dbt_service_policy_columns.json"
POLICY_FORMAT: Final = "2"
DESCRIBE: Final = "DESCRIBE "
MODEL: Final = "model"
SOURCE: Final = "source"
SQL: Final = "sql"
NODES: Final = "nodes"
SOURCES: Final = "sources"
RESOURCE_TYPE: Final = "resource_type"
RELATION_NAME: Final = "relation_name"
SCHEMA: Final = "schema"
IDENTIFIER: Final = "identifier"
ALIAS: Final = "alias"
TABLE_PARTS: Final = frozenset({"this", "db", "catalog"})
LANGUAGE: Final = "language"
CONFIG: Final = "config"
MATERIALIZED: Final = "materialized"
RELATION_TYPES: Final = frozenset({MODEL, SOURCE, "snapshot", "seed"})
PUBLISHED_MODELS: Final = frozenset({"table", "view", "incremental", "materialized_view"})
EMPTY_CATALOG: Final = b"{}"

Relation = tuple[str, str, str]
Inventory = Callable[[Relation], Iterable[tuple[str, str]]]


class PolicyRelation(TypedDict):
    # 固定目标的 catalog、schema 和实际表/视图名称，均保留原始大小写。
    catalog: str
    schema: str
    identifier: str
    # DESCRIBE 返回的所有物理列名及其仓库类型。
    columns: dict[str, str]


CATALOG_ADAPTER = TypeAdapter(dict[str, PolicyRelation])


class PolicyCatalog:
    @staticmethod
    def for_build(manifest: bytes, inventory: Inventory, execution_target: ExecutionSnapshot) -> bytes:
        # 从 dbt 最终渲染的物理关系取名，同时核对所属 schema 与别名。
        if execution_target.connection.type != strings.STARROCKS_ADAPTER:
            return EMPTY_CATALOG
        payload = json.loads(manifest)
        candidates: dict[str, tuple[Relation, bool]] = {}
        for node_id, node in chain(payload.get(NODES, {}).items(), payload.get(SOURCES, {}).items()):
            resource_type = node.get(RESOURCE_TYPE)
            if resource_type not in RELATION_TYPES or not node.get(RELATION_NAME) or not node.get(SCHEMA):
                continue
            try:
                table = parse_one(node[RELATION_NAME], into=exp.Table, read=strings.STARROCKS_ADAPTER)
            except SqlglotError:
                continue
            identifier = node.get(IDENTIFIER if resource_type == SOURCE else ALIAS)
            if (not isinstance(table, exp.Table) or table.args.keys() - TABLE_PARTS
                    or table.db != node[SCHEMA] or table.name != identifier
                    or any(not isinstance(part, exp.Identifier) for part in table.parts)):
                continue
            relation = (table.catalog or execution_target.catalog, table.db, table.name)
            published = (resource_type != MODEL or
                         (node.get(LANGUAGE) == SQL and node.get(CONFIG, {}).get(MATERIALIZED) in PUBLISHED_MODELS))
            candidates[node_id] = (relation, published)

        # 两个节点竞争同一关系时两者均不可作为证据；列名大小写冲突也保守处理。
        occurrences = Counter(tuple(part.casefold() for part in rel) for rel, _ in candidates.values())
        result: dict[str, PolicyRelation] = {}
        for node_id, (relation, published) in candidates.items():
            if not published or occurrences[tuple(part.casefold() for part in relation)] != 1:
                continue
            rows = list(inventory(relation))
            if (not rows or any(not isinstance(value, str) or not value.strip() for row in rows for value in row)
                    or len({name.casefold() for name, _ in rows}) != len(rows)):
                continue
            catalog, schema, identifier = relation
            result[node_id] = PolicyRelation(catalog=catalog, schema=schema, identifier=identifier, columns=dict(rows))
        return json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode(strings.UTF8)


def capture_policy_catalog(
    manifest: bytes, target: ExecutionSnapshot, credential: ExecutionCredential | None,
) -> bytes:
    # 使用与构建相同的受信实例和账号开启独立连接；不调用工程可覆盖的 dbt 宏。
    if target.connection.type != strings.STARROCKS_ADAPTER or credential is None:
        return EMPTY_CATALOG
    try:
        with mysql.connector.connect(
            host=target.connection.host, port=target.connection.port,
            user=credential.user, password=credential.password,
            connection_timeout=5, read_timeout=10,
        ) as connection, connection.cursor() as cursor:
            def read(relation: Relation) -> list[tuple[str, str]]:
                # 仅拼接逐段由方言生成器引用的标识符；物理清单不可见时留空。
                quoted = [exp.to_identifier(part, quoted=True).sql(dialect=strings.STARROCKS_ADAPTER)
                          for part in relation]
                try:
                    cursor.execute(DESCRIBE + ".".join(quoted))
                    return [(row[0], row[1]) for row in cursor.fetchall()]
                except mysql.connector.Error:
                    return []

            return PolicyCatalog.for_build(manifest, read, target)
    except mysql.connector.Error:
        return EMPTY_CATALOG


def read_policy_catalog(artifacts: ArtifactStore, output_set_id: str) -> dict[str, PolicyRelation]:
    # 版本位于集合数据库记录中；旧工程即使携带同名文件，也不能提供服务端证据。
    try:
        content = artifacts.read_file(output_set_id, POLICY_PATH, required_format=POLICY_FORMAT)
    except ArtifactFormatMismatch:
        return {}
    return CATALOG_ADAPTER.validate_json(content, strict=True)
