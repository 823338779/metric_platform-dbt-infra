"""在 StarRocks 方言中验证业务列来源，并为每次底表读取生成参数化的受控关系。"""
from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Final

from sqlglot import Dialect, ErrorLevel, exp, parse
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlglot.tokens import TokenType

from .. import constants as strings
from ..application.errors import ServiceError
from ..models.queries import DatasetPolicyContext, RowRule
from ..platform.policy_catalog import PolicyRelation

DIALECT: Final = strings.STARROCKS_ADAPTER
UNVERIFIABLE: Final = "DATASET_POLICY_UNVERIFIABLE"
DENIED: Final = "COLUMN_ACCESS_DENIED"
PARAMETER_PREFIX: Final = "dbt_policy_param_"
COUNT_COLUMN: Final = "__dbt_policy_count"
INTEGER_BITS: Final = {"TINYINT": 8, "SMALLINT": 16, "INT": 32, "INTEGER": 32, "BIGINT": 64, "LARGEINT": 128}
TEXT_TYPE: Final = re.compile(r"(?:STRING|(?:VAR)?CHAR(?:\(\d+\))?)")
TYPE_ALIASES: Final = {"integer": "int", "string": "varchar"}
ASSERT_TYPE: Final = "ASSERT_TRUE"
METADATA_SCHEMA: Final = "information_schema"
METADATA_TABLE: Final = "columns"
TABLE_SCHEMA: Final = "table_schema"
TABLE_NAME: Final = "table_name"
COLUMN_NAME: Final = "column_name"
DATA_TYPE: Final = "data_type"
# 只接受指标规划使用的标量、聚合、窗口与关系节点。新方言形状须先验证再接入。
SAFE_NODES: Final = frozenset("""
select union from table tablealias identifier column alias subquery cte with join where group having order ordered
window windowspec rownumber rank denserank lag lead firstvalue lastvalue limit offset distinct star literal
boolean null paren and or not eq neq gt gte lt lte is in between like nullsafeeq nullsafeneq
sum count avg min max stddev variance abs round floor ceil coalesce nullif case if neg add sub mul div mod
cast datatype datatypeparam date timestamptrunc datetrunc interval var extract currentdate
""".split())
# 特殊参数可改变数据源、产生隐式列引用或改变连接语义，须在遍历列之前排除。
STRUCTURAL_ARGS: Final = {
    exp.Select: set("expressions distinct from_ joins where group having order limit offset with_".split()),
    exp.Table: set("this db catalog alias".split()),
    exp.Join: set("this on side kind".split()),
    exp.TableAlias: {"this"},
    exp.Subquery: {"this", "alias"},
    exp.CTE: {"this", "alias"},
    exp.With: {"expressions"},
    exp.Union: set("this expression distinct with_ order limit offset".split()),
    exp.Star: set(),
    exp.Column: {"this", "table"},
}
JOIN_KINDS: Final = {"", "INNER", "CROSS", "OUTER"}
JOIN_SIDES: Final = {"", "LEFT", "RIGHT", "FULL"}
TIME_UNITS: Final = set("SECOND MINUTE HOUR DAY WEEK MONTH QUARTER YEAR".split())


def unverifiable() -> ServiceError:
    return ServiceError(UNVERIFIABLE, "无法验证本次查询的数据集权限", 422)


@dataclass(frozen=True)
class PhysicalRead:
    # 原业务 AST 的底表实例；自连接有多个独立实例。
    table: exp.Table
    # 固定构建模型 ID。
    node_id: str
    # 当前关系封存的完整字段清单和三段名。
    relation: PolicyRelation
    # 当前账号允许向业务表达式公开的物理列。
    allowed: tuple[str, ...]


@dataclass(frozen=True)
class CheckedQuery:
    # 保留业务 SQL 的别名、分组、连接和投影。
    tree: exp.Expression
    # 每个需要替换的物理读取的位置。
    reads: tuple[PhysicalRead, ...]


@dataclass(frozen=True)
class SecuredQuery:
    # 只包含问号形式的策略参数，可提交给预编译接口。
    sql: str
    # 按最终 SQL 问号顺序传给驱动，不写入语句文本。
    parameters: tuple[str, ...]


def _validate_shape(tree: exp.Expression) -> None:
    # AST 白名单与结构敏感的参数白名单共同限制为只读 SELECT / UNION。
    if not isinstance(tree, (exp.Select, exp.Union)):
        raise unverifiable()
    for node in tree.walk():
        if node.key not in SAFE_NODES:
            raise unverifiable()
        allowed = STRUCTURAL_ARGS.get(type(node))
        if allowed is not None and any(v and k not in allowed for k, v in node.args.items()):
            raise unverifiable()
        if isinstance(node, exp.Table) and not all(isinstance(part, exp.Identifier) for part in node.parts):
            raise unverifiable()
        if isinstance(node, exp.Join) and (node.kind not in JOIN_KINDS or node.side not in JOIN_SIDES):
            raise unverifiable()
        if isinstance(node, exp.Var) and (not isinstance(node.parent, (exp.TimestampTrunc, exp.DateTrunc,
                                                                       exp.Extract, exp.Interval))
                                         or node.name.upper() not in TIME_UNITS):
            raise unverifiable()


def _check_rule(rule: RowRule, columns: dict[str, str]) -> None:
    # 字段匹配采用精确物理名；检查整型边界，避免数据库隐式转换。
    dtype = rule.column_type.upper().strip()
    if rule.operator != strings.IN or columns[rule.column_name].upper().strip() != dtype:
        raise unverifiable()
    if dtype in INTEGER_BITS:
        bound = 2 ** (INTEGER_BITS[dtype] - 1)
        if any(type(v) is not int or not -bound <= v < bound for v in rule.values):
            raise unverifiable()
    elif not TEXT_TYPE.fullmatch(dtype) or any(not isinstance(v, str) for v in rule.values):
        raise unverifiable()


def _business_columns(scope: Scope, sources: dict[str, dict[str, bool]]) -> tuple[str, ...]:
    # 每个源均已在下层验证。检查本作用域的所有列，包括被 ORDER/HAVING 解释成别名的字段。
    selected = scope.expression.selects
    aliases = {projection.alias.casefold() for projection in selected if projection.alias}
    outputs: list[str] = []
    for node in scope.walk():
        if isinstance(node, exp.Star):
            if isinstance(node.parent, exp.Count) and node.parent.this is node:
                continue
            projection = node.parent if isinstance(node.parent, exp.Column) else node
            if not any(projection is p for p in selected):
                raise unverifiable()
            target = [sources[projection.table.casefold()]] if isinstance(projection, exp.Column) else sources.values()
            if not target:
                raise unverifiable()
            if any(not permitted for source in target for permitted in source.values()):
                raise ServiceError(DENIED, "业务查询引用了未获许可的字段", 403)
        if not isinstance(node, exp.Column) or node.is_star:
            continue
        name = node.name.casefold()
        candidates = ([sources[node.table.casefold()]] if node.table else list(sources.values()))
        matches = [source[name] for source in candidates if name in source]
        if matches == [False]:
            raise ServiceError(DENIED, "业务查询引用了未获许可的字段", 403)
        if matches == [True]:
            continue
        clause = node.find_ancestor(exp.Order, exp.Group, exp.Having)
        if (not matches and not node.table and name in aliases and clause is not None
                and clause.parent is scope.expression):
            continue
        raise unverifiable()

    # 将输出名传给父查询；星号顺序沿用每个来源的封存列顺序。
    for projection in selected:
        if projection.is_star:
            target = [sources[projection.table.casefold()]] if isinstance(projection, exp.Column) else sources.values()
            outputs.extend(name for source in target for name in source)
        else:
            outputs.append(projection.output_name.casefold())
    return tuple(outputs)


def analyze_business_sql(sql: str, catalog: dict[str, PolicyRelation], policy: DatasetPolicyContext, *,
                         default_catalog: str | None = None, default_schema: str | None = None,
                         allowed_node_ids: set[str] | None = None) -> CheckedQuery:
    try:
        # 所有策略目标必须能在该构建唯一定位；缺证据不按空规则解释。
        reverse = {(r["catalog"], r["schema"], r["identifier"]): node_id for node_id, r in catalog.items()}
        if len({tuple(p.casefold() for p in k) for k in reverse}) != len(catalog):
            raise unverifiable()
        for rule in policy.row_rules:
            _check_rule(rule, catalog[rule.node_id]["columns"])
        denied = {rule.node_id: set(rule.columns) for rule in policy.column_rules}
        if any(not names <= catalog[node]["columns"].keys() for node, names in denied.items()):
            raise unverifiable()
        tree, = parse(sql, read=DIALECT, error_level=ErrorLevel.RAISE)
        _validate_shape(tree)
        outputs: dict[Scope, tuple[str, ...]] = {}
        reads: list[PhysicalRead] = []
        seen: set[int] = set()
        for scope in traverse_scope(tree):
            # 优先按 SQL 作用域区分 CTE 和物理表；不凭同名关系推测缺失的 schema。
            sources: dict[str, dict[str, bool]] = {}
            for alias, (reference, source) in scope.selected_sources.items():
                key = alias.casefold()
                if key in sources:
                    raise unverifiable()
                if isinstance(reference, exp.Table):
                    seen.add(id(reference))
                if isinstance(source, Scope):
                    names = outputs[source]
                    if len(set(names)) != len(names) or not all(names):
                        raise unverifiable()
                    sources[key] = dict.fromkeys(names, True)
                    continue
                if not isinstance(source, exp.Table):
                    raise unverifiable()
                if not source.db and source.name.casefold() in {c.casefold() for c in scope.cte_sources}:
                    raise unverifiable()
                relation_key = (source.catalog or default_catalog, source.db or default_schema, source.name)
                node_id = reverse[relation_key]
                if allowed_node_ids is not None and node_id not in allowed_node_ids:
                    raise ServiceError("DATASET_ACCESS_DENIED", "业务查询引用了未获许可的数据集", 403)
                relation = catalog[node_id]
                fields = relation["columns"]
                if not fields or len({n.casefold() for n in fields}) != len(fields):
                    raise unverifiable()
                permitted = tuple(n for n in fields if n not in denied.get(node_id, ()))
                sources[key] = {n.casefold(): n in permitted for n in fields}
                reads.append(PhysicalRead(source, node_id, relation, permitted))
            if isinstance(scope.expression, exp.Union):
                # UNION 的结果名取自左支；排序仅可使用该结果中的字段。
                left, right = (outputs[s] for s in scope.union_scopes)
                if len(left) != len(right) or any(c.table or c.name.casefold() not in left
                                                  for c in scope.find_all(exp.Column)):
                    raise unverifiable()
                outputs[scope] = left
            else:
                outputs[scope] = _business_columns(scope, sources)
        if seen != {id(t) for t in tree.find_all(exp.Table)}:
            raise unverifiable()
        if allowed_node_ids is not None and not reads:
            raise unverifiable()
        return CheckedQuery(tree, tuple(reads))
    except ServiceError:
        raise
    except Exception:
        pass
    # 解析错误可包含原 SQL；在异常处理块外抛出，避免附带原异常链。
    raise unverifiable()


def _render(tree: exp.Expression) -> str:
    return tree.sql(dialect=DIALECT, unsupported_level=ErrorLevel.RAISE, comments=False)


def apply_row_rules(checked: CheckedQuery, policy: DatasetPolicyContext) -> SecuredQuery:
    try:
        # 每个出现位置独立包装，并显式投影许可字段；即便库中新加字段，业务星号也不会读到。
        parameters: dict[str, str] = {}
        expected: Counter[str] = Counter()
        for read in checked.reads:
            relation = read.relation
            source = exp.table_(relation["identifier"], db=relation["schema"], catalog=relation["catalog"], quoted=True)
            columns = [exp.column(n, quoted=True) for n in read.allowed]
            wrapper = exp.select(*(columns or [exp.alias_(exp.Literal.number(1), COUNT_COLUMN)])).from_(source)
            for rule in policy.row_rules:
                if rule.node_id != read.node_id:
                    continue
                slots = []
                for value in rule.values:
                    name = f"{PARAMETER_PREFIX}{len(parameters)}"
                    marker = exp.Placeholder(this=name)
                    # 驱动为正整数选择 unsigned 协议码，StarRocks 不支持；绑定规范十进制文本再精确转换。
                    if isinstance(value, int):
                        parameters[name] = str(value)
                        marker = exp.cast(marker, rule.column_type.upper().strip(), dialect=DIALECT)
                    else:
                        parameters[name] = value
                    slots.append(marker)
                column = exp.column(rule.column_name, quoted=True)
                condition = column.isin(*slots) if slots else exp.false()
                # 元数据预检和业务语句之间可能有 DDL。预编译协议的 TYPEOF() 会丢失整型信息；
                # 在同一条语句中验证目标 catalog 的字段元数据，随后才允许按类型比较账号属性。
                dtype = rule.column_type.strip().lower().partition("(")[0]
                evidence = exp.table_(METADATA_TABLE, db=METADATA_SCHEMA, catalog=relation["catalog"], quoted=True)
                metadata = exp.select(exp.Count(this=exp.Star())).from_(evidence)
                for field, value in ((TABLE_SCHEMA, relation["schema"]), (TABLE_NAME, relation["identifier"]),
                                     (COLUMN_NAME, rule.column_name), (DATA_TYPE, TYPE_ALIASES.get(dtype, dtype))):
                    metadata = metadata.where(exp.column(field, quoted=True).eq(exp.Literal.string(value)))
                expected[_render(metadata)] += 1
                same_type = metadata.subquery().eq(exp.Literal.number(1))
                condition = exp.and_(exp.func(ASSERT_TYPE, same_type, dialect=DIALECT), condition)
                wrapper = wrapper.where(condition)
            expected[_render(wrapper)] += 1
            read.table.replace(wrapper.subquery(alias=exp.to_identifier(read.table.alias_or_name, quoted=True)))

        # 严格生成并重读，逐实例核对完整物理表包装（包括 WHERE、列清单、别名以外的结构）。
        rendered = _render(checked.tree)
        final, = parse(rendered, read=DIALECT, error_level=ErrorLevel.RAISE)
        actual = Counter(_render(t.find_ancestor(exp.Select)) for scope in traverse_scope(final)
                         for _, t in scope.selected_sources.values() if isinstance(t, exp.Table))
        if actual != expected:
            raise unverifiable()
        # SQLGlot 生成顺序可与 AST 遍历顺序不同。按最终方言词法位置装配驱动参数，忽略字符串中的相似文本。
        tokens = Dialect.get_or_raise(DIALECT).tokenize(rendered)
        chunks: list[str] = []
        bound: list[str] = []
        start = 0
        for index, token in enumerate(tokens):
            if token.token_type == TokenType.COLON:
                name = tokens[index + 1]
                bound.append(parameters.pop(name.text))
                chunks.extend((rendered[start:token.start], "?"))
                start = name.end + 1
        if parameters:
            raise unverifiable()
        chunks.append(rendered[start:])
        return SecuredQuery("".join(chunks), tuple(bound))
    except ServiceError:
        raise
    except Exception:
        pass
    raise unverifiable()
