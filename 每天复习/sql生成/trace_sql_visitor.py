"""采集 case 10 在 SQL 转换期间的返回值、缓存读取和 SqlPlanNode 父边。"""

from __future__ import annotations

import inspect
import logging
from types import FrameType
from typing import cast

from metricflow_semantics.instances import SimpleMetricInputInstance

from metricflow.dataset.sql_dataset import SqlDataSet
from metricflow.plan_conversion.to_sql_plan.dataflow_to_cte import DataflowNodeToSqlCteVisitor
from metricflow.plan_conversion.to_sql_plan.dataflow_to_subquery import DataflowNodeToSqlSubqueryVisitor
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow.sql.sql_cte_node import SqlCteNode
from metricflow.sql.sql_plan import SqlPlanNode
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow.sql.sql_table_node import SqlTableNode

logger = logging.getLogger(__name__)


def sql_fields(node: SqlPlanNode) -> dict[str, object]:
    """保留 SQL 对象结构，单独渲染表达式供阅读，不改写原计划。"""
    fields: dict[str, object] = dict(type=type(node).__name__, parents=[p.node_id.id_str for p in node.parent_nodes])
    if type(node) is SqlTableNode:
        fields["table"] = node.sql_table.sql
    elif type(node) is SqlCteNode:
        fields["alias"] = node.cte_alias
    elif type(node) is SqlSelectStatementNode:
        render = PostgresSQLSqlPlanRenderer.EXPR_RENDERER.render_sql_expr
        fields.update(
            description=node.description,
            columns=[(c.column_alias, type(c.expr).__name__, render(c.expr).sql) for c in node.select_columns],
            source=node.from_source.node_id.id_str,
            alias=node.from_source_alias,
            with_ctes=[cte.node_id.id_str for cte in node.cte_sources],
            joins=[
                dict(
                    kind=j.join_type.value,
                    source=j.right_source.node_id.id_str,
                    alias=j.right_source_alias,
                    condition=render(j.on_condition).sql if j.on_condition is not None else None,
                )
                for j in node.join_descs
            ],
            where=render(node.where).sql if node.where is not None else None,
            group=[render(col.expr).sql for col in node.group_bys],
            order=[render(order.expr).sql + (" DESC" if order.desc else " ASC") for order in node.order_bys],
            limit=node.limit,
        )
    return fields


class SqlVisitorTrace:
    """只监听 convert_using_specifics 中的转换，排除 Builder 选源时的预计算。"""

    visit_methods = {
        method.__code__
        for name, method in inspect.getmembers(DataflowNodeToSqlSubqueryVisitor, inspect.isfunction)
        if name.startswith("visit_")
    }
    methods = visit_methods | {
        DataflowNodeToSqlCteVisitor._default_handler.__code__,
        DataflowNodeToSqlSubqueryVisitor.get_output_data_set.__code__,
    }

    def __init__(self) -> None:
        self.active = False
        self.sources: dict[str, tuple[int, list[str]]] = {}
        self.visited: dict[str, set[int]] = {}
        self.reads: dict[FrameType, set[int]] = {}
        self.events: list[dict[str, object]] = []
        self.datasets: dict[str, SqlDataSet] = {}
        self.initial: SqlPlanNode | None = None
        self.optimized: SqlPlanNode | None = None

    def observe(self, frame: FrameType, event: str, result: object) -> None:
        """每次首次返回记一行，命中父结果缓存时另记一行，保留实际返回顺序。"""
        local = frame.f_locals
        flow = local["node"].node_id.id_str
        code = frame.f_code
        if code in self.visit_methods:
            if event == "line":
                self.visited.setdefault(flow, set()).add(frame.f_lineno)
            return

        # 同一节点可能多次读取。用调用帧区分首次进入的分支和后续缓存命中。
        if event == "line" and code is DataflowNodeToSqlSubqueryVisitor.get_output_data_set.__code__:
            self.reads.setdefault(frame, set()).add(frame.f_lineno)
        if event != "return" or result is None:
            return
        dataset = cast(SqlDataSet, result)
        record: dict[str, object] = dict(flow=flow, output=dataset.sql_node.node_id.id_str)
        if code is DataflowNodeToSqlSubqueryVisitor.get_output_data_set.__code__:
            executed = self.reads.pop(frame)
            # 首次调用有局部变量 result，已由内层 CTE Visitor 记录。命中缓存走直接 return。
            if "result" in local:
                return
            method = DataflowNodeToSqlSubqueryVisitor.get_output_data_set
            assert frame.f_back is not None
            record["consumer"] = frame.f_back.f_locals["node"].node_id.id_str
        else:
            method = local["node_to_select_subquery_function"]
            executed = self.visited[flow]
            body = local["select_from_subquery_dataset"]
            record.update(method=method.__name__, body=body.sql_node.node_id.id_str)
            if "cte_source" in local:
                record["cte"] = local["cte_source"].node_id.id_str
            self.datasets[flow] = dataset
        if method.__name__ not in self.sources:
            lines, start = inspect.getsourcelines(method)
            self.sources[method.__name__] = (start, [line.rstrip() for line in lines])
        start, lines = self.sources[method.__name__]
        record["line"] = next(i for i, line in enumerate(lines, start) if line.lstrip().startswith("def "))
        record["executed"] = sorted(executed)
        self.events.append(record)

    def snapshot(self) -> dict[str, object]:
        """还原两版可达图，同时保留 WHERE 改列名、根部挂 WITH 之前的临时返回值。"""
        assert self.initial is not None and self.optimized is not None
        pending = [self.initial, self.optimized] + [d.sql_node for d in self.datasets.values()]
        nodes: dict[str, dict[str, object]] = {}
        while pending:
            node = pending.pop()
            key = node.node_id.id_str
            if key not in nodes:
                nodes[key] = sql_fields(node)
                pending.extend(node.parent_nodes)
        instances = {}
        for flow, dataset in self.datasets.items():
            instances[flow] = [
                (
                    col.column_name,
                    type(item).__name__,
                    item.aggregation_state.name if type(item) is SimpleMetricInputInstance else None,
                )
                for item in dataset.instance_set.as_tuple
                for col in item.associated_columns
            ]
        return dict(
            root=self.initial.node_id.id_str,
            final=self.optimized.node_id.id_str,
            events=self.events,
            sources=self.sources,
            instances=instances,
            nodes=nodes,
        )
