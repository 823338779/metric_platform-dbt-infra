"""在原单测上旁听两次 DFS，记录 SOURCE_SCAN、SQL Visitor 的节点返回和两版 SQL。

从 vendor/metricflow 运行。默认只输出轨迹，传 --export 才写入同目录的教学快照。
"""

from __future__ import annotations

import argparse
import inspect
import io
import json
import logging
import sys
from collections.abc import Callable, Iterator
from contextlib import redirect_stdout
from dataclasses import replace
from pathlib import Path
from types import FrameType
from typing import ParamSpec, TypedDict, cast

import pytest
from trace_sql_visitor import SqlVisitorTrace
from typing_extensions import NotRequired

from metricflow.dataflow.builder.dataflow_plan_builder import DataflowPlanBuilder
from metricflow.dataflow.dataflow_plan import DataflowPlan, DataflowPlanNode
from metricflow.dataflow.nodes.compute_metrics import ComputeMetricsNode
from metricflow.dataflow.optimizer.source_scan.cm_branch_combiner import ComputeMetricsBranchCombiner
from metricflow.dataflow.optimizer.source_scan.source_scan_optimizer import SourceScanOptimizer
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.metric_evaluation.dfs_me_planner import DepthFirstSearchMetricEvaluationPlanner
from metricflow.plan_conversion.to_sql_plan.dataflow_to_sql import DataflowToSqlPlanConverter
from metricflow.sql.sql_plan import SqlPlanNode
from metricflow.sql.sql_select_node import SqlSelectStatementNode

logger = logging.getLogger(__name__)

HERE = Path(__file__).resolve().parent
TEST = "custom_tests/rendered_query_1/test_rendered_query_1.py"
CASE = "test_10_explain_comprehensive_metric_query"


P = ParamSpec("P")
DataflowSnapshot = dict[str, dict[str, object]]


class TraceStep(TypedDict):
    """命中已转换节点时直接跳过，因此没有 visit 和 inputs。"""

    path: list[str]
    skip: bool
    visit: NotRequired[str]
    inputs: NotRequired[list[str]]


class QueryEntry(TypedDict):
    """求值节点在构建完成后才有对应的输出编号。"""

    type: str
    metrics: list[str]
    deps: list[str]
    out: NotRequired[str]


class BranchAttempt(TypedDict):
    """候选分支以及合并结果或首个阻断原因。"""

    left: str
    out: NotRequired[str]
    blocked: NotRequired[dict[str, str]]


class ScanRound(TypedDict):
    """一个 Combine 节点处理一个新输入时的候选配对。"""

    group: str
    right: str
    attempts: list[BranchAttempt]


def statement_line(method: Callable[P, object], statement: str) -> int:
    """按语句找断点，避免源码增删注释导致行号漂移。"""
    lines, start = inspect.getsourcelines(method)
    return next(i for i, line in enumerate(lines, start) if line.strip() == statement)


def dataflow_graph(sink: DataflowPlanNode) -> DataflowSnapshot:
    """沿 parent_nodes 向上游走。共享节点只保存一次，每条引用都保留。"""
    graph: DataflowSnapshot = {}
    pending = [sink]
    while pending:
        node = pending.pop()
        key = node.node_id.id_str
        if key in graph:
            continue
        graph[key] = {
            "type": type(node).__name__,
            "parents": [parent.node_id.id_str for parent in node.parent_nodes],
            "metrics": [s.element_name for s in node.computed_metric_specs] if type(node) is ComputeMetricsNode else [],
        }
        pending.extend(reversed(node.parent_nodes))
    return graph


def sql_stats(stage: str, root: SqlPlanNode) -> dict[str, str | int]:
    """区分 SQL 计划的节点数、SELECT 数和所有 SELECT 投影列的总数。"""
    seen: set[int] = set()
    selects = columns = 0
    pending = [root]
    while pending:
        node = pending.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if type(node) is SqlSelectStatementNode:
            selects += 1
            columns += len(node.select_columns)
        pending.extend(node.parent_nodes)
    return dict(stage=stage, nodes=len(seen), selects=selects, columns=columns)


class Trace:
    """仅在 pytest 执行测试函数时采集，不改写计划和 Visitor。"""

    def __init__(self) -> None:
        planner = DepthFirstSearchMetricEvaluationPlanner.build_plan
        builder = DataflowPlanBuilder._build_query_output_node
        self.pop_line = statement_line(planner, "if current_query_element in query_element_to_node:")
        self.path_line = statement_line(builder, "if current_query_node in query_node_to_dataflow_node:")
        converter = DataflowPlanBuilder._EvaluationNodeToDataflowNodeConverter
        self.visitors = {
            converter.visit_simple_metrics_query_node.__code__,
            converter.visit_derived_metrics_query_node.__code__,
            converter.visit_top_level_query_node.__code__,
        }
        sql_builder = DataflowToSqlPlanConverter.convert_using_specifics
        self.optimize_line = statement_line(sql_builder, "sql_node = optimizer.optimize(sql_node)")
        self.watch = {planner.__code__, builder.__code__, DataflowPlanBuilder.build_plan.__code__, sql_builder.__code__}
        self.pops: list[dict[str, object]] = []
        self.steps: list[TraceStep] = []
        self.nodes: dict[str, QueryEntry] = {}
        self.before: DataflowSnapshot = {}
        self.after: DataflowSnapshot = {}
        self.stages: list[dict[str, str | int]] = []
        self.combined_line = statement_line(
            SourceScanOptimizer._combine_branches, "if combiner_result.combined_branch is not None:"
        )
        self.rounds: list[ScanRound] = []
        self.rewrites: dict[str, str] = {}
        self.scan_nodes: DataflowSnapshot = {}
        self.blocked: dict[str, str] | None = None
        self.original: tuple[MetricFlowEngine, MetricFlowQueryRequest] | None = None
        self.control_sql = ""
        self.sql_visitor = SqlVisitorTrace()
        self.stage = "SQL plan"
        self.sql = ""

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_call(self) -> Iterator[None]:
        previous = sys.gettrace()
        sys.settrace(self.on_call)
        try:
            yield
        finally:
            sys.settrace(previous)
        if self.original is not None:
            # 用相同请求另做一次 explain，保留 O5，只关闭本例唯一的数据流优化。
            engine, request = self.original
            control = engine.explain(replace(request, dataflow_plan_optimizations=frozenset()))
            self.control_sql = control.sql_statement.sql.strip() + "\n"

    def on_call(self, frame: FrameType, event: str, arg: object) -> Callable[[FrameType, str, object], None] | None:
        code = frame.f_code
        if code is DataflowToSqlPlanConverter.convert_using_specifics.__code__:
            self.sql_visitor.active = True
        if self.sql_visitor.active and code in self.sql_visitor.methods:
            return self.sql_visitor.observe
        if code is MetricFlowEngine._create_execution_plan.__code__:
            self.original = (frame.f_locals["self"], frame.f_locals["mf_query_request"])
            return None
        if code is SourceScanOptimizer.optimize.__code__:
            frame.f_trace_lines = False
            return self.observe_scan
        if code is SourceScanOptimizer._combine_branches.__code__:
            # 调用者是当前正在处理的 Combine 节点，case 10 中先是 cao_0，再是 cao_1。
            assert frame.f_back is not None
            group = frame.f_back.f_locals["node"].node_id.id_str
            right = frame.f_locals["right_branch"].node_id.id_str
            self.rounds.append(ScanRound(group=group, right=right, attempts=[]))
            return self.observe_scan
        if code is ComputeMetricsBranchCombiner._log_combine_failure.__code__ and self.blocked is None:
            # 只取最先阻止合并的一对，忽略回溯时逐层重复的“父节点无法合并”。
            local = frame.f_locals
            self.blocked = dict(
                left=local["left_node"].node_id.id_str,
                right=local["right_node"].node_id.id_str,
                reason=local["combine_failure_reason"],
            )
        if code in self.watch or code.co_name == CASE:
            return self.observe
        if code in self.visitors:
            inputs = frame.f_locals["self"]._input_dataflow_plan_nodes
            self.steps[-1]["visit"] = code.co_name
            self.steps[-1]["inputs"] = [n.node_id.id_str for n in inputs]
        return None

    def observe_scan(self, frame: FrameType, event: str, result: object) -> None:
        """记录每次右分支实际尝试的配对，保留被下一轮替换的中间节点。"""
        local = frame.f_locals
        if event == "line" and frame.f_lineno == self.combined_line:
            attempt: BranchAttempt = {"left": local["left_branch"].node_id.id_str}
            merged = local["combiner_result"].combined_branch
            if merged is not None:
                attempt["out"] = merged.node_id.id_str
                self.scan_nodes.update(dataflow_graph(merged))
            elif self.blocked:
                attempt["blocked"] = self.blocked
            self.rounds[-1]["attempts"].append(attempt)
            self.blocked = None
        elif event == "return" and result is not None and frame.f_code is SourceScanOptimizer.optimize.__code__:
            # _node_to_result 给出单个节点的改写，如 cm_4 → cm_11。兄弟分支的合并另见 rounds。
            for original, entry in local["self"]._node_to_result.items():
                branch = entry.optimized_branch
                if original is not branch:
                    self.rewrites[original.node_id.id_str] = branch.node_id.id_str
                    if type(branch) is ComputeMetricsNode:
                        self.scan_nodes.update(dataflow_graph(branch))

    def observe(self, frame: FrameType, event: str, result: object) -> None:
        code = frame.f_code
        local = frame.f_locals
        if code is DepthFirstSearchMetricEvaluationPlanner.build_plan.__code__:
            if event == "line" and frame.f_lineno == self.pop_line:
                element = local["current_query_element"]
                self.pops.append(
                    {
                        "metric": element.metric_spec.element_name,
                        "pending": [q.metric_spec.element_name for q in reversed(local["query_elements_to_process"])],
                        "built": [q.node_id.str_value for q in local["query_element_to_node"].values()],
                    }
                )
        elif code is DataflowPlanBuilder._build_query_output_node.__code__:
            if event == "line" and frame.f_lineno == self.path_line:
                # path 是可变对象，必须在 yield 当下复制节点 ID。
                node = local["current_query_node"]
                sources = local["me_plan_override"].source_nodes(node)
                self.steps.append(
                    {
                        "path": [q.node_id.str_value for q in local["path"].nodes],
                        "skip": node in local["query_node_to_dataflow_node"],
                    }
                )
                self.nodes[node.node_id.str_value] = {
                    "type": type(node).__name__,
                    "metrics": [s.element_name for s in node.output_metric_specs],
                    "deps": [q.node_id.str_value for q in sources],
                }
            elif event == "return" and result is not None:
                for query, branch in local["query_node_to_dataflow_node"].items():
                    self.nodes[query.node_id.str_value]["out"] = branch.node_id.id_str
        elif code is DataflowToSqlPlanConverter.convert_using_specifics.__code__:
            if event == "line" and frame.f_lineno == self.optimize_line:
                if self.sql_visitor.active:
                    self.sql_visitor.initial = local["sql_node"]
                    self.sql_visitor.active = False
                self.stages.append(sql_stats(self.stage, local["sql_node"]))
                self.stage = type(local["optimizer"]).__name__
            elif event == "return" and result is not None:
                self.stages.append(sql_stats(self.stage, local["sql_node"]))
                self.sql_visitor.optimized = local["sql_node"]
        elif event == "return" and result is not None and code is DataflowPlanBuilder.build_plan.__code__:
            self.before = dataflow_graph(local["plan"].sink_node)
            self.after = dataflow_graph(cast(DataflowPlan, result).sink_node)
        elif event == "return" and code.co_name == CASE and "result" in local:
            self.sql = local["result"].sql_statement.sql.strip() + "\n"

    def report(self, export: bool) -> None:
        visits = sum("visit" in step for step in self.steps)
        if not self.sql or not self.before or not self.after or not self.stages or visits != len(self.nodes):
            raise RuntimeError("采集不完整，请核对源码中的 DFS 和 visit_* 入口。")
        mapped: set[str] = set()
        for number, step in enumerate(self.steps, 1):
            key = step["path"][-1]
            node = self.nodes[key]
            path = " / ".join(step["path"])
            if step["skip"] != (key in mapped) or step["skip"] == ("visit" in step):
                raise RuntimeError(f"第 {number} 步的复用状态与 visit 不符。")
            action = "continue"
            if not step["skip"]:
                inputs = [self.nodes[dep]["out"] for dep in node["deps"] if dep in mapped]
                if len(inputs) != len(node["deps"]) or inputs != step["inputs"]:
                    raise RuntimeError(f"第 {number} 步的直接依赖与实际 Visitor 输入不符。")
                action = f"{step['visit']}  inputs=[{', '.join(inputs)}]"
                mapped.add(key)
            print(f"{number:02}  {path}   {action} -> {node['out']}")
        print(f"{len(self.pops)} pops, {len(self.steps)} paths, {visits} visits")
        print(f"Dataflow {len(self.before)} -> {len(self.after)} nodes, SQL {len(self.sql.splitlines())} lines")
        if not self.rounds or not self.control_sql:
            raise RuntimeError("缺少 SOURCE_SCAN 轨迹或对照 SQL，请核对优化器入口。")
        for row in self.rounds:
            checks = [a["left"] + (" -> " + a["out"] if "out" in a else " ×") for a in row["attempts"]]
            print(f"{row['group']}  + {row['right']:<5}   {', '.join(checks) or 'first'}")
        print(
            f"O5 without / with SOURCE_SCAN: {len(self.control_sql.splitlines())} / {len(self.sql.splitlines())} lines"
        )
        if self.sql_visitor.datasets.keys() != self.after.keys():
            raise RuntimeError("实际完成 SQL 转换的节点与优化后的数据流图不一致。")
        print(f"SQL Visitor: {len(self.sql_visitor.datasets)} nodes, {len(self.sql_visitor.events)} returns")
        if export:
            sql_payload = json.dumps(self.sql_visitor.snapshot(), ensure_ascii=False, separators=(",", ":"))
            (HERE / "sql-visitor-data.js").write_text("window.SQL_VISITS = " + sql_payload + ";\n", encoding="utf-8")
            temporary = {k: v for k, v in self.scan_nodes.items() if k not in self.before and k not in self.after}
            data = dict(
                pops=self.pops,
                nodes=self.nodes,
                steps=self.steps,
                before=self.before,
                after=self.after,
                scan=dict(rewrites=self.rewrites, rounds=self.rounds, temporary=temporary),
                stages=self.stages,
                sql=self.sql,
            )
            # 经典脚本可在 file:// 下加载，离线页面不需要 fetch 或本地服务。
            payload = "window.CASE10 = " + json.dumps(data, ensure_ascii=False, indent=2) + ";\n"
            (HERE / "case10-data.js").write_text(payload, encoding="utf-8")
            (HERE / "case-10.sql").write_text(self.sql, encoding="utf-8")
            (HERE / "case-10-no-scan.sql").write_text(self.control_sql, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", action="store_true", help="更新两份教学快照和两份 SQL")
    args = parser.parse_args()
    probe = Trace()
    output = io.StringIO()
    with redirect_stdout(output):
        status = pytest.main(["-q", "-p", "no:cacheprovider", f"{TEST}::{CASE}"], plugins=[probe])
    if status:
        print(output.getvalue())
        return int(status)
    print(output.getvalue().strip().splitlines()[-1])
    probe.report(args.export)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
