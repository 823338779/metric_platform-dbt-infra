# MetricFlow SQL 生成全链路复习中心（以 `test_10` 为例）

本目录按 **5 个核心拓扑处理环节**，为每个环节都配套了 **1 个独立交互式离线网页（`.html`，每个节点均可单独点击看详情）+ 1 篇独立拓扑解析文档（`.md`）**，加上 2 份对照 SQL，结构工整、零冗余、双击即用。

---

## 一、五环节一对一导航（按 ① → ⑤ 顺序复习）

| 环节 | 独立交互页面（直接双击浏览器打开） | 独立文字解析文档 | 拓扑处理核心 |
| --- | --- | --- | --- |
| **环节 ①** | **[01-环节1-指标依赖图构建.html](./01-环节1-指标依赖图构建.html)** | **[01-环节1-指标依赖图构建.md](./01-环节1-指标依赖图构建.md)** | 显式 DFS 请求栈 → `MetricEvaluationPlan`（DAG 1：8 节点 · 10 边） |
| **环节 ②** | **[02-环节2-数据流展开.html](./02-环节2-数据流展开.html)** | **[02-环节2-数据流展开.md](./02-环节2-数据流展开.md)** | DAG 1 → 优化前 `DataflowPlan`（DAG 2：全量 56 节点 · 65 边 · 7 路） |
| **环节 ③** | **[03-环节3-同源扫描合并优化.html](./03-环节3-同源扫描合并优化.html)** | **[03-环节3-同源扫描合并优化.md](./03-环节3-同源扫描合并优化.md)** | DAG 2 (56 节点) → `SOURCE_SCAN` → DAG 3 (全量 48 节点 · 54 边 · 5 路) |
| **环节 ④** | **[04-环节4-CTE公共分支发现.html](./04-环节4-CTE公共分支发现.html)** | **[04-环节4-CTE公共分支发现.md](./04-环节4-CTE公共分支发现.md)** | `DataflowPlanAnalyzer.find_common_branches`：4 轮迭代 × 双遍 DFS 发现 `{cm_9, sma_10001, sma_10002, cm_8}` |
| **环节 ⑤** | **[05-环节5-SqlPlan构建与优化渲染.html](./05-环节5-SqlPlan构建与优化渲染.html)** | **[05-环节5-SqlPlan构建与优化渲染.md](./05-环节5-SqlPlan构建与优化渲染.md)** | DAG 3 (48 节点) → `SqlPlan` 48 步子树生长 + CTE 侧挂与顶层挂载 `WITH` + `O5` 折叠 → 337 行 SQL |

> 5 个 HTML 页面顶部都有统一横向导航栏可自由互跳，完全离线运行；**点击左右拓扑图中的任意节点**都会在右侧滑出详情抽屉，可沿上下游父子节点接力追踪。

### 最终 SQL 对照
- **[case-10.sql](./case-10.sql)**：开启 `SOURCE_SCAN` + `O5` 的最终 PostgreSQL（337 行）。
- **[case-10-no-scan.sql](./case-10-no-scan.sql)**：关闭 `SOURCE_SCAN` 的对照 SQL（397 行）。

---

## 二、一图看懂全局 5 环节拓扑演进

```mermaid
flowchart LR
    Req["用户查询请求\n7 指标 / 3 维度 / 过滤 / Top 20"]
    D1["环节 ① · DAG 1\n指标依赖图\n8 节点 · 10 边"]
    D2["环节 ② · DAG 2\n数据流优化前\n56 节点 · 65 边 · 7 路"]
    D3["环节 ③ · DAG 3\nSOURCE_SCAN 优化后\n48 节点 · 54 边 · 5 路"]
    CTE["环节 ④ · CTE 发现\n4 轮迭代双遍 DFS\n选出 4 个公共根"]
    S1["环节 ⑤ · SqlPlan\n初始 77 节点 (59 SELECT)\n→ O5 42 节点 (24 SELECT)"]
    SQL["最终 PostgreSQL\n337 行 · 4 个 CTE"]

    Req --> D1 --> D2 --> D3 --> CTE --> S1 --> SQL
```

---

## 三、本地复现与 5 个源码调试断点

在 `vendor/metricflow` 目录下运行单测即可打印完整 SQL：

```powershell
.\.venv\Scripts\python.exe -m pytest custom_tests/rendered_query_1/test_rendered_query_1.py -k test_10_explain_comprehensive_metric_query -s
```

调试源码时盯住这 5 个断点即可走通全部五个环节：
1. **环节 ①**：`metricflow/metric_evaluation/dfs_me_planner.py` → `DepthFirstSearchMetricEvaluationPlanner.build_plan`
2. **环节 ②**：`metricflow/dataflow/builder/dataflow_plan_builder.py` → `_build_query_output_node`
3. **环节 ③**：`metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py` & `cm_branch_combiner.py`
4. **环节 ④**：`metricflow/dataflow/dataflow_plan_analyzer.py` → `DataflowPlanAnalyzer.find_common_branches`
5. **环节 ⑤**：`metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py`（`_default_handler`）& `dataflow_to_sql.py:220-278`
