# MetricFlow Case 10（`test_10_explain_comprehensive_metric_query`）拓扑图全链路可视化解析

本文以 `vendor/metricflow` 子仓 `develop` 分支中的综合单测 [`custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query`](../../../vendor/metricflow/custom_tests/rendered_query_1/test_rendered_query_1.py) 为例，完整梳理从 **Metric 依赖图 → DataflowPlan 数据流图 → SQL 生成与优化树 → ExecutionPlan 与最终 SQL** 全链路生成的所有拓扑图。

> **交互式可视化页面**：可直接用浏览器打开同目录下的 [`metricflow_case10_topology.html`](./metricflow_case10_topology.html)，支持画布缩放/拖拽、节点搜索、点击高亮上下游依赖链、切换 `SourceScanOptimizer` 优化前后对比，以及开关 SQL 中的 CTE 逻辑引用虚线。

---

## 一、查询输入与语义模型背景

### 1.1 请求参数（`MetricFlowQueryRequest`）
- **指标（7 个）**：`signup_index`、`orders_per_signup`、`gross_revenue`、`units_sold`、`order_lines`、`user_signups`、`calendar_order_lines`
- **分组维度（3 个）**：`user__region`、`metric_time__day`、`user__vip_flag`
- **时间范围**：`2024-01-01` ~ `2024-01-07`
- **过滤条件（WHERE）**：`Dimension('user__region') IN ('east', 'west')` 且 `Dimension('user__vip_flag')`
- **排序与限行**：`ORDER BY metric_time__day ASC, gross_revenue DESC, user__region ASC LIMIT 20`
- **列序与优化级别**：`OutputColumnOrderMode.INPUT_ORDER`、`SqlOptimizationLevel.O5`（启用 CTE 与全部三级 SQL 优化器）

### 1.2 全链路拓扑图演进总览

| 阶段 | 拓扑图类型 | 实际规模（运行时捕获） | 核心源码位置 |
| :--- | :--- | :--- | :--- |
| **1. 指标依赖层** | `MetricEvaluationPlan`（菱形共享依赖 DAG） | **8 节点 / 10 边** | `DataflowPlanBuilder._build_query_output_node`（`DepthFirstSearchMetricEvaluationPlanner`） |
| **2a. 原始数据流层** | `DataflowPlan`（优化前） | **56 节点 / 65 边** | `DataflowPlanBuilder.build_plan` |
| **2b. 优化后数据流层** | `DataflowPlan`（经 `SourceScanOptimizer`） | **48 节点 / 54 边** | `DataflowPlanOptimization.SOURCE_SCAN` |
| **2c. CTE 公共分支选择** | 识别多扇出共享 DFP 节点 | **4 个 CTE 节点**（`sma_10001`、`sma_10002`、`cm_8`、`cm_9`） | `DataflowToSqlPlanConverter._get_nodes_to_convert_to_cte` → `DataflowPlanAnalyzer.find_common_branches` |
| **3a. 原始 SQL 计划** | `SqlPlan`（`DataflowNodeToSqlCteVisitor`，DAG → 树） | **77 节点 / 76 边 · 980 投影列** | `DataflowToSqlPlanConverter.convert_using_specifics` |
| **3b. 列裁剪后** | `SqlPlan`（经 `SqlColumnPrunerOptimizer`） | **77 节点 / 76 边 · 254 投影列（-74%）** | `SqlGenerationOptionSet.options_for_level(O5)` |
| **3c. 子查询归约后** | `SqlPlan`（经 `SqlRewritingSubQueryReducer`） | **42 节点 / 41 边 · 108 投影列（-45% 节点）** | `SqlGenerationOptionSet.options_for_level(O5)` |
| **3d. 别名简化后** | `SqlPlan`（经 `SqlTableAliasSimplifier`） | **42 节点 / 41 边 · 108 投影列** | `SqlGenerationOptionSet.options_for_level(O5)` |
| **4. 执行计划层** | `ExecutionPlan`（`SelectSqlQueryToDataTableTask`） | **1 Task → 337 行 PostgreSQL SQL** | `DataflowToExecutionPlanConverter` + `PostgresSQLSqlPlanRenderer` |

---

## 二、阶段 1：Metric 依赖拓扑图（`MetricEvaluationPlan`）

由 `DepthFirstSearchMetricEvaluationPlanner` 构建，共 **8 个 `MetricQueryNode`**、**10 条 `MetricQueryDependencyEdge`**（边方向：`使用者 → 依赖指标`）。

因为顶层查询 `tpl_0` 同时请求了顶层派生指标（`signup_index`）以及它的中间/底层依赖（`orders_per_signup`、`order_lines`、`user_signups`），图中出现了典型的 **菱形共享依赖**（3 个入度为 2 的共享节点）：

```mermaid
flowchart TD
    tpl_0["tpl_0: TopLevelQueryNode<br/>请求全部 7 个指标"]
    drv_1["drv_1: signup_index<br/>derived: orders_per_signup * 100"]
    drv_0["★ drv_0: orders_per_signup (共享, 入度=2)<br/>ratio: order_lines / user_signups"]
    smp_0["★ smp_0: order_lines (共享, 入度=2)<br/>simple: SUM(1) @ order_detail"]
    smp_1["★ smp_1: user_signups (共享, 入度=2)<br/>simple: SUM(1) @ user"]
    smp_2["smp_2: gross_revenue<br/>simple: SUM(line_amount) @ order_detail"]
    smp_3["smp_3: units_sold<br/>simple: SUM(quantity) @ order_detail"]
    smp_4["smp_4: calendar_order_lines<br/>simple + time_spine + fill_nulls(0)"]

    tpl_0 --> drv_1
    tpl_0 --> drv_0
    tpl_0 --> smp_0
    tpl_0 --> smp_1
    tpl_0 --> smp_2
    tpl_0 --> smp_3
    tpl_0 --> smp_4
    drv_1 --> drv_0
    drv_0 --> smp_0
    drv_0 --> smp_1
```

---

## 三、阶段 2：`DataflowPlan` 拓扑图（扫描合并 + CTE 公共分支）

`DataflowPlanBuilder` 以 DFS 后序遍历 `MetricEvaluationPlan`，把每个指标节点转换为数据流子图：
- **优化前（Raw DataflowPlan）**：**56 节点 / 65 边**，`gross_revenue`（`cm_11`）、`units_sold`（`cm_12`）、`order_lines`（`cm_7`）各自独立扫描 `order_detail` 并关联 `user`。
- **优化后（`SourceScanOptimizer`）**：**48 节点 / 54 边**，顶层 `cao_3` 下同源且无时间脊的 3 个直接兄弟指标被合并为单个聚合分支 `cm_15`（`am_6`）。
- **CTE 公共分支分析（`find_common_branches`）**：识别出 **4 个多扇出节点** 作为 SQL CTE 候选：
  1. `sma_10001`（`order_detail` + `ordered_on`，出度 3）→ `sma_10001_cte`
  2. `sma_10002`（`user` + `registered_on`，出度 4）→ `sma_10002_cte`
  3. `cm_8`（`user_signups` 聚合结果，出度 2）→ `cm_8_cte`
  4. `cm_9`（`orders_per_signup` 比率结果，出度 2）→ `cm_9_cte`

> **为什么 `order_lines` 在最终 SQL 中被聚合了两次？**
> `SourceScanOptimizer` 只合并**同一个 `CombineAggregatedOutputsNode` 下的直接兄弟分支**。因此顶层 `cao_3` 下的 `gross_revenue`、`units_sold` 与直接请求的 `order_lines` 合并进了 `cm_15`；而 `orders_per_signup`（`cm_9`）内部拥有独立的 `cao_2`，其子分支 `cm_7 (order_lines)` 不会跨层级与 `cm_15` 合并，但底层通过 `sma_10001_cte` 复用了源表扫描。

```mermaid
flowchart LR
    %% Sources
    rss_od["rss_10001<br/>order_detail"] --> sma_1["★ sma_10001 [CTE]<br/>MetricTime(ordered_on)"]
    rss_u["rss_10004<br/>user"] --> sma_2["★ sma_10002 [CTE]<br/>MetricTime(registered_on)"]
    rss_ts["rss_10000<br/>mf_time_spine"] --> ts_prep["as_0 → pfe_14 → ctr_5 → pfe_15<br/>metric_time__day (01-01~01-07)"]

    %% Branch 1: order_lines inside orders_per_signup
    sma_1 --> b1["ctr_0 → jso_0(⟕ user) → wcc_0 → am_0 → cm_7<br/>(order_lines)"]
    sma_2 --> b1

    %% Branch 2: user_signups (CTE)
    sma_2 --> b2["ctr_1 → pfe_3 → wcc_1 → pfe_4 → am_1"] --> cm_8["★ cm_8 [CTE]<br/>(user_signups)"]

    %% Derived: orders_per_signup (CTE) & signup_index
    b1 --> cao_2["cao_2<br/>FULL OUTER JOIN"]
    cm_8 --> cao_2
    cao_2 --> cm_9["★ cm_9 [CTE]<br/>(orders_per_signup)"]
    cm_9 --> cm_10["cm_10<br/>(signup_index = * 100)"]

    %% Branch 3: Merged gross_revenue + units_sold + order_lines
    sma_1 --> b3["ctr_8 → jso_5(⟕ user) → wcc_7 → am_6 → cm_15<br/>(gross_revenue + units_sold + order_lines 合并)"]
    sma_2 --> b3

    %% Branch 4: calendar_order_lines + Time Spine
    sma_1 --> b4["ctr_4 → jso_3(⟕ user) → wcc_4 → am_4"]
    sma_2 --> b4
    b4 --> jts_0["jts_0<br/>JoinToTimeSpineNode"]
    ts_prep --> jts_0
    jts_0 --> cm_13["ctr_6 → wcc_5 → cm_13<br/>(calendar_order_lines, COALESCE 0)"]

    %% Top Combine -> OrderByLimit -> Sink
    cm_10 --> cao_3["cao_3<br/>Combine 5 Branches (FULL OUTER JOIN)"]
    cm_9 --> cao_3
    b3 --> cao_3
    cm_8 --> cao_3
    cm_13 --> cao_3
    cao_3 --> obl_1["obl_1<br/>ORDER BY ... LIMIT 20"] --> wrd_1["wrd_1<br/>WriteToResultDataTableNode"]
```

---

## 四、阶段 3：SQL 生成与优化环节的拓扑图（`SqlPlan` 四阶段演进）

在 `SqlOptimizationLevel.O5` 下，`DataflowToSqlPlanConverter` 会依次生成并变换 4 个版本的 `SqlPlan` 拓扑图：

1. **Stage 0 — Raw `SqlPlan`（`DataflowNodeToSqlCteVisitor`）**：**77 节点 / 76 边，980 投影列**
   - **DAG → 树的转换**：将上述 4 个共享 DFP 节点提取为挂载在根节点 `ss_449.cte_sources` 上的 `SqlCteNode`（`cte_16` ~ `cte_19`），把下游所有复用边切断为 `SqlTableNode("xxx_cte")` 叶子节点。从此图严格变为**树**（边数 = 节点数 - 1）。
2. **Stage 1 — `SqlColumnPrunerOptimizer`**：**77 节点 / 76 边，254 投影列（-74%）**
   - 拓扑结构不变，但自顶向下裁剪所有未被引用的维度、实体与时间粒度列。
3. **Stage 2 — `SqlRewritingSubQueryReducer`**：**42 节点 / 41 边，108 投影列（-45% 节点）**
   - 折叠单源透传子查询（例如 `Selector + Where + Aggregate + Compute` 合并为单层 `SELECT`，`OrderByLimit` 合并到顶层 `Combine`）。
4. **Stage 3 — `SqlTableAliasSimplifier`**：**42 节点 / 41 边，108 投影列**
   - 将冗长内部别名规范化为 `subq_8`、`subq_13`、...、`subq_57`。

### 最终 42 节点 `SqlPlan` 结构图（实线 = 语法树，虚线 = CTE 逻辑引用）

```mermaid
flowchart LR
    %% 4 CTEs
    subgraph CTEs["WITH 子句（4 个 SqlCteNode）"]
        tfc_82["tfc_82: order_detail"] --> ss_428["ss_428 (6列)"] --> cte_16["cte_16: sma_10001_cte"]
        tfc_84["tfc_84: user"] --> ss_429["ss_429 (7列)"] --> cte_17["cte_17: sma_10002_cte"]
        tfc_86["tfc_86: sma_10002_cte"] --> ss_430["ss_430 (4列)"] --> ss_431["ss_431 (4列)"] --> cte_18["cte_18: cm_8_cte"]
        tfc_83["tfc_83: sma_10001_cte"] --> ss_432["ss_432"] --> ss_433["ss_433 (⟕)"]
        tfc_85["tfc_85: sma_10002_cte"] --> ss_433
        ss_433 --> ss_434["ss_434 (SUM)"] --> ss_435["ss_435 (FOJ)"]
        tfc_87["tfc_87: cm_8_cte"] --> ss_435
        ss_435 --> ss_436["ss_436 (/)"] --> cte_19["cte_19: cm_9_cte"]
    end

    %% Main Query 5 branches
    subgraph Main["主查询 5 路 FULL OUTER JOIN（ss_449）"]
        tfc_88["tfc_88: cm_9_cte"] --> ss_426["ss_426"] --> ss_427["ss_427 (subq_27: signup_index)"]
        tfc_89["tfc_89: cm_9_cte"] --> ss_437["ss_437 (subq_28: orders_per_signup)"]
        tfc_90["tfc_90: sma_10001_cte"] --> ss_438["ss_438"] --> ss_439["ss_439 (⟕)"]
        tfc_91["tfc_91: sma_10002_cte"] --> ss_439
        ss_439 --> ss_440["ss_440 (subq_38: 3 指标合并)"]
        tfc_92["tfc_92: cm_8_cte"] --> ss_441["ss_441 (subq_39: user_signups)"]
        tfc_95["tfc_95: mf_time_spine"] --> ss_442["ss_442 (subq_53)"] --> ss_446["ss_446 (subq_55: ⟕)"]
        tfc_93["tfc_93: sma_10001_cte"] --> ss_443["ss_443"] --> ss_444["ss_444 (⟕)"]
        tfc_94["tfc_94: sma_10002_cte"] --> ss_444
        ss_444 --> ss_445["ss_445 (subq_48)"] --> ss_446 --> ss_447["ss_447"] --> ss_448["ss_448 (subq_57: COALESCE 0)"]
    end

    cte_16 --> ss_449["ss_449 (Root, 10列)<br/>5路 FULL OUTER JOIN + GROUP BY<br/>ORDER BY + LIMIT 20"]
    cte_17 --> ss_449
    cte_18 --> ss_449
    cte_19 --> ss_449
    ss_427 --> ss_449
    ss_437 --> ss_449
    ss_440 --> ss_449
    ss_441 --> ss_449
    ss_448 --> ss_449

    %% Logical CTE refs
    cte_17 -.-> tfc_86
    cte_16 -.-> tfc_83
    cte_17 -.-> tfc_85
    cte_18 -.-> tfc_87
    cte_19 -.-> tfc_88
    cte_19 -.-> tfc_89
    cte_16 -.-> tfc_90
    cte_17 -.-> tfc_91
    cte_18 -.-> tfc_92
    cte_16 -.-> tfc_93
    cte_17 -.-> tfc_94
```

---

## 五、阶段 4：`ExecutionPlan` 与最终 SQL 渲染

由于所有公共分支复用均已通过 `WITH` CTE 在单条 SQL 内完成，且终点是单个 `WriteToResultDataTableNode`，`DataflowToExecutionPlanConverter` 生成的 `ExecutionPlan` 只包含 **1 个执行任务节点**：

```mermaid
flowchart LR
    sql_plan["Optimized SqlPlan<br/>(42 节点 / 41 边)"] -->|PostgresSQLSqlPlanRenderer| task["SelectSqlQueryToDataTableTask<br/>(337 行 PostgreSQL SQL)"]
```
