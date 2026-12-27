# 环节 ⑤：SqlPlan 逐节点构建、CTE 提取与 O5 优化渲染（DAG 3 → 最终 SQL）

> 配套交互可视化：打开 [05-环节5-SqlPlan构建与优化渲染.html](./05-环节5-SqlPlan构建与优化渲染.html)，跟着 **48 步 DFS 子树生长 + `#49` 挂载顶层 `WITH` + `#50` `O5` 折叠** 实时对照源码。

---

## 一、本环节的输入、输出与 4 个子阶段

- **输入**：环节 ③ 优化后的 `DataflowPlan`（DAG 3：48 节点 · 54 边 · 顶层 5 路）。
- **输出**：结构化 `SqlPlan` → PostgreSQL 文本（[case-10.sql](./case-10.sql)，337 行）。
- **核心源码**：
  - 总控入口：`metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py`（`DataflowToSqlPlanConverter`）
  - CTE 分派子类：`metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py`（`DataflowNodeToSqlCteVisitor`）
  - 节点翻译父类：`metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py`（`DataflowNodeToSqlSubqueryVisitor`）
  - 方言渲染：`metricflow/execution/dataflow_to_execution.py`（`SqlPlanRenderer.render_sql_plan`）

整个转换按顺序走 4 个子阶段：
1. **预分析共享节点**：`DataflowPlanAnalyzer.find_common_branches()` 扫描 DAG 3，找出被多处复用的 4 个节点作为 CTE 候选集合：`{sma_10001, sma_10002, cm_8, cm_9}`。
2. **后序 DFS 逐节点建树（#1~#48）**：从终点 `wrd_1` 出发递归向下访问 `parent_node`，返回时每一层把父节点产出的 `SqlDataSet` 包进新的 `SqlSelectStatementNode`（遇到 CTE 候选节点则抽离侧挂）。
3. **顶层统一挂载 `WITH`（#49，`dataflow_to_sql.py:228-253`）**：把侧挂池里的 4 个 CTE 一次性挂到根节点 `cte_sources` 上。
4. **O5 SQL 优化 + 方言渲染（#50，`dataflow_to_sql.py:258-278`）**：跑列裁剪、子查询折叠、别名规整，再交给 `PostgresSqlPlanRenderer` 输出最终 SQL 原文。

---

## 二、核心机制：每个节点如何用 `parentNode` 构造当前 `SqlDataSet`？

每次 `get_output_data_set(node)` 返回的都不是纯 SQL 字符串，而是一个 **`SqlDataSet(sql_select_node, instance_set)`**：
- **`sql_select_node`**：结构化的 SQL 查询节点树（记录 `SELECT`、`FROM`、`JOIN`、`WHERE`、`GROUP BY`、`ORDER BY`、`LIMIT`）；
- **`instance_set`**：语义元数据目录（记录当前查询输出了哪些指标、维度、时间、实体，以及它们各自对应的 SQL 列别名）。

下游节点拿到父节点的 `SqlDataSet` 后，**通过 `instance_set` 找到所需列名，把父节点的 `sql_select_node` 塞进自己的 `FROM` 或 `JOIN` 子查询里**，从而让 `SqlPlan` 子树逐层长大：

| Dataflow 节点类型 | `parent_nodes` | 如何组装 `FROM / JOIN` | 对 `SELECT / WHERE / GROUP BY` 与 `InstanceSet` 的改造 | `test_10` 关键示例 |
| --- | --- | --- | --- | --- |
| `ReadSqlSourceNode` | 0 个 | `FROM 物理表` | 展开语义模型全部基础列（指标输入、维度、时间、实体） | `rss_10001` (37 列)、`rss_10004` (28 列) |
| `MetricTimeDimensionTransformNode` | 1 个 | `FROM (parent)` | **一滤 + 一扩**：过滤匹配 `agg_time_dimension` 的简单指标 + 保留原时间列并复制追加 11 个 `metric_time__*` 别名列 | `sma_10001` (37→48 列)、`sma_10002` (28→39 列) |
| `ConstrainTimeRangeNode` | 1 个 | `FROM (parent)` | 全列透传 + 查 `metric_time__day` 列生成 `WHERE ... BETWEEN start AND end` | `ctr_0` (48→48 列) |
| `SelectorNode` | 1 个 | `FROM (parent)` | 按 `include_specs` 做语义级列裁剪，只投影后续需要的列 | `pfe_0` (39→3 列)、`pfe_20` (50→6 列) |
| `JoinOnEntitiesNode` | 2+ 个 | `FROM (左表) LEFT OUTER JOIN (右表)` | 按公共实体键等值连接，给右表维度挂实体前缀（如 `user__region`），合并左右 `InstanceSet` | `jso_0` (`ctr_0` + `pfe_0` → 50 列) |
| `WhereFilterNode` | 1 个 | `FROM (parent)` | 全列透传 + 附加用户业务 `WHERE` 过滤条件 | `wcc_0` (`region IN ... AND vip_flag`) |
| `AggregateSimpleMetricInputsNode` | 1 个 | `FROM (parent)` | 查指标定义给输入列套聚合函数（如 `SUM(...)`），其余维度列进 `GROUP BY` | `am_6` (3 个 `SUM` + `GROUP BY 3 维`) |
| `ComputeMetricsNode` | 1 个 | `FROM (parent)` | 将聚合输入转正为 `MetricInstance`，或生成比率（含 `NULLIF`）/ 派生（`* 100`）/ 补零（`COALESCE`）表达式 | `cm_9` (比率)、`cm_10` (指数)、`cm_13` (补零) |
| `CombineAggregatedOutputsNode` | 2~N 个 | `FROM (父1) FULL OUTER JOIN (父2..N)` | 按公共维度链式 `FULL OUTER JOIN` + `COALESCE` 合并维度键 + `MAX` 合并指标 + `GROUP BY` | `cao_2` (2 路)、`cao_3` (5 路大汇合) |
| `AliasSpecsNode` | 1 个 | `FROM (parent)` | 修改指定 Spec 的列别名（如时间脊 `ds__day → metric_time__day`） | `as_0` |
| `JoinToTimeSpineNode` | 2 个 | `FROM (时间脊) LEFT OUTER JOIN (聚合结果)` | **注意左右互换**：时间脊作左表保留缺失日期行，指标聚合结果作右表 | `jts_0` (`pfe_15` 左连 `am_4`) |
| `OrderByLimitNode` | 1 个 | `FROM (parent)` | 全列透传 + 追加全局 `ORDER BY` 与 `LIMIT 20` | `obl_1` |
| `WriteToResultDataTableNode` | 1 个 | `FROM (parent)` | 开启 `use_column_orderer=True`，按 `INPUT_ORDER` 重排最终 10 列顺序 | `wrd_1` (DFS 终点) |

---

## 三、4 个最容易卡壳的深度源码细节

### 1. 为什么 `visit_metric_time_dimension_transform_node` 会被调用 5 次？
在 `test_10` 里打断点，会发现它进入 5 次：
- **第 1~3 次（初始化预热）**：在 `MetricFlowEngine.__init__` 里，`node_output_resolver.cache_output_data_sets(source_node_set.all_nodes)` 用父类 `DataflowNodeToSqlSubqueryVisitor` 预热 3 个源节点（`sma_10001`、`sma_10002`、`sma_10000`），供前面阶段查输出语义。
- **第 4 次（正式 `explain()` 首次进入）**：`DataflowToSqlPlanConverter` 创建了全新的 `DataflowNodeToSqlCteVisitor`（缓存为空），递归下探到 `sma_10001`（`order_detail / ordered_on`），生成 48 列全量 `SELECT` 并抽成 `sma_10001_cte`。
- **第 5 次**：同一 Visitor 处理 `sma_10002`（`user / registered_on`）并抽成 `sma_10002_cte`。
- 之后 `gross_revenue` / `calendar_order_lines` 等分支再访问 `sma_10001` / `sma_10002` 时，**直接命中缓存复用 CTE，不再进入该方法**。

### 2. 11 个时间变体：`DATE_TRUNC` 与 `extract_*` / `dow` 是什么？
`ordered_on` 基础粒度为 `day`，因此源节点展开 11 个时间变体，并在 `MetricTimeDimensionTransformNode` 中全部复制一份 `metric_time__*`：
- **5 个截断粒度（`DATE_TRUNC`）**：`day / week / month / quarter / year`，返回日期，用于看**时间趋势**。
- **6 个日期部件提取（`EXTRACT`）**：`extract_year`、`extract_quarter`、`extract_month`、`extract_day`、`extract_dow`（**Day of Week**，ISO 标准周一=1~周日=7）、`extract_doy`（**Day of Year**，1~366），返回纯整数，用于看**周期规律**。
- 如果一张表有多个聚合时间列（如 `ordered_on` 和 `shipped_on`），`SourceNodeBuilder` 会拆出多个 `MetricTimeDimensionTransformNode`，各自过滤匹配指标、各自投影 `metric_time`，最后按 `metric_time` 做 `FULL OUTER JOIN`，绝不在一次 `GROUP BY` 里混算。

### 3. CTE 提取的“一分为二”与拓扑序保证（`dataflow_to_cte.py`）
当 `DataflowNodeToSqlCteVisitor._default_handler` 识别到当前节点在 `_nodes_to_convert_to_cte` 中（且 `pending_output_value_mapping is None`）：
1. **定义侧挂**：把当前节点完整的 `SqlSelectStatementNode` 打包成 `SqlCteNode(cte_alias="{node_id}_cte")`，存入 `self._node_to_cte_generation_result` 字典，**不嵌入下游树**。
2. **返回读取句柄**：真正返回给下游父节点的，是轻量的 `SELECT <全量列> FROM {node_id}_cte`（`from_source` 换成 `SqlTableNode`）。
3. **不做提前下推与裁剪**：CTE 定义先保持干净全量（不含下游 WHERE，不提前删列），等后续 `O5` 优化器统览所有引用者后再统一裁剪。
4. **天然拓扑序**：后序递归保证了被依赖的 CTE 一定先入字典（`sma_10001_cte → sma_10002_cte → cm_8_cte → cm_9_cte`），最终 `WITH` 顺序天然合法。

### 4. `dataflow_to_sql.py:253` 到最终 SQL 原文的最后三步
- 走到 **`dataflow_to_sql.py:253`（`sql_node = data_set.sql_node`）**：48 步 DFS 已结束，4 个 CTE 也已在 L228-L241 挂到顶层 `cte_sources`，此时拿到的是**语义完整但臃肿的原始 `SqlPlanNode` 树（共 77 个 SQL 节点，含 59 个 `SELECT`、980 列投影）**。
- **O5 SQL 优化器（L258-L266）**：
  - **列裁剪（Column Pruner）**：`sma_10001_cte` 从 48 列砍到 6 列，`sma_10002_cte` 从 39 列砍到 7 列，总投影列从 980 砍到 254；
  - **子查询折叠（SubQuery Reducer）**：压平冗余套壳，`SELECT` 从 59 层骤降到 24 层（总 SQL 节点 77 → 42）。
- **封装与渲染**：L278 包装成 `SqlPlan(render_node=sql_node)`，再由 `SqlPlanRenderer.render_sql_plan()` 按目标方言（PostgreSQL）翻译为最终 337 行 SQL 字符串（[case-10.sql](./case-10.sql)）。
