# MetricFlow 分层 SQL 优化器改造技术设计文档（面向 StarRocks 基准）

- **日期**：2026-12-29
- **状态**：Draft（待评审确认）
- **目标仓库**：`dbt-metricflow-service`（`src/dbt_metricflow_service` + `vendor/metricflow`）
- **核心基准引擎**：StarRocks（兼容 PostgreSQL / DuckDB 验证）

---

## 1. 背景与设计意图

### 1.1 现状痛点
MetricFlow 采用“先分治构造正确语义，再做局部启发式优化”的 SQL 生成管线：
1. `SourceScanOptimizer` 仅在同一 `CombineAggregatedOutputsNode` 的直接兄弟分支间做局部贪心合并；
2. `DataflowPlanAnalyzer.find_common_branches` 仅按路径引用计数 > 1 抽取 CTE，不做跨 CTE 谓词下推；
3. `SqlPlan` 渲染阶段仅做基础列裁剪与套壳折叠。

以仓库实测样本 [case-10.sql](../../../每天复习/sql生成/case-10.sql)（337 行）为例，即便经过 MetricFlow 全部原生优化，仍存在严重的结构与执行冗余：
- **跨层重复扫描与关联**：完全相同的 `order_detail LEFT JOIN user + 相同时间/业务过滤 + 相同 3 维 GROUP BY` 在 `cm_9_cte.subq_17`、主查询 `subq_38`、时间脊分支 `subq_48` 中被独立执行 **3 次**；
- **自连接 `FULL OUTER JOIN`**：主查询中 `subq_27`（算 `orders_per_signup * 100`）与 `subq_28`（读 `orders_per_signup`）均来自 `cm_9_cte`，却做了一次按 3 维键的 `FULL OUTER JOIN` 自连接；
- **分区裁剪失效**：时间过滤条件写成 `DATE_TRUNC('day', ordered_at) BETWEEN '2024-01-01' AND '2024-01-07'`，在 StarRocks 中无法触发 Range Partitioning 分区裁剪与 ZoneMap 过滤；
- **外连接未退化 & CTE 成为优化屏障**：`sma_10001_cte` / `sma_10002_cte` 无任何过滤全表扫描；`LEFT OUTER JOIN` 外层紧跟非空拒绝条件 `WHERE user__region IN ('east', 'west') AND user__vip_flag`，未退化为 `INNER JOIN` 并提前过滤维表；
- **防御性冗余聚合**：每个 `CombineAggregatedOutputsNode` 外层都包一层 `GROUP BY COALESCE(...) + MAX(...)`，在分组键非空且唯一时产生多余的 HashAggregate 与网络 Shuffle。

### 1.2 设计目标（Goals）
1. **吸收 Apache Calcite 核心优化方法论**（IR 分层、可插拔 Rule Engine、Metadata 唯一键/可空性推导），在纯 Python 技术栈内构建轻量级分层 SQL 优化器；
2. **直击 StarRocks MPP 执行瓶颈**：大幅减少 `OlapScanNode` 扫描行数（打通分区裁剪）、减少 `FULL OUTER JOIN` 与 `EXCHANGE`（Shuffle）次数、消除重复大表 Join 与聚合；
3. **严格保障语义等价与安全边界**：100% 兼容现有 `sql_policy`（行列权限校验与行级过滤注入），且 `explain` 与 `query` 输出口径完全一致；
4. **可观测与可量化**：提供规则级命中轨迹（`OptimizationTrace`）、自动化等价性测试套件、以及 StarRocks `EXPLAIN ANALYZE` 基准与消融实验（Ablation Study）。

### 1.3 非目标与反目标（Non-Goals & Anti-Goals）
- **非目标**：
  - 不引入 JVM / Apache Calcite 侧车服务，不做异构多源联邦查询；
  - 本期不做基于统计信息的全功能 Volcano CBO 枚举，不做物化视图自动路由（留作后续演进方向）；
  - 不在 MetricFlow 原有核心类里堆砌优化决策逻辑：**所有优化分析与改写决策必须隔离在独立的 `DataflowPlanOptimizer` Pass 中**；仅允许对 `ComputeMetricsNode`、`AggregateSimpleMetricInputsNode`、`CombineAggregatedOutputsNode` 及 `DataflowToSqlPlanConverter` 做**最小化、向后兼容的可选元数据字段扩展**（默认值为 `None`/原行为，关闭 Pass 时与上游 100% 一致）。
- **反目标（什么情况算失败）**：
  - 任何规则导致结果集与原 SQL 在 `NULL` 键、时间脊补零、比率除零、空表场景下出现哪怕 1 行差异；
  - 优化后的 SQL 导致 `sql_policy.analyze_business_sql` 误拒（422）或绕过行级权限过滤；
  - 优化规则本身成为“黑盒硬编码”，无法单独开关或无法在 StarRocks 上测出明确的 `EXPLAIN ANALYZE` 收益。

---

## 2. 备选方案对比（Approaches）

| 维度 | 方案 A1：纯服务层 `sqlglot` 优化 | 方案 A2：纯 `vendor/metricflow` 内部改造 | **方案 A3：分层混合架构（选定）** | 路线 B：独立 Java Calcite 服务 |
| --- | --- | --- | --- | --- |
| **改造位置** | 仅 `src/dbt_metricflow_service` | 仅 `vendor/metricflow` | `vendor/metricflow`（语义 IR Pass）+ 服务层 `sqlglot`（代数/方言 Rule） | 新增 JVM 服务 + RPC |
| **跨层 3 合 1 / 自连接消除** | 极难安全实现（缺语义元数据） | 原生支持 | **原生支持（Layer 1）** | 支持，但需同步 Schema |
| **StarRocks 分区裁剪/外连接退化** | 容易实现 | 方言耦合重，难维护 | **原生支持（Layer 2）** | 需定制 StarRocks `SqlDialect` |
| **上游 MetricFlow 升级成本** | 最低 | 较高 | **低（独立 Pass 挂载，侵入面极小）** | 无，但多维护一套 JVM 栈 |
| **工程性价比与面试竞争力** | 偏浅（像 AST 后处理脚本） | 偏重单一引擎内部 | **最高（完整体现 IR 分层 + 规则引擎 + 数仓调优闭环）** | 过重（Python 服务强插 JVM） |

**决策**：选择 **方案 A3（分层混合架构）**。核心原则是 **“语义归语义，方言归方言”**——凡是依赖指标血缘、实体主键、分组键唯一性的优化放在 Layer 1（`DataflowPlan`），凡是依赖关系代数化简与 StarRocks 物理执行特性的优化放在 Layer 2（`sqlglot` 规则引擎）。

---

## 3. 整体架构与安全边界

### 3.1 分层优化管线

```mermaid
flowchart TD
    Req["MetricFlowQueryRequest\n(query / explain)"] --> Build["DataflowPlanBuilder\n生成原始 DataflowPlan"]
    Build --> NativeOpt["MetricFlow 原生优化\nSourceScanOptimizer (局部兄弟合并)"]

    subgraph L1["Layer 1: 语义逻辑优化层 (vendor/metricflow 独立 Pass)"]
        P1["Pass 1: GlobalSubtreeMergeOptimizer\n跨层全局子树等价类合并"]
        P2["Pass 2: DerivedSelfJoinEliminator\n派生/基础指标共源，消除自连接"]
        P3["Pass 3: ConditionalAggMerger\n同源异过滤合并为条件聚合"]
        P4["Pass 4: RedundantCombineAggEliminator\n基于 UniqueKey+NonNull 消除外层 GROUP BY"]
        P1 --> P2 --> P3 --> P4
    end

    NativeOpt --> L1
    L1 --> CTE["DataflowPlanAnalyzer.find_common_branches\n+ DataflowToSqlPlanConverter + O5"]
    CTE --> Render["StarRocksPlanRenderer\n渲染方言 SQL"]

    subgraph L2["Layer 2: 代数与方言优化层 (src/dbt_metricflow_service sqlglot 规则引擎)"]
        R1["Rule 1: OuterToInnerJoinRule\nNull-rejecting WHERE 退化 LEFT JOIN"]
        R2["Rule 2: CtePredicatePushdownRule\n跨 CTE 公共谓词下推"]
        R3["Rule 3: SargableTimeRangeRule\nDATE_TRUNC BETWEEN → 半开区间分区裁剪"]
        R4["Rule 4: SubqueryAndProjectionPruner\n嵌套折叠 + 重复投影/WHERE 清理"]
        R1 --> R2 --> R3 --> R4
    end

    Render --> L2
    L2 --> ExplainOut{"mode == EXPLAIN?"}
    ExplainOut -- "是" --> ReturnSQL["返回优化后 SQL + OptimizationTrace"]
    ExplainOut -- "否" --> Policy["Layer 3: 安全边界 (StarRocksSqlClient.query)\nanalyze_business_sql + apply_row_rules"]
    Policy --> Exec["StarRocks 执行引擎"]
```

### 3.2 与 `sql_policy` 的安全契约（关键约束）
在 [starrocks.py](../../../src/dbt_metricflow_service/adapters/starrocks.py) 中，受管查询会在 `StarRocksSqlClient.query()` 内对 MetricFlow 渲染出的最终 SQL 执行 `analyze_business_sql()` 与 `apply_row_rules()`。为保证安全边界不被破坏：
1. **严格顺序**：Layer 2 优化器挂载在 `StarRocksPlanRenderer.render_sql_plan()` 出口处（或统一的渲染包装器中），确保：
   - `explain()` 与 `query()` 走**同一条优化管线**，排查 SQL 与线上执行 SQL 完全一致；
   - `sql_policy` 始终在 Layer 2 **之后**运行，成为访问数据库前的最后一道不可绕过关口。
2. **AST 不变量约束**：Layer 2 的所有规则必须遵守：
   - 不改写、不隐藏物理表的 `catalog.schema.table` 标识与表别名结构，确保 `policy_catalog` 仍能准确解析每处物理读取；
   - 不引入 `sql_policy` 禁止的语法结构（如动态 SQL、非标准系统函数、未知子查询形态）；
   - 当任何单条优化规则抛出异常或触发校验失败时，**安全降级回退到该规则前的 AST**（Fail-safe，绝不阻断正常查询）。

### 3.3 配置开关、多方言适配与可观测性（`OptimizerConfig` & `OptimizationTrace`）
- **开关作用域与默认状态（架构决策）**：
  - 通过服务级配置（`config/service.yaml` 映射到不可变 `OptimizerConfig`）+ 内部 Python API（供单测与 Benchmark 消融实验注入）控制每个 Pass / Rule 的独立开关；**不暴露在公开 HTTP 查询契约中**，避免污染接口或被外部调用绕过预期策略。
  - 生产默认 `enabled = False`（灰度开关），保证仓库现有 `explain` 快照与回归测试零破坏；在优化器测试套件与 Benchmark 中显式开启。
- **多方言适配**：
  - Layer 2 的 `SqlOptimizer` 接收 `target_dialect` 参数（支持 `"starrocks"` / `"duckdb"` / `"postgres"`），挂载在共享的 `PlanRenderer` 包装层上（`StarRocksPlanRenderer` 传 `"starrocks"`，CI 本地等价性测试可直接对 DuckDB/PostgreSQL 生效）。
  - Null-Safe 等值连接统一用 `sqlglot` 的 `exp.NullSafeEQ` 表达，自动在 StarRocks 渲染为 `<=>`，在 DuckDB / PostgreSQL 渲染为 `IS NOT DISTINCT FROM`。
- **可观测性（`OptimizationTrace`）**：
  - 记录每个 Pass / Rule 是否启用、是否命中、改写耗时（ms）及异常回退原因；
  - 记录优化前后的结构指标：`olap_scan_count`、`join_count`、`full_outer_join_count`、`select_node_count`、`cte_count`、`sargable_rewrites`。

---

## 4. Layer 1：语义逻辑优化层详细设计（`vendor/metricflow`）

> 挂载方式：在 `MetricFlowEngine` 的 `DataflowPlan` 优化链中，紧随原生 `SourceScanOptimizer` 之后，按开关顺序执行以下 4 个独立的 `DataflowPlanOptimizer` 子类。

### 4.1 Pass 1：`GlobalSubtreeMergeOptimizer`（跨层全局子树等价类合并）

#### 解决什么问题
原生 `SourceScanOptimizer` 只在同一个 `CombineAggregatedOutputsNode` 的直接父节点列表里两两匹配。在 `case-10.sql` 中：
- `cm_15`（顶层 `cao_3` 下）：算 `gross_revenue, units_sold, order_lines`
- `cm_7`（内层 `cao_2 / cm_9_cte` 下）：算 `order_lines`
- `am_4`（时间脊 `jts_0` 下）：算 `calendar_order_lines`（本质也是 `SUM(1)`）

三者共享完全相同的 `order_detail JOIN user + 时间过滤 + 业务 WHERE + 3 维 GROUP BY`，却因为分处 DAG 不同层级而无法合并。

#### 核心算法：规范指纹（Canonical Digest）+ 全局聚合归并
借鉴 Calcite Memo 中按算子结构哈希归并等价类的思想，定义 **`AggregateBaseDigest`**（剥离具体要聚合的指标列，只保留决定“行集合与分组粒度”的规范化特征）：

```python
@dataclass(frozen=True)
class AggregateBaseDigest:
    source_table_id: str                       # 规范化源节点 (如 sma_10001)
    time_range_constraint: TimeRangeConstraint | None
    normalized_joins: tuple[JoinSignature, ...] # 按实体键排序的 Join 签名
    normalized_where: tuple[str, ...]           # 拆解 AND 并字典序归一化的 WHERE 谓词
    group_by_specs: tuple[InstanceSpec, ...]    # 排序后的分组维度/时间/实体 Spec
```

**两遍扫描改写伪代码**：
```python
def optimize(plan: DataflowPlan) -> DataflowPlan:
    # Pass A: 全局 DFS 收集所有 AggregateSimpleMetricInputsNode，按 AggregateBaseDigest 分桶
    buckets: dict[AggregateBaseDigest, list[AggregateSimpleMetricInputsNode]] = defaultdict(list)
    for node in walk_all_nodes(plan.sink_node):
        if isinstance(node, AggregateSimpleMetricInputsNode):
            digest = compute_base_digest(node)
            if digest is not None:  # 含半加性/自定义窗口等不安全算子时返回 None 跳过
                buckets[digest].append(node)

    # Pass B: 对 len(nodes) > 1 的桶，合并为唯一的超集节点 SuperAggNode
    replacement_map: dict[DataflowPlanNode, DataflowPlanNode] = {}
    for digest, agg_nodes in buckets.items():
        if len(agg_nodes) <= 1:
            continue
        # 1. 取上游所有简单指标输入的并集，重建上游 SelectorNode（并集投影）
        merged_input_specs = union_simple_metric_inputs(agg_nodes)
        super_parent = rebuild_upstream_with_union_specs(agg_nodes[0].parent_node, merged_input_specs)
        # 2. 构造唯一的 SuperAggregateNode，同时计算桶内所有简单指标的聚合
        super_agg = AggregateSimpleMetricInputsNode.create(
            parent_node=super_parent,
            null_fill_value_mapping=merge_null_fill_mappings(agg_nodes),
        )
        # 3. 为每个原 agg_node 在下游挂轻量 SelectorNode（或直接映射）只取自身所需列
        for orig in agg_nodes:
            replacement_map[orig] = project_original_specs(super_agg, orig)

    # Pass C: 重建 DAG；后续 find_common_branches 会自动把被多处引用的 super_agg 抽成单个 CTE！
    return rewrite_dag(plan, replacement_map)
```

#### 语义等价边界证明
- **安全条件**：仅当桶内所有节点满足：① 相同的 `source_node` 与 `agg_time_dimension`；② 相同的 `JoinOnEntitiesNode` 链路与连接类型；③ 等价的 `TimeRange` 与 `WhereFilter`；④ 相同的 `GROUP BY` 键集合；⑤ 不包含改变行基数的算子（如 `JoinToTimeSpineNode` 位于 `Aggregate` **下游**，因此时间脊分支的 `am_4` 可以安全参与合并，时间脊 `LEFT JOIN` 仍保留在 `SuperAggNode` 下游）。
- **常量指标去重**：若两个简单指标底层表达式同为常量 `1` 且聚合函数同为 `SUM`（如 `__order_lines` 与 `__calendar_order_lines`），在 `SuperAggNode` 中只算一次 `SUM(1)`，下游通过别名复用。

---

### 4.2 Pass 2：`DerivedSelfJoinEliminator`（消除派生指标自连接）

#### 解决什么问题
在 `case-10.sql` 中，`signup_index = orders_per_signup * 100`（`cm_10`）与 `orders_per_signup`（`cm_9`）同时出现在顶层 `CombineAggregatedOutputsNode`（`cao_3`）下，导致生成 `cm_9_cte FULL OUTER JOIN cm_9_cte`。

#### 核心算法
扫描每个 `CombineAggregatedOutputsNode` 的父分支列表 `parents`：
1. 若分支 $A$ 是 `ComputeMetricsNode(parent=B, output_metrics=M_A)`，且分支 $B$（或与 $B$ 语义等价的分支）**同时也是**当前 `CombineAggregatedOutputsNode` 的兄弟节点，且 $A$ 与 $B$ 之间**不存在**过滤（`WhereFilterNode`）、时间脊（`JoinToTimeSpineNode`）或重新聚合算子；
2. 将 $A$ 与 $B$ 合并为单一分支：$A' = \text{ComputeMetricsNode}(parent=B, \text{pass\_through\_metrics}=M_B, \text{computed\_metrics}=M_A)$，从 `parents` 中移除 $B$；
3. 若最终 `len(parents) == 1`，直接拆除该 `CombineAggregatedOutputsNode`。

**效果**：在 `case-10.sql` 中，直接消灭 `subq_27 FULL OUTER JOIN subq_28`，且顺带扩展：当 `cm_9_cte` 已经内部 `FULL OUTER JOIN` 了 `super_order_agg_cte` 和 `cm_8_cte`（`user_signups`）时，若 `cm_9_cte` 保留透传 `gross_revenue / units_sold / order_lines / user_signups`，**顶层 5 路 `FULL OUTER JOIN` 可直接坍缩为最多 2 路**！

---

### 4.3 Pass 3：`ConditionalAggMerger`（同源异过滤指标合并为条件聚合）

#### 解决什么问题
业务高频场景：同时查询「华东区 GMV」「华西区 GMV」「全站 GMV」，或「新客订单数」「老客订单数」。原生 MetricFlow 因 `WHERE` 不同，会拆成 $K$ 条扫表分支再做 $K$ 路 `FULL OUTER JOIN`。

#### 核心算法与边界
1. 对同源、同 Join、同 `GROUP BY`、仅 `WHERE` 不同的兄弟聚合分支 $\{b_1, b_2, \dots, b_k\}$，检查所有涉及指标是否均为**可条件化聚合函数**（`SUM`、`COUNT`、`COUNT_DISTINCT`、`MIN`、`MAX`）；
2. 合并为单次扫表：
   - 外层 `WHERE` 取各分支过滤条件的**析取并集** `WHERE (cond_1) OR (cond_2) OR ...`（若任一分支无过滤，则外层不加业务过滤，保留公共时间过滤）；
   - 每个指标改写为条件聚合：
     - `SUM(x)` → `SUM(CASE WHEN cond_i THEN x ELSE NULL END)`
     - `COUNT(x)` → `COUNT(CASE WHEN cond_i THEN x ELSE NULL END)`
     - `COUNT(DISTINCT x)` → `COUNT(DISTINCT CASE WHEN cond_i THEN x ELSE NULL END)`
3. **边界拦截**：
   - `AVG` 不直接改写为 `AVG(CASE ...)` 没问题（SQL `AVG` 忽略 `NULL`），但若存在 `fill_nulls_with` 语义需在聚合外层做 `COALESCE(..., 0)`；
   - 若某分支包含**不同维表 Join** 或 **半加性指标（`first`/`last`）**，则跳过合并。

---

### 4.4 Pass 4：`RedundantCombineAggEliminator`（基于 UniqueKey + Non-Nullability 消除冗余聚合）

#### 解决什么问题
`CombineAggregatedOutputsNode` 默认生成：
```sql
SELECT COALESCE(a.k1, b.k1) AS k1, MAX(a.m1) AS m1, MAX(b.m2) AS m2
FROM a FULL OUTER JOIN b ON a.k1 = b.k1
GROUP BY COALESCE(a.k1, b.k1)
```
在 StarRocks 中，这意味着每次 `Combine` 都要多做一次全局 `HASH AGGREGATE`（甚至多一次 `EXCHANGE`）。

#### 数学边界证明（面试核心问答点）
**问题**：为什么 MetricFlow 要在 `FULL OUTER JOIN` 外面包 `GROUP BY COALESCE(...) + MAX(...)`？
**原因有两个**：
1. 防止某个输入分支在分组键上**不唯一**（例如未聚合的分支）；
2. 防止分组键包含 **`NULL` 值**：SQL 中 `NULL = NULL` 为 `UNKNOWN`，若 `a` 有 `(NULL, 10)` 且 `b` 有 `(NULL, 20)`，`FULL OUTER JOIN` 会产出两行 `(NULL, 10, NULL)` 和 `(NULL, NULL, 20)`，需要靠外层 `GROUP BY` 合并成一行 `(NULL, 10, 20)`。

**可安全消除外层 `GROUP BY + MAX` 的充要条件**：
1. **Uniqueness（唯一性）**：参与 `Combine` 的每一个输入分支，其输出在 `join_keys` 上严格唯一（由 `AggregateSimpleMetricInputsNode` 或 `GroupBy` 算子静态保证，类似 Calcite `RelMdUniqueKeys`）；
2. **Non-Nullability（非空性）**：满足以下任一条件即可：
   - **条件 A（静态非空推导）**：每个 `join_key` 都被上游强非空约束覆盖——例如 `metric_time__day` 存在 `BETWEEN` 范围过滤、维度列存在 `IN (...)` / `=` / `IS NOT NULL` 或布尔真值过滤（如 `user__vip_flag`）；
   - **条件 B（Null-Safe Join 改写，StarRocks 原生支持）**：若某维度键可能为 `NULL`，在 StarRocks 中可将等值连接条件 `a.k = b.k` 改写为 Null-Safe 等值连接 `a.k <=> b.k`（仅限 2 路 `FULL OUTER JOIN`；多路链式 `FULL OUTER JOIN` 时若用 `COALESCE(...) <=> c.k` 同样成立）。

满足条件时，外层 `GROUP BY` 与 `MAX(...)` 可完全消除，退化为纯 `SELECT COALESCE(...) AS k, a.m1, b.m2` 投影！

---

## 5. Layer 2：代数与 StarRocks 方言优化层详细设计（`sqlglot` 规则引擎）

> 挂载位置：`src/dbt_metricflow_service/engines/sql_optimizer.py`（新模块），由 `StarRocksPlanRenderer.render_sql_plan()` 调用，输入 SQL 字符串 → `sqlglot.parse_one(..., read="duckdb")` → 不动点规则引擎 → 输出 StarRocks SQL。

### 5.1 轻量级不动点规则引擎（类 Calcite `HepPlanner`）

```python
class SqlOptRule(Protocol):
    name: str
    def apply(self, tree: exp.Expression, ctx: OptContext) -> tuple[exp.Expression, bool]: ...

def optimize_sql(
    sql: str,
    rules: Sequence[SqlOptRule],
    *,
    read_dialect: str = "duckdb",
    target_dialect: str = "starrocks",
    max_iterations: int = 4,
) -> OptimizeResult:
    tree = sqlglot.parse_one(sql, read=read_dialect)
    trace = OptimizationTrace()
    for _ in range(max_iterations):
        changed_in_round = False
        for rule in rules:
            snapshot = tree.copy()
            try:
                new_tree, changed = rule.apply(tree, ctx)
                if changed:
                    tree = new_tree
                    changed_in_round = True
                    trace.record_hit(rule.name)
            except Exception as err:
                tree = snapshot  # Fail-safe 回退
                trace.record_fallback(rule.name, str(err))
        if not changed_in_round:
            break
    return OptimizeResult(sql=tree.sql(dialect=target_dialect, pretty=True), trace=trace)
```

### 5.2 四大核心代数与方言规则

#### Rule 1：`OuterToInnerJoinRule`（外连接退化 + 谓词下推）
- **触发条件**：查询块中存在 `A LEFT OUTER JOIN B ON ...`，且外层 `WHERE`（合取项列表）中存在**仅引用右表 `B` 列**的 **Null-Rejecting 谓词** $P(B)$。
- **Null-Rejecting 判定规则（保守且严格）**：
  - 支持：`col = lit`、`col != lit`、`col >/>=/</<= lit`、`col IN (lit...)`、`col BETWEEN a AND b`、`col IS NOT NULL`、纯布尔列 `col`（如 `user__vip_flag`）、以及上述条件的 `AND` 组合；
  - 拒绝：`IS NULL`、`COALESCE(...)`、`CASE WHEN ...`、`OR`（除非 `OR` 两侧均严格 reject NULL）。
- **改写动作**：
  1. 将 `LEFT OUTER JOIN` 改写为 `INNER JOIN`；
  2. 将 $P(B)$ 下推至右表 `B` 内部（若 `B` 是子查询/表，提前在 Join 前过滤维表，大幅缩小 Hash Table 构建内存）。

#### Rule 2：`CtePredicatePushdownRule`（跨 CTE 公共谓词下推）
- **触发条件**：CTE `C` 在整个查询中被引用 $n \ge 1$ 次（位置 $r_1, \dots, r_n$），从每处引用外层的合取 `WHERE` 条件中提取**仅依赖 `C` 输出列**的谓词集合 $S_1, \dots, S_n$。
- **改写动作**：
  - 计算公共交集 $S_{\text{common}} = S_1 \cap S_2 \cap \dots \cap S_n$（通过 `sqlglot` 表达式归一化比对，将别名映射回 `C` 内部列）；
  - 若 $S_{\text{common}} \neq \emptyset$ 且 `C` 本身不含 `LIMIT` / 窗口函数 / 聚合（避免改变聚合/截断语义），将 $S_{\text{common}}$ 注入 `C` 的 `WHERE` 子句，并从各引用处移除已下推的冗余谓词。
- **StarRocks 收益**：直接将 `sma_10001_cte` 的时间过滤、`sma_10002_cte` 的 `region IN ('east', 'west') AND is_vip` 推到 `OlapScanNode` 扫描层。

#### Rule 3：`SargableTimeRangeRule`（时间截断条件改写，打通 StarRocks 分区裁剪）
- **核心痛点**：StarRocks 的 Range Partitioning 通常建立在原始时间列（如 `ordered_at`）上。`DATE_TRUNC('day', ordered_at) BETWEEN '2024-01-01' AND '2024-01-07'` 属于对分区列施加函数，**FE 无法裁剪分区**。
- **改写公式（半开区间证明）**：
  对于任意粒度 $g \in \{\text{day}, \text{week}, \text{month}, \text{quarter}, \text{year}\}$ 和常量日期边界 $s, e$（$s \le e$）：
  $$\text{DATE\_TRUNC}(g, c) \text{ BETWEEN } s \text{ AND } e \iff c \ge \text{trunc}(g, s) \;\land\; c < \text{add\_one\_unit}(g, \text{trunc}(g, e))$$
  - 示例（`day`）：`DATE_TRUNC('day', ordered_at) BETWEEN '2024-01-01' AND '2024-01-07'`
    $\implies$ `ordered_at >= '2024-01-01' AND ordered_at < '2024-01-08'`
  - 示例（`month`）：`DATE_TRUNC('month', ordered_at) BETWEEN '2024-01-01' AND '2024-03-01'`
    $\implies$ `ordered_at >= '2024-01-01' AND ordered_at < '2024-04-01'`
- **边界安全性**：
  - 仅对字面量常量边界改写；
  - 若 `s` 或 `e` 未对齐到粒度边界（例如 `DATE_TRUNC('month', c) >= '2024-01-15'`，实际上 1 月被排除，下界应为 `'2024-02-01'`），规则必须显式处理对齐逻辑，或在未对齐时保守跳过；
  - 仅当 `DATE_TRUNC` 与原始列在同一时区语义下时生效（StarRocks `DATE_TRUNC` 与 `DATETIME` 均为无时区本地时间语义，严格单调保序）。

#### Rule 4：`RedundantSubqueryAndProjectionPruner`（嵌套折叠与冗余清理）
- **去重 `WHERE` 条件**：消除如 `case-10.sql` 中 `subq_55` 对时间脊重复施加的两次 `BETWEEN`；
- **合并纯投影套壳子查询**：将 `SELECT a, b FROM (SELECT x AS a, y AS b FROM t WHERE p) sub WHERE q` 折叠为单层 `SELECT x AS a, y AS b FROM t WHERE p AND q`（如 `cm_8_cte` 里的 `subq_20`）；
- **CTE 重复列去重**：将 `sma_10002_cte` 中 `region` / `region AS user__region` 等同源重复投影合并为单列，降低网络传输与中间物化宽度。

---

## 6. 端到端实战对照：`case-10.sql` 优化前后对比

### 6.1 优化后目标 SQL（约 105 行，原版 337 行）

```sql
WITH filtered_user_cte AS (
  SELECT
    user_id AS user,
    DATE_TRUNC('day', created_at) AS metric_time__day,
    region AS user__region,
    is_vip AS user__vip_flag
  FROM rendered_query_1.user
  WHERE region IN ('east', 'west') AND is_vip
),

order_agg_cte AS (
  -- Pass 1 (3 路跨层全局合并为 1 次扫表+Join+聚合)
  -- Rule 1 (LEFT JOIN 退化为 INNER JOIN) + Rule 3 (Sargable 分区裁剪)
  SELECT
    DATE_TRUNC('day', o.ordered_at) AS metric_time__day,
    u.user__region,
    u.user__vip_flag,
    SUM(o.line_amount) AS gross_revenue,
    SUM(o.quantity) AS units_sold,
    SUM(1) AS order_lines
  FROM rendered_query_1.order_detail AS o
  INNER JOIN filtered_user_cte AS u
    ON o.user_id = u.user
  WHERE o.ordered_at >= '2024-01-01'
    AND o.ordered_at < '2024-01-08'
  GROUP BY
    DATE_TRUNC('day', o.ordered_at),
    u.user__region,
    u.user__vip_flag
),

user_signups_cte AS (
  -- Rule 2 & 3 (谓词下推 + Sargable 分区裁剪) + Rule 4 (折叠 subq_20)
  SELECT
    metric_time__day,
    user__region,
    user__vip_flag,
    COUNT(1) AS user_signups
  FROM filtered_user_cte
  WHERE metric_time__day >= '2024-01-01'
    AND metric_time__day < '2024-01-08'
  GROUP BY
    metric_time__day,
    user__region,
    user__vip_flag
),

calendar_orders_cte AS (
  -- 复用 order_agg_cte，不再重复扫 order_detail 和 Join user！
  -- 且外层 WHERE (user__region IN ... AND user__vip_flag) 使时间脊 LEFT JOIN 退化为 INNER JOIN
  SELECT
    ts.ds AS metric_time__day,
    oa.user__region,
    oa.user__vip_flag,
    COALESCE(oa.order_lines, 0) AS calendar_order_lines
  FROM rendered_query_1.mf_time_spine AS ts
  INNER JOIN order_agg_cte AS oa
    ON ts.ds = oa.metric_time__day
  WHERE ts.ds >= '2024-01-01'
    AND ts.ds < '2024-01-08'
),

combined_core_cte AS (
  -- Pass 2 (派生指标与基础指标共源，彻底消除 cm_9_cte 自连接)
  -- Pass 4 (分组键非空且唯一，消除冗余外层 GROUP BY + MAX)
  SELECT
    COALESCE(oa.metric_time__day, us.metric_time__day) AS metric_time__day,
    COALESCE(oa.user__region, us.user__region) AS user__region,
    COALESCE(oa.user__vip_flag, us.user__vip_flag) AS user__vip_flag,
    oa.gross_revenue,
    oa.units_sold,
    oa.order_lines,
    us.user_signups,
    CAST(oa.order_lines AS DOUBLE) / CAST(NULLIF(us.user_signups, 0) AS DOUBLE) AS orders_per_signup
  FROM order_agg_cte AS oa
  FULL OUTER JOIN user_signups_cte AS us
    ON oa.metric_time__day = us.metric_time__day
   AND oa.user__region = us.user__region
   AND oa.user__vip_flag = us.user__vip_flag
)

SELECT
  COALESCE(c.user__region, cal.user__region) AS user__region,
  COALESCE(c.metric_time__day, cal.metric_time__day) AS metric_time__day,
  COALESCE(c.user__vip_flag, cal.user__vip_flag) AS user__vip_flag,
  c.orders_per_signup * 100 AS signup_index,
  c.orders_per_signup,
  c.gross_revenue,
  c.units_sold,
  c.order_lines,
  c.user_signups,
  COALESCE(cal.calendar_order_lines, 0) AS calendar_order_lines
FROM combined_core_cte AS c
FULL OUTER JOIN calendar_orders_cte AS cal
  ON c.metric_time__day = cal.metric_time__day
 AND c.user__region = cal.user__region
 AND c.user__vip_flag = cal.user__vip_flag
ORDER BY metric_time__day, gross_revenue DESC, user__region
LIMIT 20;
```

### 6.2 静态结构指标对比

| 指标 | 原版 [case-10.sql](../../../每天复习/sql生成/case-10.sql) | 优化后目标 SQL | 降幅 / 收益 |
| --- | --- | --- | --- |
| SQL 总行数 | 337 行 | ~95 行 | **-72%** |
| `SELECT` 节点总数 | 24 个 | 6 个 | **-75%** |
| 事实表 `order_detail` 扫描次数 | 3 次（全表） | **1 次（分区裁剪）** | **扫表次数 -67%** |
| `order_detail JOIN user` 次数 | 3 次（`LEFT JOIN`） | **1 次（`INNER JOIN`）** | **大表 Join -67%** |
| `FULL OUTER JOIN` 次数 | 5 次（含 1 次自连接） | **2 次** | **-60%** |
| `GROUP BY` 聚合次数 | 6 次（含 2 次防御性聚合） | **2 次** | **-67%** |
| StarRocks 分区裁剪命中 | 否（`DATE_TRUNC` 包裹列） | **是（半开区间范围）** | **仅扫 7 天分区** |

---

## 7. 等价性验证与 StarRocks Benchmark 方案

### 7.1 正确性验证矩阵（Correctness First）
建立自动化回归套件 `tests/test_sql_optimizer_equivalence.py`，对以下 8 类场景同时运行「原版 SQL」与「优化后 SQL」，断言**结果集逐行完全一致**（含列顺序、数据类型、精度、`NULL` 值）：
1. `case-10` 综合场景（多指标 + 比率 + 派生 + 时间脊 + 多维过滤 + ORDER BY LIMIT）；
2. **NULL 维度键场景**：`region` 含 `NULL` 值，验证 `RedundantCombineAggEliminator` 正确保守保留或使用 `<=>` 而不丢行/不重行；
3. **时间脊补零场景**：查询窗口内存在无订单日期，且无针对右表的 `WHERE` 过滤，验证 `LEFT JOIN` 不被误退化为 `INNER JOIN`，缺失日期正确补 0；
4. **同源异过滤场景**：同时查华东 GMV、华西 GMV、全站 GMV（含 `COUNT(DISTINCT user_id)`）；
5. **边界日期/时区场景**：`ordered_at = '2024-01-07 23:59:59.999'` 与 `'2024-01-08 00:00:00'`，验证 `SargableTimeRangeRule` 半开区间精准无误；
6. **空表与除零场景**：分母 `user_signups = 0` 或无匹配行；
7. **`sql_policy` 集成场景**：开启行级权限与禁用列策略，验证优化后 SQL 通过 `analyze_business_sql` + `apply_row_rules` 且行级过滤正确生效；
8. **异常降级场景**：注入单条规则异常，验证 Fail-safe 回退不影响查询结果。

### 7.2 StarRocks 基准测试方案（面试量化证据）

#### 测试数据集设计（StarRocks 建表特征）
- `order_detail`（事实表）：**1,000 万 ~ 5,000 万行**，按 `ordered_at` 做 **按天 Range Partition（365 个分区）**，Hash 分桶 `DISTRIBUTED BY HASH(user_id) BUCKETS 16`；
- `user`（维表）：**200 万行**，主键 `user_id`，`region` 5 个枚举值，`is_vip` 占比 10%（高选择率，突出维表提前过滤收益）；
- `mf_time_spine`（时间脊）：365 行。

#### StarRocks 3.2+/3.3+ 原生 CBO 边界说明（面试高频追问点）
- StarRocks 3.2+/3.3+ 的 FE CBO 本身已具备部分局部优化能力（如简单场景的外连接转内连接、基于代价的 CTE Reuse / Inline 决策、以及显式定义 Expression Partitioning 时的 `date_trunc` 裁剪）；
- **但以下 4 类核心瓶颈 StarRocks CBO 依然无法替 MetricFlow 解决**，正是本方案（尤其是 Layer 1 + Sargable）产生数量级收益的根源：
  1. **跨层 3 次重复 `order_detail JOIN user` + 聚合**（不同子查询各自投影不同指标，CBO 无法自动跨查询块合并为单次聚合）；
  2. **`cm_9_cte FULL OUTER JOIN cm_9_cte` 自连接**（含多列 `COALESCE` 键时 CBO 难以消除）；
  3. **同源异过滤多指标拆成多路 `FULL OUTER JOIN`**（CBO 不会将其重写为单次扫描的条件聚合 `SUM(CASE WHEN ...)`）；
  4. **传统 Range Partition 表上的 `DATE_TRUNC` 过滤**（未配表达式分区时无法自动裁剪）及 **`FULL OUTER JOIN` 外层防御性 `GROUP BY + MAX`**。
- **Phase 3 交付物定位**：交付**完整可复现的 DDL + 千万级造数脚本 + 消融 Benchmark 运行器**（`scripts/benchmark_starrocks/`）；当接入目标 StarRocks 实例（推荐 3.2+ 或 3.3+）时一键执行并归档 `EXPLAIN` / `EXPLAIN ANALYZE` 对比报告。

#### 采集维度（基于 StarRocks `EXPLAIN` & `EXPLAIN ANALYZE`）
每条 Benchmark Query 预热 2 次后跑 5 次取中位数，并做**消融实验（Ablation Study）**：

| 实验组 | 开启优化 | StarRocks 分区裁剪 (`partitions`) | `OlapScanNode` 扫描行数 | `HASH JOIN` / `EXCHANGE` 数 | 执行耗时 (ms) | 峰值内存 (MB) |
| --- | --- | --- | --- | --- | --- | --- |
| Baseline | 原生 MetricFlow | `365/365` | 待实测 | 待实测 | 待实测 | 待实测 |
| +Layer 2 Only | 仅 `sqlglot`（下推+分区裁剪+外连退化） | `7/365` | 待实测 | 待实测 | 待实测 | 待实测 |
| +Layer 1 + Layer 2 | 完整 A3 方案 | `7/365` | 待实测 | 待实测 | 待实测 | 待实测 |

---

## 8. 分阶段实施路线与留给实现者的边界

### 8.1 建议实施顺序
- **Phase 1（快速出量化效果）**：落地 Layer 2（`src/dbt_metricflow_service/engines/sql_optimizer.py`）+ 接入 `StarRocksPlanRenderer` + `OptimizationTrace` + 等价性测试。无需改动 `vendor/metricflow` 即可在 StarRocks 上立刻测出分区裁剪与外连接退化收益。
- **Phase 2（硬核 IR 语义优化）**：初始化 `vendor/metricflow` submodule，落地 Layer 1 的 4 个独立 `DataflowPlanOptimizer` Pass（Pass 1~4），重点攻克 `case-10` 的 3 合 1 全局合并、自连接消除与唯一键去聚合。
- **Phase 3（StarRocks Benchmark 与面试材料沉淀）**：跑完千万级数据消融实验，归档 `EXPLAIN` / `EXPLAIN ANALYZE` 截图与对比数据。

### 8.2 留给实现者（Builder）自行决定的细节
- `OptimizationTrace` 的具体 JSON 序列化字段名及是否通过 HTTP Header / Debug 参数暴露；
- `sqlglot` 规则内部遍历 AST 使用 `transform()` 还是 `traverse_scope()`；
- Benchmark 造数脚本的具体目录位置（建议放在 `scripts/benchmark_starrocks/`）。
