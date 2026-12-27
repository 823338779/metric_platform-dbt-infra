# MetricFlow 如何把指标依赖图变成 SQL

以 [case 10 综合查询](../../vendor/metricflow/custom_tests/rendered_query_1/test_rendered_query_1.py#L256) 为例。打开[交互拓扑图](./index.html)，先看默认选中的 `orders_per_signup`，再切换到“数据流骨架”。选中节点时突出它的直接连线，切换视图会保留所选指标。

[第 7 章 · SQL Visitor](#sql-visitor) 从优化后的 48 个数据流节点接着讲。也可以直接打开[逐节点转换页](./sql-dag.html)或[查看初始 SQL 图](./sql-dag.html#graph)。

**所有图都从上往下读。** 在指标依赖图里，一条箭头表示“上面需要下面”。在数据流图里，一条箭头表示“上面的结果交给下面”。每张图独立编号，同层表示计算角色相同或处于相近的处理阶段。层号是本笔记的排版标记，不能用来判断数据库的执行顺序。

| 图层 | [指标依赖图](./diagrams/01-metric-dag.png) | [数据流骨架](./diagrams/02-dataflow.png) |
| --- | --- | --- |
| L1 | `tpl_0` 请求七个指标 | 五个简单指标分别提供聚合结果 |
| L2 | `drv_1` 指数依赖比值 | `cao_0` 对齐明细数、注册数 |
| L3 | `drv_0` 比值依赖两个计数 | `cm_2` 计算比值 |
| L4 | 五个简单指标并排，均不再引用其他指标 | `cm_3` 用比值计算指数 |
| L5 | — | `cao_1` 组合七份结果 |

对照两张图时，关注比值两侧各多了什么。`drv_0` 有两条直接依赖边。到数据流里，这两条输入分支先进入 `cao_0`，对齐后再交给 `cm_2` 做除法。

```text
MetricFlowQueryRequest
  → 解析和校验             MetricFlowQuerySpec
  → 建立指标依赖图          MetricEvaluationPlan     8 个节点，10 条边
  → 按节点类型构建分支      cao_1                    组合七个指标结果
  → 追加排序与结果出口      DataflowPlan             56 个节点
  → 数据流优化             DataflowPlan             48 个节点
  → SQL Visitor           SqlPlan                  4 个 CTE
  → SQL 优化与渲染         PostgreSQL               337 行，10 个输出列
```

这些编号和数量来自单独运行 case 10 的快照。源码、配置或运行顺序变化时，优先对照节点类型、指标和父子关系。

## 1. 先读懂请求

查询 2024 年 1 月 1 日至 7 日，东部和西部地区的 VIP 用户。按 `user__region`、`metric_time__day`、`user__vip_flag` 分组。结果按日期升序、收入降序、地区升序排列，最多 20 行。`INPUT_ORDER` 要求报表先按请求顺序返回三个维度，再返回七个指标。

| 指标定义 | 在本例中怎样算 |
| --- | --- |
| [signup_index](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml) | 比值乘 100。一个用户可以对应多条订单明细，指数可以超过 100 |
| [orders_per_signup](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml) | 同组的订单明细行数除以注册记录数 |
| [gross_revenue](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/gross_revenue.yaml) | 对订单明细的 `line_amount` 求和 |
| [units_sold](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/units_sold.yaml) | 对订单明细的 `quantity` 求和 |
| [order_lines](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/order_lines.yaml) | 每条订单明细输入 1，按组求和。同一笔订单有三行就会贡献 3 |
| [user_signups](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/user_signups.yaml) | 每条用户注册记录输入 1，按组求和 |
| [calendar_order_lines](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/calendar_order_lines.yaml) | 明细计数，聚合后接时间脊，空值补 0 |

[explain()](../../vendor/metricflow/metricflow/engine/metricflow_engine.py#L718) 进入 [\_create_execution_plan()](../../vendor/metricflow/metricflow/engine/metricflow_engine.py#L581)。依次看 L621 解析和校验查询、L664 构建数据流、L697 确定输出列序、L707 转换成执行计划。

在 [\_build_query_output_node()](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L323) 里，查询级地区和 VIP 过滤随 `MetricSpec` 传入各分支，日期范围进入 `predicate_pushdown_state`。请求中的排序和限行将保留给外层 `build_plan()`。

## 2. 七个指标为什么连成这张图

从 [建图调用处](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L363) 进入 [DepthFirstSearchMetricEvaluationPlanner.build_plan()](../../vendor/metricflow/metricflow/metric_evaluation/dfs_me_planner.py#L52)。绿色的七条边来自报表请求，橙色的三条边来自指标公式。L1 可以跨层直接连到 L3 和 L4。

[![指标求值 DAG 的四层结构，顶层请求、指数、比值和五个简单指标](./diagrams/01-metric-dag.png)](./diagrams/01-metric-dag.png)

### 从需求推导连线

1. **先看用户点名要哪些列。** 如果只看 `metric_names`，报表要输出七个指标，顶层就要连向七个提供者。例如查询中直接写了 `orders_per_signup`，所以有 `tpl_0 → drv_0`。源码在指标节点准备好之后才[挂接顶层](../../vendor/metricflow/metricflow/metric_evaluation/dfs_me_planner.py#L170)。
2. **再看每个指标的定义引用了谁。** `signup_index` 的表达式只用比值，它产生 `drv_1 → drv_0`。比值的分子和分母又产生 `drv_0 → smp_0`、`drv_0 → smp_1`。Planner [为每个直接输入建一条依赖边](../../vendor/metricflow/metricflow/metric_evaluation/dfs_me_planner.py#L153)。指数不必再连到两个计数。
3. **最后看哪些结果可以共享。** `drv_0` 同时被指数和顶层使用。两个计数也各有两个使用者。建图时由 [query_element_to_node](../../vendor/metricflow/metricflow/metric_evaluation/dfs_me_planner.py#L81) 按完整查询元素复用节点，需要考虑指标规格、分组、过滤和时间偏移等上下文。这里同一份结果只建一次，所以得到有向无环图。
4. **在指标依赖结束的地方停下。** `order_lines` 与 `gross_revenue` 都来自订单表，但两者的公式互不引用，彼此之间没有依赖边。`order_lines` 要关联用户维度，这属于获取数据的操作，放在数据流图中表达。

**用删边来检验理解。** 假如报表只请求 `signup_index`，顶层只需要一条到指数的边，比值、明细数和注册数仍要保留，因为公式需要它们。若再要求直接输出比值，在口径相同的前提下，顶层只需多连一条到原比值的边。这个例子说明报表列与计算依赖可以独立变化。

## 3. 逐个理解求值节点怎样生成数据流

[DataflowPlanBuilder._build_query_output_node()](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L394) 要把每个 `MetricQueryNode` 转换成一条分支。DFS 在这里保证依赖先准备好。真正决定这个节点怎么接线的是它的类型、直接输入及其指标定义。

### 看输入数量和处理方式

下表使用优化前的节点编号。“直接输入”专指转换器收到的其他指标分支，原始数据表在简单指标分支内部选择。点击[八个节点总览](./index.html#nodes)中的指标名可以回到对应图位。

| 求值节点 | 直接输入 | 这一次 visit 要解决的问题 | 返回及使用者 |
| --- | --- | --- | --- |
| `smp_0` · order_lines | 无 | 订单表缺用户地区和 VIP。通过用户键关联，过滤后对常量 1 求和 | `cm_0` 交给比值组合和顶层 |
| `smp_1` · user_signups | 无 | 用户表已有维度。按注册日过滤和分组，统计注册行数 | `cm_1` 交给比值组合和顶层 |
| `smp_2` · gross_revenue | 无 | 按订单日聚合 `line_amount`，保留金额供报表排序 | `cm_4` 交给顶层 |
| `smp_3` · units_sold | 无 | 同样取订单明细，每行贡献的是 `quantity`，与计数口径不同 | `cm_5` 交给顶层 |
| `smp_4` · calendar_order_lines | 无 | 先数明细，聚合后关联时间脊、重新过滤、补零 | `cm_6` 交给顶层 |
| `drv_0` · orders_per_signup | `cm_0, cm_1` | 两张按组汇总的结果需要用 `cao_0` 对齐，才能计算比值 | `cm_2` 交给指数和顶层 |
| `drv_1` · signup_index | `cm_2` | 直接在已有比值上乘 100，沿用同一行的分组键 | `cm_3` 交给顶层 |
| `tpl_0` · 顶层请求 | 上述七份结果 | 按请求组合输出，不重复计算公式 | `cao_1` 交给外层 `build_plan()` |

### 把八个返回值连起来

下图保留八个分支末端和比值内部的对齐节点。五个简单指标和上一张图的列序一致，方便对照。只有中间两个计数需要接入 `cao_0`，其余简单指标跨层接入 `cao_1`。沿 `parent_nodes` 反向追溯，可以看到每个分支上游的读表和聚合过程。

[![数据流骨架的五层结构，简单指标、对齐、比值、指数和报表组合](./diagrams/02-dataflow.png)](./diagrams/02-dataflow.png)

**两个 Combine 的职责不同。** `cao_0` 把两个计数放在同一行，供比值计算。`cao_1` 把七个请求结果放在同一行，供最终报表输出。指数分支只有一个输入，既不需要再对齐一次，也不需要重新搜表。

### 用一个节点读懂 Visitor

只保留处理单个节点的代码。这里的 `converted` 对应源码里的 `query_node_to_dataflow_node`，`options` 代表其余构建参数。

```python
# 先确定直接依赖，再将指标依赖换成数据流分支
deps = me_plan_override.source_nodes(current_query_node)
inputs = [converted[dep] for dep in deps]
visitor = DataflowPlanBuilder._EvaluationNodeToDataflowNodeConverter(
    input_dataflow_plan_nodes=inputs, **options
)
# 由当前节点分派，得到分支末端
converted[current_query_node] = current_query_node.accept(visitor)
```

当 `current_query_node` 是 `drv_0` 时，`drv_1` 想用它的结果。需要查的两个输入在图的另一侧。

```text
谁要这个结果                 drv_1、tpl_0
source_nodes(drv_0)          [smp_0, smp_1]
已转换的直接输入             [cm_0, cm_1]
Builder 新接的节点           cao_0 → cm_2
保存的映射                   drv_0 → cm_2
```

1. [L456](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L456) 构造转换器，把 `[cm_0, cm_1]` 放到转换器上。调用 `current_query_node.accept(visitor)`。
2. [DerivedMetricsQueryNode.accept()](../../vendor/metricflow/metricflow/metric_evaluation/plan/me_nodes.py#L451) 执行 `return visitor.visit_derived_metrics_query_node(self)`。这里的 `self` 是 `drv_0`。
3. [visit_derived_metrics_query_node()](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2738) 中 `self` 变成转换器，`node` 是 `drv_0`，输入保存在 `self._input_dataflow_plan_nodes`。
4. [\_build_derived_metric_output_node()](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L919) 发现有两个输入，先组合成 `cao_0`，再创建 `cm_2` 表达比值。外层 L468 登记 `drv_0 → cm_2`。指数只接收一个输入，直接在 `cm_2` 上创建 `cm_3`。

简单指标走 [simple 分派](../../vendor/metricflow/metricflow/metric_evaluation/plan/me_nodes.py#L209) 和 [simple Visitor](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2675)。顶层走 [top level 分派](../../vendor/metricflow/metricflow/metric_evaluation/plan/me_nodes.py#L549) 和 [top level Visitor](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2766)。

<a id="branches"></a>

## 4. 逐个展开八个求值节点的数据流分支

打开[分支详解](./index.html#branch)，或按下面的小节阅读。八张图按本例首次进入各个 `visit` 的顺序排列。图中使用优化前的节点编号，绿色是选中的来源或已有结果，橙色是这一次 `visit` 返回的节点。[最终 SQL](./case-10.sql) 已经经过优化，同一段 SQL 可能对应多张图里的算子。

| 首次处理 | 交互图 | 本次应关注的连接 |
| --- | --- | --- |
| 1 | [smp_0 · order_lines](./index.html#branch-smp_0) | 订单和用户如何接到 `jso_0` |
| 2 | [smp_1 · user_signups](./index.html#branch-smp_1) | 用户表为什么可以直接进入选列 |
| 3 | [drv_0 · orders_per_signup](./index.html#branch-drv_0) | `cm_0` 和 `cm_1` 如何汇入 `cao_0` |
| 4 | [drv_1 · signup_index](./index.html#branch-drv_1) | 为什么 `cm_2` 可以直接接 `cm_3` |
| 5 | [smp_2 · gross_revenue](./index.html#branch-smp_2) | 金额列如何进入 `am_2`，再交给报表排序 |
| 6 | [smp_3 · units_sold](./index.html#branch-smp_3) | 件数、金额、行数为什么各有一条分支 |
| 7 | [smp_4 · calendar_order_lines](./index.html#branch-smp_4) | `am_4` 之后为什么还有三层处理 |
| 8 | [tpl_0 · 顶层查询](./index.html#branch-tpl_0) | 哪一步返回 `cao_1`，哪一步再接排序与输出 |

**先分清两种输入。** `input_dataflow_plan_nodes` 放的是直接依赖已经构建好的指标结果。五个简单指标在这里拿到空列表，随后按 Recipe 去找物理数据源。`parent_nodes` 则是每个数据流算子的直接上游。因此 `smp_0` 没有上游指标，分支内部的 `jso_0` 依然能有两个输入。

五个简单指标都通过 [visit_simple_metrics_query_node](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2675) 处理。首次构建时，[检查缓存](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2693) 后调用 `_build_simple_metric_output_node()`。下面是按调用关系简写的代码。第二步返回的节点类型取决于这个指标在聚合后还需要做什么。

```python
recipe = self._build_simple_metric_recipe(**recipe_options)  # L882
branch_end = self.build_aggregated_simple_metric_input(      # L893
    simple_metric_recipe=recipe, **aggregate_options
)
return self.build_computed_metrics_node(                     # L900
    metric_spec=metric_spec,
    aggregated_node=branch_end,
    aggregated_to_elements=set(queried_linkable_specs.as_tuple), **compute_options
)
```

本例每个简单节点只计算一个指标，Visitor 在 [L2713](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2713) 直接返回这个 `ComputeMetricsNode`。下文的 `cm_*` 都用它们的运行编号表示。三个共同的分组键是 `metric_time__day`、`user__region` 和 `user__vip_flag`。

### 4.1　smp_0 · order_lines　从两张表得到明细数

跟进 [\_build_simple_metric_output_node()](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L863)。记住三个动作，先读定义整理 Recipe，接着构建聚合输入分支，最后输出指标。

L1–L3 的两列分别准备订单和用户数据，在 L4 用 `user` 连接。L5–L9 沿同一列向下，完成选列、过滤、聚合和输出。可以在[订单分支交互图](./index.html#branch-smp_0)中点击任一层查看代码。

[![订单明细和用户表在第四层汇合，之后输出 cm_0](./diagrams/03-order-lines.png)](./diagrams/03-order-lines.png)

这里的箭头表示数据流向。反向查看 `cm_0.parent_nodes` 时，先拿到 `am_0`，一直追到 `jso_0` 才分出两路。

- **定义和选源。** [构造 Recipe](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L882) 读取 `SimpleMetricInput`，结合分组、查询过滤等需求。[寻找来源](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2192) 时，发现 [订单明细模型](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/semantic_models/order_detail.yaml) 能提供 `ordered_at` 和外键 `user`。日期范围可下推到 `ctr_0`。
- **补维度。** [用户模型](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/semantic_models/user.yaml) 以 `user` 为主实体，提供 `region` 和 `vip_flag`。两边都将 `user_id` 映射为 `user`。用户侧 `pfe_0` 保留关联键和两个维度，[聚合前计划](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2370) 创建 `JoinOnEntitiesNode` 即 `jso_0`。订单日期取自订单分支，不要求用户当天注册。
- **先过滤，再收窄列。** `pfe_1` 保留过滤所需的列，`wcc_0` 判断地区和 VIP，`pfe_2` 仅保留指标输入与分组项。这里两个过滤列也都在分组里，因此这两次选择的列相同。若 VIP 只用于过滤，第二次选列就会去掉它，避免多分一层组。
- **聚合和输出。** [L2307](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2307) 创建 `am_0`，[L2332](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2332) 返回它。回到 [L900](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L900) 构建 `cm_0`，在 `aggregated_to_elements` 里标明粒度，把末端交给上层字典。

#### 为什么 am_0 身上找不到 SUM？

规则保存在 [order_lines.yaml](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/order_lines.yaml#L5)，其中 `expr: "1"` 定义每一行的输入，`agg: sum` 定义如何合并这些输入。数据流节点声明此处需要聚合。

```python
# _build_aggregated_simple_metric_input()，此例 parent_node 是 pfe_2
aggregate_node: DataflowPlanNode = AggregateSimpleMetricInputsNode.create(
    parent_node=unaggregated_simple_metric_input_node,
    null_fill_value_mapping=NullFillValueMapping.create_from_simple_metric_recipe(simple_metric_recipe),
)
```

随后 [SQL Visitor 访问聚合节点](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L532)，先取得父节点的 `SqlDataSet`，再让 [CreateAggregatedSimpleMetricInputsTransform](../../vendor/metricflow/metricflow/plan_conversion/instance_set_transforms/aggregated_simple_metric_input.py#L77) 生成投影和分组列。

```python
# 同一个转换器的两个方法，节选
simple_metric_input = self._manifest_object_lookup.simple_metric_name_to_input[instance.spec.element_name]
aggregation_type = simple_metric_input.agg

instance_set_without_simple_metric_inputs = instance_set.without_simple_metric_inputs()
```

`aggregation_type` 决定生成哪种函数表达式。去掉简单指标输入后，剩下的三列组成 `group_bys`。对照 SQL 第 12 行 `1 AS __order_lines`，第 92 行将它改名为 `order_lines`，第 84 行 `SUM(order_lines) AS order_lines`，第 109–112 行按天、地区、VIP 分组。SQL 文本按嵌套层书写，读输入时要从内向外。

**同一个 return 可以返回不同类型。** `calendar_order_lines` 启用了时间脊。聚合后的路径为 `am_4 → jts_0 → ctr_6 → wcc_5 → cm_6`，`return aggregate_node` 此时返回 `wcc_5`。时间脊提供日期，空值由 `COALESCE` 补 0。地区、VIP 条件还会在连接后重新判断，缺少维度的日期仍可能被过滤。

### 4.2　smp_1 · user_signups　只读用户表的注册数

[逐步查看 `smp_1 → cm_1`](./index.html#branch-smp_1)　·　[指标定义](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/user_signups.yaml)　·　[SQL 第 31–57 行](./case-10.sql#L31)

[![注册分支从用户表沿同一列向下，经过两次选列、过滤、聚合，返回 cm_1](./diagrams/03-user-signups.png)](./diagrams/03-user-signups.png)

1. **确定计数对象。** Recipe 取 `user` 的常量 `1`，聚合类型为 `sum`。这次 `rss_10004` 读到的每一行都可能对分母有贡献。`sma_10002` 使用 `registered_on` 对应的 `created_at` 产生注册日，`ctr_1` 限制到 1 月 1–7 日。
2. **检查是否缺维度。** 用户记录本身提供 `region` 和 `is_vip`。选源结果的 `join_targets` 为空，[L2368](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2368) 的条件不成立，因此 `ctr_1` 后面直接接 `pfe_3`。回看订单分支，同一用户源只提供关联键和维度，那里没有限制注册时间。
3. **收窄到每组一行。** `pfe_3` 保留用户计数输入与所需列。`wcc_1` 要求地区属于 east、west 且 VIP 为真。`pfe_4` 留下计数输入和三个分组键。`am_1` 按注册日、地区和 VIP 汇总。没有下过订单的用户只要符合条件也能计入。
4. **交给两个使用者。** 聚合构建方法返回 `am_1`。`cm_1` 将结果暴露为 `user_signups`，随后 `cao_0` 和 `cao_1` 都可以引用它。优化后的 `cm_8_cte` 在 SQL 第 115、236 行分别被比值和报表使用。

```sql
-- 最终 SQL 节选，第 21、27、40 行
DATE_TRUNC('day', created_at) AS metric_time__day
, 1 AS __user_signups
-- 后续 SELECT 对重命名后的输入求和
, SUM(user_signups) AS user_signups
```

### 4.3　drv_0 · orders_per_signup　两条聚合分支先对齐再相除

[逐步查看 `drv_0 → cm_2`](./index.html#branch-drv_0)　·　[分子与分母定义](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/orders_per_signup.yaml)　·　[派生节点构建代码](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L919)

[![已有 cm_0 与 cm_1 在第二层汇入 cao_0，第三层 cm_2 计算比值](./diagrams/03-orders-per-signup.png)](./diagrams/03-orders-per-signup.png)

1. **取直接输入。** 虽然指标配置为 `ratio`，求值节点类型仍为 `DerivedMetricsQueryNode`。从 `smp_0`、`smp_1` 查得 `[cm_0, cm_1]`。这两个输入各自已经处于同一分组粒度。
2. **先组合。** [派生指标 Visitor](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2738) 将这两个节点交给 `_build_derived_metric_output_node()`。因为输入数为 2，先创建 `cao_0`。它把“订单日、地区、VIP 下的明细数”和“注册日、地区、VIP 下的注册数”并到同一行。此处没有再去找事实表，也没有逐个匹配用户。
3. **再计算。** `cm_2` 只有一个父节点 `cao_0`，持有 `orders_per_signup` 的规格。当前要计算的指标规格只有一个，所以 [L2760–2761](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2760) 直接返回 `cm_2`。输入分支数决定算式之前是否需要组合，输出规格数决定 Visitor 最后是否还要组合。
4. **读 SQL。** [组合转换器](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1085) 根据两侧输出确定键。第 114–123 行用 `FULL OUTER JOIN` 对齐三个键，第 70–74 行用 `COALESCE` 取可用的键、用 `MAX` 取已聚合的值。[比值转换器](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L651) 再生成第 66 行的除法。

```sql
CAST(order_lines AS DOUBLE PRECISION)
  / CAST(NULLIF(user_signups, 0) AS DOUBLE PRECISION) AS orders_per_signup
```

同组 6 条明细、2 条注册记录，结果为 3。分母为 0 时，`NULLIF` 让结果为空。订单可能来自先前注册的人，因此这个比值不能解释为“这批新用户人均下了几笔订单”。

### 4.4　drv_1 · signup_index　复用比值，追加一层计算

[逐步查看 `drv_1 → cm_3`](./index.html#branch-drv_1)　·　[表达式定义](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/signup_index.yaml)　·　[SQL 第 148 行](./case-10.sql#L148)

[![第一层 cm_2 直接连接第二层 cm_3，中间无需组合](./diagrams/03-signup-index.png)](./diagrams/03-signup-index.png)

1. **从公式找直接依赖。** `signup_index` 的表达式只引用 `orders_per_signup`。查 `drv_0` 的映射得到 `[cm_2]`。明细数和注册数都已经在 `cm_2` 的上游。
2. **走单输入路径。** 和上一节进入同一方法，区别在于下面的第一个分支生效。`input_node` 直接引用 `cm_2`，所以数据流只多了 `cm_3` 这一个计算节点。

```python
# _build_derived_metric_output_node()，L919–923
input_node = (
    input_dataflow_plan_nodes[0]
    if len(input_dataflow_plan_nodes) == 1
    else CombineAggregatedOutputsNode.create(input_dataflow_plan_nodes)
)
```

3. **保持原来的分组。** `cm_3` 接在 `cm_2` 上，沿用天、地区和 VIP。[表达式转换器](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L697) 读取 `expr`，产生 `orders_per_signup * 100 AS signup_index`。上一节比值为 3，这组的指数就是 300。
4. **保留两份结果。** 新增 `drv_1 → cm_3` 之后，原有的 `drv_0 → cm_2` 仍可直接读取。SQL 第 156 行和第 166 行都读 `cm_9_cte`，前者进一步乘 100，后者向报表提供原比值。

### 4.5　smp_2 · gross_revenue　保留金额，排序交给外层

[逐步查看 `smp_2 → cm_4`](./index.html#branch-smp_2)　·　[指标定义](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/gross_revenue.yaml)　·　[SQL 第 185–219 行](./case-10.sql#L185)

[![收入分支由 ctr_2 与 pfe_5 汇合到 jso_1，最终得到 cm_4](./diagrams/03-gross-revenue.png)](./diagrams/03-gross-revenue.png)

1. **从输入表达式出发。** Recipe 选择 `order_detail.line_amount`。`rss_10001 → sma_10001 → ctr_2` 读订单明细，把 `ordered_at` 映射成订单日并限定一周。SQL 第 11 行给金额起名 `__gross_revenue`。
2. **找到分组列。** `rss_10004 → sma_10002 → pfe_5` 准备用户键和两项用户属性。`jso_1` 以 `ctr_2` 为左表、`pfe_5` 为右表做左连接，给每笔金额补齐地区和 VIP。右侧无需注册日期条件。
3. **限制计入收入的行。** `pfe_6` 保留金额和后续所需列。`wcc_2` 只让 east、west 两地的 VIP 明细通过。`pfe_7` 将输入收窄为金额、天、地区和 VIP，避免把用户键带入分组。
4. **聚合并返回。** `am_2` 声明按组聚合，`cm_4` 输出 `gross_revenue`。同组金额 80 和 30 得到 110。顶层将这列与其他列一起组合，`obl_0` 此后才引用收入做次级降序排序。提前在这里取前 20 行会丢掉还没组合的分组。

```sql
-- 输入、聚合、排序分别位于最终 SQL 的第 11、185、336 行
line_amount AS __gross_revenue
SUM(gross_revenue) AS gross_revenue
ORDER BY metric_time__day, gross_revenue DESC, user__region
```

### 4.6　smp_3 · units_sold　同一批明细，按件数求和

[逐步查看 `smp_3 → cm_5`](./index.html#branch-smp_3)　·　[指标定义](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/units_sold.yaml)　·　[SQL 第 185–187 行](./case-10.sql#L185)

[![销量分支由 ctr_3 与 pfe_8 汇合到 jso_2，最终得到 cm_5](./diagrams/03-units-sold.png)](./diagrams/03-units-sold.png)

1. **选择件数列。** `smp_3` 的指标规格指向 `quantity`。即使与收入同源，也要先按自己的规格建分支。`rss_10001 → sma_10001 → ctr_3` 取订单日范围内的明细，保留件数。
2. **补齐维度。** `rss_10004 → sma_10002 → pfe_8` 提供用户键、地区和 VIP。`jso_2` 按 `user` 做左关联。来源和日期逻辑与收入一致，关联后需要透传的指标输入换成了 `__units_sold`。
3. **过滤和聚合。** `pfe_9` 先选过滤需要的列，`wcc_3` 判断地区与 VIP，`pfe_10` 保留件数与三个分组键。`am_3` 对各组的件数求和，`cm_5` 把 `units_sold` 交给 `cao_1`。
4. **比较三种贡献。** 假设同一组有两条符合条件的明细，金额为 80、30，数量为 2、1。三条分支的输入各有含义。报表侧的来源、关联、过滤和分组一致，优化后可共享 `am_6 → cm_15`，每个输入仍有各自的聚合表达式。

| 指标 | 每行表达式 | 优化前 | 同组示例 | 最终 SQL |
| --- | --- | --- | --- | --- |
| `gross_revenue` | `line_amount` | `am_2 → cm_4` | 80 + 30 = 110 | L185 `SUM(gross_revenue)` |
| `units_sold` | `quantity` | `am_3 → cm_5` | 2 + 1 = 3 | L186 `SUM(units_sold)` |
| `order_lines` | `1` | `am_0 → cm_0` | 1 + 1 = 2 | L187 `SUM(order_lines)` |

### 4.7　smp_4 · calendar_order_lines　聚合后继续接时间脊

[逐步查看 `smp_4 → cm_6`](./index.html#branch-smp_4)　·　[时间脊和补零配置](../../vendor/metricflow/custom_tests/rendered_query_1/yaml/metrics/calendar_order_lines.yaml#L9)　·　[SQL 第 252–321 行](./case-10.sql#L252)

[![日历分支的三列分别为订单、用户和时间脊，先补齐维度聚合，再补日期和重新过滤](./diagrams/03-calendar-order-lines.png)](./diagrams/03-calendar-order-lines.png)

1. **读 Recipe 中的两个额外要求。** `expr: "1"`、`agg: sum` 与明细数相同。`join_to_timespine: true` 让 [L1754](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1754) 安排聚合后的时间脊连接，`fill_nulls_with: 0` 让最终值可以补零。[L1771](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1771) 还保留了要在连接后再次检查的地区与 VIP 条件。
2. **先读图左侧两列。** `rss_10001 → sma_10001 → ctr_4` 准备一周内的订单，`rss_10004 → sma_10002 → pfe_11` 准备用户属性。`jso_3` 按用户关联，`pfe_12 → wcc_4 → pfe_13` 完成首次选列、地区和 VIP 过滤、最终选列。`am_4` 统计已有订单的组，见第 287 行。
3. **独立读右列。** [时间脊构建方法](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2518) 选中 `rss_10000` 读取 `mf_time_spine`。`as_0` 将 `ds` 映射到请求的时间规格，`pfe_14` 选择日期，`ctr_5` 限制这一周，`pfe_15` 只输出所需日期。第 275–277 行对应这条路径。
4. **到 L9 看两路汇合。** [L1927](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1927) 创建 `jts_0`，参数中 `metric_source_node=am_4`，`time_spine_node=pfe_15`。SQL 第 279 行由时间脊作左表，第 318 行按天匹配。参数的先后顺序不能直接用来推断 SQL 左右表。
5. **追踪实际返回值。** [L1940](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1940) 在连接后追加 `ctr_6` 收窄结果日期。新补出的行没有经过首次过滤，[L2325](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2325) 创建 `wcc_5`，用 `always_apply=True` 再判断地区与 VIP。因此 [L2332](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2332) 返回的是 `WhereFilterNode`。

```text
L2307   aggregate_node = am_4          已完成按组聚合的声明
L2315   aggregate_node = ctr_6         辅助方法在 jts_0 后还接了 ctr_6
L2325   aggregate_node = wcc_5         两个维度条件重新生效
L2332   return wcc_5                   聚合输入构建方法到此结束
L900    cm_6.parent_nodes = (wcc_5,)   外层创建并返回指标计算节点
```

6. **区别补日期和补值。** `cm_6` 对应第 252 行 `COALESCE(__calendar_order_lines, 0)`。时间脊只给出日期，不枚举日期与所有地区、VIP 的组合。没有匹配订单时，空维度还可能被第 321 行过滤。其他指标带来的组在报表组合时也可能缺这个计数，因此第 141 行再次用 `COALESCE`。不能据此推断每个地区必然返回七行。

### 4.8　tpl_0 · 顶层查询　七个输入组合后在哪里返回

[逐步查看 `tpl_0 → cao_1`](./index.html#branch-tpl_0)　·　[顶层 Visitor](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2766)　·　[最终 SELECT](./case-10.sql#L131)

[![七个已有结果在第一层并排，第二层 cao_1 返回，外层再接 obl_0 和 wrd_0](./diagrams/03-report.png)](./diagrams/03-report.png)

1. **按请求取七个末端。** 图的第一层只列出本次 `visit` 收到的直接输入。`cm_3` 对 `cm_2` 的依赖、`cm_2` 对两个计数的依赖在前面已经构建。这里按 `metric_names` 的顺序再次使用现有引用。

```text
请求列       指数      比值      收入      销量      明细数    注册数    日历计数
求值节点     drv_1     drv_0     smp_2     smp_3     smp_0     smp_1     smp_4
直接输入     cm_3      cm_2      cm_4      cm_5      cm_0      cm_1      cm_6
```

2. **只构建组合节点。** 七个输入走 [L2780](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L2780) 的多输入路径。`cao_1` 汇集七列，保留各列的含义。SQL 转换时再按共同的三个分组键对齐。第 132–141 行输出三列键和七列指标，第 332–335 行可见合并键上的 `GROUP BY`。
3. **认准返回边界。** `visit_top_level_query_node()` 返回 `cao_1`。`_build_query_output_node()` 在 [L468](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L468) 登记 `tpl_0 → cao_1`，最后在 [L482](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L482) 取出并返回它。这里没有新的公式需要 `ComputeMetricsNode`。
4. **跟进外层。** `build_plan()` 调用 `build_sink_node()`。[L1076](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1076) 在 `cao_1` 后接 `obl_0`，整张报表按天升序、收入降序、地区升序排列并取 20 行。没有指定目标物理表，[L1102](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L1102) 再接 `wrd_0`。单测调用 `explain`，到此仍未执行查询。

```sql
-- 最终 SQL 第 336–337 行
ORDER BY metric_time__day, gross_revenue DESC, user__region
LIMIT 20
```

## 5. 从 cao_1 到完整数据流计划

顶层返回时可以检查分支共享。以 `output_node` 为 `cao_1`，在 [L482](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L482) 的调试器里输入下面两行，结果均为 `True`。

```python
# 指数的输入和顶层直接请求的比值是同一个对象
output_node.parent_nodes[0].parent_nodes[0] is output_node.parent_nodes[1]
# 比值内部的订单计数和顶层订单计数共同引用 cm_0
output_node.parent_nodes[1].parent_nodes[0].parent_nodes[0] is output_node.parent_nodes[4]
```

回到 [build_plan() L229–245](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L229)。先调用 `build_sink_node()`，按报表级需求追加排序和输出，随后才做数据流优化。打开 [完整数据流图](./index.html#plan) 比较两版，沿箭头读向最终结果。

两版完整计划都采用 18 层布局。L1–L8 准备输入和聚合，L9–L11 展开日历分支独有的处理，L12–L16 对应上面五层数据流骨架，L17 与 L18 是排序限行和结果出口。跨层连线中途没有额外算子。L3 上方的绿色和蓝色线分别来自订单和用户，交叉处的留白表示没有连接。

### 优化前，56 个节点、65 条边

先找 L12 同行的五个简单指标，再看 L16 的 `cao_1`。它接收七份结果，随后连接 `obl_0` 和 `wrd_0`。

[![优化前的完整数据流计划，18 层、56 个节点](./diagrams/04-plan-before.png)](./diagrams/04-plan-before.png)

### 优化后，48 个节点、54 条边

再找 L12 的 `cm_15` 与 `cm_7`。前者给报表提供三个订单指标，后者给比值提供明细数。L16 的 `cao_3` 接收五份分支结果，随后连接 `obl_1` 和 `wrd_1`。

[![优化后的完整数据流计划，18 层、48 个节点](./diagrams/05-plan-after.png)](./diagrams/05-plan-after.png)

`SOURCE_SCAN` 把顶层的 `gross_revenue`、`units_sold`、`order_lines` 合在 `cm_15`，共享选源、关联、过滤和聚合。比值分支中的订单计数仍然存在，所以 SQL 第 84 行和第 187 行都能看到对订单明细的求和。[第 6 节](#optimize) 逐轮展开这次优化。

### 两类 JOIN 如何区分

- [JoinOnEntitiesNode](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L443) 关联明细与维表，用实体键补列。这里第 103–106 行使用 `LEFT OUTER JOIN`，随后第 108 行的 `WHERE` 会过滤掉缺失用户属性的记录。
- [CombineAggregatedOutputsNode](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1085) 对齐多个已经聚合的结果。这里第 114–127 行使用 `FULL OUTER JOIN`，按地区、VIP、日期对齐，并用 `COALESCE` 合并分组键。外层再分组，以 `MAX` 取回各分支已算出的指标。

例如某组有 6 条订单明细、2 条注册记录。先分别得到 6 和 2，再对齐成一行。比值为 3，指数为 300。这两个数的时间分别来自 `ordered_at` 和 `created_at`，无法由此推断哪位新注册用户下了单。若分母为 0，`NULLIF` 会使比值为 `NULL`。

<a id="optimize"></a>

## 6. 数据流节点优化，七条输入怎样变成五条

[进入交互讲解](./index.html#optimize)　·　[重放 9 轮选择](./index.html#scan-trials)　·　[逐层比较两次合并](./index.html#scan-merge)　·　[比较两份 SQL](./index.html#scan-evidence)

**先想一个业务问题。** 同一天、同一地区、同一 VIP 分组里的两条订单明细，行金额是 80 和 30，数量是 2 和 1。收入要 110，销量要 3，明细数要 2。三者都要关联同一张用户表、保留同一批明细、按同样的三列分组。一个 `SELECT` 就能在这组明细上同时计算三个值。

```sql
-- 示意数据流优化希望得到的形状，省略原 SQL 中的 CTE、别名和嵌套
SELECT 订单日, 地区, VIP,
       SUM(line_amount), SUM(quantity), SUM(1)
FROM 已关联用户且通过筛选的订单明细
GROUP BY 订单日, 地区, VIP
```

真正的难点在于怎样从几十个数据流节点判断“三条路径能否共享这批行”，还要保证其他使用者不受影响。可以带着下面三个问题跟代码。

- **在哪里尝试合并？** 每个 `CombineAggregatedOutputsNode` 的直接父分支之间。
- **怎样判断能否合并？** 顺着两个末端的父节点逐层配对。要求上游结构和各层的处理规则兼容，允许指标输入列不同。
- **合并后改谁？** 只替换当前组合节点的候选分支。下游需要几列指标、上游哪些计算能共享，是两件不同的事。

### 6.1　从哪行代码进入优化

在 [build_plan() L243](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L243) 停下。原来 `_build_query_output_node()` 已返回 `cao_1`。外层又接好 `obl_0`、`wrd_0`，封装成一个完整 `DataflowPlan`。这个计划才是当前优化器的输入。

| 在调试器里跟进 | 本例能看到什么 |
| --- | --- |
| [MetricFlowQueryRequest.create L230](../../vendor/metricflow/metricflow/engine/metricflow_engine.py#L230) | 原单测指定 SQL 级别 O5，没有显式指定数据流优化，使用默认集合 |
| [enabled_optimizations L44](../../vendor/metricflow/metricflow/dataflow/optimizer/dataflow_optimizer_factory.py#L44) | 默认集合仅含 `SOURCE_SCAN`。另一个选项 `PASSTHROUGH_METRIC_EVALUATION` 在更早的求值计划阶段处理 |
| [_optimize_plan L484](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L484) | 用 `option_set.optimizations` 向工厂请求优化器，按顺序调用，每次将返回的计划作为下一次的输入 |
| [get_optimizers L61](../../vendor/metricflow/metricflow/dataflow/optimizer/dataflow_optimizer_factory.py#L61) | 本例只创建一个 `SourceScanOptimizer` |
| [optimize L345](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L345) | 从 `dataflow_plan.sink_node.accept(self)` 开始，最后用返回的 `optimized_branch` 构造新计划 |

注意两个 `accept` 的对象已经不同。上一章是求值节点接受转换器，返回 `cm_*` 或 `cao_*` 这样的数据流末端。这里是已有数据流节点接受 `SourceScanOptimizer`，返回包装在 `OptimizeBranchResult` 里的优化后末端。此时还没有生成最终 SQL。

### 6.2　为什么出现了 cm_7 至 cm_13

访问从结果出口向上游走，节点结果沿相反方向返回。本例开始时先遇到以下路径。

```text
wrd_0 → obl_0 → cao_1 → cm_3 → cm_2 → cao_0
                                         ├─ cm_0（订单明细数）
                                         └─ cm_1（注册数）
```

因此优化器在处理顶层的第一个输入“指数”时，先来到比值内部的组合节点。针对不同类型，它会做三件不同的事。

1. **普通节点。** [默认处理 L133–152](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L133) 先取每个父节点的优化结果。父节点序列没有变化就复用原对象，例如 `am_0`。若父节点变了，就用 `with_new_parents()` 重建当前节点，保留它自身的操作参数。出口的 `obl_0 → obl_1` 和 `wrd_0 → wrd_1` 就是这样产生的。
2. **指标计算。** [visit_compute_metrics_node L172](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L172) 先优化唯一父分支。本例首次访问时，调用 `ComputeMetricsNode.create()`，沿用原有计算规格、透传规格、聚合粒度与分组输出标记。即使 `cm_4` 的父节点仍是 `am_2`，也会得到新编号 `cm_11`。这里还没合并两条分支。
3. **聚合结果组合。** [visit_combine_aggregated_outputs_node L257](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L257) 先把父分支逐个优化完，得到 `optimized_parent_branches`。接着才尝试把同一列表中的兄弟分支合并，形成 `combined_parent_branches`。

| 指标 | 构建时 | 单独优化后 | 在顶层的最终位置 | 另一个使用者 |
| --- | --- | --- | --- | --- |
| 明细数 | `cm_0` | `cm_7` | `cm_15` 第三列指标 | 分子仍是 `cm_7` |
| 注册数 | `cm_1` | `cm_8` | `cm_8` | 分母也是 `cm_8` |
| 比值 | `cm_2` | `cm_9` | `cm_9` | 指数也用 `cm_9` |
| 指数 | `cm_3` | `cm_10` | `cm_10` | — |
| 收入 | `cm_4` | `cm_11` | `cm_15` 第一列指标 | — |
| 销量 | `cm_5` | `cm_12` | `cm_15` 第二列指标 | — |
| 日历明细数 | `cm_6` | `cm_13` | `cm_13` | — |

[两个缓存 L121–128](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L121) 分工不同。`_node_to_result` 以一个原节点为键，保存它单独优化的结果。顶层再次遇到 `cm_2`、`cm_0` 和 `cm_1`，直接取回 `cm_9`、`cm_7` 和 `cm_8`。而 `_branch_combiner_cache` 以 `(left, right)` 为键，保存这一对能否合并及其结果。两个缓存里存的都是计划对象和配对结论，数据库尚未返回任何业务数据。

### 6.3　按真实顺序重放 9 轮选择

先看 [外层循环 L273–298](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L273)，再进入 [_combine_branches L219–255](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L219)。把源码中构造结果列表的部分简写如下。

```python
kept = []
for right in optimized_parent_branches:
    for i, left in enumerate(kept):
        visitor = ComputeMetricsBranchCombiner(
            left_branch_node=left, branch_combiner_cache=self._branch_combiner_cache
        )
        result = right.accept(visitor)
        if result.combined_branch is not None:
            kept[i] = result.combined_branch
            break
    else:
        kept.append(right)
```

每一轮把新来的输入叫作右分支，已经保留的候选依次作为左分支。找到第一个能合并的就替换原位置，剩余候选保持不变。一个都不匹配才追加。源码用 `combined` 标志实现这个行为。它是按输入顺序的贪心策略，没有枚举所有可能的合并顺序。

下表由采集到的 `_combine_branches` 调用整理而成。候选列表中的数字省略共同前缀 `cm_`。前两轮和后七轮各有独立的列表。

| 轮次 | 组合位置 | 新输入 | 依次比较的候选 | 决策 | 本轮之后 |
| ---: | --- | --- | --- | --- | --- |
| 1 | `cao_0` | 7 明细数 | 空 | 直接加入 | 7 |
| 2 | `cao_0` | 8 注册数 | 7 | 结构不同，追加 | 7, 8 |
| 3 | `cao_1` | 10 指数 | 空 | 新列表，直接加入 | 10 |
| 4 | `cao_1` | 9 比值 | 10 | 遇到嵌套组合，追加 | 10, 9 |
| 5 | `cao_1` | 11 收入 | 10, 9 | 均不匹配，追加 | 10, 9, 11 |
| 6 | `cao_1` | 12 销量 | 10, 9, 11 | **11 + 12 → 14** | 10, 9, 14 |
| 7 | `cao_1` | 7 明细数 | 10, 9, 14 | **14 + 7 → 15** | 10, 9, 15 |
| 8 | `cao_1` | 8 注册数 | 10, 9, 15 | 均不匹配，追加 | 10, 9, 15, 8 |
| 9 | `cao_1` | 13 日历明细数 | 10, 9, 15, 8 | 均不匹配，追加 | 10, 9, 15, 8, 13 |

共 17 次候选分支配对，2 次成功。每次配对内部还要比较多层节点。[L312–317](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L312) 检查剩余分支数。若只剩一条，直接返回那条分支，省去组合节点。此处两组分别还有 2 条和 5 条，因而重建为 `cao_2` 和 `cao_3`。

### 6.4　拆开第 6 轮，收入和销量如何一层层合并

在 [L233–236](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L233) 停下，等左分支为 `cm_11`，右分支为 `cm_12`。左节点保存在配对器的 `_current_left_node`，右节点调用 `accept(combiner)`，决定进入哪个 `visit_*`。

[![第一次合并分九层逐行对比收入、销量及临时结果 cm_14](./diagrams/06-merge-revenue-units.png)](./diagrams/06-merge-revenue-units.png)

**读图时分两遍。** 先从 L9 向上看两条分支是否配得上，再从 L1 向下看怎样构造第三列。每一列内部的箭头表示数据流。相同的 `rss_*` 和 `sma_*` 在不同列重复画出，实际引用相同。

[配对父节点 L187–215](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L187) 先检查父节点数量，再按位置一一对应。`jso_1` 与 `jso_2` 都有两个父节点，第 0 对是订单日期限制，第 1 对是用户选列。左、右两路上游必须都能合并。下面是对该方法的简写。

```python
if len(left.parent_nodes) != len(right.parent_nodes):
    return None

parents = []
for left_parent, right_parent in zip(left.parent_nodes, right.parent_nodes):
    # 实际实现临时移动 _current_left_node，访问右父节点后恢复它
    parents.append(compare(left_parent, right_parent))
if any(parent is None for parent in parents):
    return None
```

回程要判断每一层能否用一个节点承担两边的工作。[默认规则 L224–252](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L224) 是父分支都通过后，左右相等就复用左节点，功能等价就用合并后的父节点重建，否则返回合并失败。选列、聚合、计算有各自专用的规则。

| 层 | 左边与右边 | 合并结果 | 必须核对什么 |
| --- | --- | --- | --- |
| L1–L2 | 两边的订单源、用户源及时间映射 | 原对象 | 这些节点已经共享，直接复用 |
| L3 订单 | `ctr_2`、`ctr_3` | `ctr_7` | [时间范围](../../vendor/metricflow/metricflow/dataflow/nodes/constrain_time.py#L68) 相同，本例都是 1 月 1–7 日 |
| L3 用户 | `pfe_5`、`pfe_8` | `pfe_16` | 保留相同的用户键、地区和 VIP，重复列只留一份 |
| L4 | `jso_1`、`jso_2` | `jso_4` | 两路父节点先配对，然后检查[目标数量、实体、分区维度、分区时间维度和有效窗口](../../vendor/metricflow/metricflow/dataflow/nodes/join_to_base.py#L106) |
| L5 | `pfe_6`、`pfe_9` | `pfe_17` | 共同的分组与过滤列，外加两种不同的指标输入 |
| L6 | `wcc_2`、`wcc_3` | `wcc_6` | [过滤表达式、绑定参数及 always_apply](../../vendor/metricflow/metricflow/dataflow/nodes/where_filter.py#L73) 相等。此处按顺序比较条件 |
| L7 | `pfe_7`、`pfe_10` | `pfe_18` | 三个分组键各留一份，金额和件数各留一列 |
| L8 | `am_2`、`am_3` | `am_5` | [空值填充映射](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L332) 对同一输入没有冲突，可以合并 |
| L9 | `cm_11`、`cm_12` | `cm_14` | [can_combine](../../vendor/metricflow/metricflow/dataflow/nodes/compute_metrics.py#L112) 验证聚合粒度、分组指标输出标记，排除冲突别名 |

**最值得停下来的三处。**

- 在 [SelectorNode L478–493](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L478)，[MatchingLinkableSpecsTransform](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/matching_linkable_specs.py#L12) 比较普通维度、时间维度、实体、分组指标四类集合。它允许两边的简单指标输入不同。随后 `left.include_specs.merge(right.include_specs).dedupe()` 让金额和件数并存。
- 在 [AggregateSimpleMetricInputsNode L332–345](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L332)，一个新的聚合节点引用更宽的 `pfe_18`。同一输入配置了冲突的补值规则时才会在此被拦住。每一列使用什么聚合函数，仍然由各自的 `SimpleMetricInput.agg` 决定。
- 在 [ComputeMetricsNode L377–404](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L377)，通过检查后，把计算规格、透传规格分别按顺序合并去重。`cm_14.computed_metric_specs` 中依次是收入和销量。这个临时节点马上会被下一轮使用。

### 6.5　拆开第 7 轮，为什么 cm_7 仍然存在

这次左分支已经变成 `cm_14`，右分支是缓存返回的 `cm_7`。沿着完全相同的规则再比较一次。注意 L7 选列从两种指标输入扩成三种，L8 只有一个 `am_6`，L9 的 `cm_15` 携带三个计算规格。

[![第二次合并将临时结果 cm_14 和明细数 cm_7 合为 cm_15](./diagrams/07-merge-order-lines.png)](./diagrams/07-merge-order-lines.png)

| 观察点 | 第 6 轮结束 | 第 7 轮结束 |
| --- | --- | --- |
| 订单日期限制、用户选列 | `ctr_7`、`pfe_16` | `ctr_8`、`pfe_19` |
| 关联、选列、过滤、选列 | `jso_4 → pfe_17 → wcc_6 → pfe_18` | `jso_5 → pfe_20 → wcc_7 → pfe_21` |
| 聚合与输出 | `am_5 → cm_14` | `am_6 → cm_15` |
| 输出的指标 | 收入、销量 | 收入、销量、明细数 |

**把顶层候选列表与比值输入列表分开看。** 顶层第 7 轮用 `cm_15` 替换当前候选的 `cm_14`。这个操作没有回头修改已经构建好的 `cao_2`，也没有把缓存里的 `cm_0 → cm_7` 改成 `cm_0 → cm_15`。所以最终两处仍然各有自己的明细计数。

```text
比值的直接输入    cao_2.parent_nodes = [cm_7, cm_8]
报表的直接输入    cao_3.parent_nodes = [cm_10, cm_9, cm_15, cm_8, cm_13]
```

`cm_14` 完成了中间过渡，从新出口 `wrd_1` 已经无法沿 `parent_nodes` 访问它，所以完整优化后图里只有 `cm_15`。随后外层用 `cao_3` 重新连接排序和出口，得到 `cao_3 → obl_1 → wrd_1`。

### 6.6　三个合并失败的例子

| 比较哪两条分支 | 第一个未通过的检查 | 为什么要保留两路 |
| --- | --- | --- |
| 明细数 `cm_7` 与注册数 `cm_8` | `jso_0` 有两个父节点，`ctr_1` 只有一个 | 前者需要给订单关联用户维度，后者在用户表按注册日统计。即使三列分组键相同，输入行也不同 |
| 指数 `cm_10` 与比值 `cm_9` | 比较到 `cm_9` 与 `cao_2` 时，右侧是嵌套的 Combine | [配对器 L502–506](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L502) 暂不处理这种右节点。两者仍共享原有的比值结果 |
| 合并后的订单 `cm_15` 与日历计数 `cm_13` | `wcc_7` 只有一个父节点，`jts_0` 有两个 | 日历计数在聚合后还连接时间脊、收窄日期并再次过滤，无法与普通订单链逐层配对 |

第三行尤其容易误判。“日历明细数和普通明细数都取自订单表，为什么没有一起算？”沿着真实父边走就能看到原因。

| 从末端向上 | 普通订单侧 | 日历计数侧 |
| --- | --- | --- |
| 第 1 对 | `cm_15` 指标计算 | `cm_13` 指标计算 |
| 第 2 对 | `am_6` 聚合 | `wcc_5` 重新过滤 |
| 第 3 对 | `pfe_21` 选择聚合列 | `ctr_6` 收窄日期 |
| 第 4 对 | `wcc_7` 过滤，1 个父节点 | `jts_0` 时间脊连接，2 个父节点 |

为什么第 2 对类型不同还继续向上？这一条路径上，配对器先递归检查父节点，再判断当前节点功能是否相容。到第 4 对，[父节点数量检查](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L188) 先返回失败，失败结果随后逐层传回。这个例子也解释了“来自同一张表”为什么不足以决定是否合并。

### 6.7　亲手核算 56 → 48 和 65 → 54

**节点数。** 报表侧的三条普通订单分支合成了一条，但比值内部还保留独立的明细数分支。整张 DAG 中，这类处理链的数量从三条变为两条。以去重后的可达节点计数，差额恰好是一条链。

| 节点类型 | 优化前 | 优化后 | 减少 |
| --- | ---: | ---: | ---: |
| 日期限制 `ctr` | 7 | 6 | 1 |
| 选列 `pfe` | 16 | 13 | 3 |
| 用户关联 `jso` | 4 | 3 | 1 |
| 过滤 `wcc` | 6 | 5 | 1 |
| 聚合 `am` | 5 | 4 | 1 |
| 计算指标 `cm` | 7 | 6 | 1 |
| 其他节点 | 11 | 11 | 0 |
| 合计 | 56 | 48 | 8 |

三个选列分别是用户侧选列、过滤前选列、聚合前选列。`rss` 读源节点在两版中都是 3 个。**边数。** 一条链的 8 个节点一共引用 9 条父边，因为 `jso` 接两个父节点。再加上顶层由 7 路缩至 5 路少掉的 2 条边，得到 `65 − 9 − 2 = 54`。

### 6.8　控制变量，只切换 SOURCE_SCAN，最终 SQL 有何变化

采集脚本拿到单测实际提交的 `MetricFlowQueryRequest`。在原测试结束且恢复追踪器后，用同一个引擎额外做一次 `explain`，复制请求并清空本例唯一的数据流优化选项。两次都保留 PostgreSQL 渲染器、SQL 优化级别 O5、指标及其顺序、分组、过滤、排序和限行。

```python
from dataclasses import replace

control = engine.explain(replace(request, dataflow_plan_optimizations=frozenset()))
```

下面按解析后的 SQL 结构计数，两份 SQL 的最终十列名称、顺序、`ORDER BY` 和 `LIMIT` 均已核对。

| 统计项 | [关闭 SOURCE_SCAN](./case-10-no-scan.sql) | [开启 SOURCE_SCAN](./case-10.sql) |
| --- | ---: | ---: |
| 最外层对齐分支的 JOIN 数 | 6 | 4 |
| 整条 SQL 的 FULL OUTER JOIN | 7 | 5 |
| 整条 SQL 的 LEFT OUTER JOIN | 5 | 4 |
| SELECT | 28 | 24 |
| GROUP BY | 7 | 6 |
| SUM 表达式 | 5 | 6 |
| CTE | 5 | 4 |

**反直觉的地方是 `SUM` 多了一个。** 关闭时，[第 40 行](./case-10-no-scan.sql#L40) 只算一次明细数。比值和报表分别在第 115、279 行读取同一个 `cm_0_cte`。收入与销量在第 187、234 行各自聚合。

开启后，比值仍在 [第 84 行](./case-10.sql#L84) 单独计算明细数。报表侧则在 [第 185–187 行](./case-10.sql#L185) 把三个 `SUM` 放在同一个 `SELECT` 中，下面只需一份用户关联、过滤和分组。

```sql
-- 比值分支，L84
, SUM(order_lines) AS order_lines

-- 报表分支，L185–187
, SUM(gross_revenue) AS gross_revenue
, SUM(units_sold) AS units_sold
, SUM(order_lines) AS order_lines
```

所以优化在这个案例里减少了报表对齐和重复的关联、分组步骤，同时改变了明细计数的共享方式。`explain()` 只生成计划和 SQL。数据库是否物化 CTE、实际扫描多少次、耗时如何，还需要数据库执行计划或实测数据。

### 6.9　建议的源码断点

| 停在哪里 | 观察什么 |
| --- | --- |
| [Builder L243](../../vendor/metricflow/metricflow/dataflow/builder/dataflow_plan_builder.py#L243) | `plan.sink_node` 是 `wrd_0`。单步执行后，`optimized_plan.sink_node` 是 `wrd_1` |
| [SourceScanOptimizer L281](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L281) | 观察 `node.node_id.id_str` 先为 `cao_0`，随后为 `cao_1`。对照 `optimized_parent_branches` 与 `combined_parent_branches` |
| [SourceScanOptimizer L236](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L236) | 用条件 `left_branch.node_id.id_str == "cm_11" and right_branch.node_id.id_str == "cm_12"` 进入首次成功配对 |
| [配对器 L188](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L188) | 同时看 `self._current_left_node` 和 `current_right_node`，观察父节点数量与对应位置 |
| [配对器 L490](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L490) | 比较两个 `include_specs.simple_metric_input_specs`，看输入列怎样增加 |
| [配对器 L390](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/cm_branch_combiner.py#L390) | 看两次成功创建的 `combined_node.computed_metric_specs`，先两列再三列 |
| [SourceScanOptimizer L316](../../vendor/metricflow/metricflow/dataflow/optimizer/source_scan/source_scan_optimizer.py#L316) | 顶层 `combined_parent_branches` 的五个末端依次为 `cm_10, cm_9, cm_15, cm_8, cm_13` |

<a id="sql-visitor"></a>

## 7. 从 48 个 Dataflow 算子到 SQL DAG

[打开转换导读](./sql-dag.html) · [从第 1 次返回开始](./sql-dag.html#rss_10001) · [看 15 层初始图](./sql-dag.html#graph) · [看 8 层 O5 图](./sql-dag.html#final) · [打开完整 SQL](./case-10.sql)

上一章结束时，`wrd_1` 已经能沿着 `parent_nodes` 找到整个数据流。现在想回答一个更具体的问题。**订单明细里的 `line_amount` 究竟怎样变成按日期、地区、VIP 分组的 `gross_revenue`？** 先看 [第 32 次返回 am_6](./sql-dag.html#am_6)，再用「上一步」和「下一步」对比前后两层。

| 观察位置 | 现在有哪些列 | 谁决定这些列怎样产生 |
| --- | --- | --- |
| `DataflowPlanNode` | 请求的指标输入、维度、时间等语义规格 | Builder 已经选好来源、关联路径、过滤与聚合的相对位置 |
| `SqlDataSet.instance_set` | 本层输出的实例、各自关联的列名、指标输入的聚合状态 | 本层 Visitor 变换父结果的实例集合 |
| `SqlDataSet.sql_node` | 产生这些列的 SQL 计划节点 | SELECT 列、FROM、JOIN、WHERE、GROUP BY 等对象 |
| `SqlPlan.render_node` | 优化后保留下来的根查询 | SQL 优化器裁列、合并查询层、简化别名，渲染器据此生成 SQL 文本 |

这里的 `SqlDataSet` 是编译期对象。里面没有一条条订单数据。下游需要同时知道“金额这一列现在叫什么、是否已聚合”和“要从哪个查询取这列”。这就是它同时携带两部分信息的原因。

### 7.1　从哪里进入，谁递归，谁创建 SQL

[执行计划转换器](../../vendor/metricflow/metricflow/execution/dataflow_to_execution.py#L145) 先对出口做 `sink_node.accept(self)`。[结果出口的处理方法](../../vendor/metricflow/metricflow/execution/dataflow_to_execution.py#L104) 请求 SQL 计划，拿到计划后再渲染并封装 `SelectSqlQueryToDataTableTask`。本章看其中请求 SQL 计划这一步。

1. [`convert_to_sql_plan`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L129) 根据优化选项选择 CTE 和 SQL 优化器。本例走 PostgreSQL O5。[`find_common_branches`](../../vendor/metricflow/metricflow/dataflow/dataflow_plan_analyzer.py#L24) 从出口按路径计数，再沿每条路径取最先遇到的共享算子。以选出的公共分支为新起点继续找内部共享，得到 `sma_10001`、`sma_10002`、`cm_8`、`cm_9`。
2. [`convert_using_specifics` 开头的 `pending_nodes` 循环](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L185) 校验维值映射的位置。如果在这里打断点，会看到它走过全图，但还拿不到本次 SQL 转换的结果。
3. [分派入口](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L202) 有两个分支。没有 CTE 候选时调用 `DataflowNodeToSqlSubqueryVisitor.get_output_data_set(sink)`。本例创建其子类 `DataflowNodeToSqlCteVisitor`，在第 220 行直接调用 `dataflow_plan_node.accept(to_sql_cte_visitor)`，此时的节点就是 `wrd_1`。
4. 转换返回后，[把生成的 CTE 定义挂进根 SELECT](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L221)，然后[依次运行 SQL 优化器](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258)，最终返回的 `ConvertToSqlPlanResult` 里包含 `SqlPlan` 和展示列信息。

把调用方向和结果返回方向分开看。下面仅展开第一次请求的路径，`cao_3` 还有四路输入，`cao_2` 和 `jso_0` 各还有一路。

```text
请求上游结果，按调用顺序从左向右读

wrd_1 → obl_1 → cao_3 → cm_10 → cm_9 → cao_2 → cm_7 → am_0
                                                        ↓
rss_10001 ← sma_10001 ← ctr_0 ← jso_0 ← pfe_1 ← wcc_0 ← pfe_2

最先返回的几份结果，按完成顺序从上往下读

01  rss_10001  →  ss_158                   订单源
02  sma_10001  →  ss_159 定义体             统一指标时间
                  cte_0  定义
                  ss_160 读取层             交给 ctr_0
03  ctr_0      →  ss_161                   限制下单日
04  rss_10004  →  ss_162                   转向用户源
05  sma_10002  →  ss_163 / cte_1 / ss_164  统一注册时间
06  pfe_0      →  ss_165                   取用户键和两列属性
07  jso_0      →  ss_166                   左右都齐了，才能关联
```

所以 `wrd_1` 最早被请求，最后才返回。页面按**返回顺序**编号，避免把 `accept` 被调用的时间和对应 SQL 已构造完成的时间混在一起。

### 7.2　以 `am_6` 看一次完整的 Visitor 分派

先读清楚四段很短的代码。以下省略了日志、无关参数和异常路径，保留本例实际使用的方法名与调用关系。

**第一步，节点选择方法。** [`AggregateSimpleMetricInputsNode.accept`](../../vendor/metricflow/metricflow/dataflow/nodes/aggregate_simple_metric_inputs.py#L53) 只知道自己是哪个算子。它把自己传给传入的 Visitor。

```python
return visitor.visit_aggregate_simple_metric_inputs_node(self)
```

**第二步，子类决定是否包装成 CTE。** [CTE Visitor 的同名方法](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L202) 先把基类方法作为参数交给 `_default_handler`。注意这里传的是绑定方法，还没有执行它。

```python
return self._default_handler(
    node=node,
    node_to_select_subquery_function=super().visit_aggregate_simple_metric_inputs_node,
    use_column_orderer=False,
)
```

[`_default_handler`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L139) 先检查已有 CTE 生成记录。若没有记录，就在第 146 行执行 `node_to_select_subquery_function(node)` 创建本层查询。`am_6` 不在 CTE 候选集合中，基类返回的 `SqlDataSet` 会原样交给下游。像 `cm_9` 这样的共享节点还要多走第 7.5 节的包装逻辑。

**第三步，基类先找父结果。** [聚合方法第 550 行](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L550) 执行 `self.get_output_data_set(node.parent_node)`，当前父节点是 `pfe_21`。进入[通用的取数方法](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L218)可见关键控制流。

```python
if node not in self._node_to_output_data_set:
    result = node.accept(self)
    self._node_to_output_data_set[node] = result
    return result

return self._node_to_output_data_set[node].with_copied_sql_node()
```

这里的 `self` 仍然是同一个 CTE Visitor。`super()` 让本层执行基类的聚合逻辑，递归请求父节点时仍会分派到子类。因此嵌套很深的 `sma_10001` 也能被识别成 CTE。第一次走到 `pfe_21` 时先完成它的转换，取得 `ss_201`，此后才继续执行聚合方法。

**第四步，本层生成两份相互对应的信息。** [第 551–580 行](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L551) 将指标输入状态更新为 `COMPLETE`，规范列名，附加空值填充值，再调用 `CreateAggregatedSimpleMetricInputsTransform`。[它从指标定义读取 `simple_metric_input.agg`](../../vendor/metricflow/metricflow/plan_conversion/instance_set_transforms/aggregated_simple_metric_input.py#L84)，[另外为非指标输入生成分组列](../../vendor/metricflow/metricflow/plan_conversion/instance_set_transforms/aggregated_simple_metric_input.py#L121)。[第 583 行](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L583) 把两部分装入返回对象。

```python
return SqlDataSet(
    instance_set=aggregated_instance_set,
    sql_select_node=SqlSelectStatementNode.create(
        description=node.description,
        select_columns=create_columns_result.select_column_set.columns_in_default_order,
        from_source=from_data_set.checked_sql_select_node,
        from_source_alias=from_data_set_alias,
        group_bys=create_columns_result.group_by_column_set.columns_in_default_order,
    ),
)
```

注意 `from_source` 存的是父节点的 SQL 对象，`from_source_alias` 才是本层引用它时使用的名字。这样一赋值，SQL 图上就有了 `ss_201 → ss_202` 这条边。

[`SqlSelectStatementNode.create` 第 109 行](../../vendor/metricflow/metricflow/sql/sql_select_node.py#L109) 直接解释了图的拓扑。

```python
parent_nodes = (from_source,) + tuple(x.right_source for x in join_descs) + cte_sources
```

- 一个普通投影或聚合通常有一个 FROM 父节点。
- 一次维度关联有左边的 FROM 和右边的 JOIN 输入。五路合并有五个父节点。
- 根 SELECT 还会挂上四个 WITH 定义。读取时用 `SqlTableNode` 的表名关联这些定义。
- `SUM`、`COALESCE`、`WHERE` 条件和排序表达式放在各自的字段里。它们有自己的表达式结构，统计这张 SQL 计划图时不另算为 `parent_nodes`。

### 7.3　追踪 `line_amount`，从订单表到三个 SUM

在[订单分支](./sql-dag.html#ctr_8)里，观察 `ss_` 编号时要区分三个名字。以 `ss_202` 为例，它自己的编号是 `ss_202`，FROM 引用的父查询编号是 `ss_201`，本层给父查询起的别名是 `subq_36`。数字之间没有换算关系。

```text
层级    订单输入                              用户维度
 L1     sma_10001_cte                         sma_10002_cte
 L2     ss_191  第 24 步读订单 CTE           ss_193  第 26 步读用户 CTE
 L3     ss_192  ctr_8  限制下单日              ss_194  pfe_19 选 user、region、vip_flag
                    └─────────────┬─────────────┘
 L4                      ss_195   jso_5   按 user 左关联
 L5                      ss_197   wcc_7   采用 pfe_20 的改名投影
 L6                      ss_200   wcc_7   WHERE，恢复指标输入列名
 L7                      ss_201   pfe_21  保留三个键与三项输入
 L8                      ss_202   am_6    三个 SUM，共用三个 GROUP BY 键
 L9                      ss_203   cm_15   形成三个可供合并的指标
```

**订单日与注册日怎样分开？** [`rss_10001`](./sql-dag.html#rss_10001) 复制已有的源 SELECT。`line_amount` 对应 `__gross_revenue`，`quantity` 对应 `__units_sold`，常量 `1` 对应 `__order_lines`。`sma_10001` 将 `ordered_on__day` 映射成 `metric_time__day`，`ctr_8` 过滤下单日。用户侧的 `sma_10002` 也有自己的 `metric_time__day`，来源却是 `registered_on__day`。`pfe_19` 只投影用户实体和两个属性，关联用户时不会加上“注册日等于下单日”这样的条件。

**原来 Dataflow 上的 JOIN 怎样落到 SQL？** [`visit_join_on_entities_node`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L443) 先取 `left_node`，再遍历 `join_targets`，逐个取 `join_node`。`SqlPlanJoinBuilder` 利用两侧语义实例找到实体键。对[`jso_5`](./sql-dag.html#jso_5)，实际生成的 `ss_195` 如下，编号用于指代子查询对象。

```sql
-- 结构简写，省略其余投影列
SELECT subq_30.__gross_revenue,
       subq_32.region   AS user__region,
       subq_32.vip_flag AS user__vip_flag
FROM ss_192 AS subq_30
LEFT OUTER JOIN ss_194 AS subq_32 ON subq_30.user = subq_32.user
```

左表已有 48 列，右侧带来两个维度，输出 50 列。实体路径让下游可以通过 `user__region` 区分来源。这里获得维度，后面是否保留该行还取决于 `WHERE`。

**为什么单步调试看到 `ss_196`，初始图里却是 `ss_197`？** [`pfe_20`](./sql-dag.html#pfe_20) 投影六列并返回 `ss_196`。接下来[`wcc_7`](./sql-dag.html#wcc_7) 用 [`rename_via_subquery`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L979) 重建内层投影，临时用 `gross_revenue` 等名称替代 `__gross_revenue`。改名后的 `ss_197` 仍从 `ss_195` 读取。外层 `ss_200` 添加 `(user__region IN ('east', 'west')) AND (user__vip_flag)` 并恢复双下划线。两套观察方式如下。

```text
函数返回      pfe_20 → ss_196                 wcc_7 → ss_200
可达的父边    ss_195 → ss_197（改名投影）→ ss_200（过滤）→ ss_201
```

**何时把金额真正包进 SUM？** 对比这三次相邻返回。行数列的 `SUM` 加的是每行的 `1`，金额列加的是明细金额，件数列加的是数量。

| 返回 | 金额对应的语义实例 | 此层金额列的表达式 | 分组列数 |
| --- | --- | --- | ---: |
| [31 · `pfe_21 → ss_201`](./sql-dag.html#pfe_21) | `SimpleMetricInputInstance / NON_AGGREGATED` | `subq_35.__gross_revenue AS __gross_revenue` | 0 |
| [32 · `am_6 → ss_202`](./sql-dag.html#am_6) | `SimpleMetricInputInstance / COMPLETE` | `SUM(subq_36.__gross_revenue) AS __gross_revenue` | 3 |
| [33 · `cm_15 → ss_203`](./sql-dag.html#cm_15) | `MetricInstance` | `subq_37.__gross_revenue AS gross_revenue` | 0 |

```sql
-- ss_202 的结构简写，完整 FROM 子查询以 ss_201 表示
SELECT subq_36.metric_time__day,
       subq_36.user__region,
       subq_36.user__vip_flag,
       SUM(subq_36.__gross_revenue) AS __gross_revenue,
       SUM(subq_36.__order_lines)   AS __order_lines,
       SUM(subq_36.__units_sold)    AS __units_sold
FROM ss_201 AS subq_36
GROUP BY subq_36.metric_time__day, subq_36.user__region, subq_36.user__vip_flag
```

这也解释了前一章的优化价值。三个指标已经在数据流阶段合并到同一个 `am_6`，本轮 Visitor 访问它一次就构建了三个聚合表达式。最终 SQL 第 185–187 行里投影顺序、列名有所变化，可以对照优化后的 [`ss_440`](./sql-dag.html#o5-ss_440)。

### 7.4　不同种类的指标怎样生成不同的表达式

[`visit_compute_metrics_node`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) 从父结果读列，遍历 `node.computed_metric_specs`，按指标定义选择表达式。六个 `ComputeMetricsNode` 在本例中分成三种情况。

| 节点 | 上游 | 处理思路 |
| --- | --- | --- |
| [`cm_7`](./sql-dag.html#cm_7) | `am_0` 的订单明细计数 | 简单指标，把 `__order_lines` 作为 `order_lines` 交给比值分子 |
| [`cm_8`](./sql-dag.html#cm_8) | `am_1` 的注册计数 | 简单指标，把 `__user_signups` 作为 `user_signups`，供比值分母和最终报表共享 |
| [`cm_9`](./sql-dag.html#cm_9) | `cao_2` 已对齐的两个计数 | [比值分支](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L651) 用两个列引用建立 `SqlRatioComputationExpression`，输出 `orders_per_signup` |
| [`cm_10`](./sql-dag.html#cm_10) | `cm_9` 的比值 | [派生分支](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L697) 将指标定义中的 `orders_per_signup * 100` 放进 `SqlStringExpression`，输出 `signup_index` |
| [`cm_15`](./sql-dag.html#cm_15) | `am_6` 的三列聚合结果 | [简单指标分支](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L665) 在同一 SELECT 里生成金额、件数、明细数三个列引用 |
| [`cm_13`](./sql-dag.html#cm_13) | 补日期并过滤后的 `wcc_5` | 简单指标配置了填充值，生成 `COALESCE(subq_56.__calendar_order_lines, 0)` |

**为什么 `cm_9` 前面必须有 `cao_2`？** 分子按下单日聚合，分母按注册日聚合，两边只有在日、地区、VIP 三个键对齐以后才能在同一行相除。[`cao_2`](./sql-dag.html#cao_2) 把 `ss_174` 和 `ss_185` 接到 `ss_186`，生成一次 `FULL OUTER JOIN`。它对三个键做 `COALESCE`，按合并键分组并对已聚合值取 `MAX`。接下来 `ss_187` 才能在同一个 `subq_25` 作用域里同时引用两个指标。

```sql
-- cm_9 的表达式在 PostgreSQL 下的渲染结果
CAST(subq_25.order_lines AS DOUBLE PRECISION)
  / CAST(NULLIF(subq_25.user_signups, 0) AS DOUBLE PRECISION)
  AS orders_per_signup
```

[比值表达式渲染器](../../vendor/metricflow/metricflow/sql/render/expr_renderer.py#L365) 负责类型转换和分母保护。分母为 0 时，`NULLIF` 返回 NULL。调试 `cm_9` 的 Visitor 时，应先看分子、分母两个表达式子节点。到渲染阶段再看具体 SQL 方言的写法。

### 7.5　从 `cm_9` 理解 CTE、缓存与多次读取

**最值得单步跟的一段是连续的第 20–23 次返回。** 同一个比值，既要参与计算指数，又要在最终报表直接输出。

| 返回顺序 | Dataflow | 发生了什么 | 交给谁 |
| --- | --- | --- | --- |
| [20](./sql-dag.html#cao_2) | `cao_2` | 分子分母对齐，返回 `ss_186` | `cm_9` |
| [21](./sql-dag.html#cm_9) | `cm_9` | 基类生成 `ss_187`，外层创建 `cte_3` 并返回首个读取 `ss_188` | `cm_10` |
| [22](./sql-dag.html#cm_10) | `cm_10` | 从 `ss_188` 取比值，乘 100，返回 `ss_189` | `cao_3` 第一份输入 |
| [23](./sql-dag.html#return-23) | 再次请求 `cm_9` | 命中父结果缓存，复制 `ss_188` 的读取结构得到 `ss_190` | `cao_3` 第二份输入 |

这两个地方都有缓存，断点应放在不同位置。

- [`_node_to_output_data_set`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L227) 是取上游结果时查的缓存，存的是整个转换返回值。本例的 7 次重复读取都在这里命中。第 23 次调用在第 232 行直接走 [`with_copied_sql_node()`](../../vendor/metricflow/metricflow/dataset/sql_dataset.py#L64)，共享实例集合并复制 SQL 读取节点，因此不会再次进入 `cm_9.accept`。
- [`_node_to_cte_generation_result`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L139) 由 CTE Visitor 管理，保存已生成的定义、读取所需的列和语义实例。第一次处理 `cm_9` 时，[`SqlCteNode.create`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L165) 把 `ss_187` 包成名为 `cm_9_cte` 的定义。[`get_sql_data_set`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_cte.py#L70) 再创建从这个名字读取的 SELECT。定义最终由转换器集中挂到根部。

下图同时列出定义和两条读取链。相同表名负责把它们联系起来，因此 `ss_188` 的直接父节点是 `tfc_88`。如果沿真实父边一直找 `cte_3`，要从根节点的 `cte_sources` 进入。

```text
          定义分支                指数使用比值              报表直接使用比值
    ss_186   对齐两个计数       tfc_88   cm_9_cte          tfc_89   cm_9_cte
       ↓                          ↓                          ↓
    ss_187   计算比值          ss_188   首次读取           ss_190   复制读取
       ↓                          ↓                          │
    cte_3    cm_9_cte         ss_189   乘 100               │
       ┆                          └────────────┬─────────────┘
       ┆                                    ss_229  合并五路
       ┆                                       ↓
       ┆                                    ss_230  排序限行
       ┆                                       ↓
       └┄┄┄┄┄┄┄┄┄┄┄ WITH 定义 ┄┄┄┄┄┄┄┄┄┄→ ss_232  根 SELECT
```

| 共享节点 | 定义体 | WITH 包装 | 初次读取 | 复制读取 | 使用者，顺序对应左侧各次读取 |
| --- | --- | --- | --- | --- | --- |
| [`sma_10001`](./sql-dag.html#sma_10001) | `ss_159` | `cte_0` | `ss_160` | `ss_191`、`ss_205` | `ctr_0`、`ctr_8`、`ctr_4` |
| [`sma_10002`](./sql-dag.html#sma_10002) | `ss_163` | `cte_1` | `ss_164` | `ss_175`、`ss_193`、`ss_207` | `pfe_0`、`ctr_1`、`pfe_19`、`pfe_11` |
| [`cm_8`](./sql-dag.html#cm_8) | `ss_184` | `cte_2` | `ss_185` | `ss_204` | `cao_2`、`cao_3` |
| [`cm_9`](./sql-dag.html#cm_9) | `ss_187` | `cte_3` | `ss_188` | `ss_190` | `cm_10`、`cao_3` |

四个定义共被引用 11 次。图中出现多份读取对象，允许后面的列裁剪器独立跟踪各处需要什么列。CTE 的定义只写一次，数据库是否在物理执行时物化它由数据库决定。

### 7.6　时间脊、五路合并和最终出口

先看[`jts_0`](./sql-dag.html#jts_0)。[取父结果的顺序](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1481) 是先 `metric_source_node` 后 `time_spine_node`，等到生成 SQL 时，谁站在 JOIN 左边取决于要保留哪一侧的日期。

| 输入 | 如何生成 | 在 `ss_222` 中的位置 |
| --- | --- | --- |
| `am_4 → ss_216` | 订单按天、地区、VIP 聚合日历订单行数 | 右侧 `LEFT OUTER JOIN ss_216 AS subq_48`，提供地区、VIP、行数 |
| `pfe_15 → ss_221` | `rss_10000` 读取日历，`as_0` 将 `ds__day` 改为 `metric_time__day`，`pfe_14 → ctr_5 → pfe_15` 选出所需日期 | 左侧 `FROM ss_221 AS subq_53`，提供结果中的日期 |

关联条件是 `subq_53.metric_time__day = subq_48.metric_time__day`。随后 `ctr_6` 再限制结果日，`wcc_5` 检查地区和 VIP，`cm_13` 对剩余行中的空值填 0。**要区分缺列值和缺整行。** 若右侧没有匹配，地区、VIP 都为空，这行可能在 `WHERE` 时就被筛掉。仅凭时间脊与 `COALESCE`，不能断定每个地区每天都一定有一行。

最终 [`cao_3`](./sql-dag.html#cao_3) 的五份输入已经各自完成指标计算。打开 [`ss_229`](./sql-dag.html#sql-ss_229) 可以直接核对它的 `from_source` 和四个 `join_descs`。

| 输入位置 | Dataflow | SQL 节点 | 本层别名 | 带来的指标 |
| --- | --- | --- | --- | --- |
| FROM | `cm_10` | `ss_189` | `subq_27` | `signup_index` |
| JOIN 1 | `cm_9` 的副本 | `ss_190` | `subq_28` | `orders_per_signup` |
| JOIN 2 | `cm_15` | `ss_203` | `subq_38` | `gross_revenue`、`units_sold`、`order_lines` |
| JOIN 3 | `cm_8` 的副本 | `ss_204` | `subq_39` | `user_signups` |
| JOIN 4 | `cm_13` | `ss_228` | `subq_57` | `calendar_order_lines` |

[`visit_combine_aggregated_outputs_node`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1124) 的要点如下。

1. 取齐父结果并分配别名，校验每路 `linkable_specs` 集合相同。本例都有三个分组键，故选 `FULL OUTER JOIN`。没有分组键的情形才会用 `CROSS JOIN`。
2. 第二路可以直接和第一路比键。第三路要与前两路合并后的键比较。例如 `COALESCE(subq_27.user__region, subq_28.user__region) = subq_38.user__region`，这样只有第二路出现的地区仍有机会匹配。
3. 最后对各路的 `COALESCE` 键再分组。因为 `NULL = NULL` 无法匹配，可能出现同一组分散到多行的情况。此处用 `MAX` 取回每路已聚合的值，日历列还会应用 0 填充。前面的 `am_6` 则从原始明细求和，两次分组处理的输入粒度不同。

[`obl_1 → ss_230`](./sql-dag.html#obl_1) 把日期升序、金额降序、地区升序写入 `order_bys`，并设置 `limit=20`。[`wrd_1 → ss_231`](./sql-dag.html#wrd_1) 按 `INPUT_ORDER` 调整十列的输出顺序。最后 [转换器重新创建出口](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L229)，保留 FROM 和投影，挂上四个定义，得到 `ss_232`。

```text
                    ss_230           cte_0       cte_1       cte_2       cte_3
                      │                ┆           ┆           ┆           ┆
角色               from_source         └┄┄┄┄┄┄┄┄┄┄ cte_sources ┄┄┄┄┄┄┄┄┄┄┘
                      │                              ┆
                      └───────────────┬┄┄┄┄┄┄┄┄┄┄┄┄┄┄┘
                                   ss_232
```

所以 `ss_231` 和 `ss_232` 表示出口在两个时点的版本。`ss_232.from_source` 直接是 `ss_230`。把 `ss_231` 画在两者之间会多出一层。

### 7.7　55 次实际返回的逐节点索引

左边的算子链接进入互动页，能看本次输入、实例、表达式、输出和最终 SQL 片段。点击方法名的「查看执行行」，即可在离线源码中看到本次触发的 Python 行事件。对比 `cm_9`、`cm_10` 和 `cm_15`，同一个方法会分别走到第 651、697、677 行。源码列省略方法名前后的 `visit_` 与 `_node`。第一列的序号只给本次运行定位。三段式输出依次是“定义体 / CTE 包装 / 返回给下游的读查询”。缓存命中行的输入是被复制的那份查询。多输入行按取父结果的顺序列出。

| 次序 | 算子 | 源码 | 输入 | 输出 | 本层做了什么 |
| ---: | --- | --- | --- | --- | --- |
| 01 | [`rss_10001`](./sql-dag.html#rss_10001) | [source](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L387) | 源 | ss_158 | 从 order_detail 复制源 SELECT，金额、件数和两个常量 1 就位 |
| 02 | [`sma_10001`](./sql-dag.html#sma_10001) | [metric_time_dimension_transform](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1255) | ss_158 | ss_159 / cte_0 / ss_160 | 按 ordered_on 补 metric_time，共享订单输入 |
| 03 | [`ctr_0`](./sql-dag.html#ctr_0) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_160 | ss_161 | 限制分子分支下单日 |
| 04 | [`rss_10004`](./sql-dag.html#rss_10004) | [source](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L387) | 源 | ss_162 | 从 user 读取实体、地区、VIP 和注册输入 |
| 05 | [`sma_10002`](./sql-dag.html#sma_10002) | [metric_time_dimension_transform](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1255) | ss_162 | ss_163 / cte_1 / ss_164 | 按 registered_on 补 metric_time，共享用户输入 |
| 06 | [`pfe_0`](./sql-dag.html#pfe_0) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_164 | ss_165 | 只取关联键和地区、VIP |
| 07 | [`jso_0`](./sql-dag.html#jso_0) | [join_on_entities](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L443) | ss_161、ss_165 | ss_166 | 按 user 左关联，为分子补维度 |
| 08 | [`pfe_1`](./sql-dag.html#pfe_1) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_166 | ss_167 | 保留三键与 __order_lines，随后改成 ss_168 |
| 09 | [`wcc_0`](./sql-dag.html#wcc_0) | [where_constraint](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L932) | ss_167 | ss_171 | 从 ss_168 过滤地区和 VIP，恢复输入列名 |
| 10 | [`pfe_2`](./sql-dag.html#pfe_2) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_171 | ss_172 | 保留分子分组键与计数输入 |
| 11 | [`am_0`](./sql-dag.html#am_0) | [aggregate_simple_metric_inputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L532) | ss_172 | ss_173 | SUM 每行的 1，得到订单明细数 |
| 12 | [`cm_7`](./sql-dag.html#cm_7) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_173 | ss_174 | 把聚合输入转为 order_lines 指标 |
| 13 | [`sma_10002`](./sql-dag.html#return-13) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_164 | ss_175 | 复制 sma_10002_cte 的读取层，交给 ctr_1 |
| 14 | [`ctr_1`](./sql-dag.html#ctr_1) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_175 | ss_176 | 限制注册日，与订单日过滤相互独立 |
| 15 | [`pfe_3`](./sql-dag.html#pfe_3) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_176 | ss_177 | 保留三键与 __user_signups，随后改成 ss_178 |
| 16 | [`wcc_1`](./sql-dag.html#wcc_1) | [where_constraint](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L932) | ss_177 | ss_181 | 从 ss_178 过滤地区和 VIP |
| 17 | [`pfe_4`](./sql-dag.html#pfe_4) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_181 | ss_182 | 保留分母分组键与注册计数输入 |
| 18 | [`am_1`](./sql-dag.html#am_1) | [aggregate_simple_metric_inputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L532) | ss_182 | ss_183 | SUM 注册输入，按三键分组 |
| 19 | [`cm_8`](./sql-dag.html#cm_8) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_183 | ss_184 / cte_2 / ss_185 | 输出 user_signups，共享给比值和报表 |
| 20 | [`cao_2`](./sql-dag.html#cao_2) | [combine_aggregated_outputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1085) | ss_174、ss_185 | ss_186 | 按三键对齐分子分母，FULL OUTER JOIN 后再分组 |
| 21 | [`cm_9`](./sql-dag.html#cm_9) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_186 | ss_187 / cte_3 / ss_188 | 计算 orders_per_signup，定义和读取分离 |
| 22 | [`cm_10`](./sql-dag.html#cm_10) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_188 | ss_189 | 用比值乘 100 得到 signup_index |
| 23 | [`cm_9`](./sql-dag.html#return-23) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_188 | ss_190 | 复制 cm_9_cte 的读取层，交给 cao_3 |
| 24 | [`sma_10001`](./sql-dag.html#return-24) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_160 | ss_191 | 复制 sma_10001_cte 的读取层，交给 ctr_8 |
| 25 | [`ctr_8`](./sql-dag.html#ctr_8) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_191 | ss_192 | 限制合并订单分支的下单日 |
| 26 | [`sma_10002`](./sql-dag.html#return-26) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_175 | ss_193 | 复制 sma_10002_cte 的读取层，交给 pfe_19 |
| 27 | [`pfe_19`](./sql-dag.html#pfe_19) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_193 | ss_194 | 取用户键和两个维度 |
| 28 | [`jso_5`](./sql-dag.html#jso_5) | [join_on_entities](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L443) | ss_192、ss_194 | ss_195 | 左关联后共 50 列，右侧属性加 user 路径 |
| 29 | [`pfe_20`](./sql-dag.html#pfe_20) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_195 | ss_196 | 只留三键与三项输入，随后改成 ss_197 |
| 30 | [`wcc_7`](./sql-dag.html#wcc_7) | [where_constraint](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L932) | ss_196 | ss_200 | 从 ss_197 做业务过滤，恢复三项输入列名 |
| 31 | [`pfe_21`](./sql-dag.html#pfe_21) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_200 | ss_201 | 六列原样保留到聚合前 |
| 32 | [`am_6`](./sql-dag.html#am_6) | [aggregate_simple_metric_inputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L532) | ss_201 | ss_202 | 同一组键完成金额、行数、件数三个 SUM |
| 33 | [`cm_15`](./sql-dag.html#cm_15) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_202 | ss_203 | 生成金额、件数、明细数三个 MetricInstance |
| 34 | [`cm_8`](./sql-dag.html#return-34) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_185 | ss_204 | 复制 cm_8_cte 的读取层，交给 cao_3 |
| 35 | [`sma_10001`](./sql-dag.html#return-35) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_191 | ss_205 | 复制 sma_10001_cte 的读取层，交给 ctr_4 |
| 36 | [`ctr_4`](./sql-dag.html#ctr_4) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_205 | ss_206 | 限制日历订单分支的下单日 |
| 37 | [`sma_10002`](./sql-dag.html#return-37) | [缓存命中](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | ss_193 | ss_207 | 复制 sma_10002_cte 的读取层，交给 pfe_11 |
| 38 | [`pfe_11`](./sql-dag.html#pfe_11) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_207 | ss_208 | 取用户键、地区和 VIP |
| 39 | [`jso_3`](./sql-dag.html#jso_3) | [join_on_entities](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L443) | ss_206、ss_208 | ss_209 | 为日历指标补两个用户维度 |
| 40 | [`pfe_12`](./sql-dag.html#pfe_12) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_209 | ss_210 | 保留三键与日历计数输入，随后改成 ss_211 |
| 41 | [`wcc_4`](./sql-dag.html#wcc_4) | [where_constraint](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L932) | ss_210 | ss_214 | 从 ss_211 做补日期前的地区、VIP 过滤 |
| 42 | [`pfe_13`](./sql-dag.html#pfe_13) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_214 | ss_215 | 向聚合交付四列 |
| 43 | [`am_4`](./sql-dag.html#am_4) | [aggregate_simple_metric_inputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L532) | ss_215 | ss_216 | 按三键汇总日历订单行数 |
| 44 | [`rss_10000`](./sql-dag.html#rss_10000) | [source](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L387) | 源 | ss_217 | 从 mf_time_spine 读取日期 |
| 45 | [`as_0`](./sql-dag.html#as_0) | [alias_specs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1676) | ss_217 | ss_218 | 把 ds__day 映射为 metric_time__day |
| 46 | [`pfe_14`](./sql-dag.html#pfe_14) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_218 | ss_219 | 只留日列 |
| 47 | [`ctr_5`](./sql-dag.html#ctr_5) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_219 | ss_220 | 限制时间脊日期 |
| 48 | [`pfe_15`](./sql-dag.html#pfe_15) | [selector](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L899) | ss_220 | ss_221 | 向补日期的 JOIN 交付一列 |
| 49 | [`jts_0`](./sql-dag.html#jts_0) | [join_to_time_spine](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1481) | ss_216、ss_221 | ss_222 | 以 ss_221 为左侧，按日关联 ss_216 |
| 50 | [`ctr_6`](./sql-dag.html#ctr_6) | [constrain_time_range](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1212) | ss_222 | ss_223 | 用时间脊的日列再限范围，随后改成 ss_224 |
| 51 | [`wcc_5`](./sql-dag.html#wcc_5) | [where_constraint](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L932) | ss_223 | ss_227 | 从 ss_224 做关联后的地区、VIP 过滤 |
| 52 | [`cm_13`](./sql-dag.html#cm_13) | [compute_metrics](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L596) | ss_227 | ss_228 | 输出 calendar_order_lines，用 COALESCE 填 0 |
| 53 | [`cao_3`](./sql-dag.html#cao_3) | [combine_aggregated_outputs](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1085) | ss_189、ss_190、ss_203、ss_204、ss_228 | ss_229 | 对齐五路输入，三个共同键和七个指标 |
| 54 | [`obl_1`](./sql-dag.html#obl_1) | [order_by_limit](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L812) | ss_229 | ss_230 | 设置三个排序项和 LIMIT 20 |
| 55 | [`wrd_1`](./sql-dag.html#wrd_1) | [write_to_result_data_table](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L851) | ss_230 | ss_231 | 按请求重排列，随后转换器将 WITH 挂在 ss_232 |

### 7.8　从初始 SQL 图到最终文本

[查看初始 SQL 图原图](./diagrams/08-sql-initial.png) · [交互查看 SQL 对象](./sql-dag.html#graph)

![初始 SQL 计划按 15 层对齐，每个节点下方标明对应的 Dataflow 算子](./diagrams/08-sql-initial.png)

**怎样从 48 算到 77？** 从 `ss_232` 沿 `parent_nodes` 按编号去重。每个首次返回贡献一个 SELECT，共 48 个。4 个 CTE 的读取已计在首次返回中，还要加上 4 个定义体 SELECT。7 次命中各有一个读取 SELECT 副本，合计 `48 + 4 + 7 = 59`。五次过滤前的改名和最终挂 WITH 都是替换旧对象，每次净变化为 0。另外有 3 个物理表引用、11 个 CTE 表引用、4 个 CTE 包装，得到 `59 + 3 + 11 + 4 = 77`。

[优化循环](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L258) 每轮以新根替换旧根。投影列合计是所有可达 SELECT 的 `len(select_columns)` 之和。一个业务列穿过多层，就会被多次计入。最终报表始终输出十列。

| 优化阶段 | SQL 节点 | SELECT | 投影列合计 | 观察重点 |
| --- | ---: | ---: | ---: | --- |
| 初始 SQL 计划 | 77 | 59 | 980 | `ss_232` 保留逐层生成的投影，订单、用户 CTE 分别暴露 48、39 列 |
| SqlColumnPrunerOptimizer | 77 | 59 | 254 | 去掉下游未引用的列，SELECT 层数不变 |
| SqlRewritingSubQueryReducer | 42 | 24 | 108 | 合并可安全折叠的查询层，保留需要的聚合和过滤边界 |
| SqlTableAliasSimplifier | 42 | 24 | 108 | 简化表别名，最终根为 `ss_449` |

[查看 O5 原图](./diagrams/09-sql-o5.png) · [查看最终根节点](./sql-dag.html#o5-ss_449)

![O5 后的 SQL 计划按 8 层对齐，保留 24 个 SELECT](./diagrams/09-sql-o5.png)

跟踪最后三步最容易看出合并效果。初始图上 `ss_229` 合并，`ss_230` 排序限行，`ss_232` 输出十列并挂四个 WITH。最终[`ss_449`](./sql-dag.html#o5-ss_449) 同时带有四个 `join_descs`、三个 `group_bys`、三个 `order_bys`、`limit=20` 和四个 `cte_sources`。Dataflow 的 48 个算子都各自履行了职责，渲染后的文本可以用更少的 SELECT 表达它们。

[转换器的返回点](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L277) 创建 `SqlPlan(render_node=sql_node, ...)`。随后 [SQL 渲染器](../../vendor/metricflow/metricflow/sql/render/sql_plan_renderer.py#L362) 才生成[本次 SQL 文本](./case-10.sql)。核对第 131–141 行输出列，第 148 行指数公式，第 156 和 166 行两次读取 `cm_9_cte`，第 66 行比值，第 84、40 行分子分母，第 185–187 行三个 SUM，最后看第 336–337 行排序与限行。[测试夹具](../../vendor/metricflow/custom_tests/rendered_query_1/conftest.py) 使用 PostgreSQL 渲染器，内存 SQLite 供测试客户端初始化。`explain()` 不执行这条业务查询。

### 7.9　调试时只跟四个断点

| 断点 | 重点观察 | 预期 |
| --- | --- | --- |
| [`dataflow_to_sql.py:220`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L220) | `dataflow_plan_node.node_id.id_str`、`nodes_to_convert_to_cte` | 出口 `wrd_1` 和四个共享算子 |
| [`dataflow_to_subquery.py:583`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L583) | 条件 `node.node_id.id_str == "am_6"`，检查 `from_data_set` 和 `create_columns_result` | 父查询 `ss_201`，六个投影，三个分组键 |
| [`dataflow_to_subquery.py:232`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L232) | 条件 `node.node_id.id_str == "cm_9"`，检查 `self._node_to_output_data_set[node].sql_node` | 原始读取 `ss_188`，单步返回得到 `ss_190` |
| [`dataflow_to_sql.py:260`](../../vendor/metricflow/metricflow/plan_conversion/to_sql_plan/dataflow_to_sql.py#L260) | 第一次进入先看 `sql_node.parent_nodes`，再依次跨过三个 optimizer，最后看第 279 行 | 第一个根 `ss_232` 的父节点是 `ss_230` 和四个 CTE，最终根 `ss_449` |

前面在 Builder 选源时也可能碰到 SQL Visitor。若只关心本章，先在第 220 行停住，再启用后续 Visitor 断点。

## 8. 在本机复现

用浏览器直接打开本目录的 [index.html](./index.html) 或 [sql-dag.html](./sql-dag.html) 即可离线阅读。主工作台使用 `dag-app.js`，SQL 转换页使用 `sql-dag.js`、`sql-dag.css` 和 `sql-visitor-data.js`。两页共用 `lesson.css` 和 `case10-data.js`。源码链接按当前仓库相对路径生成，浏览器打开 Python 文件时可能会下载源码，可按标注的文件名和行号在 IDE 中跳转。

以下 PowerShell 命令从本目录出发，进入 MetricFlow 项目，使用它已有的 Hatch 环境。只想看轨迹时执行前两行和最后一行即可。

```powershell
Set-Location -LiteralPath 'E:\IdeaProjects\agent-root\dbt-metricflow-service\vendor\metricflow'
$hatch = "$HOME\.local\bin\hatch.exe"

# 原始单测，保留打印 SQL 的行为
& $hatch run dev-env:pytest 'custom_tests/rendered_query_1/test_rendered_query_1.py::test_10_explain_comprehensive_metric_query' -q

# 运行同一单测，查看分支构建、优化器配对记录及 O5 对照
& $hatch run dev-env:python -X utf8 '../../每天复习/sql生成/trace_case10.py'
```

[采集脚本](./trace_case10.py) 通过 pytest 钩子临时启用 `sys.settrace`，在用例结束时恢复。它从实际运行中取得出栈记录、路径、Visitor 输入、数据流节点及父引用、SOURCE_SCAN 每轮的配对记录、临时节点、SQL 优化计数和带注释的 SQL。恢复追踪器后，还会用关闭数据流优化的请求做一次对照 explain。

[SQL 追踪模块](./trace_sql_visitor.py) 在 `convert_using_specifics` 开始后记录 CTE Visitor 的首次返回与 `get_output_data_set` 的缓存读取，进入第一个 SQL 优化器前停止记录这些事件。导出时保留初始根、优化后根、临时返回节点、实例、表达式、访问方法源码与实际触发的行号。交互页将这些记录与 `case10-data.js` 的 Dataflow 父边对应。

如需更新快照，在最后一行末尾追加 `--export`，会覆盖本目录的 `case10-data.js`、`sql-visitor-data.js`、`case-10.sql` 和 `case-10-no-scan.sql`。这是针对该用例的讲解，图的排版、讲解和 SQL 行号与本次节点编号对应。上游实现改变后，更新快照时应同步核对这些位置。`diagrams` 下的 PNG 是本次页面的高清导出，采集脚本不会刷新图片。单测本身使用去掉描述注释的 SQL 进行断言，因此断点看 `result.sql_statement.sql` 才会与本目录的行号一致。
