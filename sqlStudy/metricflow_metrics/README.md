# 从 SQL 窗口函数到 dbt / MetricFlow 指标：完整学习笔记

这份笔记整理自「查找项目中的 SQL 窗口函数」学习对话，从 SQL 计算直觉一路深入到指标定义、执行计划、时间脊和累计指标性能。它是自学教材，而非对线上实现的改造提案。

## 阅读与交互学习入口

| 顺序 | 内容 | 交互实验 |
| --- | --- | --- |
| 1 | SQL 窗口、分区、投影、排序、过滤、窗口帧（第 1–4 章） | [窗口函数实验室](01-window-lab.html) |
| 2 | 语义模型、五种指标、YAML、过滤、跨模型关系（第 5–9 章） | [指标类型实验室](02-metric-types.html) |
| 3 | Cumulative、time spine、period_agg、性能（第 10–16 章） | [累计指标实验室](03-cumulative-lab.html) |
| 4 | 源码调试路线、验证与知识点清单（第 17–18 章） | 回到真实的 MetricFlow 代码 |

在本地拉取此分支后，用浏览器直接打开 HTML 文件（不需要启动服务或安装依赖）；GitHub 文件预览不会运行脚本。HTML 是基于教学数据的交互模拟，不是 MetricFlow 或数据库在线执行。普通 SQL 函数的更全面手册见 [SQL 窗口函数学习指南](../window_functions/SQL窗口函数学习指南.md)。

**版本边界**：分享对话使用 dbt Core 1.12.5 / MetricFlow 0.213.0 的 Python 实现。服务 develop 的 Git 依赖固定在 [dbt 3096122](https://github.com/823338779/dbt/tree/3096122262ec11622e743e31602c78ae89a37e7a) 与 [MetricFlow 1dcd81c](https://github.com/823338779/metricflow/tree/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2)，正文源码依据这些版本。会话中在另一 checkout 新增的 case11 在上述远端 MetricFlow 提交中尚未找到，因此仅复述其学习配置及预期 SQL，不能宣称它已经提交或通过测试。本文不修改这些工程的实现。

## 1. SQL 窗口函数：从「数据粒度」开始

设订单表一行一笔订单（不是订单明细商品行）：

| order_id | user_id | date | amount |
| --- | --- | --- | ---: |
| 1 | A | 01-01 | 100 |
| 2 | A | 01-02 | 200 |
| 3 | B | 01-01 | 300 |
| 4 | B | 01-02 | 400 |

普通聚合：

```sql
SELECT user_id, SUM(amount) AS total
FROM orders GROUP BY user_id;
```

输出 A=300、B=700，共两条记录。粒度由订单变为用户。如果希望保留四条订单，却在每条旁边附加用户总额：

```sql
SELECT order_id, amount,
       SUM(amount) OVER (PARTITION BY user_id) AS user_total
FROM orders
ORDER BY order_id;
```

| order_id | amount | user_total |
| --- | ---: | ---: |
| 1 | 100 | 300 |
| 2 | 200 | 300 |
| 3 | 300 | 700 |
| 4 | 400 | 700 |

窗口函数不合并当前查询层的输入行。这并不保证整个 SQL 不改变行数；JOIN、WHERE、GROUP BY、DISTINCT、LIMIT 都可能改变结果。

### OVER 中的字段为什么不需要出现在 SELECT？

```
原始 orders → 内层 SELECT(order_id, user_id, amount)
                     ↓
             外层输入仍包含 user_id
                     ↓ 按当前行 user_id 划分分区，算 SUM
             逻辑结果：order_id, user_id, amount, user_total
                     ↓ 最终投影（Projection）
             输出：order_id, amount, user_total
```

`PARTITION BY` 和窗口内 `ORDER BY` 只要求引用在**当前查询层的输入（以及该层聚合后的合法表达式）**中可用的字段。用户 ID 不必是最终输出列。若内层没有投影它，外层也无法访问：

```sql
-- 错误：t 没有 user_id，不会自动回原表查找
SELECT order_id, amount, SUM(amount) OVER (PARTITION BY user_id)
FROM (SELECT order_id, amount FROM orders) t;

-- 正确：内层保留计算所需列，外层不输出
SELECT order_id, amount,
       SUM(amount) OVER (PARTITION BY user_id) AS user_total
FROM (SELECT order_id, amount, user_id FROM orders) t;
```

如果已经 GROUP BY date，就不能在严格 SQL 方言里直接引用不属于分组键、聚合结果或合法函数依赖的 user_id；一个日期可能有多个用户。SQLite 的裸列宽松行为不能当成可移植语义。新定义的同层 SELECT 别名能否被窗口引用也依赖方言，使用子查询最稳妥。

这里是逻辑上的列流动，不等于优化器必须物化中间四列的实体表。

### 当前层的 FROM 是什么？

窗口不是固定操作原始表，而是操作当前查询层的输入结果：可能来自表、多表 JOIN 或 CTE；在 WHERE、GROUP BY、HAVING 后运行。

```sql
SELECT user_id, SUM(amount) AS user_amount,
       SUM(SUM(amount)) OVER () AS all_amount
FROM orders GROUP BY user_id;
```

内层普通 SUM 得到两行 (A,300)、(B,700)；外层窗口 SUM 以这两条聚合行作为输入，得到全体 1000，两行都显示 1000。不是同一阶段重复执行普通聚合。无 PARTITION BY 时，整个输入是一个分区；多个分区字段是组合键，如 `PARTITION BY user_id, order_date`。JOIN 后若用户的一条订单被重复匹配，窗口同样会看到这些重复行。

## 2. 分区、顺序、Frame（窗口帧）

```sql
SUM(amount) OVER (
    PARTITION BY user_id
    ORDER BY order_date, order_id
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
```

- PARTITION BY：确定同组数据的外边界，不能跨用户。
- ORDER BY：定义组内计算顺序。最外层 ORDER BY 才控制显示顺序。
- ROWS / RANGE / GROUPS：决定每一条当前记录真正取哪些数据。ROWS 按行位置，RANGE 按排序键值域，GROUPS 按相同排序值的行组。
- UNBOUNDED PRECEDING / FOLLOWING：分区两端；n PRECEDING / FOLLOWING 向前后 n 单位；CURRENT ROW 在 ROWS 指当前一行，在 RANGE/GROUPS 涉及并列。

对三条金额 [100,200,300]，第一笔整组 SUM=600，逐行累计为 [100,300,600]，最近两行为 [100,300,500]。每人分区后会重新开始。

省略 ORDER BY 的 SUM OVER(PARTITION BY user_id) 不需要行顺序，计算整个用户分区。在 DuckDB/PostgreSQL 等引擎中，加 ORDER BY 但省略 frame 时，默认范围通常从分区起点延伸到当前排序值及同值 peers。想要逐行稳定累计，需要显式 ROWS，并在排序键并列时加唯一 ID。不要在 RANK 的业务排序键后随意附加唯一 ID，否则破坏业务并列。

| rank 输入金额（降序） | ROW_NUMBER | RANK | DENSE_RANK |
| --- | ---: | ---: | ---: |
| 150（ID 2） | 1 | 1 | 1 |
| 150（ID 3） | 2 | 1 | 1 |
| 100（ID 1） | 3 | 3 | 2 |

ROW_NUMBER 适用于每组取固定 N 行、去重；RANK 保留并列名次且跳号；DENSE_RANK 保留并列等级不跳号。LAG/LEAD 取前后**记录**，不是前后自然日。FIRST_VALUE/LAST_VALUE/NTH_VALUE 取窗口帧内的位置，整分区最后一个值要显式指定结束边界（见 Case11）。AVG、COUNT、MIN、MAX 可用于窗口计算，其 NULL 与空帧语义同样重要。

### RANGE 需要 ORDER BY 吗？

具体偏移如 `RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW` 在 PostgreSQL/DuckDB 要有一个可做距离计算的排序表达式（此例 order_date），才能定义 [当前日期-6, 当前日期]。不指定具体偏移，只描述整分区时，这些引擎允许无排序的全分区范围，可直接写 `OVER (PARTITION BY user_id)`。方言支持及边界限制不能一概而论。

某用户 06-01=100、06-02=200、06-08=300、06-09=400、06-10=500。以 06-10 为当前行：

| Frame | 参与行 | 结果 |
| --- | --- | ---: |
| ROWS BETWEEN 3 PRECEDING AND CURRENT ROW | 02、08、09、10 | 1400 |
| RANGE BETWEEN INTERVAL '3 days' PRECEDING AND CURRENT ROW | 08、09、10 | 1200 |

日期缺失不会在 RANGE 中自动生成日期行。ROWS=行距离，RANGE=值距离。若使用 day_no 整数日序可在 SQLite 用 `RANGE BETWEEN 3 PRECEDING AND CURRENT ROW` 模拟。单日有多个订单时也要区分先按天聚合和直接对订单行做窗口。

## 3. OVER 内可以使用 WHERE 吗？

不支持直接在 OVER 括号内写 WHERE。三种过滤位置会产生不同结果。以第 1 章的数据、金额大于 100 为条件：

```sql
-- 1. 同层 WHERE：先删除明细，窗口仅能计算剩下三行
SELECT user_id, amount, SUM(amount) OVER (PARTITION BY user_id) AS total
FROM orders WHERE amount > 100;

-- 2. 条件聚合：四行保留，100 不贡献金额
SELECT user_id, amount,
       SUM(CASE WHEN amount > 100 THEN amount ELSE 0 END)
           OVER (PARTITION BY user_id) AS total
FROM orders;

-- 3. 外层 WHERE：先计算所有行，再筛选汇总超过 500 的用户的明细
WITH computed AS (
    SELECT *, SUM(amount) OVER (PARTITION BY user_id) AS total
    FROM orders
)
SELECT * FROM computed WHERE total > 500;
```

| 过滤位置 | 输出 ID | 用户 A 的 total | 用户 B 的 total |
| --- | --- | ---: | ---: |
| 同层 WHERE | 2,3,4 | 200 | 700 |
| CASE 条件聚合 | 1,2,3,4 | 200 | 700 |
| 外层 WHERE(total>500) | 3,4 | 计算过 300、但删除 | 700 |

SQLite/PostgreSQL 支持的聚合修饰写法 `SUM(amount) FILTER (WHERE amount > 100) OVER (...)` 也保留输入记录；没有任何符合条件的值时 SUM 为 NULL，而 CASE ELSE 0 的 SUM 可能为 0。FILTER 不等价于把记录从分区位置删除（ROWS 的行数仍包括它）。对于窗口排名的结果过滤，通常使用外层 WHERE 或支持 QUALIFY 的方言；StarRocks 对 QUALIFY 的支持见具体版本文档。

简化逻辑顺序：FROM/JOIN → WHERE → GROUP BY/普通聚合 → HAVING → 窗口计算/SELECT → DISTINCT → 最终 ORDER BY → LIMIT。物理计划可以优化、重排，但不能改变该语义。

## 4. MetricFlow 中确实使用窗口 SQL 的场景

| 使用场景 | 函数 | 目的 |
| --- | --- | --- |
| 累计指标从细粒度转换到粗粒度 | FIRST_VALUE、LAST_VALUE、AVG | 选择已算出的细粒度累计值 |
| 转化指标 | FIRST_VALUE | 对可匹配事件归因，处理重复候选 |
| 自定义时间粒度偏移 | ROW_NUMBER、LEAD、FIRST_VALUE、LAST_VALUE 等 | 计算时间周期序号、边界与跨周期映射 |

普通 SUM、COUNT、GROUP BY 不必使用 OVER；累计指标的业务时间窗口也未必由 SQL 窗口函数实现。切记区分业务语义与 SQL 实现。

## 5. 数据模型、语义模型、实体和维度

```
物理 SQL/dbt model → semantic model + entities + dimensions
                   → simple metric
                   → ratio / derived / cumulative / conversion
                   → query 请求 (metrics, group_by, time, filters)
                   → MetricFlow → SQL → 数据库
```

模型描述数据来源和粒度；语义模型添加业务语义；实体决定可关联的业务对象；维度决定分组和筛选；指标定义计算规则；时间脊提供时间基准。

### 5.1 一个 dbt 新版 YAML 定义（示意）

订单明细物理列有 order_line_id、user_id、product_id、ordered_at、status、channel、line_amount、quantity。每一行一条商品明细。

```yaml
version: 2
models:
  - name: order_detail
    description: 订单明细表
    semantic_model:
      enabled: true
    agg_time_dimension: ordered_on
    columns:
      - name: order_line_id
        entity:
          name: order_line
          type: primary
      - name: user_id
        entity:
          name: user
          type: foreign
      - name: product_id
        entity:
          name: product
          type: foreign
      - name: ordered_at
        granularity: day
        dimension:
          name: ordered_on
          type: time
      - name: status
        dimension:
          name: order_status
          type: categorical
      - name: channel
        dimension:
          name: sales_channel
          type: categorical
    metrics:
      - name: gross_revenue
        type: simple
        label: 销售总额
        expr: line_amount
        agg: sum
      - name: units_sold
        type: simple
        expr: quantity
        agg: sum
      - name: order_lines
        type: simple
        expr: "1"
        agg: sum
```

配置示意以 dbt v1.12 内联规范为基线；项目真实列名、引用路径和参数必须以解析校验为准，不能只凭示意复制。官方 [新版 YAML 规范](https://docs.getdbt.com/docs/build/latest-metrics-spec) 与 [Semantic models](https://docs.getdbt.com/docs/build/semantic-models)。

### 5.2 Entity 的四个类型

| 类型 | 语义 | 示例 |
| --- | --- | --- |
| primary | 该模型的主要实体，行级唯一且应非空 | order_line_id |
| foreign | 引用另一实体，允许重复 | 明细中的 user_id |
| unique | 另一种唯一实体，可按模型规则检查空值 | 用户唯一编号 |
| natural | 自然业务键，可对应多历史版本，通常用于 SCD II | 用户历史表 user_id |

实体声明是语义约束，不会凭空校验数据库唯一性；需要 dbt 数据测试与真实键基数检查。SCD 还要验证 valid_from/valid_to 不重叠、一个事实时间只能命中相应版本。

比如 user 模型 primary user、order_detail foreign user，查询 `gross_revenue` 按 `user__region` 分组可以通过该实体边找到维表。简化 SQL：

```sql
SELECT u.region, SUM(o.line_amount)
FROM order_detail o LEFT JOIN users u ON o.user_id = u.user_id
GROUP BY u.region;
```

这里的关联类型与方向影响防止 fan-out；声明不是任意 SQL JOIN 的许可。

### 5.3 Dimension 与 aggregation time

- categorical：分类字段，如 status、region、channel。
- time：时间维度，物理字段 ordered_at，语义名称 ordered_on，基础 granularity: day。
- agg_time_dimension：模型默认为 ordered_on，也可在某个简单指标覆盖为 paid_on。下单日和支付日的销售额不是同一口径。
- `metric_time__month` 是查询端统一的指标时间维度；MetricFlow 按指标自身 aggregation time 映射到实际字段，再聚合到请求粒度。声明 day 并不意味着查询只能按天。

## 6. 五种 MetricType：计算行为而非仅仅 YAML 形状

| type | 依赖/计算输入 | 结果语义 |
| --- | --- | --- |
| simple | 底层列 / 表达式 | 直接聚合，例如销售额 |
| ratio | 两个指标结果 | 安全相除，例如客单价 |
| derived | 一个或多个指标结果 | 任意支持的表达式，例如利润、环比 |
| cumulative | 一个基础简单指标 + 统计范围 | 按时间范围累计 |
| conversion | 起始与转化事件指标 + 实体/时间约束 | 匹配归因后统计转化 |

### 6.1 Simple（简单指标）

`expr` 是聚合前的列或 SQL 表达式，`agg` 决定如何聚合。订单行数可用 expr:"1" + sum；订单数需按订单 ID count_distinct；在商品明细粒度直接 average 金额得到每条明细均价，不是整单客单价。先确认指标粒度。

聚合方式（当前学习版本九种）：sum、count、count_distinct、average、max、min、median、percentile、sum_boolean。COUNT(*) 与 COUNT(column) 不同，后者忽略 NULL；percentile 的函数语法与类型转换按方言。新版参数 percentile/percentile_type 需按官方定义校验，不应直接使用 0–1 的内部参数假设代表外部百分位配置。

常用参数：name、type、label、description、expr（未声明时按规范默认）、agg、filter、agg_time_dimension、join_to_timespine、fill_nulls_with、non_additive_dimension、percentile、percentile_type、config。

```yaml
- name: paid_revenue
  type: simple
  expr: line_amount
  agg: sum
  filter: |
    {{ Dimension('order_line__order_status') }} = 'paid'
```

区别三种过滤：指标定义 filter 只约束该指标；输入指标引用上的 filter 约束该次引用，例如比率 numerator；查询 where_constraints 对查询整体的相关指标生效，须先校验该维度/路径对参与指标可用。不能用查询级 filter 误替代某个指标的局部 filter。

### 6.2 Ratio（比率指标）与 Derived（派生指标）

Ratio 先聚合分子与分母至同一查询粒度，随后除法；并非先对每行求商再 SUM/AVG。分子/分母可以跨模型，但要求可对齐的分组维度和合法关联路径。

```yaml
metrics:
  - name: average_line_amount
    type: ratio
    numerator: gross_revenue
    denominator: order_lines
  - name: paid_revenue_ratio
    type: ratio
    numerator:
      name: gross_revenue
      filter: |
        {{ Dimension('order_line__order_status') }} = 'paid'
    denominator: gross_revenue
```

Derived 可实现等价的安全除法，也可构造任意表达式：

```yaml
metrics:
  - name: average_line_amount_derived
    type: derived
    expr: "gross_revenue * 1.0 / NULLIF(order_lines, 0)"
    input_metrics:
      - name: gross_revenue
      - name: order_lines
  - name: gross_profit
    type: derived
    expr: gross_revenue - total_cost
    input_metrics:
      - name: gross_revenue
      - name: total_cost
```

假设地域 X 订单 5、注册 2，Ratio 得 2.5；Y 注册 0，结果 NULL。普通整数除法在 PostgreSQL 可能截断，且分母 0 会报错，用户自写 Derived 需要显式处理这些问题。Ratio 专门产生安全除法表达式（CAST、NULLIF），同时提供分子/分母明确业务语义、血缘和校验；Derived 是灵活 SQL 表达式。两者在指标求值图都递归展开输入指标。平台可在内部把 Ratio 归一成受控安全表达式，但不能丢掉语义结构。

比率不可简单求平均：组 A=5/2=2.5，组 B=15/10=1.5，总体=(5+15)/(2+10)=1.6667，不是 (2.5+1.5)/2=2。

### 6.3 Derived 时间偏移

```yaml
metrics:
  - name: revenue_weekly_change
    type: derived
    expr: gross_revenue - previous_revenue
    input_metrics:
      - name: gross_revenue
      - name: gross_revenue
        alias: previous_revenue
        offset_window: 1 week
```

当指定周粒度且三周销售额 1000、1500、1200，假设此前没有比较数据，周环比增长额 NULL、500、-300。增长率用 `(gross_revenue-previous_revenue)*1.0/NULLIF(previous_revenue,0)`。

输入指标 name、alias、filter、offset_window（按时间间隔偏移）、offset_to_grain（对齐到相应时间周期基准/起点的偏移），这两个 offset 参数在同一引用互斥。不是简单地把 SQL 结果向上移动一行；存在缺失日期时，LAG 上一条与指定时间偏移可能不同。offset 的精确对齐还需参考查询粒度和真实 SQL。

### 6.4 Cumulative（累计指标）

以 gross_revenue 等简单指标为基础，让每个统计日期拥有自己的数据范围，和输出粒度独立。三种模式：全历史（无 window/grain_to_date）、滚动 window、自然周期 grain_to_date。period_agg 做细粒度到粗粒度二次聚合。详见第 10–16 章。

### 6.5 Conversion（转化指标）

以两个简单事件指标作为输入；先同实体匹配，验证转化发生时间不早于起始事件、落在允许的时间范围内，再进行归因、去重、聚合。constant_properties 可要求两次事件某些属性（如 product）相同。

```yaml
metrics:
  - name: visit_to_purchase_rate
    type: conversion
    base_metric: visits
    conversion_metric: purchases
    entity: user
    window: 7 days
    calculation: conversion_rate
```

具体 calculation 支持 conversion（转化数）/conversion_rate。锁定版本复用时间范围关联条件：base_time <= conversion_time 且有 window 时 base_time > conversion_time - window；恰好落在严格下界的事件不匹配。实际事件指标、精度和过滤仍用真实 SQL 验证。一次访问/至多一次购买的示例：

| 用户 | 访问 | 购买 | 7 天内 |
| --- | --- | --- | --- |
| A | 01-01 | 01-03 | 是 |
| B | 01-01 | 01-05 | 是 |
| C | 01-01 | 01-15 | 否 |
| D | 01-01 | 无 | 否 |

直接购买次数/访问次数=3/4=75%；满足归因条件的转化=2/4=50%。当访问或购买可重复时，确认是事件口径还是用户去重口径。一个购买事件匹配多个有效访问时，当前学习版本在 conversion 事件键分区内以 base_time DESC 排序并使用 FIRST_VALUE 选择最近候选，再消除候选匹配扇出；不要把所有候选匹配都计为转化，也不能替代业务规定的归因模型。

## 7. 补全日期、空值、非可加维度与公共配置

### 7.1 join_to_timespine 与 fill_nulls_with

```yaml
- name: calendar_order_lines
  type: simple
  expr: "1"
  agg: sum
  join_to_timespine: true
  fill_nulls_with: 0
```

| 统计日 | 不补全 | 连时间脊后（假设覆盖该日期） | 再填充值 |
| --- | ---: | ---: | ---: |
| 01-01 | 100 | 100 | 100 |
| 01-02 | 无结果行 | NULL | 0 |
| 01-03 | 200 | 200 | 200 |

时间脊负责提供缺失的日期记录，fill_nulls_with 只对已经存在的空值行起作用。不能只设置 fill_nulls_with 就期待凭空产生日期或维度组合。缺数可能意味着未知而非零，尤其未完成入仓时。

时间脊 dbt 声明示意（物理表应由模型实际提供，每日一行且覆盖需要的日期）：

```yaml
models:
  - name: mf_time_spine
    time_spine:
      standard_granularity_column: ds
    columns:
      - name: ds
        granularity: day
```

### 7.2 non_additive_dimension（非可加维度）

每日库存余额 100、120、150 直接跨日期 sum=370 没有期末库存意义，期内最后观测是 150。若有两个商品 A、B，应确认各自快照粒度，再取符合规则的最新日期再聚合。

```yaml
- name: inventory_balance
  type: simple
  agg: sum
  expr: stock_quantity
  non_additive_dimension:
    name: snapshot_date
    window_agg: max
    group_by:
      - product
```

window_agg（min/max）控制选择哪个时点，group_by 是独立选择时点的实体组（仍需符合项目约束）。A 的最后快照 01-31、B 的最后快照 01-20，按各商品最后观测求和不是同一时点的共同库存，也不是自动跨期结转。需要同日库存或 as-of 语义时，应单独建模并验证完整性。

### 7.3 公共配置与治理

label/description 说明业务含义，config.enabled 控制资源是否启用，tags/meta/group 等用于分类和治理。例：meta.owner=sales_team、meta.unit=CNY。它们不等价于 SQL 过滤条件。UDF、adapter 方言、真实字段类型和输入数据仍需校验。

## 8. 三种 YAML 层次：不要混淆

- dbt 旧语义层规格：semantic_models、measures、顶层 metrics 和 type_params。
- dbt v1.12 新规格：内联语义模型、列级 entity/dimension、模型内 simple、顶层组合指标（跨 semantic model）；expr、agg、input_metric 等直接配置。
- MetricFlow 内部自定义测试 YAML：直接构造语义接口对象，用 metric/type_params/metric_aggregation_params 等字段。这不是 dbt schema.yml 的直接替代。

同一 gross_revenue：

```yaml
# dbt 旧规格（简示）
semantic_models:
  - name: order_detail
    model: ref('order_detail')
    measures:
      - name: revenue_measure
        expr: line_amount
        agg: sum
metrics:
  - name: gross_revenue
    type: simple
    type_params:
      measure: revenue_measure
```

```yaml
# dbt 新规格（模型内）
metrics:
  - name: gross_revenue
    type: simple
    expr: line_amount
    agg: sum
```

```yaml
# MF 自定义测试文件真实形态（已核对远端）
metric:
  name: gross_revenue
  type: simple
  type_params:
    expr: line_amount
    metric_aggregation_params:
      semantic_model: order_detail
      agg: sum
```

派生输入在新规范是 input_metrics，内部测试是 type_params.metrics；累计 input_metric 在内部为 cumulative_type_params.metric.name，window、grain_to_date、period_agg 位于同一个嵌套对象。Ratio 内部 type_params.numerator/denominator 为指标引用对象。不要仅靠参数名的相似性跨版本迁移；应从 dbt 的 UnparsedMetricV2 / MetricParser / _get_metric_type_params 跟到 PydanticMetricTypeParams / PydanticMetric 验证转换。

## 9. MetricFlow 的指标求值图与执行链路

真实学习用例依赖路径（锁定远端 YAML 对照）：

```
order_detail → gross_revenue [simple] → revenue_all_time [cumulative, 会话中的 case11]
            → order_lines [simple] ──┐
user        → user_signups [simple] ──┴→ orders_per_signup [ratio]
                                            ↓
                                   signup_index [derived, ×100]
```

自定义案例 01–10 可在远端 pinned revision 看到；case11 记录在分享会话中，未把其另一 checkout 当成当前版本。Conversion 为教学扩展。

MetricFlow 的 DFS 指标求值规划器（dfs_me_planner.py）按类型处理：simple/cumulative/conversion 创建相应基本查询节点；ratio/derived 递归展开指标依赖，再组合计算。Cumulative/Conversion 虽引用基础指标，但由各自专门的数据流构造逻辑安排输入。这个分组不等价于「三种不依赖其他指标」。

```
dbt YAML → parser → semantic manifest
                          ↓
MetricFlowQueryRequest → query parser / MetricFlowQuerySpec
                          ↓
                    指标求值图（ME）
                          ↓
                    Dataflow Plan（节点/InstanceSet）
                          ↓
                    SQL Plan（表达式/CTE）
                          ↓
                    Renderer（方言）
                          ↓
                 explain: SQL / query: 执行并取结果
```

自定义测试 conftest.py 直接加载 YAML 构造内存 Semantic Manifest，使用 PostgreSQL renderer。SQLite 连接只是测试客户端底座，调用 explain 不实际取业务数据。这与真实 dbt 项目 parse、build、仓库查询不同。

## 10. Cumulative 为什么不是普通 Simple？

简单指标天然支持按日、周、月、季度、年聚合。例如：

```sql
SELECT DATE_TRUNC('month', ordered_at), SUM(line_amount)
FROM order_detail GROUP BY 1;
```

假设 01-01 到 01-07 每日销售额依次 100、200、300、400、500、600、700（此前没有数据）。

| 日期 | Simple 日收入 | 最近 3 天 | 全历史 |
| --- | ---: | ---: | ---: |
| 01-01 | 100 | 100 | 100 |
| 01-02 | 200 | 300 | 300 |
| 01-03 | 300 | 600 | 600 |
| 01-04 | 400 | 900 | 1000 |
| 01-05 | 500 | 1200 | 1500 |
| 01-06 | 600 | 1500 | 2100 |
| 01-07 | 700 | 1800 | 2800 |

三列**查询粒度都是天**，每个日期使用的事实范围却不同。一条 01-03 订单可以被多个统计日期采用。一个固定 WHERE 能统计某天之前 3 天，但不能直接一次给每个输出日各自的滚动范围。因此 Cumulative 的价值不是按月汇总，而是把「多久输出一条结果」与「每条结果的计算范围」解耦。

如果需求仅为当前自然周/月/年内销售总额，Simple 就足够。无需人为引入 Cumulative。

## 11. window、grain_to_date、period_agg 的两个阶段

```
事实记录
   ↓ 第一阶段：window / grain_to_date / 全历史
每个细粒度日期已经算出的累计指标值
   ↓ 第二阶段：请求了更粗粒度时，period_agg
每个查询周期的代表值
```

| 参数 | 负责 | 示例 |
| --- | --- | --- |
| window | 相对统计日向前滚动 | 7 days、30 days、1 month |
| grain_to_date | 当前自然周期起点到统计日 | week (WTD)、month (MTD)、quarter (QTD)、year (YTD) |
| period_agg | 细粒度累计值如何压缩到请求周期 | first / last / average |
| 两个累计范围参数均无 | 全历史至当前统计日 | 从已记录历史起点 |

window 和 grain_to_date 互斥，但都可搭配 period_agg；当前 Python 接口中默认 period_agg=first，生产配置最好显式指定。三者不是一个 SQL OVER 的三个选项。

典型定义，新版 dbt 顶层 metrics：

```yaml
metrics:
  - name: revenue_all_time
    type: cumulative
    input_metric: gross_revenue
    period_agg: last
  - name: revenue_last_7_days
    type: cumulative
    input_metric: gross_revenue
    window: 7 days
    period_agg: last
  - name: revenue_mtd
    type: cumulative
    input_metric: gross_revenue
    grain_to_date: month
    period_agg: last
```

### 11.1 同一组跨月数据

从 2024-01-28 起每天收入 100。滚动 3 日 vs MTD vs 全历史：

| 日期 | window:3 days | grain_to_date:month | 全历史 |
| --- | ---: | ---: | ---: |
| 01-28 | 100 | 100 | 100 |
| 01-29 | 200 | 200 | 200 |
| 01-30 | 300 | 300 | 300 |
| 01-31 | 300 | 400 | 400 |
| 02-01 | 300 | 100 | 500 |
| 02-02 | 300 | 200 | 600 |
| 02-03 | 300 | 300 | 700 |
| 02-04 | 300 | 400 | 800 |

滚动起点每日移动；自然周期起点跨月重置；历史不重置。按周查询全历史累计 01-29 至 02-04，细粒度值是 200,300,400,500,600,700,800。period_agg first=200，last=800，average=500；当周新增收入 700 是另一个 Simple 指标。

### 11.2 first 不是取原始 rolling window 的第一笔事实

周六到下个周日九天收入 [10,20,30,40,50,60,70,80,90]。window=3 days 时，当周周一先把前两天和周一相加=60；周二=90；一直到周日=240。按周查询得到：

| period_agg | 周结果 |
| --- | ---: |
| first | 60 |
| last | 240 |
| average | 150 |

first 选择周内第一个「已经累计好的值」60，不是原始事实金额 10。last 同理。若查询基础粒度本身（本例 day），不需要这一步 window reaggregation。

### 11.3 按月查询近七天，不是自动变成近一个月

window=7 days + period_agg=last + group_by=month，在完整日历和完整查询周期下，2025-03 输出 03-31 对应的近七天（03-25 至 03-31），2025-02 输出 02-22 至 02-28。first 则取该月份第一条细粒度累计值；average 是该周期的有效细粒度值平均。

切勿宣称任何 last 绝对等于自然月末：它取最终被窗口聚合的最后有效细粒度行，需核实日期约束、实际生成 SQL（包括粒度扩展）、时间脊、空窗口是否返回行。若只算至 03-15 且日期行确实截止 03-15，last 取 03-15。查询部分月份也可能发生引擎边界调整，不能仅从调用字符串推断。

对于普通 SUM 指标，完整月份的 MTD+last 和 Simple 月汇总可以相同，但按天输出时 MTD 会累计、Simple 仅当天。当前学习代码中的 CumulativeDescription 从指标定义读取累计范围，而非绑定查询的 grain；若 grain_to_date:month，按周仍是周末对应月份的 MTD，按年 last 是该年最后有效日对应月的累计值，不是全年累计。自然周期跟随查询粒度的普通统计应使用 Simple。

## 12. 日期运算边界：1 month ≠ 30 days ≠ MTD

把统计日期记为 d。当前学习 SQL 的范围 JOIN：
- 近 n 天：`fact.date <= d AND fact.date > d - INTERVAL 'n days'`，下界**严格大于**，上界包含。近 7 天是 d-6 至 d（日粒度）。
- window:1 month：`fact.date <= d AND fact.date > d - INTERVAL '1 month'`。
- grain_to_date:month：`fact.date <= d AND fact.date >= DATE_TRUNC('month', d)`，月初包含。

PostgreSQL 日期减一个月会在目标月份无对应日期时落到目标月末。例：2025-03-31 减 1 month = 2025-02-28；闰年 2024-03-31 -> 2024-02-29。对严格下界的日粒度窗口：

| d（2025） | 减一月的边界（排除） | window:1 month 实际范围 | MTD |
| --- | --- | --- | --- |
| 02-28 | 01-28 | 01-29～02-28 | 02-01～02-28 |
| 03-20 | 02-20 | 02-21～03-20 | 03-01～03-20 |
| 03-28 | 02-28 | 03-01～03-28 | 03-01～03-28 |
| 03-31 | 02-28 | 03-01～03-31 | 03-01～03-31 |
| 04-30 | 03-30 | 03-31～04-30 | 04-01～04-30 |

这也解释了 month 窗口覆盖天数动态变化。03-31 两个范围相同不代表定义相同；02-28 和 04-30 就不同。按自然月、本月累计和滚动 30 天需独立选择。以上为 PostgreSQL 日粒度语义，其他引擎日期加减、周起点、时区/夏令时、时间戳精度由方言决定（见 [PostgreSQL 日期函数](https://www.postgresql.org/docs/current/functions-datetime.html)）。

## 13. Time Spine：没有交易也可以有统计日期

假设明细只有：
03-14 100，03-18 200，03-19 300，03-20 400。
时间脊每天一行，查询日覆盖 03-20 到 03-27。

```sql
SELECT t.ds, SUM(o.amount) AS revenue_last_7_days
FROM mf_time_spine t
INNER JOIN orders o
  ON o.order_date <= t.ds
 AND o.order_date > t.ds - INTERVAL '7 days'
GROUP BY t.ds;
```

| d | 7 日范围 | 结果 |
| --- | --- | ---: |
| 03-20 | 03-14～03-20 | 1000 |
| 03-21 | 03-15～03-21 | 900 |
| 03-22 | 03-16～03-22 | 900 |
| 03-23 | 03-17～03-23 | 900 |
| 03-24 | 03-18～03-24 | 900 |
| 03-25 | 03-19～03-25 | 700 |
| 03-26 | 03-20～03-26 | 400 |
| 03-27 | 03-21～03-27 | 无结果行（INNER JOIN） |

当天无交易，只要时间脊该日存在且窗口内有事实，仍可有累计值；整个窗口无事实，INNER JOIN 不生成行。要完整返回日历或填零必须额外设计补全和 NULL 规则；查询范围、时间脊实际覆盖、指标与维度切片均须检查。

直接对明细表写 RANGE 窗口不能凭空生成 03-21 行。若先用日期脊柱 LEFT JOIN 按日聚合，再在逐日输入上做窗口，则能够生成日期，但要确认空值含义、首期历史与过滤规则。

## 14. 时间脊是最 N 端的表吗？

应区分驱动表、关联基数、最终输出粒度：

- 普通事实表（N）关联用户/商品维表（1），订单明细是更细粒度。
- 日期脊柱每日一行，与原始事实按日期等值 LEFT JOIN 通常 1:N；与唯一的日级聚合结果对齐是 1:0 或 1:1（多维度时需同时保留维度组合）。
- 在累计场景使用范围 JOIN，一条事实可以匹配多个统计日，一个统计日也匹配多条事实，逻辑匹配为 M:N。此时关联结果粒度为统计日期 × 事实明细 ID（再加相应维度）。

例如三笔订单 A=03-18/100、B=03-19/200、C=03-20/300，滚动 7 日：

| 时间脊 ds | A | B | C | 结果 |
| --- | --- | --- | --- | ---: |
| 03-18 | ✓ | | | 100 |
| 03-19 | ✓ | ✓ | | 300 |
| 03-20 | ✓ | ✓ | ✓ | 600 |
| 03-21～03-24 | ✓ | ✓ | ✓ | 每日 600 |
| 03-25 | | ✓ | ✓ | 500 |
| 03-26 | | | ✓ | 300 |
| 03-27 | | | | 无行 |

这里时间脊决定统计日期，事实提供金额，真正多对多的逻辑中间关系通过 GROUP BY ds 收束到日统计粒度。不要把 SQL FROM 左边的表就叫「N 端」。

## 15. Case11：为什么真正触发 SQL 窗口函数的是 period_agg？

会话中的最小查询请求：一个累计指标、一个周时间维度。

```python
result = it_helpers.mf_engine.explain(
    MetricFlowQueryRequest.create(
        metric_names=["revenue_all_time"],
        group_by_names=["metric_time__week"],
    )
)
```

会话新增的内部 YAML（复用 gross_revenue）：

```yaml
metric:
  name: revenue_all_time
  type: cumulative
  type_params:
    cumulative_type_params:
      metric:
        name: gross_revenue
      period_agg: last
```

简化的 PostgreSQL SQL，两阶段分开：

```sql
WITH daily AS (
    SELECT t.ds, SUM(o.line_amount) AS revenue_all_time
    FROM time_spine t JOIN order_detail o
      ON o.order_date <= t.ds
    GROUP BY t.ds
)
SELECT DISTINCT
       DATE_TRUNC('week', ds) AS metric_time__week,
       LAST_VALUE(revenue_all_time) OVER (
           PARTITION BY DATE_TRUNC('week', ds)
           ORDER BY ds
           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
       ) AS revenue_all_time
FROM daily;
```

逐阶段：

1. 时间范围 JOIN 构造每个统计日对应的事实集，GROUP BY + SUM 得细粒度累计值。这**没有 OVER**。
2. WindowReaggregationNode 使用较细粒度的 day 排序，在查询要求的 week（以及其它分组维度）内执行 LAST_VALUE；整分区帧得到周内最后一条累计值，重复显示在同周每个细粒度结果上。
3. 最终投影去掉中间 day，DISTINCT 或等价分组消除重复周行。不是把每日累计值再 SUM。锁定版本 visitor 实际构造窗口子查询，再在外层对输出列 GROUP BY；这里的 DISTINCT 是等价教学简写。AVG 全分区求均值，无需 day 排序；FIRST/LAST 则需要。

例如一周的每日收入 100,200,300,100,200,100,200，累计 100,300,600,700,900,1000,1200。全周 period_agg.first=100，last=1200，average=685.714…，不是普通当周销售额（此例由于此前无收入巧合与 last 相同）。如果次周还有交易，历史累计接着之前继续。

为什么一定显式 UNBOUNDED FOLLOWING？如果只有 ORDER BY day 且用默认帧，LAST_VALUE 往往是截至当前日的最后值，不是整周最后一天。为什么 day 不出现在最终结果中却存在于 SQL？它是窗口排序需要的输入字段，计算结束才能丢弃。

如果仅查询基础 day，当前学习路径可能完全没有 OVER。业务的 window:7 days / grain_to_date:month 决定 JOIN ON 匹配范围；跨粒度 period_agg 才生成这个窗口表达式。

## 16. 范围 JOIN 的性能问题与可优化边界

### 16.1 理论匹配数量，不是数据库实测耗时

设 N 天，每天 m 条事实，查询从第 1 日到第 N 日，全部历史累计。第一天的全部事实匹配 N 个日期，第二天匹配 N-1 个，以此类推。

```text
事实行数 = m*N
逻辑匹配数 = m*(1+2+...+N) = m*N*(N+1)/2
膨胀倍数 = (N+1)/2
```

N=365，m=100000，事实 36,500,000 行（三千六百五十万），匹配 6,679,500,000（66.795 亿），183 倍。随 N 近似二次增长。这是简单均匀数据、完整范围的逻辑匹配数；优化器是否真正物化每一行，实际内存、shuffle、耗时都需 PROFILE/EXPLAIN 和压测确认。

当前学习实现会裁剪查询时间脊、按可证明的范围扩大/限制事实扫描，固定滚动窗口 7 日时在连续日粒度最多每事实 7 个统计日，MTD 最多一个月内的日数，YTD 最多 365/366 日。全历史无固定上界。仅查询某天时，时间脊只需那个输出日期的情形匹配数大幅减少；粗粒度 query 可能触发日级 reaggregation，并不必然提前将时间脊裁成每周最后一天。

### 16.2 可加指标的两种潜在优化

方案 A：先按日（以及所需维度）聚合到 365 行再 JOIN，匹配数由 66.795 亿降至 66,795。对于普通 SUM/COUNT 可行，前提过滤、实体关联和分组语义等价。

方案 B：日聚合与完整时间脊等值 JOIN，再做 SUM OVER。范围 JOIN 的 M:N 可被避免：

```sql
WITH daily AS (
    SELECT order_date, SUM(amount) AS daily_amount
    FROM orders GROUP BY order_date
)
SELECT t.ds,
       SUM(d.daily_amount) OVER (
           ORDER BY t.ds ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS revenue_all_time
FROM time_spine t LEFT JOIN daily d ON t.ds = d.order_date
ORDER BY t.ds;
```

逻辑输入从 3650 万明细预聚合为 365 日，再 365 行等值关联、365 行窗口计算。注意要保留每个业务分组、历史起始前余额以及无事实日的定义；展示日期从窗口计算后筛。滚动窗口须保证时间脊密、窗口范围相符。真实收益应测实际计划，本文不是已经实现的 MetricFlow 优化。

### 16.3 为什么不能统一成「按日聚合 + SUM OVER」？

示例：第一天 A=100,B=200，第二天 B=300,C=400。

| 日 | 日金额 | 日 distinct 用户 | 金额累计（正确） | 日 distinct 直接相加（错误） | 真正累计 distinct |
| --- | ---: | ---: | ---: | ---: | ---: |
| 3/1 | 300 | 2 | 300 | 2 | 2 |
| 3/2 | 700 | 2 | 1000 | 4 | 3 |

因为按天 COUNT(DISTINCT) 后只剩两个数字 2,2，不再知道两个集合是否重叠。即使每天都两个用户，A,B + A,B →2；A,B + B,C →3；A,B + C,D →4。信息丢失后，窗口函数不能恢复。

范围 JOIN 后保留每个统计日对应的所有事实明细，再 COUNT(DISTINCT user_id)，第二天看到 A,B,B,C，得到 3；同组 SUM 得 1000。这保留了任意聚合所需的信息，但中间匹配更多。

| 原指标 agg | 可否直接累加每日值 | 可能策略 |
| --- | --- | --- |
| SUM / COUNT | 可（等价粒度且集合不交叉） | 预聚合 + 累计 SUM |
| AVG | 不可直接平均每日平均值 | 累计 SUM 与有效 COUNT 再除 |
| MAX / MIN | 不可 SUM | 用 MAX / MIN 再聚合 |
| COUNT DISTINCT | 不可 SUM | 保留用户集合或按合法业务范围去重 |
| MEDIAN / PERCENTILE | 不可直接合并每日分位数 | 原明细或经验证的可合并状态 |

针对全历史累计去重，若满足相同过滤和维度切片、每实体首次出现即永久纳入，可以先算首次出现日期，再累计每日新增实体数；对滚动 7 日这不能直接套用（旧实体会退出窗口）。对超长历史，可探索经过口径校验的快照+增量，不代表当前引擎自动实现。

## 17. 源码调试：沿真实入口逐一观察

### 17.1 推荐断点顺序

| 层次 | 文件/方法定位 | 观察的内容 |
| --- | --- | --- |
| dbt 输入 | UnparsedMetricV2 / MetricParser / _get_metric_type_params | 新旧 YAML 怎样转换 |
| semantic interfaces | MetricType、AggregationType、PydanticMetric、PydanticMetricTypeParams、PydanticCumulativeTypeParams | 指标参数、引用、默认值 |
| 查询入口 | custom_tests/rendered_query_1/conftest.py 与 test_rendered_query_1.py；会话中的 test_11_explain_weekly_cumulative_revenue | 内存 Manifest、query request、explain 不读行 |
| 指标依赖图 | dfs_me_planner.py | 五类指标如何展开 |
| 数据流 | dataflow_plan_builder.py | needs window reaggregation、最细 metric time、CumulativeDescription |
| 关联 | sql_join_builder.py | window 与 grain_to_date 选择 FROM/ON 的范围；默认 INNER 匹配 |
| SQL 表达式 | dataflow_to_subquery.py | Ratio expression / Derived string、Conversion 归因、WindowReaggregation visitor |
| 渲染器 | expr_renderer.py、sql_exprs.py | SQL AST 变为 OVER、PARTITION BY、ORDER BY、ROWS；类型和 NULLIF |
| 终态 | explain SQL / query 结果 | 看清文字 SQL、物理执行计划、数据行的区别 |

在 [锁定版 dataflow_plan_builder.py](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/dataflow/builder/dataflow_plan_builder.py#L755-L860)，requires_window_reaggregation 不是简单判断「有累计类型」：比较查询所含 aggregation time dimension 是否包含最细粒度；若需要重新聚合，会补充最细 metric time 到 linkable specs 供排序，随后创建 WindowReaggregationNode。若没有查询 aggregation time dimension 或已经包含最细粒度，当前判断不进行这步。

建议在 case11（如已存在于你本地 checkout）先看 engine.explain() 请求，展开 required_linkable_specs、aggregated_to_elements、parent_node，然后进入 WindowReaggregationNode 的 visitor。关注哪些 AST/schema 对象是声明，哪些步骤真正触发 SQL。查询带其他业务维度时，partition_by_specs 应同时照顾这些 group-by 元素，而非只按 week。

对应固定源码：[DFS 指标分流](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/metric_evaluation/dfs_me_planner.py#L193-L228)、[时间范围 JOIN](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/plan_conversion/to_sql_plan/sql_join_builder.py#L419-L525)、[转化归因](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L1876-L2008)、[窗口二次聚合](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/plan_conversion/to_sql_plan/dataflow_to_subquery.py#L2039-L2130)、[安全比率和窗口渲染](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow/sql/render/expr_renderer.py#L365-L450)、[累计参数](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/metricflow_semantic_interfaces/implementations/metric.py#L173-L190)。

### 17.2 练习和验收

- 先用相同基础指标按 day，再按 week 请求，比较 SQL 是否出现 WindowReaggregationNode、LAST_VALUE 以及 day 是否被保留到中间层；必要时修改 first/last/average 比较结果。
- 将近7天、MTD、全历史分别对同一查询端日期展开；核对边界、缺失日、部分月、月末、闰年与方言。
- 用一笔事实多次匹配的表观察范围关联粒度，验证最终 GROUP BY 的行数及金额；用重复用户测试 DISTINCT 所需信息。
- 仅做 explain 时不要宣称仓库已执行或性能改善；要验证真实 PostgreSQL/StarRocks 行为，需要一个受控数据库、同构建、固定 SQL 和可复现数据。

## 18. 对话知识点覆盖检查与学习顺序

| 会话问题 | 本文位置 |
| --- | --- |
| 工程有哪些窗口函数、如何学习、三种常用窗口 | 1–4、15 |
| OVER 根据 FROM 分区吗，GROUP BY 和 WHERE 在哪一步 | 1–3 |
| 分区字段必须 SELECT 吗，内层未投影会怎样，最终列如何丢弃 | 1 |
| OVER 可不可以 WHERE；CASE/FILTER、外层 WHERE | 3 |
| RANGE 必须 ORDER BY 吗，ROWS 与 RANGE | 2 |
| 最简 MetricFlow Case11，revenue_all_time 定义与 period_agg | 11、15、17 |
| 完整 dbt 指标定义、entity、dimension、默认聚合时间、simple 参数九种聚合、五类 type | 5–9 |
| ratio 与 derived 能否替代、除零、浮点、依赖图、偏移 | 6、9 |
| Cumulative 的价值与 Simple 的时间粒度 | 10–11 |
| window、grain_to_date、period_agg，first 的实际含义 | 11 |
| 月粒度近7日、自然月、是否动态随查询粒度 | 11 |
| MTD 与滚动1月差异、3月31日减一月、闰年 | 12 |
| Time Spine 缺数日、空窗口、补全/填零 | 7、13 |
| 时间脊最 N 端？M:N 范围 JOIN、最终粒度 | 14 |
| 历史累计数据膨胀、限制和优化、COUNT DISTINCT/AVG/MAX/MIN | 16 |
| 业务时间窗口为什么未必用 SQL OVER | 4、13、15 |
| grain_to_date 的 WTD/MTD/QTD/YTD | 11–12 |
| Conversion 实体/时间匹配、事件归因、非可加维度和公共配置 | 6–7 |
| dbt 旧、新 YAML / 内部 Manifest、源码调用链 | 8–9、17 |

学习建议：先做窗口实验，再理解五种指标的输入与结果粒度，最后完成累计指标两个阶段的实验。全部概念掌握后，回到源码只跟踪一个例子（case11），不要直接从复杂的多指标执行计划开始。

### 参考资料与准确性说明

- 原始学习对话《查找项目中的 SQL 窗口函数》（仅作为知识点范围依据，不在仓库公开原聊天链接）。
- [dbt v1.12 YAML migration](https://docs.getdbt.com/docs/build/latest-metrics-spec)、[指标概览](https://docs.getdbt.com/docs/build/metrics-overview)、[语义模型](https://docs.getdbt.com/docs/build/semantic-models)、[维度](https://docs.getdbt.com/docs/build/dimensions)、[派生](https://docs.getdbt.com/docs/build/derived)、[累计](https://docs.getdbt.com/docs/build/cumulative)、[转化](https://docs.getdbt.com/docs/build/conversion)。
- [DuckDB 窗口函数](https://duckdb.org/docs/stable/sql/functions/window_functions)、[PostgreSQL 窗口函数语法](https://www.postgresql.org/docs/current/sql-expressions.html#SYNTAX-WINDOW-FUNCTIONS)、[StarRocks 窗口函数](https://docs.starrocks.io/docs/sql-reference/sql-functions/Window_function/)。
- [MetricFlow 固定提交的测试目录](https://github.com/823338779/metricflow/tree/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/custom_tests/rendered_query_1)、[固定版本 conftest.py](https://github.com/823338779/metricflow/blob/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/custom_tests/rendered_query_1/conftest.py)、[固定版本指标 YAML](https://github.com/823338779/metricflow/tree/1dcd81c4216b37eda1ea7d27d865baef2a8e2fa2/custom_tests/rendered_query_1/yaml/metrics)。

本文 SQL 为教学精简示例，日期区间语法采用 PostgreSQL 风格；除已有 SQLite 指南的实测外，不声称已经执行 case11、编译 dbt 或对 StarRocks 进行基准测试。示例数字及 HTML 模拟逻辑用于验证概念，实际生产结果以部署版本、Manifest、真实 SQL、数据库和完整的时间范围为准。
