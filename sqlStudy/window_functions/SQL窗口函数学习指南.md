# SQL 窗口函数学习指南

从基础概念到数据仓库实际应用。本文使用一个小型电商订单数据集，逐步解释 SQL 对每一行计算了什么，而不只是罗列函数定义。

**学习目标**：看到 `OVER (...)`，能立即判断输入粒度、分区、排序、当前行的计算范围以及输出结果；能独立编写排名、累计、移动平均、环比、去重和会话划分 SQL。

**环境**：正文可执行 SQL 使用 SQLite 内存数据库验证（Python 标准库即可），不连接业务库。核心概念适用于其他支持窗口函数的 SQL 引擎；方言特有能力在第 12 章说明。

## 目录

1. [准备数据](#1-准备数据)
2. [窗口函数为什么存在](#2-窗口函数为什么存在)
3. [OVER 的三个组成部分](#3-over-的三个组成部分)
4. [排名和分布函数](#4-排名和分布函数)
5. [窗口边界 Frame：ROWS、RANGE、GROUPS](#5-窗口边界-framerowsrangegroups)
6. [累计值、移动统计与占比](#6-累计值移动统计与占比)
7. [前后行及首末值函数](#7-前后行及首末值函数)
8. [SQL 逻辑执行顺序和多层窗口](#8-sql-逻辑执行顺序和多层窗口)
9. [日期粒度与滚动时间](#9-日期粒度与滚动时间)
10. [实际业务案例](#10-实际业务案例)
11. [常见错误及性能](#11-常见错误及性能)
12. [数据库方言和扩展语法](#12-数据库方言和扩展语法)
13. [练习与参考答案](#13-练习与参考答案)
14. [函数速查表](#14-函数速查表)

## 1. 准备数据

假设每一行是一笔订单，而非订单中的单件商品。金额为整数元，日期为 ISO 格式字符串，day_no 是本例的日序号。不同门店独立经营；同门店同一天可以有多笔订单。

新建一个 SQLite 数据库，先执行一次如下初始化 SQL（正文表格均来自 SQLite 3.55.0 的实际执行）：

```sqlite
CREATE TABLE orders (
    order_id INTEGER PRIMARY KEY,
    store TEXT NOT NULL,
    day_no INTEGER NOT NULL,
    order_date TEXT NOT NULL,
    amount INTEGER NOT NULL
);
INSERT INTO orders VALUES
    (1, 'A', 1, '2024-01-01', 100),
    (2, 'A', 4, '2024-01-04', 150),
    (3, 'A', 4, '2024-01-04', 150),
    (4, 'B', 1, '2024-01-01', 80),
    (5, 'B', 3, '2024-01-03', 120);
```

```sql
SELECT * FROM orders ORDER BY order_id;
```

| order_id | store | day_no | order_date | amount |
| --- | --- | --- | --- | --- |
| 1 | A | 1 | 2024-01-01 | 100 |
| 2 | A | 4 | 2024-01-04 | 150 |
| 3 | A | 4 | 2024-01-04 | 150 |
| 4 | B | 1 | 2024-01-01 | 80 |
| 5 | B | 3 | 2024-01-03 | 120 |

教学数据有两个关键设计：A 门店金额有并列，且 2 日、3 日没有订单。这样能观察排名并列、相同日期、缺失自然日三个常见边界问题。

## 2. 窗口函数为什么存在

### 2.1 普通聚合改变行粒度

```sql
SELECT store, SUM(amount) AS store_total
FROM orders
GROUP BY store
ORDER BY store;
```

| store | store_total |
| --- | --- |
| A | 400 |
| B | 200 |

输入五条订单，输出两条门店汇总。此时不能再直接访问某笔订单金额（因为已经合并成组）。

### 2.2 窗口聚合保留当前查询层中的行

```sql
SELECT order_id, store, amount,
       SUM(amount) OVER (PARTITION BY store) AS store_total,
       SUM(amount) OVER () AS all_total
FROM orders
ORDER BY order_id;
```

| order_id | store | amount | store_total | all_total |
| --- | --- | --- | --- | --- |
| 1 | A | 100 | 400 | 600 |
| 2 | A | 150 | 400 | 600 |
| 3 | A | 150 | 400 | 600 |
| 4 | B | 80 | 200 | 600 |
| 5 | B | 120 | 200 | 600 |

例如订单 2：当前行金额 150；同门店 A 的所有金额相加 100+150+150=400；所有门店总金额=600。

- `SUM(amount)` 不加 OVER：普通聚合。
- `SUM(amount) OVER (...)`：窗口聚合，每条输入记录获得一个计算值。
- `OVER ()`：在这一查询层中，全体记录属于同一个分区；无排序也无显式边界时，本例计算整个分区。

注意：窗口函数本身不会合并行，但 FROM 中的 JOIN、WHERE、GROUP BY 或最终 DISTINCT 都可能改变行数。若输入是一行一门店，窗口函数自然也只能在门店粒度计算，不能自动恢复明细。

## 3. OVER 的三个组成部分

基本结构：

```text
function(arguments) OVER (
    PARTITION BY 分区表达式
    ORDER BY 排序表达式
    ROWS | RANGE | GROUPS BETWEEN 起点 AND 终点
)
```

其中三部分的职责不同：

| 概念 | 回答的问题 | 示例 |
| --- | --- | --- |
| Partition（分区） | 当前行与哪些行一起分析？ | 同一门店 |
| Order（排序） | 分区内的计算顺序是什么？ | 按日期、订单 ID |
| Frame（窗口帧） | 此次计算实际取分区内哪几行？ | 当前行和之前两行 |

可以把 A 门店想象成下图（按 day_no、order_id 排序），当前行是订单 2：

```text
A 分区： [1:100] [2:150] [3:150]
                  ↑ 当前行
从开头累计： [1:100] [2:150]       = 250
整分区求和： [1:100] [2:150] [3:150] = 400

B 分区： [4:80] [5:120]（不参与 A 的计算）
```

窗口函数不一定使用 Frame：排名函数和 LAG/LEAD 主要依赖分区和排序；SUM、AVG、FIRST_VALUE、LAST_VALUE 等则需要特别关注 Frame。

### 3.1 窗口排序与最终排序不是一回事

```sql
SELECT order_id, store, amount,
       ROW_NUMBER() OVER (
           PARTITION BY store ORDER BY amount DESC, order_id
       ) AS rn
FROM orders
ORDER BY order_id;
```

| order_id | store | amount | rn |
| --- | --- | --- | --- |
| 1 | A | 100 | 3 |
| 2 | A | 150 | 1 |
| 3 | A | 150 | 2 |
| 4 | B | 80 | 2 |
| 5 | B | 120 | 1 |

窗口内按金额降序编号，最外层却按照 order_id 升序显示。ORDER BY 在 OVER 内部不会保证最终结果按该顺序返回。

如果排序键不唯一，ROW_NUMBER、ROWS 帧、LAG/LEAD 等涉及具体行位置的计算可能在并列记录之间不确定。通常加入业务上稳定、唯一的次级排序键，例如 order_id。注意：RANK 的并列是业务含义，不要为了稳定结果把唯一键误加到 RANK 的排序中（那会破坏并列）。

## 4. 排名和分布函数

### 4.1 ROW_NUMBER、RANK、DENSE_RANK

```sql
SELECT order_id, store, amount,
       ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC, order_id) AS rn,
       RANK() OVER (PARTITION BY store ORDER BY amount DESC) AS rnk,
       DENSE_RANK() OVER (PARTITION BY store ORDER BY amount DESC) AS dense_rnk
FROM orders
ORDER BY store, amount DESC, order_id;
```

| order_id | store | amount | rn | rnk | dense_rnk |
| --- | --- | --- | --- | --- | --- |
| 2 | A | 150 | 1 | 1 | 1 |
| 3 | A | 150 | 2 | 1 | 1 |
| 1 | A | 100 | 3 | 3 | 2 |
| 5 | B | 120 | 1 | 1 | 1 |
| 4 | B | 80 | 2 | 2 | 2 |

对门店 A 而言，按金额降序得到 [150,150,100]。

- ROW_NUMBER：1、2、3。给每一行不同的号码。
- RANK：1、1、3。同分并列，下一名跳过被并列占用的名次。
- DENSE_RANK：1、1、2。同分并列，下一等级不跳号。

业务选择：

| 需求 | 函数 |
| --- | --- |
| 每组最多 N 条，且需要确定选哪一条 | ROW_NUMBER |
| 比赛名次，保留第 N 名所有并列 | RANK |
| 取前 N 个不同金额等级及其全部订单 | DENSE_RANK |

### 4.2 NTILE、PERCENT_RANK、CUME_DIST

```sql
SELECT order_id, store, amount,
       NTILE(2) OVER (PARTITION BY store ORDER BY amount, order_id) AS bucket,
       ROUND(PERCENT_RANK() OVER (PARTITION BY store ORDER BY amount), 3) AS pct_rank,
       ROUND(CUME_DIST() OVER (PARTITION BY store ORDER BY amount), 3) AS cume
FROM orders
ORDER BY store, amount, order_id;
```

| order_id | store | amount | bucket | pct_rank | cume |
| --- | --- | --- | --- | --- | --- |
| 1 | A | 100 | 1 | 0.0 | 0.333 |
| 2 | A | 150 | 1 | 0.5 | 1.0 |
| 3 | A | 150 | 2 | 0.5 | 1.0 |
| 4 | B | 80 | 1 | 0.0 | 0.5 |
| 5 | B | 120 | 2 | 1.0 | 1.0 |

- NTILE(2)：把排好序的行尽量平均分成两桶，余数优先分给前面的桶。三行得到 2+1。相同金额可能被分到不同桶；它不是按不同金额值自动划分。
- PERCENT_RANK：按 `(RANK - 1) / (分区行数 - 1)` 计算相对名次；单行分区按 0 处理。
- CUME_DIST：在升序情况下，是不大于当前排序值的行数除以分区行数。并列行有相同结果。
- 它们都不是 PERCENTILE_CONT：后者回答的是给定百分位对应的值，且支持程度取决于数据库版本。

## 5. 窗口边界 Frame：ROWS、RANGE、GROUPS

### 5.1 边界语法

| 边界 | 意思 |
| --- | --- |
| UNBOUNDED PRECEDING | 分区起点 |
| n PRECEDING | 当前行（或当前排序值/同值组）向前 n 个单位 |
| CURRENT ROW | 当前位置；RANGE/GROUPS 下涉及同值行 |
| n FOLLOWING | 向后 n 个单位 |
| UNBOUNDED FOLLOWING | 分区终点 |

起点和终点都在分区内，不会跑到隔壁门店去。具体单位取决于 Frame 类型。

| Frame | 计算单位 |
| --- | --- |
| ROWS | 排好序的行数 |
| RANGE | 排序键的值域；相同排序键通常作为 peers（同值行）一起处理 |
| GROUPS | 具有相同排序键的行组成的组，按组计数 |

### 5.2 最容易出错：加了 ORDER BY 却没有指定 Frame

```sql
SELECT order_id, day_no, amount,
       SUM(amount) OVER (ORDER BY day_no) AS default_sum,
       SUM(amount) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS rows_sum,
       SUM(amount) OVER (
           ORDER BY day_no
           RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS range_sum
FROM orders
WHERE store = 'A'
ORDER BY day_no, order_id;
```

| order_id | day_no | amount | default_sum | rows_sum | range_sum |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 100 | 100 | 100 | 100 |
| 2 | 4 | 150 | 400 | 250 | 400 |
| 3 | 4 | 150 | 400 | 400 | 400 |

窗口内 ORDER BY day_no 存在两个 day_no=4 的同值行。SQLite 中，省略显式边界时使用从开头到当前排序值（含同值行）的 RANGE 帧。本例 day_no=4 的两个窗口都包括金额 100、150、150，所以两行直接得到 400。

ROWS 则逐行移动，订单 2 只包括订单 1 和 2 得到 250，订单 3 才得到 400（这里通过 order_id 确定同日订单顺序）。

**不要把默认 RANGE 的结果误认为逐行累计。** 对确实需要每笔订单依次累计的业务，写明 ROWS 和稳定的排序键。

### 5.3 根据行、值域、同值组移动

下例仅用 A 三行，便于手算。ROWS 取当前行和上一行；RANGE 取当前 day_no 与之前两天范围；GROUPS 取当前日期组和前一个存在记录的日期组。

```sql
SELECT order_id, day_no, amount,
       SUM(amount) OVER (
           ORDER BY day_no, order_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS last_two_rows,
       SUM(amount) OVER (
           ORDER BY day_no RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS last_three_days,
       SUM(amount) OVER (
           ORDER BY day_no GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS last_two_groups
FROM orders WHERE store = 'A'
ORDER BY day_no, order_id;
```

| order_id | day_no | amount | last_two_rows | last_three_days | last_two_groups |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 100 | 100 | 100 | 100 |
| 2 | 4 | 150 | 250 | 300 | 400 |
| 3 | 4 | 150 | 300 | 300 | 400 |

订单 3 是 day_no=4 的第二行：

- ROWS：订单 2、3，共 300。
- RANGE：day_no 在 [2,4]，包括两笔 day_no=4 的订单，共 300；day_no=1 不在值域中。
- GROUPS：上一日期组是 day_no=1，当前日期组是 day_no=4，共 400。不会生成缺失日期。

RANGE 数值偏移与 GROUPS 为 SQLite 示例，其他数据库对边界和支持函数的限制可能不同。

### 5.4 全分区、截至当前行、当前及之后

```sql
SELECT order_id, amount,
       SUM(amount) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
       ) AS whole,
       SUM(amount) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running,
       SUM(amount) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
       ) AS remaining
FROM orders WHERE store = 'A'
ORDER BY day_no, order_id;
```

| order_id | amount | whole | running | remaining |
| --- | --- | --- | --- | --- |
| 1 | 100 | 400 | 100 | 400 |
| 2 | 150 | 400 | 250 | 300 |
| 3 | 150 | 400 | 400 | 150 |

整分区总额恒定；累计从左向右变大（本例金额均非负）；剩余从全额逐渐减小，直到只剩最后一行。

## 6. 累计值、移动统计与占比

### 6.1 累计金额、最近两笔平均、截至当前最高金额

```sql
SELECT order_id, store, amount,
       SUM(amount) OVER (
           PARTITION BY store ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_total,
       AVG(amount) OVER (
           PARTITION BY store ORDER BY day_no, order_id
           ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
       ) AS avg_last_two,
       MAX(amount) OVER (
           PARTITION BY store ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_max
FROM orders
ORDER BY store, day_no, order_id;
```

| order_id | store | amount | running_total | avg_last_two | running_max |
| --- | --- | --- | --- | --- | --- |
| 1 | A | 100 | 100 | 100.0 | 100 |
| 2 | A | 150 | 250 | 125.0 | 150 |
| 3 | A | 150 | 400 | 150.0 | 150 |
| 4 | B | 80 | 80 | 80.0 | 80 |
| 5 | B | 120 | 200 | 100.0 | 120 |

第一条订单没有上一条，移动平均以实际存在的一条记录为分母，不会补零。跨门店时重新开始。如果希望仅在窗口完整时才计算，可以用同一 Frame 的 COUNT(*) 检查行数。

### 6.2 当前订单金额占门店比例

```sql
SELECT order_id, store, amount,
       ROUND(100.0 * amount /
           NULLIF(SUM(amount) OVER (PARTITION BY store), 0), 2) AS pct_in_store
FROM orders
ORDER BY store, order_id;
```

| order_id | store | amount | pct_in_store |
| --- | --- | --- | --- |
| 1 | A | 100 | 25.0 |
| 2 | A | 150 | 37.5 |
| 3 | A | 150 | 37.5 |
| 4 | B | 80 | 40.0 |
| 5 | B | 120 | 60.0 |

乘 100.0 使本例使用小数计算，NULLIF 防止分母为零。先确认比例分母的范围，再决定 PARTITION BY；比如占全平台比例，应使用 OVER()。四舍五入后的各行比例之和可能略偏离 100%。

### 6.3 条件累计：只计入金额达到 150 元的订单

```sql
SELECT order_id, store, amount,
       SUM(CASE WHEN amount >= 150 THEN 1 ELSE 0 END)
           OVER (PARTITION BY store) AS large_order_count,
       SUM(CASE WHEN amount >= 150 THEN amount ELSE 0 END)
           OVER (PARTITION BY store) AS large_order_total
FROM orders ORDER BY store, order_id;
```

| order_id | store | amount | large_order_count | large_order_total |
| --- | --- | --- | --- | --- |
| 1 | A | 100 | 2 | 300 |
| 2 | A | 150 | 2 | 300 |
| 3 | A | 150 | 2 | 300 |
| 4 | B | 80 | 0 | 0 |
| 5 | B | 120 | 0 | 0 |

仍然保留所有订单。条件只影响计算内容，不是 WHERE 那样删除行。

NULL 注意事项：COUNT(*) 统计行数，COUNT(amount) 只统计非空金额；SUM/AVG 通常忽略 NULL，所有值均为 NULL 或空帧时 SUM/AVG 返回 NULL，COUNT 返回 0。不能直接把缺失业务值当作 0，需先确认业务语义。

## 7. 前后行及首末值函数

### 7.1 LAG 和 LEAD：取前一笔、后一笔

```sql
SELECT order_id, store, amount,
       LAG(amount) OVER (PARTITION BY store ORDER BY day_no, order_id) AS prev_amount,
       LEAD(amount) OVER (PARTITION BY store ORDER BY day_no, order_id) AS next_amount,
       amount - LAG(amount) OVER (
           PARTITION BY store ORDER BY day_no, order_id
       ) AS diff
FROM orders
ORDER BY store, day_no, order_id;
```

| order_id | store | amount | prev_amount | next_amount | diff |
| --- | --- | --- | --- | --- | --- |
| 1 | A | 100 | NULL | 150 | NULL |
| 2 | A | 150 | 100 | 150 | 50 |
| 3 | A | 150 | 150 | NULL | 0 |
| 4 | B | 80 | NULL | 120 | NULL |
| 5 | B | 120 | 80 | NULL | 40 |

`LAG(expr, offset, default)` 和 `LEAD(expr, offset, default)` 可指定偏移与越界默认值。
通常 offset=1，默认值为 NULL。LAG/LEAD 寻找的是排序后的行位置，不是上一自然日；目标行存在但值为 NULL 时，不能指望越界默认值自动替换它。SQLite 中它们不受窗口 Frame 的限制（仍受分区及排序约束）。

### 7.2 FIRST_VALUE、LAST_VALUE、NTH_VALUE

```sql
SELECT order_id, amount,
       FIRST_VALUE(amount) OVER (ORDER BY day_no, order_id) AS first_so_far,
       LAST_VALUE(amount) OVER (ORDER BY day_no, order_id) AS last_default,
       LAST_VALUE(amount) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
       ) AS last_whole,
       NTH_VALUE(amount, 2) OVER (
           ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
       ) AS second_whole
FROM orders WHERE store = 'A'
ORDER BY day_no, order_id;
```

| order_id | amount | first_so_far | last_default | last_whole | second_whole |
| --- | --- | --- | --- | --- | --- |
| 1 | 100 | 100 | 100 | 150 | 150 |
| 2 | 150 | 100 | 150 | 150 | 150 |
| 3 | 150 | 100 | 150 | 150 | 150 |

`FIRST_VALUE`、`LAST_VALUE`、`NTH_VALUE` 针对当前窗口帧取值，而不是无条件取整个分区。由于默认 Frame 截至当前行（本例排序键唯一），LAST_VALUE 默认结果等于当前行值；如果业务需要全分区最后一笔，就显式写出 UNBOUNDED FOLLOWING。NTH_VALUE 的位置从 1 起算，在帧内不够 n 条时返回 NULL。

## 8. SQL 逻辑执行顺序和多层窗口

理解 SQL 的逻辑处理顺序（简化）：

```text
FROM/JOIN → WHERE → GROUP BY/普通聚合 → HAVING
          → 窗口计算与 SELECT 输出 → DISTINCT → ORDER BY → LIMIT
```

这是理解语义的顺序，而不是数据库物理执行计划的承诺。查询优化器可以在不改变语义的前提下改变实际执行方式。

### 8.1 窗口函数不能直接放进同一层 WHERE

下面是错误写法（SQLite）：

```text
SELECT *, ROW_NUMBER() OVER (PARTITION BY store ORDER BY amount DESC) AS rn
FROM orders
WHERE rn <= 1;
```

WHERE 先于窗口计算。正确写法是使用 CTE 或子查询，让外层 WHERE 过滤已经计算好的排名。

```sql
WITH ranked AS (
    SELECT order_id, store, amount,
           ROW_NUMBER() OVER (
               PARTITION BY store ORDER BY amount DESC, order_id
           ) AS rn
    FROM orders
)
SELECT * FROM ranked WHERE rn <= 1 ORDER BY store;
```

| order_id | store | amount | rn |
| --- | --- | --- | --- |
| 2 | A | 150 | 1 |
| 5 | B | 120 | 1 |

某些数据库还支持 QUALIFY，作用于窗口计算后的结果，具体见第 12 章。

### 8.2 先 WHERE 再做窗口：分母也会变化

```sql
SELECT order_id, store, amount,
       SUM(amount) OVER (PARTITION BY store) AS total_after_filter
FROM orders WHERE amount >= 120
ORDER BY store, order_id;
```

| order_id | store | amount | total_after_filter |
| --- | --- | --- | --- |
| 2 | A | 150 | 300 |
| 3 | A | 150 | 300 |
| 5 | B | 120 | 120 |

A 分区的第一笔 100 元已被过滤，所以总额只有 300。若需求是展示大额订单占其门店**全量**金额的比例，应先在内层计算全量总额，再由外层 WHERE 筛选大额订单。

```sql
WITH totals AS (
    SELECT order_id, store, amount,
           SUM(amount) OVER (PARTITION BY store) AS all_store_total
    FROM orders
)
SELECT * FROM totals WHERE amount >= 120 ORDER BY store, order_id;
```

| order_id | store | amount | all_store_total |
| --- | --- | --- | --- |
| 2 | A | 150 | 400 |
| 3 | A | 150 | 400 |
| 5 | B | 120 | 200 |

### 8.3 先 GROUP BY 后窗口：以汇总行作为输入

```sql
SELECT store, SUM(amount) AS store_total,
       SUM(SUM(amount)) OVER () AS all_store_total,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS store_rank
FROM orders GROUP BY store
ORDER BY store;
```

| store | store_total | all_store_total | store_rank |
| --- | --- | --- | --- |
| A | 400 | 600 | 1 |
| B | 200 | 600 | 2 |

内层 SUM 是普通聚合，将五行压缩为两行；外层带 OVER 的 SUM 对这两条门店汇总再求和。因此结果仍为两行，不会变回五行。这种写法常用于在指标聚合后计算排名及比重。

如果需要对某个窗口结果再进行窗口计算，使用多个查询层。例如先 LAG 得到是否新会话，再对新会话标志累计 SUM（见第 10 章）；不要直接嵌套两个窗口函数。

## 9. 日期粒度与滚动时间

### 9.1 最近三行不是最近三天

原始数据中 A 门店只有 1 日和 4 日有记录，4 日有两笔。因此按订单明细的 ROWS BETWEEN 2 PRECEDING AND CURRENT ROW 是最近三笔订单，可能跨越多天。

先按天汇总，再按日序号做 RANGE：

```sql
WITH daily AS (
    SELECT store, day_no, SUM(amount) AS daily_amount
    FROM orders GROUP BY store, day_no
)
SELECT store, day_no, daily_amount,
       SUM(daily_amount) OVER (
           PARTITION BY store ORDER BY day_no
           ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS last_three_observed_rows,
       SUM(daily_amount) OVER (
           PARTITION BY store ORDER BY day_no
           RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS last_three_calendar_days
FROM daily
ORDER BY store, day_no;
```

| store | day_no | daily_amount | last_three_observed_rows | last_three_calendar_days |
| --- | --- | --- | --- | --- |
| A | 1 | 100 | 100 | 100 |
| A | 4 | 300 | 400 | 300 |
| B | 1 | 80 | 80 | 80 |
| B | 3 | 120 | 200 | 200 |

A 的第 4 日：ROWS 包含 1 日的 100 和 4 日的 300，得到 400；RANGE 只取 [2,4] 日，得到 300。RANGE 不会自动生成空白日期行。

### 9.2 日历补齐后才能严格按自然日滚动

如果需要每一天都有报表值，并且业务确认无订单等于零，可以用日期脊柱补全。

```sql
WITH calendar(day_no) AS (VALUES (1), (2), (3), (4)),
daily AS (
    SELECT day_no, SUM(amount) AS daily_amount
    FROM orders WHERE store = 'A' GROUP BY day_no
),
filled AS (
    SELECT c.day_no, COALESCE(d.daily_amount, 0) AS daily_amount
    FROM calendar c LEFT JOIN daily d ON c.day_no = d.day_no
)
SELECT day_no, daily_amount,
       SUM(daily_amount) OVER (
           ORDER BY day_no ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       ) AS rolling_3d,
       LAG(daily_amount) OVER (ORDER BY day_no) AS yesterday
FROM filled ORDER BY day_no;
```

| day_no | daily_amount | rolling_3d | yesterday |
| --- | --- | --- | --- |
| 1 | 100 | 100 | NULL |
| 2 | 0 | 100 | 100 |
| 3 | 0 | 100 | 0 |
| 4 | 300 | 300 | 0 |

这里每天恰好一行，所以 ROWS 三行才等价于三个自然日。在真实数仓中通常用日期维表生成日期；如果无记录代表尚未入仓或不完整，就不应直接补零。查询开始日期之前如需完整滚动窗口，还应纳入足够的历史数据，在计算后再过滤展示范围。

## 10. 实际业务案例

### 10.1 每个门店前两名，是否保留并列？

```sql
WITH ranked AS (
    SELECT order_id, store, amount,
           DENSE_RANK() OVER (PARTITION BY store ORDER BY amount DESC) AS price_level
    FROM orders
)
SELECT * FROM ranked WHERE price_level <= 2
ORDER BY store, price_level, order_id;
```

| order_id | store | amount | price_level |
| --- | --- | --- | --- |
| 2 | A | 150 | 1 |
| 3 | A | 150 | 1 |
| 1 | A | 100 | 2 |
| 5 | B | 120 | 1 |
| 4 | B | 80 | 2 |

这里 A 有三行，因为两个金额等级共包含三条订单。如果产品要求每组最多两条，应该使用 ROW_NUMBER 和唯一的排序键。如果要求名次不超过 2 且包含并列，则用 RANK。

### 10.2 取每个业务主键的最新版本（典型数仓去重）

下面是独立的模拟事件表。一个订单可以有多个状态版本，业务要求保留最后版本。

```sql
WITH history(order_id, version, status, event_id) AS (
    VALUES (1, 1, 'CREATED', 11),
           (1, 2, 'COMPLETED', 12),
           (2, 1, 'CREATED', 21),
           (2, 2, 'REFUNDED', 22)
),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY order_id ORDER BY version DESC, event_id DESC
    ) AS rn
    FROM history
)
SELECT order_id, version, status FROM ranked WHERE rn = 1 ORDER BY order_id;
```

| order_id | version | status |
| --- | --- | --- |
| 1 | 2 | COMPLETED |
| 2 | 2 | REFUNDED |

不要用 MAX(status) 选最新状态，它只是按字符串规则取最大值；也不能随意用 MAX(event_time) 后直接选择非聚合列。先找到最新整行再读取其属性。version/event_id 必须有经过确认的业务排序规则，若同一主键存在不合理重复版本，应该另做数据质量校验。

### 10.3 环比：先对齐业务时间粒度再计算

```sql
WITH daily AS (
    SELECT store, day_no, SUM(amount) AS sales
    FROM orders GROUP BY store, day_no
),
previous AS (
    SELECT *, LAG(sales) OVER (
        PARTITION BY store ORDER BY day_no
    ) AS previous_observed_sales
    FROM daily
)
SELECT store, day_no, sales, previous_observed_sales,
       ROUND(100.0 * (sales - previous_observed_sales) /
           NULLIF(previous_observed_sales, 0), 2) AS observed_growth_pct
FROM previous ORDER BY store, day_no;
```

| store | day_no | sales | previous_observed_sales | observed_growth_pct |
| --- | --- | --- | --- | --- |
| A | 1 | 100 | NULL | NULL |
| A | 4 | 300 | 100 | 200.0 |
| B | 1 | 80 | NULL | NULL |
| B | 3 | 120 | 80 | 50.0 |

A 第 4 日对比的是上一条**有交易的日期**第 1 日，不是第 3 日。严格日环比需先按门店和完整日期对齐，使用第 9.2 节补齐方案并明确零分母、缺数和首日语义。月环比同理：先按月汇总再 LAG，缺月也要检查。

### 10.4 会话划分 / 连续行为分段

假设用户的行为事件时间用分钟表示，连续两次事件相差大于 30 分钟即开启新会话。这里不使用真实业务数据。

```sql
WITH events(user_id, event_id, minute_no) AS (
    VALUES (1, 1, 0), (1, 2, 10), (1, 3, 45), (1, 4, 50),
           (2, 5, 5), (2, 6, 40)
),
gaps AS (
    SELECT *, LAG(minute_no) OVER (
        PARTITION BY user_id ORDER BY minute_no, event_id
    ) AS previous_minute
    FROM events
),
marked AS (
    SELECT *, CASE WHEN previous_minute IS NULL
                        OR minute_no - previous_minute > 30
                   THEN 1 ELSE 0 END AS new_session
    FROM gaps
)
SELECT user_id, event_id, minute_no, previous_minute, new_session,
       SUM(new_session) OVER (
           PARTITION BY user_id ORDER BY minute_no, event_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS session_no
FROM marked ORDER BY user_id, minute_no, event_id;
```

| user_id | event_id | minute_no | previous_minute | new_session | session_no |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 0 | NULL | 1 | 1 |
| 1 | 2 | 10 | 0 | 0 | 1 |
| 1 | 3 | 45 | 10 | 1 | 2 |
| 1 | 4 | 50 | 45 | 0 | 2 |
| 2 | 5 | 5 | NULL | 1 | 1 |
| 2 | 6 | 40 | 5 | 1 | 2 |

这是常见的 gaps-and-islands（间隔与岛屿）思路：先与上一行比较得到分段边界，再对标记累计，累计值就是段号。后续可 GROUP BY user_id, session_no 统计各会话持续时间和事件数。

## 11. 常见错误及性能

### 11.1 正确性排查清单

| 错误 | 检查 |
| --- | --- |
| 没有 PARTITION BY | 是否无意中把所有门店放入同一分区？ |
| ORDER BY 不唯一 | ROW_NUMBER、LAG、ROWS 的位置是否可复现？ |
| 给 RANK 加唯一 ID | 是否把本该并列的金额拆成不同名次？ |
| 省略窗口帧 | 是否把默认 RANGE 当成逐行累计？ |
| LAST_VALUE 默认帧 | 是否只得到了当前行，而非真正最后一行？ |
| WHERE 先过滤 | 排名、分母、前一行是否已经被过滤改变？ |
| 明细 JOIN 扇出 | JOIN 是否重复了一笔订单？窗口不会自动纠正重复。 |
| ROWS 代替自然日 | 每天是否恰好一行，缺日是否正确补全？ |
| 没有最外层排序 | SQL 输出是否错误地依赖窗口排序？ |
| 使用 NULL 默认值 | 是否把未知数据、越界、真正的 0 混为一谈？ |
| 窗口结果再次求和 | 是否把重复展示的门店总额当作可加指标？ |

比如 A 的 store_total 在三条明细都显示 400，直接 SUM(store_total) 得到 1200，它不是门店销售额。窗口结果不能因为看起来像金额就再次任意求和。应保留正确粒度，或先按门店只取一次。

### 11.2 执行原理（从逻辑理解到物理计划）

一般可以从下面的过程理解窗口执行：

```text
上游输入（扫描、Join、过滤或聚合）
      ↓
按 PARTITION BY 组织数据
      ↓
按 ORDER BY 对分区排序（需要时）
      ↓
Window/Analytic 算子：随行推进计算对应帧
      ↓
输出行 + 新计算列
```

真实执行不一定完全采用这个实现：不同引擎可能利用原有排序、哈希分区、增量维护或缓冲；分布式数据库可能发生数据交换（shuffle）。单一巨大分区、数据倾斜、超宽行、全分区 FOLLOWING 等都可能导致额外内存与排序开销。

优化原则：

- 在不改变计算语义的前提下，先过滤无关行和投影无关列；若过滤会改变排名或分母，则必须在计算之后处理。
- 先聚合到真正需要分析的粒度，例如日级移动统计通常不必在每笔订单上运行。
- 尽量采用一致的分区与排序定义，优化器有时能复用排序；不能仅凭 SQL 写法保证复用，使用 EXPLAIN 或实际 Profile 核实。
- 排名 Top N 可能被某些引擎优化，仍需确认实际执行计划。不要因有 LIMIT 就认为窗口只处理最终展示的几行。
- 查看各个分区的大小、倾斜、排序与内存使用；有针对性地测试。不能为减少排序而丢掉正确性要求。

## 12. 数据库方言和扩展语法

以下是可选扩展，不是所有数据库支持的统一语法。先掌握前面的通用写法。

### 12.1 SQLite：命名窗口 WINDOW

```sql
SELECT order_id, store, amount,
       SUM(amount) OVER running AS running_sum,
       AVG(amount) OVER running AS running_avg
FROM orders
WINDOW running AS (
    PARTITION BY store ORDER BY day_no, order_id
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
)
ORDER BY store, day_no, order_id;
```

| order_id | store | amount | running_sum | running_avg |
| --- | --- | --- | --- | --- |
| 1 | A | 100 | 100 | 100.0 |
| 2 | A | 150 | 250 | 125.0 |
| 3 | A | 150 | 400 | 133.33333333333334 |
| 4 | B | 80 | 80 | 80.0 |
| 5 | B | 120 | 200 | 100.0 |

相同定义可以通过命名窗口复用，减少重复 SQL。这不意味着物理执行一定只排序一次。

### 12.2 SQLite：FILTER 与 EXCLUDE

```sql
SELECT order_id, store, amount,
       SUM(amount) FILTER (WHERE amount >= 150)
           OVER (PARTITION BY store) AS large_only,
       SUM(amount) OVER (
           PARTITION BY store ORDER BY order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
           EXCLUDE CURRENT ROW
       ) AS other_orders_total
FROM orders ORDER BY order_id;
```

| order_id | store | amount | large_only | other_orders_total |
| --- | --- | --- | --- | --- |
| 1 | A | 100 | 300 | 300 |
| 2 | A | 150 | 300 | 250 |
| 3 | A | 150 | 300 | 250 |
| 4 | B | 80 | NULL | 120 |
| 5 | B | 120 | NULL | 80 |

FILTER 仅适用于聚合窗口函数的此类用法；它排除不满足条件的输入，但保留对应的输出行。EXCLUDE CURRENT ROW 从已有窗口帧排除当前行。例如订单 1 的其余订单合计为 300。SQLite 支持另外的 EXCLUDE GROUP / TIES / NO OTHERS，用于更精细控制同排序值的行。

### 12.3 迁移到 StarRocks

StarRocks 有丰富的分析/窗口函数，但支持范围与版本有关。实战优先选择通用的 PARTITION BY、ORDER BY、明确 ROWS 边界、CTE 等写法。

按当前官方文档，StarRocks 的 QUALIFY 可用于 ROW_NUMBER、RANK、DENSE_RANK，以下是方言示例（未在 StarRocks 实例执行）：

```text
SELECT order_id, store, amount
FROM orders
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY store ORDER BY amount DESC, order_id
) <= 1;
```

- RANGE 的数值或日期偏移、COUNT(DISTINCT) OVER、GROUPS、EXCLUDE、IGNORE NULLS 等不能从 SQLite 的支持情况推断 StarRocks 的支持。检查实际版本与具体函数的语法限制。
- SQLite 不允许 DISTINCT 作为窗口聚合参数；普通 COUNT(DISTINCT) 与窗口 COUNT(DISTINCT) 是不同能力。需要跨引擎兼容时，根据业务粒度先进行正确的去重再聚合，不要简单替换成普通 COUNT。
- 时间类型、日期加减、整数除法、小数精度和 NULL 排序规则都可能有方言差异；特别是环比与金融计算，应显式转换到精确的数值类型。
- 官方文档：[SQLite Window Functions](https://www.sqlite.org/windowfunctions.html)、[StarRocks Window Functions](https://docs.starrocks.io/docs/sql-reference/sql-functions/Window_function/)。

## 13. 练习与参考答案

先手推结果，再运行 SQL（答案在下方）。以下练习均使用 orders 表。

1. 为每笔订单附加全平台订单数及销售金额。
2. 每门店取金额最高的一条订单；并列时选择最小 order_id。
3. 按门店计算累计订单数和累计销售额；同日按 order_id 排序。
4. 查询每笔订单相对所属门店平均订单金额的差值。
5. 取 A 门店上一笔订单的金额，第一笔无上一条时返回 0。
6. 每店聚合出总额，然后计算门店销售额占全部门店销售额的百分比。

### 答案 1

```sql
SELECT order_id, amount, COUNT(*) OVER () AS cnt, SUM(amount) OVER () AS total
FROM orders ORDER BY order_id;
```

| order_id | amount | cnt | total |
| --- | --- | --- | --- |
| 1 | 100 | 5 | 600 |
| 2 | 150 | 5 | 600 |
| 3 | 150 | 5 | 600 |
| 4 | 80 | 5 | 600 |
| 5 | 120 | 5 | 600 |

### 答案 2

```sql
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY store ORDER BY amount DESC, order_id
    ) AS rn
    FROM orders
)
SELECT order_id, store, amount FROM ranked WHERE rn=1 ORDER BY store;
```

| order_id | store | amount |
| --- | --- | --- |
| 2 | A | 150 |
| 5 | B | 120 |

### 答案 3

```sql
SELECT order_id, store,
       COUNT(*) OVER (
           PARTITION BY store ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS cnt,
       SUM(amount) OVER (
           PARTITION BY store ORDER BY day_no, order_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS total
FROM orders ORDER BY store, day_no, order_id;
```

| order_id | store | cnt | total |
| --- | --- | --- | --- |
| 1 | A | 1 | 100 |
| 2 | A | 2 | 250 |
| 3 | A | 3 | 400 |
| 4 | B | 1 | 80 |
| 5 | B | 2 | 200 |

### 答案 4

```sql
SELECT order_id, store, amount,
       ROUND(amount - AVG(amount) OVER (PARTITION BY store), 2) AS diff
FROM orders ORDER BY order_id;
```

| order_id | store | amount | diff |
| --- | --- | --- | --- |
| 1 | A | 100 | -33.33 |
| 2 | A | 150 | 16.67 |
| 3 | A | 150 | 16.67 |
| 4 | B | 80 | -20.0 |
| 5 | B | 120 | 20.0 |

### 答案 5

```sql
SELECT order_id, amount, LAG(amount, 1, 0) OVER (
    ORDER BY day_no, order_id
) AS prev_amount
FROM orders WHERE store = 'A'
ORDER BY day_no, order_id;
```

| order_id | amount | prev_amount |
| --- | --- | --- |
| 1 | 100 | 0 |
| 2 | 150 | 100 |
| 3 | 150 | 150 |

这里按明确需求在越界时返回 0，不表示上一笔订单真的存在且金额为 0。

### 答案 6

```sql
SELECT store, SUM(amount) AS total,
       ROUND(100.0 * SUM(amount) / NULLIF(SUM(SUM(amount)) OVER (), 0), 2) AS pct
FROM orders GROUP BY store ORDER BY store;
```

| store | total | pct |
| --- | --- | --- |
| A | 400 | 66.67 |
| B | 200 | 33.33 |

## 14. 函数速查表

| 类别 | 常用函数 | 是否重点考虑 Frame |
| --- | --- | --- |
| 窗口聚合 | SUM、AVG、COUNT、MIN、MAX | 是 |
| 排名 | ROW_NUMBER、RANK、DENSE_RANK | 通常否，主要看分区与排序 |
| 分桶、分布 | NTILE、PERCENT_RANK、CUME_DIST | 通常否，主要看分区与排序 |
| 前后行定位 | LAG、LEAD | SQLite 忽略 Frame，主要看位置 |
| 帧内取值 | FIRST_VALUE、LAST_VALUE、NTH_VALUE | 是 |

**写窗口 SQL 的固定思路**：

1. 先确认数据粒度（一笔订单、一件商品、一店一天，还是已经汇总的指标）。
2. 确定当前行属于哪个业务分区。
3. 明确窗口内排序及并列处理规则。
4. 决定需要整分区、历史累计、固定行数或固定时间范围。
5. 决定过滤发生在窗口前还是窗口后。
6. 用几条能手算的数据验证结果，再检查实际 SQL 和执行计划。

最重要的区别始终是：**PARTITION 是计算范围的外边界；ORDER 决定分区内的顺序；FRAME 决定当前行计算使用的子范围。** 它们与结果展示顺序和数据库物理执行方式是不同概念。
