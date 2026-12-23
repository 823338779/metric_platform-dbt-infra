# SQL 窗口函数学习

沿用电商订单的业务案例：先理解计算范围，再理解排序、窗口边界以及实际分析用途。
练习使用 Python 标准库内置的 SQLite 内存数据库，无需部署数据库或安装第三方包。
基础语法也适用于主流支持窗口函数的数据库；后续涉及特定方言时单独说明。

## 完整教程

从基础到实战，请直接阅读 [SQL 窗口函数学习指南](SQL窗口函数学习指南.md)。

## MetricFlow 项目实战

如果要结合 dbt / MetricFlow 源码与累计指标学习，阅读 [完整会话学习笔记](../metricflow_metrics/README.md)，并打开其中的三份交互式 HTML 实验。

## 学习路线

| 课次 | 主题 | 要解决的问题 |
| --- | --- | --- |
| 1 | GROUP BY 与 OVER / PARTITION BY | 为什么汇总时还可以保留订单明细？ |
| 2 | OVER 中的 ORDER BY 与 ROW_NUMBER / RANK / DENSE_RANK | 如何计算门店内排名？金额并列如何处理？ |
| 3 | ROWS / RANGE 与窗口边界 | 为什么默认窗口可能合并同排序值的行？ |
| 4 | SUM / AVG 的累计、滚动窗口 | 如何计算累计销售及最近三笔订单均值？ |
| 5 | LAG / LEAD | 如何获得上一笔或下一笔订单？ |
| 6 | FIRST_VALUE / LAST_VALUE | 为什么 LAST_VALUE 有时不是整个分区的最后一个值？ |
| 7 | 综合练习 | 门店 Top N、占比、环比及窗口函数的过滤方式 |

## 当前：第一课

在项目根目录执行：

```bash
python sqlStudy/window_functions/01_group_by_vs_window.py
```

也可以在 PyCharm 中直接运行该脚本。

核心对比：

```sql
-- 每个门店只保留一行
SELECT store, SUM(amount)
FROM orders
GROUP BY store;

-- 保留每笔订单，在每行增加对应门店的汇总金额
SELECT order_id, store, amount,
       SUM(amount) OVER (PARTITION BY store) AS store_total
FROM orders;
```

对于当前示例，GROUP BY 返回 2 行，窗口函数返回 5 行。
窗口函数在计算所在的查询层中为每一行计算一个值，不因为窗口计算本身合并这些行。
PARTITION BY 规定计算分区；它不是 GROUP BY，不负责合并行。

动手练习：把脚本中的 `OVER (PARTITION BY store)` 改成 `OVER ()`，
先预测每一行的 store_total，再执行验证（原断言将不再适用，请同时修改预期结果）。
下一课再加入窗口内排序，解释排名和并列。
