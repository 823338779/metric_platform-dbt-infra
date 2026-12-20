# Spark、Ray Data 与大模型训练梯度下降技术笔记

本文整理了关于 **Spark 批处理/微批流、Flink 对比、Spark 与 Ray Data 协作架构**，以及 **大模型训练中的损失函数、反向传播与梯度下降** 的核心技术细节。

---

## 一、大数据引擎与 AI 数据管道：Spark、Flink 与 Ray Data

### 1. Spark 是单机还是分布式？批处理 vs 微批流
- **Spark 是分布式计算引擎**：它将数据切分为多个分区（Partition），分发到集群的多个节点上并行计算，并非单机串行执行。
- **传统批处理（Batch）**：读取静态全量数据集，按 Stage 流水线并行计算，全部完成后一次性输出结果并退出任务。
- **微批流处理（Structured Streaming / Micro-batch）**：将持续不断到达的数据流按极短时间窗口切分成一个个小批次（每个微批底层依然是一个 RDD / DataFrame），利用 Spark 批处理引擎高速循环计算，持续增量输出。

### 2. Spark 微批流 vs Flink（真流式）

| 对比维度 | Spark（微批流 Micro-batch） | Flink（真流式 Event-driven） |
| :--- | :--- | :--- |
| **执行模型** | 按时间切块，攒一小批数据再统一算（高速循环跑批） | 事件驱动，数据来一条立刻算一条，不等攒批 |
| **延迟 vs 吞吐** | 延迟在**秒级**，批处理摊薄开销，**高吞吐、单位算力成本低** | 延迟在**毫秒级**，极致低延迟 |
| **状态与窗口** | 适合常规聚合与简单窗口 | **复杂状态管理**、乱序事件时间（Watermark）、精准一次（Exactly-once）更强 |
| **容错机制** | 单个微批失败后直接重算该微批 | 分布式快照（Checkpoint / Barrier）保存算子实时状态 |
| **典型场景** | 海量数据清洗、数仓 ETL、大模型训练语料预处理 | 实时风控、实时告警、在线推荐实时特征拼接 |

### 3. Spark 朴素批处理 vs 微批流：SQL 与执行机制差异

#### 关键概念澄清
1. **`CREATE OR REPLACE TEMPORARY VIEW` 只是逻辑元数据定义**：它不会真正触发数据读取、过滤或工作流执行（Spark 是惰性求值 Lazy Evaluation）。
2. **真正触发执行的是写入目标（Sink / Action）**：
   - 批处理任务执行完写入后进程退出（读完即走）。
   - 微批流任务启动 `writeStream` 后，会维持一个**常驻进程**，按 `trigger` 设定的间隔持续增量拉取上游数据，并通过 `checkpointLocation` 记录偏移量（Offset）与状态以支持容错恢复。

#### 代码对比（标准 PySpark + Spark SQL）

> 注：纯原生 Spark SQL 中，流式配置（`trigger`、`checkpointLocation`、`outputMode`）通常通过 PySpark/Scala 的 Structured Streaming API（`readStream` / `writeStream`）来提交，SQL 负责表达中间转换逻辑。

```python
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

spark: SparkSession = SparkSession.builder.appName("BatchVsMicroBatch").getOrCreate()

# ==========================================
# 1. 朴素批处理（Batch）：读完即走
# ==========================================
batch_result: DataFrame = spark.sql(
    """
    SELECT category, SUM(sales) AS total_sales
    FROM sales_data
    GROUP BY category
    """
)
# 触发一次完整的批处理作业，写完后结束
batch_result.write.mode("overwrite").parquet("s3://bucket/warehouse/sales_summary/")


# ==========================================
# 2. 微批流处理（Structured Streaming）：常驻持续增量执行
# ==========================================
# 第一步：定义流式数据源，并注册为临时视图（此时仅做逻辑定义，尚未启动计算）
stream_df: DataFrame = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "sales_stream")
    .load()
)
stream_df.createOrReplaceTempView("stream_sales")

# 第二步：用 SQL 编写流式聚合逻辑（同样是逻辑计划，尚未执行）
stream_agg_df: DataFrame = spark.sql(
    """
    SELECT category, SUM(sales) AS total_sales
    FROM stream_sales
    GROUP BY category
    """
)

# 第三步：配置输出模式、触发间隔和检查点，调用 start() 才真正启动常驻微批流
query: StreamingQuery = (
    stream_agg_df.writeStream.outputMode("complete")
    .format("parquet")
    .option("path", "s3://bucket/stream_sink/sales_summary/")
    .option("checkpointLocation", "s3://bucket/checkpoints/sales_summary/")
    .trigger(processingTime="10 seconds")
    .start()
)
```

### 4. Spark 与 Ray Data 的职责分工与协作架构

- **Ray 的定位**：通用的分布式计算框架（核心抽象为无状态 `Task` 和有状态 `Actor`），不是传统意义上的工作流编排工具（如 Airflow / Argo）。在大模型训练中，Ray 擅长 **CPU+GPU 异构数据流水线（Ray Data）** 以及 **后训练/强化学习（RLHF / GRPO）的多角色异构资源调度**。
- **为什么有了 Ray Data 仍常引入 Spark？**
  - **Spark 擅长重度 ETL（“数据炼油厂”）**：处理最原始的脏数据，做超大规模复杂 SQL Join、聚合、去重、结构化归一化，并无缝对接成熟的数仓/数据湖生态（Hive / Iceberg / Paimon）。
  - **Ray Data 擅长 AI 侧异构加工与流式供给**：从对象存储或数据湖读取规整好的数据（Parquet / Lance / WebDataset），进行 CPU+GPU 混部流水线加工（如解码、Tokenizer、Embedding/小模型打标），并高吞吐地直接投喂给 GPU 训练集群，避免 GPU 饥饿。

```mermaid
flowchart LR
    A["原始数据 (日志/网页/多模态)"] --> B["Spark (重度 ETL: 清洗/去重/复杂 SQL 归一化)"]
    B --> C["数据湖 / 对象存储 (Hive / Iceberg / Parquet / Lance)"]
    C --> D["Ray Data (流式读取 + CPU/GPU 异构预处理/打标)"]
    D --> E["GPU 训练 / RL 集群 (Ray Train / FSDP / Megatron / vLLM)"]
```

---

## 二、大模型训练核心原理：损失函数、梯度与反向传播

### 1. 损失函数（Loss Function）与梯度（Gradient）的区别
- **损失函数（“裁判”）**：衡量模型预测结果与真实答案差距的数学函数，输出一个标量数值（越大代表错得越离谱）。**损失函数是人为提前选定、训练过程中固定不变的**，训练修改的是模型权重，而不是损失函数本身。
  - **回归类**：均方误差（MSE）。
  - **分类类 / 大语言模型预训练**：**交叉熵损失（Cross-Entropy Loss）**，衡量模型给正确“下一个词”分配的概率有多高。
  - **后训练 / 强化学习类**：DPO、GRPO、PPO 等对齐损失函数。
- **梯度（“指南针 + 步长”）**：损失函数对每一个模型参数的**偏导数**拼成的向量，代表每个参数单独对总误差的贡献方向和变化快慢。
  - 梯度过大 → 参数更新步子迈太大导致发散（**梯度爆炸**），常用**梯度裁剪（Gradient Clipping）**限制。
  - 梯度过小 → 参数几乎不动，模型学不动（**梯度消失**）。

### 2. 梯度是怎么算出来的？（正向传播 + 反向传播数字示例）

只知道最终的损失值 $L$ 和当前权重 $w$，是算不出梯度的——必须保留正向计算的**计算路径（计算图）与中间结果**，再用**反向传播 + 链式法则**从后往前推导。

假设极简模型为 $\hat{y} = w \times x$，损失函数为 $L = (\hat{y} - y_{\text{真实}})^2$：
- 输入 $x = 2$，正确答案 $y_{\text{真实}} = 10$，初始权重 $w = 3$。

```mermaid
flowchart LR
    subgraph Forward["正向传播 (算损失并缓存中间值)"]
        X["x=2, w=3"] -->|"ŷ = w × x"| Y["ŷ = 6"]
        Y -->|"e = ŷ - 10"| E["e = -4"]
        E -->|"L = e²"| L["L = 16"]
    end
    subgraph Backward["反向传播 (链式法则从后往前连乘求导)"]
        L2["∂L/∂e = 2e = -8"] --> E2["∂e/∂ŷ = 1"]
        E2 --> W2["∂ŷ/∂w = x = 2"]
        W2 --> G["梯度 ∂L/∂w = (-8) × 1 × 2 = -16"]
    end
```

#### 分步计算过程
1. **正向传播**：
   - 预测值：$\hat{y} = 3 \times 2 = 6$
   - 误差：$e = 6 - 10 = -4$
   - 损失：$L = (-4)^2 = 16$
2. **反向传播（链式法则）**：
   - $\frac{\partial L}{\partial e} = 2e = 2 \times (-4) = -8$
   - $\frac{\partial e}{\partial \hat{y}} = 1$
   - $\frac{\partial \hat{y}}{\partial w} = x = 2$
   - 权重 $w$ 的梯度：
     $$\frac{\partial L}{\partial w} = \frac{\partial L}{\partial e} \times \frac{\partial e}{\partial \hat{y}} \times \frac{\partial \hat{y}}{\partial w} = (-8) \times 1 \times 2 = -16$$
3. **权重更新（梯度下降）**：
   - 梯度为负说明增大 $w$ 能降低损失。设学习率 $\eta = 0.1$：
     $$w_{\text{新}} = w - \eta \times \text{梯度} = 3 - 0.1 \times (-16) = 4.6$$
   - 验证新预测值：$4.6 \times 2 = 9.2$，已大幅逼近目标 $10$。

> **工程启示（为什么训练比推理吃显存得多）**：框架（如 PyTorch Autograd）必须在正向传播时把每一层的中间激活值缓存在显存中，留给反向传播求偏导使用；推理不需要算梯度，因此无需保存这些中间状态。

### 3. 大语言模型 vs 线性回归的梯度下降对比

大语言模型与线性回归的底层优化目标一致（都通过梯度下降压低损失），但在规模和工程实现上有四个关键区别：

| 对比维度 | 线性回归 | 大语言模型（LLM） |
| :--- | :--- | :--- |
| **损失函数** | 均方误差（MSE），衡量连续数值误差 | **交叉熵损失（Cross-Entropy）**，衡量“预测下一个词”的概率分布误差 |
| **损失地形** | 完美的“大碗”（**凸函数**），有唯一全局最低点 | 极度复杂的**非凸地形**，遍布局部低谷与鞍点，找到足够深的低谷即有效 |
| **优化器** | 基础梯度下降（GD / SGD） | 改进版优化器（最常用 **AdamW**），具备动量惯性与参数级自适应步长 |
| **数据方式** | 数据量小时可全量算一次再更新 | 语料高达数万亿 Token，采用分批采样（**Mini-batch**）反复迭代更新 |
