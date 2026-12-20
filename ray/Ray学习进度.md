# Ray 学习进度

更新于 2026-12-20

## 30 分钟看懂 Ray 怎样工作

**目标**　你在 PyCharm 里按一次运行，为什么两个进程能一起训练出一个模型？30 分钟后，试着根据输出讲清楚这个过程。

**当前学习 [Ray Data 流水线的 CPU 调度与负载](#流水线的-cpu-调度与负载)。** 每次只学一章，先理解概念，读几行代码，预测结果，再用 PyCharm 验证。答完章末问题再继续。全程使用项目的 `.venv`，不用 Docker。各章示例共用端口 8266，等上一个退出后再开始下一个。

### 第一章 · Ray 在哪里运行（0–5 分钟）

Ray 让一个 Python 程序能组织多个进程，在一台或多台机器上协作。读一个 Ray 项目时，从上往下问三个问题。

```text
想完成什么？    Data 处理数据    Train 训练    Tune 比较配置    Serve 提供预测
                     ↓              ↓               ↓               ↓
怎样分工？      Ray Core 把工作交给进程执行，管理依赖、资源和结果
                                    ↓
在哪里跑？      Ray 集群提供节点、CPU、GPU 和内存，单台电脑也能组成集群
```

上面四个库按需组合。比如 Tune 可以启动多次 Train 训练。你的例子直接用 PyTorch 加载数据、用 Ray Train 组织训练，保存模型就能在本地评估。

**先看资源。** 打开 [train_local.py 的 start_ray](core/train_local.py#L14)，三个脚本都用它启动本机 Ray。`address="local"` 在本机启动一个新集群，`num_cpus=3` 声明三个可供 Ray 调度的逻辑 CPU。

在 PyCharm 的 Terminal 里，从项目根目录进入 `core`，用项目解释器打开 Python。

```powershell
Set-Location -LiteralPath .\ray\code
..\..\.venv\Scripts\python.exe
```

在 Python 提示符下输入下面几行，最后多按一次回车结束 `with`。先猜节点数和 CPU 数会不会相同。

```python
import ray
from train_local import start_ray

with start_ray():
    print("节点数", sum(1 for node in ray.nodes() if node["Alive"]))
    print("逻辑 CPU", ray.cluster_resources()["CPU"])
```

**本机结果**　`节点数 1`，`逻辑 CPU 3.0`。退出 `with` 后本机 Ray 自动关闭。输入 `exit()` 回到终端。

- **Driver** 是运行这段 Python 代码的主进程，它发起工作。
- **节点** 是提供计算资源的运行环境。本次只有本机这一个节点，它也负责集群管理。
- **逻辑 CPU** 是 Ray 用于安排工作的资源数量。`cluster_resources()` 显示的是资源总量。
- **Worker** 是执行工作的进程。这段代码只查看资源，还没有提交训练。后面由 `num_workers` 指定训练进程数。

**本章停在这里。** 假设三个训练进程已各占 1 个 CPU，此时再提交一项需要 1 个 CPU 的工作，会立即运行、等待资源，还是自动增加节点？假设这台电脑没有启用自动扩容。

<details>
<summary>第二章 · 谁提交工作，谁拿到结果（5–10 分钟）</summary>

下面的片段从现有脚本中提取并补充了类型标注。请在 PyCharm 中调试完整脚本，按 F8 单步，按 F9 继续。

**实验一**　在 [debug_batch.py 第 23 行](core/debug_batch.py#L23) 设断点，右键 Debug。先预测一下，执行完第一行后，`refs` 里已经是样本编号了吗？

```python
refs: list[ray.ObjectRef[list[int]]] = [first_ids.remote(rank) for rank in range(2)]
ids0: list[int]
ids1: list[int]
ids0, ids1 = ray.get(refs)
```

1. **谁提需求？** PyCharm 启动的主进程叫 Driver。它连续提交两次 `first_ids.remote(rank)`，分别传入 0 和 1，先收到两个结果引用 `ObjectRef`。
2. **谁决定何时执行？** Ray 检查输入是否就绪、节点是否有足够资源。资源暂时不足时，任务可以排队。
3. **谁执行？** 节点上的 Worker 进程运行函数，每次返回 64 个样本编号。两次提交可以并行，也可能复用同一个进程。
4. **结果去哪儿？** Driver 用 `ray.get(refs)` 按引用顺序拿到两组编号，需要时会等待。如果后面还有任务要用结果，也可以直接把引用作为下一个任务的参数，让 Ray 管理依赖。

**验证**　停在第 23 行时，展开 `refs`，能看到两个引用。按 F8 执行取值，再用 Alt+F8 查看 `len(ids0), len(ids1), len(set(ids0) & set(ids1))`。预期是 `(64, 64, 0)`。按 F9 跑完，控制台中两批编号分别以 `[1061, 3924, 227]` 和 `[1635, 4082, 1726]` 开头。这个脚本只把取编号交给 Ray，后面的一次参数更新在主进程中计算。

**对照本机**　一个节点能运行多个进程。当前唯一的节点是 Head，既承担集群管理工作，也能执行任务。增加 Worker 节点能提供更多资源。CPU 和 GPU 是进程申请的资源。

</details>

<details>
<summary>第三章 · 什么时候需要记住状态（10–15 分钟）</summary>

**实验二**　在 [debug_actor.py 第 42 行](core/debug_actor.py#L42) 设断点，右键 Debug。A 和 B 从 0 开始。看最后一次调用的接收者，猜三个结果。

```python
a: ActorHandle[SampleCounter] = SampleCounter.remote()
b: ActorHandle[SampleCounter] = SampleCounter.remote()
a_first: ray.ObjectRef[int] = a.add.remote(64)
a_second: ray.ObjectRef[int] = a.add.remote(64)
b_first: ray.ObjectRef[int] = b.add.remote(64)
actor_totals: list[int] = ray.get([a_first, a_second, b_first])
```

**验证**　先看 `task_totals`，按 F8 取回 `actor_totals`，再对照下面两行。

| 需求 | 提交的工作 | 本机结果 |
| --- | --- | --- |
| Task 做一次独立计算 | 两次都给 `add_batch` 传入 0 和 64 | `[64, 64]` |
| Actor 多次使用同一份状态 | 给计数器 A 加两次 64，给 B 加一次 64 | `[64, 128, 64]` |

要找同一个计数器继续加，就保留 `ActorHandle`。只想取某一次加法的结果，就保留那次调用的 `ObjectRef`。A 两次访问同一个计数器，所以第二次得到 128。B 从自己的 0 开始。按 F9 结束实验。

</details>

<details>
<summary>第四章 · 三个进程怎样训练一个模型（15–23 分钟）</summary>

**实验三**　目标是从 4,096 条样本中学出两个权重和一个偏置。运行 [train_local.py](core/train_local.py#L33)，在第 44 行停下。先猜一下，三份训练代码会得到几组不同的参数？下面省略了本地保存路径配置。

```python
trainer: TorchTrainer = TorchTrainer(
    train_worker,
    train_loop_config={"expected_nodes": 1},
    scaling_config=train.ScalingConfig(num_workers=3, use_gpu=False),
)
result: train.Result = trainer.fit()
```

`train_worker` 是交给 Ray Train 的普通函数。`num_workers=3` 指定运行三份，`fit()` 发起训练并等待结果。这里的 `expected_nodes` 是示例自己用来核对节点数的参数。先读 [train_worker 的主流程](core/train.py#L38)，再沿第 54–57 行依次看 [训练一轮](core/train.py#L60)、[核对样本和模型](core/train.py#L91)、[上报指标并保存模型](core/train.py#L121)。

```python
optimizer.zero_grad()  # 清掉上一步的梯度
error_sum: torch.Tensor = nn.functional.mse_loss(model(x[:local_rows]), y[:local_rows], reduction="sum")
loss: torch.Tensor = error_sum * (world_size / batch_rows)
loss.backward()        # 计算本批梯度，DDP 在这里同步各进程的梯度
optimizer.step()       # 各自用同步后的梯度更新模型
```

```text
Driver 调用 trainer.fit()
       ↓
Ray Train 组织三个训练进程，各运行同一个 train_worker
       ├─ rank 0    有效 1,366 条    末步 22 条    模型副本 A
       ├─ rank 1    有效 1,365 条    末步 21 条    模型副本 B
       └─ rank 2    有效 1,365 条    末步 21 条    模型副本 C
                         ↓ 每一步
PyTorch DDP 同步梯度，各进程分别更新参数，副本保持一致
                         ↓ 六轮后
rank 0 保存一个模型 → Driver 重载模型 → 用 1,024 条新样本评估
```

**分清职责**　Ray Core 调度计算，Ray Train 启动训练进程、配置分布式环境并收集指标和检查点。这个例子里，PyTorch 的采样器决定各进程读取哪些样本，DDP 负责同步梯度。前 21 步每步合计 192 条，最后一步合计 64 条，每轮同步更新 22 次。

**为什么三个进程会报样本重复？** 4,096 除以 3 余 1。[PyTorch 的采样器](https://docs.pytorch.org/docs/2.12/data.html#torch.utils.data.distributed.DistributedSampler)默认补齐两条，使每个进程都拿到 1,366 条。第一轮补的是编号 1061 和 1635。[训练循环](core/train.py#L71)在计算损失前排除补位，按全局有效条数计算梯度，保留[逐条计数检查](core/train.py#L93)。

**验证**　在第 44 行用 Alt+F8 查看 `result.metrics["workers"]`。三条记录的 `node_id` 相同、`pid` 不同、`rows` 合计 4,096、`params` 相同。按 F9 完成评估，测试 MSE 约为 0.01037。可对照本机的[三进程报告](results/local-20261220-130110/summary.json)和[双进程报告](../results/local-20261219-172753/summary.json)。

</details>

<details>
<summary>第五章 · 换个需求，该用哪个库（23–27 分钟）</summary>

这一节只读三个 API，对照刚才的训练任务。下面是独立的小例子，彼此没有调用关系。

| 新需求 | 代码入口 | 实际作用 |
| --- | --- | --- |
| [Ray Data](https://docs.ray.io/en/latest/data/api/doc/ray.data.range.html) 准备数据 | `data.range(4096, override_num_blocks=2)` | 创建包含编号的数据集，指定两个数据块。这里先用编号演示 |
| [Ray Tune](https://docs.ray.io/en/latest/tune/api/doc/ray.tune.grid_search.html) 比较学习率 | `tune.grid_search([0.01, 0.05])` | 声明候选值。运行试验时让训练函数读取各自的学习率，再用验证集比较 |
| [Ray Serve](https://docs.ray.io/en/latest/serve/getting-started.html) 提供在线预测 | `serve.run(Predictor.bind())` | 部署事先定义好的预测服务。服务加载模型，处理请求，返回预测 |

**课内验证范围**　已在本机执行下面的 Data 和 Tune 片段。数据集有 4,096 条，前三行的 `id` 是 0、1、2。Tune 返回搜索配置，当前 [train.py](core/train.py#L48) 的学习率仍固定为 0.05。完整调参和 Serve 部署留到后续实验，项目里尚未定义 `Predictor`。

```python
from ray import data, tune
from train_local import start_ray

with start_ray():
    ids: data.Dataset = data.range(4096, override_num_blocks=2)
    print(ids.count(), ids.take(3))
    print(tune.grid_search([0.01, 0.05]))
```

**想一想**　两个学习率，每组都用两个训练进程，需要多少资源？假设每个训练进程申请 1 个 CPU，只计算训练进程。两组一起跑需要 4 个 CPU。当前本机 Ray 声明了 3 个逻辑 CPU，可以让两组依次跑。每组内部同步梯度，组与组之间独立。

</details>

<details>
<summary>第六章 · 合上文档复述（27–30 分钟）</summary>

1. 一个节点为什么能跑三个训练 Worker？如果再提交一项需要 CPU 的工作，它会怎样？
2. 想让同一个计数器继续加 64，应该保留哪个对象？想拿上次的结果呢？
3. 两个进程各读一半数据，为什么最后只保存一个模型？如果要比较两个学习率，应该改用什么组织实验？

<details>
<summary>展开核对答案</summary>

1. 节点提供资源，Worker 是进程。本例三个进程各申请 1 个 CPU。三个 CPU 都被占用时，额外的 CPU 任务需要等资源释放。
2. 保留 `ActorHandle` 继续调用，保留 `ObjectRef` 获取某次调用的结果。
3. DDP 在每步同步梯度，两个副本的参数一致。用 Tune 组织两次独立试验，每次都可以交给 Train。

</details>

**接下来的实验**　用已有的 4,096 条样本体验 Ray Data，先在主进程分批读取，再观察数据怎样交给训练进程。后续按 Data → Train → Tune → Serve 做小实验，遇到具体问题再回查 Core。

</details>

参考 [Ray 的三层结构](https://docs.ray.io/en/latest/ray-overview/index.html#ray-framework)、[集群角色](https://docs.ray.io/en/latest/cluster/key-concepts.html)、[Core 核心概念](https://docs.ray.io/en/latest/core/key-concepts.html)和 [Ray Train 的工作流程](https://docs.ray.io/en/latest/train/overview.html)。

---

## 分模块进度与详细笔记（按需查阅）

```text
Ray 生态
├── Ray Core        ✅ 已练习 Task、ObjectRef、Actor
├── Ray Data        👈 已练习分批处理和分组统计，正在学习流水线的 CPU 调度与负载
├── Ray Train       ⏸️ 已学到训练函数分发
├── Ray Tune        ⏳ 已预览搜索配置，待运行试验
└── Ray Serve       ⏳ 待学习
```

Ray Core 的源码追踪停在 `ActorClass.remote()`。Ray Train 的调试记录保留在 [train.py 第 39 行](core/train.py#L39) 的 `rank = dist.get_rank()`。两处都可以在需要时回看。

## 1. Ray Core

### 已练习的任务提交与结果获取

在 [debug_batch.py](core/debug_batch.py) 里，主进程提交两个 Task，拿到两组样本编号后复算第一次参数更新。节点提供 CPU 等资源，Worker 是执行代码的进程，Task 是一次函数调用。两个短 Task 可以复用同一进程。

1. [第 12 行](core/debug_batch.py#L12) **定义函数时**，`@ray.remote` 把原始函数包装成 `RemoteFunction` 实例。带配置的 `@ray.remote(num_cpus=1)` 会先用 `functools.partial` 固定配置，随后由 Python 传入原函数。
2. [第 21 行](core/debug_batch.py#L21) 通过 [start_ray()](core/train_local.py#L14) **启动本机 Ray**，按 `num_cpus` 声明逻辑 CPU。退出 `with` 时，Python 自动调用上下文管理器的清理逻辑。需要查看 Dashboard 地址时，可以写成 `with start_ray() as ctx`，再查看 `ctx.dashboard_url`。
3. [第 22 行](core/debug_batch.py#L22) **提交任务时**，`first_ids.remote(rank)` 通过实例属性 `self.remote = _remote_proxy` 进入 `_remote()`，最终调用 `submit_task()`。Ray 根据依赖和资源安排执行，主进程先拿到结果引用。
4. [第 23 行](core/debug_batch.py#L23) **取回结果时**，`ray.get(refs)` 按引用列表的顺序取回两个结果，必要时等待。即使主进程暂停在这一行，任务也可能已经完成。

读源码时遇到的 Python 知识点包括函数对象、装饰器、闭包、`__call__`、`@wraps` 和偏函数。`Union[RemoteFunction, ActorClass]` 表示返回值可能是这两种类型中的一种，`@overload` 描述不同的调用签名。PyCharm 如果跳到 `ActorClass.remote`，可以用 `first_ids.remote.__code__.co_name` 验证实际入口为 `_remote_proxy`。复习时可对照项目里的[带参数装饰器](../pythonStudy/decorator/03_decorator_with_args.py)和[装饰器返回对象](../pythonStudy/decorator/04_non_function_return.py)。

### 已练习的 Actor 实验

[debug_actor.py](core/debug_actor.py) 沿用每批 64 条样本的设定，只传数量。它复用 `start_ray()` 启动本机 Ray，整个实验只提交普通任务和 Actor 方法调用。

| PyCharm 位置 | 这一行做什么 | 执行后看什么 |
| --- | --- | --- |
| [第 9–21 行](core/debug_actor.py#L9) | 用 `@ray.remote` 分别装饰函数和类 | 函数包装为 `RemoteFunction`，类包装为 `ActorClass` |
| [第 27–32 行](core/debug_actor.py#L27) | 两次调用 `add_batch.remote(0, 64)`，各自从 0 开始 | `task_totals == [64, 64]` |
| [第 35–36 行](core/debug_actor.py#L35) | 两次调用 `SampleCounter.remote()`，分别创建 A、B | 主进程拿到两个 `ActorHandle`，每个句柄指向一个独立实例 |
| [第 39–41 行](core/debug_actor.py#L39) | 给 A 连续提交两次 `add(64)`，再给 B 提交一次 | `a_first`、`a_second`、`b_first` 都是单次调用的结果引用 `ObjectRef` |
| [第 42–43 行](core/debug_actor.py#L42) | `ray.get` 按引用列表的顺序取回三个结果 | 本机实测 `actor_totals == [64, 128, 64]` |

**为什么第二次是 128？** A 的两次调用访问同一个 `self.total`，B 从自己的 0 开始。本例由同一个 Driver 向同一个同步、单线程 Actor 提交调用，默认按提交顺序执行。A 和 B 之间可以并行。详见 [Ray Actor 文档](https://docs.ray.io/en/latest/core/actors/index.html)和[方法执行顺序](https://docs.ray.io/en/latest/core/actors/task-orders.html)。

**单步练习**　在第 35、42 行设断点。停在第 35 行时先看 `task_totals`，按 F8 后用 Alt+F8 看 `type(a)`。按 F9 到第 42 行，对照 `type(a.add)` 和 `type(a_first)`，再按 F8 查看 `actor_totals`。观察变量时直接查看已有引用，重复执行 `a.add.remote(64)` 会额外增加一次计数。

### 待补的 Ray Core 能力

- [ ] 停在第 42 行，先预测 `ray.get([a_second, b_first, a_first])` 的结果，再用 Alt+F8 验证。调换取值顺序会改变 Actor 的计数吗？
- [ ] 用 `ray.put()` 共享对象，用 `ray.wait()` 先处理已完成的任务，观察任务依赖和并行执行顺序。
- [ ] 练习 CPU、GPU 资源声明和放置组（Placement Group），观察资源不足时任务如何排队。
- [ ] 模拟任务失败，观察异常传递、重试和恢复过程。

## 2. Ray Data

### 第一课 · 为什么 2 个数据块能读出 64 批？

在 PyCharm 中调试 [debug_data.py](data/debug_data.py#L29)。沿用 [samples](core/train.py#L22) 生成的输入和目标。这次由主进程遍历整个数据集，暂时不启动训练 Worker，也用不到 `rank`、补位或梯度同步。

| 概念 | 对照这个实验 |
| --- | --- |
| 行（Row） | 一条样本。编号 0 的输入约为 `[0.5153, -0.4414]`，目标约为 `[2.9525]` |
| 数据集（Dataset） | 通过 [from_items](https://docs.ray.io/en/latest/data/api/doc/ray.data.from_items.html) 把 4,096 个本地字典组成一个有 `id`、`x`、`y` 三列的数据集 |
| 数据块（Block） | Ray 存放和处理数据的单位。这里特意指定 2 块，每块 2,048 行。块数不规定训练进程数 |
| 批次（Batch） | [iter_batches](https://docs.ray.io/en/latest/data/api/doc/ray.data.Dataset.iter_batches.html) 每次交给循环的一组行。设置每批 64 行时，读完整个数据集需 64 次 |

**断点练习**　在下面三行打断点，用 F9 在断点间跳转。

1. [第 36 行](data/debug_data.py#L36) 看 `rows[0]`。此时已有一份 Python 列表，每个字典表示一行。
2. [第 40 行](data/debug_data.py#L40) 按 F8 执行打印，确认有 4,096 条样本、2 个块。观察 `dataset` 和原列表 `rows` 的类型。
3. [第 52 行](data/debug_data.py#L52) 首次停在第一批。对照 `rows[0]["x"]` 和 `batch["x"][0]`，看看同一条样本如何从一行变成批次中一列的第一个元素。再按 F9 到最后一批，观察 `step`、`ids` 和 `len(seen)`。

**小实验**　只改 [第 14 行](data/debug_data.py#L14) 的 `BATCH_SIZE` 为 100。先预测数据块数、总批数和最后一批条数，展开查看本机结果。

<details>
<summary>核对两次运行结果</summary>

| 每批上限 | 数据块数 | 总批数 | 最后一批编号 | 最后一批条数 |
| --- | --- | --- | --- | --- |
| 64 | 2 | 64 | 4032–4095 | 64 |
| 100 | 2 | 41 | 4000–4095 | 96 |

第二次读完 40 个整批还剩 96 行，默认会把它们作为最后一批返回。两次都通过了 [编号检查](data/debug_data.py#L55)。把读取的所有编号排序后与 0 到 4095 逐一对照，可以发现总条数相同但有重复和遗漏的情况。

</details>

- [x] 用 4,096 条样本创建 Ray Dataset，分批读取并验证编号。
- [x] 用 [map_batches 分批处理](data/debug_map_batches.py#L36)，再用 [DataIterator 分批检查预测结果](data/debug_order_inference.py#L107)。
- [x] 在 [分词与汇总流水线](data/debug_pipeline_load.py#L27) 中对照逻辑 CPU 申请量、进程负载和吞吐量。
- [ ] 将数据集交给 Ray Train，比较每个 Worker 读取的数据分片与当前 PyTorch 采样结果。

### 流水线的 CPU 调度与负载

**把下游的 `num_cpus` 从 1 改成 0.1，能让它更忙吗？** 这会释放 0.9 个逻辑 CPU 的调度额度。上游进程数、每秒送来的批数和下游每批的计算量都没变时，下游仍然要等数据。

#### 先分清三个数字

Ray 用 `num_cpus` 判断节点还能接下多少工作。普通 Task 通常在执行期间占用申请的额度，本例的 Actor 则在整个存活期间保留额度。实际能用到多少核，要看计算逻辑和操作系统调度，Ray 不会按这个数给进程绑核或限速。

| 在哪里看 | 这个值决定什么 |
| --- | --- |
| [集群启动参数 `--num-cpus=3`](data/start_dashboard.py#L17) | 本机这一个 Ray 节点提供 3 个逻辑 CPU，供调度器分配。 |
| [`ActorPoolStrategy(size=…)`](data/debug_pipeline_load.py#L37) | 固定池里要启动多少个 Actor。每个 Actor 都能连续处理多批数据。 |
| [`map_batches(num_cpus=…)`](data/debug_pipeline_load.py#L38) | 本例中每个 Actor 申请的逻辑 CPU 数。一个池的总申请量为 `size × num_cpus`。 |

只有一个上游和一个下游时，假设没有其他资源申请，先算一遍调度器能分配多少。

| 上游申请 | 下游申请 | 合计 | 还可调度 | 对实际计算的影响 |
| ---: | ---: | ---: | ---: | --- |
| 1 | 1 | 2 | 1 | 两边都能启动。分词可能持续占用一个核，汇总可能只忙几毫秒。 |
| 1 | 0.1 | 1.1 | 1.9 | 下游仍可在需要时用满一个核。固定池不会自动增加上游进程。 |
| 0.1 | 0.1 | 0.2 | 2.8 | 仍然只有两个业务进程。每个进程都没有被限制在 10% 的 CPU 使用率。 |

**申请 1 个 CPU 的任务，实际用量能超过申请 100 个的吗？** 可以，前提是两者都能运行。单个任务的资源申请要由同一节点满足。本机总共只有 3 个逻辑 CPU，申请 100 的任务无法启动。即使换到资源足够的机器，单线程代码也不会因为申请 100 就自动用满 100 个核。实际用量还受代码、线程数和操作系统调度影响。部分计算库的线程数会受 `OMP_NUM_THREADS` 影响。详见 [Ray 资源说明](https://docs.ray.io/en/latest/core/scheduling/resources.html)和[节点调度条件](https://docs.ray.io/en/latest/core/scheduling/index.html)。

#### 用本机实验解释下游为什么空闲

[上游分词](data/debug_pipeline_load.py#L50) 每批处理 64 条文本，[下游汇总](data/debug_pipeline_load.py#L67) 把 64 个词数相加。下游算完就等下一批。以下是两次不同配置的观察。

- **2 个上游、1 个下游，各申请 1 个 CPU。** 处理 240 批时，上游单批耗时中位数约 1 秒，下游约 3 毫秒。两个上游合计每秒送来约 2 批，下游每秒只需处理约 `2 × 3 = 6` 毫秒，其余时间主要在等数据。一次 Dashboard 采样中，两个上游进程的 CPU 使用率分别为 95.4% 和 93.2%，下游仅为 1.2%。
- **20 个上游各申请 0.1，下游申请 1。** 总申请量为 `20 × 0.1 + 1 = 3`。本机观察到 21 个业务进程，整机 CPU 一度达到 100%。此时即使下游也改成 0.1，释放的额度也无法增加机器的物理算力。

**复跑时先看参数。** 记录时[脚本](data/debug_pipeline_load.py#L14)有 24,000 块，上下游各 1 个 Actor、各申请 0.1，`SECONDS_PER_BATCH=0` 让每批只分词一次。要复现第一组，设 240 块、上游 2 个、下游 1 个、每个申请 1，另设 `SECONDS_PER_BATCH=1.0`。这个计时循环会反复处理同一批，适合观察负载。评估真实加速效果时应关闭重复计算，固定输入和处理逻辑。

#### 保留下游，怎样调上游？

1. 在 [Dashboard → Jobs](http://127.0.0.1:8266/#/jobs) 查看当前作业的 Actors，用控制台打印的上下游 PID 到 [Cluster](http://127.0.0.1:8266/#/cluster) 展开节点核对。逻辑 CPU 的 `3/3` 表示额度分完了。看物理负载时，分别看整机和各 PID 的 CPU 使用率。
2. 如果下游经常等数据，先区分读取慢、分词慢还是数据传输慢。整机还有余量时，可逐步增加上游 `size`，按实际需求调整每个 Actor 的资源申请。整机已经满载时，先优化分词或增加真实算力。预取能缓冲短时波动，长期供给不足仍要提高上游吞吐量。
3. 每次只改一个因素，对比同样数据量的总耗时、每秒处理的样本数和下游等待时间。下游很快就能完成汇总时，低 CPU 使用率本身不需要修复。

## 3. Ray Train

### 普通函数如何分发给两个 Worker

已在 PyCharm 单步跟踪主进程（Driver），并通过源码、任务记录和日志确认了 Worker 如何恢复并调用训练函数。尚未在 Worker 内部单步调试。恢复学习时，对照 [debug_batch.py 第 22 行](core/debug_batch.py#L22) 的 `first_ids.remote(rank)`，看看训练进程如何在没有手动传入 `rank` 的情况下获得编号。

原双进程实验在 [train_local.py 第 35–36 行](core/train_local.py#L35)，使用 `ScalingConfig(num_workers=2, use_gpu=False)` 请求两个 CPU 训练进程，各自拥有模型副本。当前本机改为三个进程，`expected_nodes=1` 仍由 [检查函数第 110 行](core/train.py#L110) 用来校验实际节点数。

**`train_worker` 是普通 Python 函数。** Ray Train 在内部把 `RayTrainWorker` 类包装成 Actor，再远程调用每个 Actor 的 `run_train_fn` 方法。

| 跟踪顺序 | 这一层做了什么 | 本地 Ray 2.61.0 源码位置 |
| --- | --- | --- |
| ① [构造 TorchTrainer](core/train_local.py#L33) | 保存 `train_worker` 函数对象和配置。调试器验证 `trainer.train_loop_per_worker is train_worker` 为 `True` | `api/data_parallel_trainer.py:91` |
| ② [调用 fit()](core/train_local.py#L43) | 把函数和配置封装进无参闭包 `train_fn`，通过 `ray.put` 存储，得到引用 | `api/data_parallel_trainer.py:171`、`_internal/util.py:83–98, 131–138` |
| ③ 启动控制器 | Driver 创建 `TrainController` Actor，调用 `controller.run.remote()` | `api/data_parallel_trainer.py:257–275` |
| ④ 分发到两个进程 | 控制器创建两个训练 Actor，依次提交 `worker.actor.run_train_fn.remote(train_fn_ref)` | `_internal/execution/worker_group/worker_group.py:524–536, 421–425` |
| ⑤ Worker 执行 | 各自用 `train_fn_ref.get()` 取回函数，在训练线程中调用 `train_fn()`，最终执行 `train_worker(config)` | `_internal/execution/worker_group/worker.py:155–193` |

表中的源码位置相对于 `../.venv/Lib/site-packages/ray/train/v2/`。前面直接调用的 `first_ids.remote(rank)` 和这里的 `run_train_fn.remote(...)` 都用到了 Ray Core。后者由 Ray Train 管理训练 Actor 并提交调用。

### Worker 怎样知道原始函数的内容？

最近一次跨进程实验区分了两类引用。

- **Ray 的对象引用**让多个 Worker 取回同一份包装函数。这里的闭包携带训练配置 `{"expected_nodes": 1}`，两个进程各自通过 `dist.get_rank()` 获得编号。
- **cloudpickle 的按引用序列化**让 Python 根据模块名和函数名恢复可导入的顶层函数。本机单独序列化 `train.train_worker` 得到 37 字节，记录了 `train` 和 `train_worker`。反序列化包装函数时，能导入项目的子进程成功恢复了函数，无法导入项目的子进程报 `ModuleNotFoundError: No module named 'train'`。

部署到其他机器时要确保 Worker 能导入项目代码和依赖。此前的 Docker 实验通过挂载训练脚本，让各容器都能访问 `/lab/train.py`。

### 下一次在 Worker 中逐行验证

主进程的调试器只能直接跟进 Driver 调用栈。要观察 [train_worker](core/train.py#L38) 内的局部变量，需要把调试器附加到训练进程。

| 进度 | 代码位置 | 要验证的问题 |
| --- | --- | --- |
| 暂停位置 | [第 39 行](core/train.py#L39) | PyTorch 进程组在哪里初始化？各进程的 `dist.get_rank()` 和 `dist.get_world_size()` 分别返回什么？ |
| 待调试 | [第 40–53 行](core/train.py#L40) | `prepare_data_loader`、`prepare_model` 分别做了什么？`set_epoch` 如何影响每轮的采样顺序？ |
| 待调试 | [train_one_epoch 第 71–83 行](core/train.py#L71) | 输入和损失不同，为什么分布式数据并行（DDP）在 `backward()` 后得到一致的梯度？执行 `step()` 后参数是否一致？ |
| 待调试 | [check_epoch 第 91–118 行](core/train.py#L91) | 显式的 `all_reduce` 和 `all_gather_object` 各自汇总什么？与反向传播时的梯度同步有什么区别？ |
| 待调试 | [report_epoch 第 121–138 行](core/train.py#L121) 和 [第 160–169 行](core/train.py#L160) | 为什么每个进程都调用 `train.report`，只有 rank 0 写检查点？Driver 怎样重载模型并评估？ |

## 4. Ray Tune

- [ ] 沿用线性回归实验，固定数据和训练轮数，分别试验几个学习率，比较每轮上报的 `train_mse`。
- [ ] 用单独的验证集选出配置，记录对应的检查点，保留测试集做最终评估。

## 5. Ray Serve

- [ ] 加载训练保存的 `model.pt`，在本机部署一个接收两个特征、返回预测值的推理服务。
- [ ] 用相同输入比较服务响应与 PyTorch 本地推理结果，确认模型加载和输入处理正确。

## 实验与调试记录

本机使用 Python 3.12.14、Ray 2.61.0、PyTorch 2.12.1+cpu 和 Gloo。当前学习以本机为主，无需启动 Docker。环境和运行命令见 [README](../README.md)。

| 实验 | 做了什么 | 验证到哪一步 |
| --- | --- | --- |
| [debug_batch.py](core/debug_batch.py) | 用 Ray Core 提交两个取样本编号的 Task，在主进程复算一次参数更新 | 看到了两个 `ObjectRef`、两组样本编号、损失、梯度和更新前后的权重 |
| [train_local.py](core/train_local.py) | 在一个 Ray 节点上启动两个 CPU 训练进程，共用 [train_worker](core/train.py#L38) | 在 PyCharm 单步调试了 Driver，结合 Ray 任务记录和 Worker 日志验证了两次分发、六轮训练和模型重载 |
| [train.py 的 main()](core/train.py#L141) | 在此前的 [Docker 实验](../compose.yaml) 中连接已有集群，用 `STRICT_SPREAD` 把两个训练进程放到不同节点 | 已验证跨容器训练。三个容器共享同一台物理机，尚未测量多机加速比 |

### 第一批样本和第一次参数更新

学习任务是用两个特征拟合 `y = 3 × x₁ − 2 × x₂ + 0.5 + 噪声`。[samples()](core/train.py#L22) 生成合成数据，训练集有 4,096 条，测试集用另一个种子生成 1,024 条。目标参数是 `[3, -2, 0.5]`。

#### 为什么独立打乱却不会重复？

[first_ids(rank)](core/debug_batch.py#L12) 接收整数 `0` 或 `1`，返回 64 个样本编号。两个采样器用相同的默认种子 `0` 和相同的 `epoch=1`，独立生成同一份随机排列，再按**排列位置**切片。

| 第 1 轮 | 开头的样本编号 | 整轮数量 |
| --- | --- | ---: |
| 完整排列 | 1061, 1635, 3924, 4082, 227, 1726 | 4,096 |
| rank 0 取 `indices[0::2]` | 1061, 3924, 227 | 2,048 |
| rank 1 取 `indices[1::2]` | 1635, 4082, 1726 | 2,048 |

用两个独立 Python 进程验证过，首批合计 128 个编号，交集为 0。整轮合计 4,096 个不同编号。这里样本数恰好能被进程数整除。不能整除时，`DistributedSampler` 默认会补齐部分编号，`drop_last=True` 则会舍弃尾部。

#### 模型究竟更新了几次？

[调试版第 31–39 行](core/debug_batch.py#L31) 在主进程计算两批等大样本的平均损失，调用一次 `backward()` 和一次 `step()`。第一批损失分别为 `4.775331` 和 `4.632288`。第一个权重按 SGD 规则更新为 `0.540610 − 0.05 × (−1.650458) ≈ 0.623133`。

原双进程训练中，每个进程每步读取 64 条，两个进程合计 128 条。每轮同步更新 `4096 ÷ 128 = 32` 次，六轮共 192 次。两个进程各自应用同一份平均梯度。

### 历史训练结果

| 记录 | 节点与进程 | 第 1 轮 → 第 6 轮训练 MSE | 测试 MSE |
| --- | --- | --- | ---: |
| `local-20261219-155120` · PyCharm 单步调试 | 1 个节点，rank 0 的 PID 为 28992，rank 1 为 23936 | 1.888559 → 0.010090 | 0.009957 |
| `local-20261219-160459` · 本机复跑 | 1 个节点，PID 为 8504 和 12832 | 1.888559 → 0.010090 | 0.009957 |
| `local-20261219-172753` · 脚本位于 `ray/` 时复跑 | 1 个节点，PID 为 27772 和 37864 | 1.888559 → 0.010090 | 0.009957 |
| `ddp-20261219-035058` · Docker 实验 | 2 个训练节点 | 1.888559 → 0.010090 | 0.009957 |

两个训练进程的最终参数一致，约为 `[2.994404, -2.002376, 0.500053]`。每轮脚本都检查了样本计数、进程数、节点数和参数一致性。最后由 rank 0 保存 `model.pt`，Driver 重载并验证测试 MSE 小于 `0.02`。

这些报告保存在项目根目录的 `results/<记录名>/summary.json`。该目录已被 Git 忽略，PID 每次运行都会变化。

### PyCharm 复跑备忘

脚本移到 `core` 后，[train_local.py 第 11 行](core/train_local.py#L11) 已改为从同目录的 `train` 模块导入。`debug_batch.py` 和 `debug_actor.py` 均已在本机复跑通过。

> **训练路径备忘**　[第 32 行](core/train_local.py#L32) 的输出位置现在指向 `ray/results/`。[Compose 第 11 行](../compose.yaml#L11) 仍指向旧路径 `./ray/train.py`。上表记录的是移动前已完成的训练实验。

调试 Ray Train 时，在 [train_local.py](core/train_local.py) 第 30、43、44 行设置断点。第 43 行执行前用 **Alt+F8** 检查 `trainer.train_loop_per_worker is train_worker`。第 44 行执行前查看 `result.metrics["workers"]` 和 `result.metrics["history"]`。执行完评估后再次停在第 30 行，表示即将退出 `with`，按 **F9** 继续即可关闭本机 Ray。

三个本机入口都使用 [Dashboard 8266](http://127.0.0.1:8266)，请依次运行。
