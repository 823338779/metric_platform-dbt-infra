# Ray 学习进度

更新于 2026-12-19

```text
Ray 生态
├── Ray Core        👈 当前学习阶段 · Actor
├── Ray Data        ⏳ 待学习
├── Ray Train       ⏸️ 已学到训练函数分发
├── Ray Tune        ⏳ 待学习
└── Ray Serve       ⏳ 待学习
```

**本节回到 Ray Core，学习 Actor。** 打开 [debug_actor.py 第 35 行](code/debug_actor.py#L35)，观察同一个计数器连续收到两批样本后，为什么能记住第一批的数量。

Ray Train 暂停在 [train.py 第 29 行](code/train.py#L29) 的 `rank = dist.get_rank()`，后续从这里继续。

## 1. Ray Core

### 已练习的任务提交与结果获取

在 [debug_batch.py](code/debug_batch.py) 里，主进程提交两个 Task，拿到两组样本编号后复算第一次参数更新。节点提供 CPU 等资源，Worker 是执行代码的进程，Task 是一次函数调用。两个短 Task 可以复用同一进程。

1. [第 12 行](code/debug_batch.py#L12) **定义函数时**，`@ray.remote` 把原始函数包装成 `RemoteFunction` 实例。带配置的 `@ray.remote(num_cpus=1)` 会先用 `functools.partial` 固定配置，随后由 Python 传入原函数。
2. [第 21 行](code/debug_batch.py#L21) 通过 [start_ray()](code/train_local.py#L14) **启动本机 Ray**，声明两个逻辑 CPU。退出 `with` 时，Python 自动调用上下文管理器的清理逻辑。需要查看 Dashboard 地址时，可以写成 `with start_ray() as ctx`，再查看 `ctx.dashboard_url`。
3. [第 22 行](code/debug_batch.py#L22) **提交任务时**，`first_ids.remote(rank)` 通过实例属性 `self.remote = _remote_proxy` 进入 `_remote()`，最终调用 `submit_task()`。Ray 根据依赖和资源安排执行，主进程先拿到结果引用。
4. [第 23 行](code/debug_batch.py#L23) **取回结果时**，`ray.get(refs)` 按引用列表的顺序取回两个结果，必要时等待。即使主进程暂停在这一行，任务也可能已经完成。

读源码时遇到的 Python 知识点包括函数对象、装饰器、闭包、`__call__`、`@wraps` 和偏函数。`Union[RemoteFunction, ActorClass]` 表示返回值可能是这两种类型中的一种，`@overload` 描述不同的调用签名。PyCharm 如果跳到 `ActorClass.remote`，可以用 `first_ids.remote.__code__.co_name` 验证实际入口为 `_remote_proxy`。复习时可对照项目里的[带参数装饰器](../pythonStudy/decorator/03_decorator_with_args.py)和[装饰器返回对象](../pythonStudy/decorator/04_non_function_return.py)。

### 正在学习的 Actor 实验

[debug_actor.py](code/debug_actor.py) 沿用每批 64 条样本的设定，只传数量。它复用 `start_ray()` 启动本机 Ray，整个实验只提交普通任务和 Actor 方法调用。

| PyCharm 位置 | 这一行做什么 | 执行后看什么 |
| --- | --- | --- |
| [第 9–21 行](code/debug_actor.py#L9) | 用 `@ray.remote` 分别装饰函数和类 | 函数包装为 `RemoteFunction`，类包装为 `ActorClass` |
| [第 27–32 行](code/debug_actor.py#L27) | 两次调用 `add_batch.remote(0, 64)`，各自从 0 开始 | `task_totals == [64, 64]` |
| [第 35–36 行](code/debug_actor.py#L35) | 两次调用 `SampleCounter.remote()`，分别创建 A、B | 主进程拿到两个 `ActorHandle`，每个句柄指向一个独立实例 |
| [第 39–41 行](code/debug_actor.py#L39) | 给 A 连续提交两次 `add(64)`，再给 B 提交一次 | `a_first`、`a_second`、`b_first` 都是单次调用的结果引用 `ObjectRef` |
| [第 42–43 行](code/debug_actor.py#L42) | `ray.get` 按引用列表的顺序取回三个结果 | 本机实测 `actor_totals == [64, 128, 64]` |

**为什么第二次是 128？** A 的两次调用访问同一个 `self.total`，B 从自己的 0 开始。本例由同一个 Driver 向同一个同步、单线程 Actor 提交调用，默认按提交顺序执行。A 和 B 之间可以并行。详见 [Ray Actor 文档](https://docs.ray.io/en/latest/core/actors/index.html)和[方法执行顺序](https://docs.ray.io/en/latest/core/actors/task-orders.html)。

**单步练习**　在第 35、42 行设断点。停在第 35 行时先看 `task_totals`，按 F8 后用 Alt+F8 看 `type(a)`。按 F9 到第 42 行，对照 `type(a.add)` 和 `type(a_first)`，再按 F8 查看 `actor_totals`。观察变量时直接查看已有引用，重复执行 `a.add.remote(64)` 会额外增加一次计数。

### 待补的 Ray Core 能力

- [ ] 停在第 42 行，先预测 `ray.get([a_second, b_first, a_first])` 的结果，再用 Alt+F8 验证。调换取值顺序会改变 Actor 的计数吗？
- [ ] 用 `ray.put()` 共享对象，用 `ray.wait()` 先处理已完成的任务，观察任务依赖和并行执行顺序。
- [ ] 练习 CPU、GPU 资源声明和放置组（Placement Group），观察资源不足时任务如何排队。
- [ ] 模拟任务失败，观察异常传递、重试和恢复过程。

## 2. Ray Data

目前的 [数据加载代码](code/train.py#L32) 使用 PyTorch 的 `TensorDataset`、`DataLoader` 和分布式采样器。已验证的样本分片属于 PyTorch 部分，Ray Data 还待学习。

- [ ] 用实验中的 4,096 条样本创建 Ray Dataset，按批次处理数据，用样本编号检查是否有重复或遗漏。
- [ ] 将数据集交给 Ray Train，比较每个 Worker 读取的数据分片与当前 PyTorch 采样结果。

## 3. Ray Train

### 普通函数如何分发给两个 Worker

已在 PyCharm 单步跟踪主进程（Driver），并通过源码、任务记录和日志确认了 Worker 如何恢复并调用训练函数。尚未在 Worker 内部单步调试。恢复学习时，对照 [debug_batch.py 第 22 行](code/debug_batch.py#L22) 的 `first_ids.remote(rank)`，看看训练进程如何在没有手动传入 `rank` 的情况下获得编号。

在 [train_local.py 第 35–36 行](code/train_local.py#L35)，`ScalingConfig(num_workers=2, use_gpu=False)` 请求两个 CPU 训练进程，各自拥有模型副本。`expected_nodes=1` 由 [训练函数第 67 行](code/train.py#L67) 用来校验实际节点数。

**`train_worker` 是普通 Python 函数。** Ray Train 在内部把 `RayTrainWorker` 类包装成 Actor，再远程调用每个 Actor 的 `run_train_fn` 方法。

| 跟踪顺序 | 这一层做了什么 | 本地 Ray 2.61.0 源码位置 |
| --- | --- | --- |
| ① [构造 TorchTrainer](code/train_local.py#L33) | 保存 `train_worker` 函数对象和配置。调试器验证 `trainer.train_loop_per_worker is train_worker` 为 `True` | `api/data_parallel_trainer.py:91` |
| ② [调用 fit()](code/train_local.py#L43) | 把函数和配置封装进无参闭包 `train_fn`，通过 `ray.put` 存储，得到引用 | `api/data_parallel_trainer.py:171`、`_internal/util.py:83–98, 131–138` |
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

主进程的调试器只能直接跟进 Driver 调用栈。要观察 [train_worker](code/train.py#L28) 内的局部变量，需要把调试器附加到训练进程。

| 进度 | 代码位置 | 要验证的问题 |
| --- | --- | --- |
| 暂停位置 | [第 29 行](code/train.py#L29) | PyTorch 进程组在哪里初始化？两个进程的 `dist.get_rank()` 和 `dist.get_world_size()` 分别返回什么？ |
| 待调试 | [第 30–46 行](code/train.py#L30) | `prepare_data_loader`、`prepare_model` 分别做了什么？`set_epoch` 如何影响每轮的采样顺序？ |
| 待调试 | [第 49–53 行](code/train.py#L49) | 输入和损失不同，为什么分布式数据并行（DDP）在 `backward()` 后得到一致的梯度？执行 `step()` 后参数是否一致？ |
| 待调试 | [第 58–74 行](code/train.py#L58) | 显式的 `all_reduce` 和 `all_gather_object` 各自汇总什么？与反向传播时的梯度同步有什么区别？ |
| 待调试 | [第 83–91 行](code/train.py#L83) 和 [第 113–122 行](code/train.py#L113) | 为什么每个进程都调用 `train.report`，只有 rank 0 写检查点？Driver 怎样重载模型并评估？ |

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
| [debug_batch.py](code/debug_batch.py) | 用 Ray Core 提交两个取样本编号的 Task，在主进程复算一次参数更新 | 看到了两个 `ObjectRef`、两组样本编号、损失、梯度和更新前后的权重 |
| [train_local.py](code/train_local.py) | 在一个 Ray 节点上启动两个 CPU 训练进程，共用 [train_worker](code/train.py#L28) | 在 PyCharm 单步调试了 Driver，结合 Ray 任务记录和 Worker 日志验证了两次分发、六轮训练和模型重载 |
| [train.py 的 main()](code/train.py#L94) | 在此前的 [Docker 实验](../compose.yaml) 中连接已有集群，用 `STRICT_SPREAD` 把两个训练进程放到不同节点 | 已验证跨容器训练。三个容器共享同一台物理机，尚未测量多机加速比 |

### 第一批样本和第一次参数更新

学习任务是用两个特征拟合 `y = 3 × x₁ − 2 × x₂ + 0.5 + 噪声`。[samples()](code/train.py#L21) 生成合成数据，训练集有 4,096 条，测试集用另一个种子生成 1,024 条。目标参数是 `[3, -2, 0.5]`。

#### 为什么独立打乱却不会重复？

[first_ids(rank)](code/debug_batch.py#L12) 接收整数 `0` 或 `1`，返回 64 个样本编号。两个采样器用相同的默认种子 `0` 和相同的 `epoch=1`，独立生成同一份随机排列，再按**排列位置**切片。

| 第 1 轮 | 开头的样本编号 | 整轮数量 |
| --- | --- | ---: |
| 完整排列 | 1061, 1635, 3924, 4082, 227, 1726 | 4,096 |
| rank 0 取 `indices[0::2]` | 1061, 3924, 227 | 2,048 |
| rank 1 取 `indices[1::2]` | 1635, 4082, 1726 | 2,048 |

用两个独立 Python 进程验证过，首批合计 128 个编号，交集为 0。整轮合计 4,096 个不同编号。这里样本数恰好能被进程数整除。不能整除时，`DistributedSampler` 默认会补齐部分编号，`drop_last=True` 则会舍弃尾部。

#### 模型究竟更新了几次？

[调试版第 31–39 行](code/debug_batch.py#L31) 在主进程计算两批等大样本的平均损失，调用一次 `backward()` 和一次 `step()`。第一批损失分别为 `4.775331` 和 `4.632288`。第一个权重按 SGD 规则更新为 `0.540610 − 0.05 × (−1.650458) ≈ 0.623133`。

完整训练中，每个进程每步读取 64 条，两个进程合计 128 条。每轮同步更新 `4096 ÷ 128 = 32` 次，六轮共 192 次。两个进程各自应用同一份平均梯度。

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

脚本移到 `ray/code/` 后，[train_local.py 第 11 行](code/train_local.py#L11) 已改为从同目录的 `train` 模块导入。`debug_batch.py` 和 `debug_actor.py` 均已在本机复跑通过。

> **训练路径备忘**　[第 32 行](code/train_local.py#L32) 的输出位置现在指向 `ray/results/`。[Compose 第 11 行](../compose.yaml#L11) 仍指向旧路径 `./ray/train.py`。上表记录的是移动前已完成的训练实验。

调试 Ray Train 时，在 [train_local.py](code/train_local.py) 第 30、43、44 行设置断点。第 43 行执行前用 **Alt+F8** 检查 `trainer.train_loop_per_worker is train_worker`。第 44 行执行前查看 `result.metrics["workers"]` 和 `result.metrics["history"]`。执行完评估后再次停在第 30 行，表示即将退出 `with`，按 **F9** 继续即可关闭本机 Ray。

三个本机入口都使用 [Dashboard 8266](http://127.0.0.1:8266)，请依次运行。
