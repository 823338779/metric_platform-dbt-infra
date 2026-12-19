# Ray 学习进度

**2026-12-19 · 普通 Python 函数如何在两个训练进程中执行**

已在 Windows 的 PyCharm 中跑通单机双进程训练，并从 `trainer.fit()` 跟踪到 Ray Train 分发训练函数的位置。最近一次实验确认了 Worker 怎样恢复 `train.train_worker`。**下次从 [train.py 第 28 行](code/train.py#L28) 继续，观察每个进程拿到函数后，如何分数据、建模型和同步梯度。**

本机使用 Python 3.12.14、Ray 2.61.0、PyTorch 2.12.1+cpu 和 Gloo。当前学习以本机为主，无需启动 Docker。环境和运行命令见 [README](../README.md)。

## 1. 已经走过的三个实验

| 实验 | 做了什么 | 验证到哪一步 |
| --- | --- | --- |
| [debug_batch.py](code/debug_batch.py) | 用 Ray Core 提交两个取样本编号的 Task，在主进程复算一次参数更新 | 看到了两个 `ObjectRef`、两组样本编号、损失、梯度和更新前后的权重 |
| [train_local.py](code/train_local.py) | 在一个 Ray 节点上启动两个 CPU 训练进程，共用 [train_worker](code/train.py#L28) | 在 PyCharm 单步调试了 Driver，结合 Ray 任务记录和 Worker 日志验证了两次分发、六轮训练和模型重载 |
| [train.py 的 main()](code/train.py#L94) | 在此前的 [Docker 实验](../compose.yaml) 中连接已有集群，用 `STRICT_SPREAD` 把两个训练进程放到不同节点 | 已验证跨容器训练。三个容器共享同一台物理机，尚未测量多机加速比 |

**节点、进程和任务如何区分？** 节点提供 CPU 等资源，Worker 是执行代码的进程，Task 是一次函数调用。两个短 Task 可以复用同一进程。在 [train_local.py 第 35–36 行](code/train_local.py#L35)，`expected_nodes=1` 供训练函数校验节点数，`num_workers=2` 指定启动两个训练进程，各自拥有模型副本。

## 2. 从第一批编号到第一次参数更新

学习任务是用两个特征拟合 `y = 3 × x₁ − 2 × x₂ + 0.5 + 噪声`。[samples()](code/train.py#L21) 生成合成数据，训练集有 4,096 条，测试集用另一个种子生成 1,024 条。目标参数是 `[3, -2, 0.5]`。

### 为什么独立打乱却不会重复？

[first_ids(rank)](code/debug_batch.py#L12) 接收整数 `0` 或 `1`，返回 64 个样本编号。两个采样器用相同的默认种子 `0` 和相同的 `epoch=1`，独立生成同一份随机排列，再按**排列位置**切片。

| 第 1 轮 | 开头的样本编号 | 整轮数量 |
| --- | --- | ---: |
| 完整排列 | 1061, 1635, 3924, 4082, 227, 1726 | 4,096 |
| rank 0 取 `indices[0::2]` | 1061, 3924, 227 | 2,048 |
| rank 1 取 `indices[1::2]` | 1635, 4082, 1726 | 2,048 |

用两个独立 Python 进程验证过，首批合计 128 个编号，交集为 0。整轮合计 4,096 个不同编号。这里样本数恰好能被进程数整除。不能整除时，`DistributedSampler` 默认会补齐部分编号，`drop_last=True` 则会舍弃尾部。

### 模型究竟更新了几次？

[调试版第 31–39 行](code/debug_batch.py#L31) 在主进程计算两批等大样本的平均损失，调用一次 `backward()` 和一次 `step()`。第一批损失分别为 `4.775331` 和 `4.632288`。第一个权重按 SGD 规则更新为 `0.540610 − 0.05 × (−1.650458) ≈ 0.623133`。

完整训练中，每个进程每步读取 64 条，两个进程合计 128 条。每轮同步更新 `4096 ÷ 128 = 32` 次，六轮共 192 次。两个进程各自应用同一份平均梯度。

## 3. 两条调用路径，谁在调用 remote？

### Ray Core 直接提交函数

1. [第 12 行](code/debug_batch.py#L12) **定义函数时**，`@ray.remote` 把原始函数包装成 `RemoteFunction` 实例。带配置的 `@ray.remote(num_cpus=1)` 会先用 `functools.partial` 固定配置，随后由 Python 传入原函数。
2. [第 22 行](code/debug_batch.py#L22) **提交任务时**，`first_ids.remote(rank)` 通过实例属性 `self.remote = _remote_proxy` 进入 `_remote()`，最终调用 `submit_task()`。Ray 根据依赖和资源安排执行，主进程先拿到结果引用。
3. [第 23 行](code/debug_batch.py#L23) **取回结果时**，`ray.get(refs)` 按引用列表的顺序取回两个结果，必要时等待。即使主进程暂停在这一行，任务也可能已经完成。

读源码时遇到的 Python 知识点包括函数对象、装饰器、闭包、`__call__`、`@wraps` 和偏函数。`Union[RemoteFunction, ActorClass]` 表示返回值可能是这两种类型中的一种，`@overload` 描述不同的调用签名。PyCharm 如果跳到 `ActorClass.remote`，可以用 `first_ids.remote.__code__.co_name` 验证实际入口为 `_remote_proxy`。复习时可对照项目里的[带参数装饰器](../pythonStudy/decorator/03_decorator_with_args.py)和[装饰器返回对象](../pythonStudy/decorator/04_non_function_return.py)。

### Ray Train 分发普通训练函数

**`train_worker` 是普通 Python 函数。** Ray Train 在内部把 `RayTrainWorker` 类包装成 Actor，再远程调用每个 Actor 的 `run_train_fn` 方法。

| 跟踪顺序 | 这一层做了什么 | 本地 Ray 2.61.0 源码位置 |
| --- | --- | --- |
| ① [构造 TorchTrainer](code/train_local.py#L33) | 保存 `train_worker` 函数对象和配置。调试器验证 `trainer.train_loop_per_worker is train_worker` 为 `True` | `api/data_parallel_trainer.py:91` |
| ② [调用 fit()](code/train_local.py#L43) | 把函数和配置封装进无参闭包 `train_fn`，通过 `ray.put` 存储，得到引用 | `api/data_parallel_trainer.py:171`、`_internal/util.py:83–98, 131–138` |
| ③ 启动控制器 | Driver 创建 `TrainController` Actor，调用 `controller.run.remote()` | `api/data_parallel_trainer.py:257–275` |
| ④ 分发到两个进程 | 控制器创建两个训练 Actor，依次提交 `worker.actor.run_train_fn.remote(train_fn_ref)` | `_internal/execution/worker_group/worker_group.py:524–536, 421–425` |
| ⑤ Worker 执行 | 各自用 `train_fn_ref.get()` 取回函数，在训练线程中调用 `train_fn()`，最终执行 `train_worker(config)` | `_internal/execution/worker_group/worker.py:155–193` |

表中的源码位置相对于 `../.venv/Lib/site-packages/ray/train/v2`。第 ④、⑤ 步结合源码、任务记录和进程日志确认，尚未把 PyCharm 调试器附加到 Worker 内部。

### Worker 怎样知道原始函数的内容？

最近一次跨进程实验区分了两类引用。

- **Ray 的对象引用**让多个 Worker 取回同一份包装函数。这里的闭包携带训练配置 `{"expected_nodes": 1}`，两个进程各自通过 `dist.get_rank()` 获得编号。
- **cloudpickle 的按引用序列化**让 Python 根据模块名和函数名恢复可导入的顶层函数。本机单独序列化 `train.train_worker` 得到 37 字节，记录了 `train` 和 `train_worker`。反序列化包装函数时，能导入项目的子进程成功恢复了函数，无法导入项目的子进程报 `ModuleNotFoundError: No module named 'train'`。

因此，部署到其他机器时还要确保 Worker 能导入项目代码和依赖。早先的 Docker 实验通过挂载 `code/train.py` 让各容器读取同一份代码。

## 4. 训练结果和验证依据

| 记录 | 节点与进程 | 第 1 轮 → 第 6 轮训练 MSE | 测试 MSE |
| --- | --- | --- | ---: |
| `local-20261219-155120` · PyCharm 单步调试 | 1 个节点，rank 0 的 PID 为 28992，rank 1 为 23936 | 1.888559 → 0.010090 | 0.009957 |
| `local-20261219-160459` · 本机复跑 | 1 个节点，PID 为 8504 和 12832 | 1.888559 → 0.010090 | 0.009957 |
| `ddp-20261219-035058` · Docker 实验 | 2 个训练节点 | 1.888559 → 0.010090 | 0.009957 |

两个训练进程的最终参数一致，约为 `[2.994404, -2.002376, 0.500053]`。每轮脚本都检查了样本计数、进程数、节点数和参数一致性。最后由 rank 0 保存 `model.pt`，Driver 重载并验证测试 MSE 小于 `0.02`。

原始报告保存在本机 `results/<记录名>/summary.json`。该目录已被 Git 忽略，换机器后可以重新运行生成。PID 每次都会变化。

## 5. 下次打开 PyCharm 从哪里继续

**优先跟进 [train_worker 第 28–53 行](code/train.py#L28)**。先观察一批数据在每个进程中的变化，再看整轮汇总。主进程的单步调试只能直接跟进 Driver 调用栈，进入 Worker 需要单独附加调试器。

| 位置 | 下一次要验证的问题 |
| --- | --- |
| [train.py 第 29–35 行](code/train.py#L29) | `dist.get_rank()` 从哪里取得编号？`prepare_data_loader` 和 `prepare_model` 分别包装了什么？ |
| [train.py 第 49–53 行](code/train.py#L49) | 两个 rank 的输入和损失不同，为什么 `loss.backward()` 后梯度一致，`optimizer.step()` 后参数也一致？ |
| [train.py 第 58–74 行](code/train.py#L58) | 区分 DDP 在反向传播时的梯度同步，以及这里显式调用 `all_reduce` 汇总误差和样本计数的用途。 |
| [train.py 第 83–91 行](code/train.py#L83) | 为什么每个进程都调用 `train.report`，最后只有 rank 0 写检查点？ |

要复现本次调试，在 [train_local.py](code/train_local.py) 第 30、43、44 行设置断点。第 43 行执行前用 **Alt+F8** 检查 `trainer.train_loop_per_worker is train_worker`。第 44 行执行前查看 `result.metrics["workers"]` 和 `result.metrics["history"]`。执行完评估后再次停在第 30 行，表示即将退出 `with`，按 **F9** 继续即可关闭本机 Ray。

两个本机入口都使用 [Dashboard 8266](http://127.0.0.1:8266)，请依次运行。退出 `with start_ray()` 时，Python 自动调用上下文管理器的清理逻辑。需要读取 Dashboard 地址时，可以写成 `with start_ray() as ctx`，再查看 `ctx.dashboard_url`。
