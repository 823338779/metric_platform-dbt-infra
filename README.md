# 在 PyCharm 本机运行 Ray Train

这个项目的 PyCharm 解释器是 `.venv\Scripts\python.exe`。本机入口为 [train_local.py](ray/code/train_local.py)，当前使用一个节点、三个 CPU 训练进程。直接运行 `ray/code/train.py` 会寻找已有的双节点集群。

## 第一步，运行完整训练

在 PyCharm 中右键 `ray/code/train_local.py`，选择 **Run 'train_local'**。出现 `PASS` 后，打开控制台列出的 `ray/results/local-.../summary.json`。

1. 第 19–25 行的 `ray.init` 启动本机 Ray，声明三个逻辑 CPU。Windows 主机名的兼容设置只在这次 Python 进程和它的子进程里生效。
2. 第 33–43 行的 `TorchTrainer` 启动三个训练进程，调用 [train.py](ray/code/train.py#L38) 中的 `train_worker`。报告里三个 `node_id` 相同，三个 `pid` 不同，说明它们在同一个节点上独立运行。
3. 三个进程每轮分别使用 1,366、1,365、1,365 条有效样本。前 21 步每步合计 192 条，最后一步[排除采样器补齐的两条记录](ray/code/train.py#L71)，共 64 条。每轮同步更新 22 次，六轮共 132 次。
4. 驱动进程在第 44 行调用 `evaluate`，重新加载模型，使用另外 1,024 条样本测试。可在这一行打断点，展开 `result.metrics` 和 `result.checkpoint`。

两个本机脚本请依次运行。它们各自启动本机 Ray，退出 `with start_ray()` 时关闭。期间可打开 [本机 Dashboard](http://127.0.0.1:8266) 查看 Worker 日志。若要求登录，在本机终端用 `.\.venv\Scripts\ray.exe get-auth-token` 读取令牌，仅用于本机登录。

## 第二步，单步调试第一批数据

[debug_batch.py](ray/code/debug_batch.py) 保留原来的双进程采样示例，独立于本机训练的 Worker 数量。在第 22 行左侧点出红点，右键文件选择 **Debug 'debug_batch'**。蓝色高亮是下一条要执行的语句。用 **F8** 执行当前行，用 **Alt+F8** 查看表达式，用 **F9** 继续到下一个断点或结束。

| 走过的行 | 观察什么 | 本机实测 |
| --- | --- | --- |
| 22 | `first_ids.remote(...)` 提交两个任务，展开 `refs` | 两个 ObjectRef，表示未来可取的结果 |
| 23 | `ray.get(refs)` 等待并取回编号，查看 `ids0[:3]` 与 `ids1[:3]` | `[1061, 3924, 227]` 和 `[1635, 4082, 1726]` |
| 25–28 | 查看 `x.shape` 和 `y.shape` | 4,096 行，两个输入特征、一个目标值 |
| 31–34 | 查看 `loss0.item()` 与 `loss1.item()` | 4.775331 和 4.632288 |
| 35–37 | 展开 `before` 和 `gradient` | 第一个权重 0.540610，平均梯度 −1.650458 |
| 38–39 | 查看 `after` | 更新后为 0.623133 |

第 22 行是列表推导式，F8 可能在同一行分别停到 `rank=0` 和 `rank=1`。第 23 行之后可能先回到第 21 行退出上下文，再按一次 F8 即可。

**任务和进程有什么区别？** 第 12 行的 `@ray.remote` 让函数可以交给 Ray 调度。这里两个取编号的短任务可能复用同一进程。接下来，主进程计算两份等大批次的平均损失并求导，便于观察。完整训练则通过两个独立进程执行 DDP，主进程断点无法直接进入远端的 `train_worker`。

**自己验证一次**　取回编号后，用 Alt+F8 求值 `len(set(ids0) & set(ids1))`。结果应为 0，说明第一批没有重叠。完整训练还会逐轮检查全部 4,096 个编号。

如需重新创建相同环境，在项目目录使用 Python 3.12 和 uv 执行以下命令。已配置好的解释器可跳过。

```powershell
uv venv --python 3.12
uv pip install --index https://download.pytorch.org/whl/cpu "torch==2.12.1+cpu"
uv pip install "ray[default,train]==2.61.0"
```

# 用 Docker 和 Ray Train 做双节点训练

在一台电脑上启动三个 Linux 容器。Ray 负责安排进程，PyTorch 的分布式数据并行（DDP）通过 Gloo 在两个 Worker 之间同步梯度。整个实验用 CPU，训练数据由脚本生成。

```text
PowerShell ──提交作业──▶ Head（调度、Dashboard、加载模型测试）
                         ├── Worker A（每步 64 条样本）─┐
                         └── Worker B（每步 64 条样本）─┴─ 每步同步梯度
三个容器共享 /results，对应本机的 .\results
```

## 1. 启动并确认节点

在项目目录打开 PowerShell。第一次构建会下载 Ray 和 CPU 版 PyTorch。宿主机只需要运行 Docker Desktop，使用 Linux 容器。

```powershell
docker compose up -d --build --wait
docker compose ps
docker compose exec head ray list nodes
```

应看到三个健康容器和三个 `ALIVE` 节点。Head 对 Ray 声明 0 个训练 CPU，两个 Worker 各声明 1 个。这样训练进程只会分配到 Worker 上。容器内部使用 6379，宿主机只映射了本机的 8265 端口。

打开 [Ray Dashboard](http://127.0.0.1:8265)。如果提示登录，在本机运行下面的命令，把令牌粘贴到 Dashboard。令牌保存在 Docker 卷中，请勿分享。

```powershell
docker compose exec head ray get-auth-token
```

## 2. 提交训练作业

```powershell
docker compose exec -T head ray job submit --address=http://127.0.0.1:8265 -- python /lab/train.py
```

命令会跟随作业输出直到结束。可以在 Dashboard 的 **Jobs** 中查看作业，或在另一个终端运行 `docker compose exec head ray status`。训练期间可看到 `2.0/2.0 CPU`，作业结束后资源会释放。修改 `ray/code/train.py` 后直接重新提交即可。

沿着 [train.py](ray/code/train.py) 阅读时，先看 `main()`，再看每个进程各自执行的 `train_worker()`。

1. `TorchTrainer` 启动两个训练进程。`STRICT_SPREAD` 要求它们位于不同节点。进程编号为 `rank=0` 和 `rank=1`，每次启动时编号与容器的对应关系可能变化。
2. 两个进程用相同种子生成 4,096 条训练样本。`prepare_data_loader` 添加分布式采样器，每轮打乱顺序后各取 2,048 条。
3. `prepare_model` 包装模型。每个进程用自己的 64 条样本计算损失，在 `loss.backward()` 期间同步梯度，再各自执行 `optimizer.step()`。合起来每步 128 条，每轮 32 步。
4. 每轮末尾的 `all_reduce` 汇总均方误差（MSE）和样本出现次数。`all_gather_object` 收集节点信息与三个参数，方便检查。逐条计数和收集完整参数只适合这个小实验。
5. 第 6 轮结束后，rank 0 保存模型权重。Head 加载模型，在另外 1,024 条样本上测试。

## 3. 查看结果

训练目标是 `y = 3 × x1 − 2 × x2 + 0.5 + 噪声`。脚本输出 `PASS` 前会检查两个节点 ID 不同、每轮样本无遗漏无重复、两份参数完全一致、测试 MSE 小于 0.02。

```powershell
$run = Get-ChildItem .\results -Directory -Filter 'ddp-*' | Sort-Object Name -Descending | Select-Object -First 1
Get-Content -LiteralPath (Join-Path $run.FullName 'summary.json') -Raw
Get-ChildItem -LiteralPath $run.FullName -Recurse -Filter model.pt
```

查看 `summary.json` 中两个 Worker 的 `params`。依次是两个特征的权重和偏置，应接近 `[3, -2, 0.5]`。本机实测训练 MSE 从 1.88856 降至 0.01009，测试 MSE 约为 0.00996。若终端合并或重复显示某些行，以报告中的 6 个训练指标为准。

## 4. 停止和复跑

```powershell
docker compose down
```

这会移除本实验的容器和网络，保留镜像、认证卷和本机结果。下次运行 `docker compose up -d --wait`，再提交作业。每次训练都会生成独立的结果目录。

如果脚本提示缺少训练节点，先检查 `docker compose ps` 和 `docker compose logs --tail=40 worker`，再运行 `docker compose up -d --wait` 恢复两个 Worker。

实验验证了跨容器训练和模型重载。三个容器共享同一台物理机，运行时长不能用来衡量真实多机加速比。检查点只保存模型权重，未演练中途故障续训。

关于数据分片和模型包装，可对照 [Ray Train 的 PyTorch 教程](https://docs.ray.io/en/latest/train/getting-started-pytorch.html)。关于共享目录和模型保存，可参阅 [Ray Train 检查点指南](https://docs.ray.io/en/latest/train/user-guides/checkpoints.html)。
