"""用 Ray Train 和 PyTorch DDP 拟合 y = 3*x1 - 2*x2 + 0.5 + 噪声。"""

import json
import os
import tempfile
from datetime import datetime
from pathlib import Path
from typing import TypedDict

import ray
import torch
import torch.distributed as dist
from ray import train
from ray.train.torch import TorchTrainer, prepare_data_loader, prepare_model
from torch import nn
from torch.utils.data import DataLoader, TensorDataset

N = 4096
EPOCHS = 6


def samples(size, seed):
    rng = torch.Generator().manual_seed(seed)
    x = torch.rand(size, 2, generator=rng) * 2 - 1
    y = x @ torch.tensor([[3.0], [-2.0]]) + 0.5
    return x, y + 0.1 * torch.randn(size, 1, generator=rng)


class WorkerReport(TypedDict):
    rank: int
    pid: int
    ip: str
    node_id: str
    rows: int
    params: list[float]


def train_worker(config: dict[str, int]) -> None:
    rank: int = dist.get_rank()
    world_size: int = dist.get_world_size()
    torch.manual_seed(42)

    dataset: TensorDataset = TensorDataset(torch.arange(N), *samples(N, seed=1))
    loader: DataLoader[list[torch.Tensor]] = prepare_data_loader(
        DataLoader(dataset, batch_size=64, shuffle=True)
    )
    model: nn.Module = prepare_model(nn.Linear(2, 1))
    optimizer: torch.optim.SGD = torch.optim.SGD(model.parameters(), lr=0.05)
    print(f"rank={rank} pid={os.getpid()} ip={ray.util.get_node_ip_address()} backend={dist.get_backend()}")

    history: list[float] = []
    for epoch in range(1, EPOCHS + 1):
        loader.sampler.set_epoch(epoch)
        mse, seen = train_one_epoch(loader, model, optimizer, rank, world_size)
        workers: list[WorkerReport] = check_epoch(model, seen, config["expected_nodes"])
        history.append(mse)
        report_epoch(rank, model, history, workers)


def train_one_epoch(
    loader: DataLoader[list[torch.Tensor]],
    model: nn.Module,
    optimizer: torch.optim.SGD,
    rank: int,
    world_size: int,
) -> tuple[float, list[int]]:
    """训练一轮，返回全局均方误差和本进程实际使用的样本编号。"""
    seen: list[int] = []
    squared_error: torch.Tensor = torch.zeros(())
    remaining: int = N
    for ids, x, y in loader:
        # 采样器轮流给各 rank 分发样本，末批只保留补齐前的有效位置。
        batch_rows: int = min(remaining, len(ids) * world_size)
        local_rows: int = len(range(rank, batch_rows, world_size))
        remaining -= batch_rows
        optimizer.zero_grad()
        error_sum: torch.Tensor = nn.functional.mse_loss(
            model(x[:local_rows]), y[:local_rows], reduction="sum"
        )
        # DDP 会对各进程的梯度取平均。按全局有效样本数归一化，末批每条样本权重相同。
        loss: torch.Tensor = error_sum * (world_size / batch_rows)
        loss.backward()  # DDP 在反向传播时同步梯度。
        optimizer.step()
        squared_error += error_sum.detach()
        seen.extend(ids[:local_rows].tolist())

    dist.all_reduce(squared_error)
    return squared_error.item() / N, seen


def check_epoch(model: nn.Module, seen: list[int], expected_nodes: int) -> list[WorkerReport]:
    """检查每条样本恰好用了一次，再核对各进程的分片和模型参数。"""
    counts: torch.Tensor = torch.bincount(torch.tensor(seen, dtype=torch.long), minlength=N)
    dist.all_reduce(counts)
    if not torch.all(counts == 1):
        raise RuntimeError("本轮有样本遗漏或重复")

    world_size: int = dist.get_world_size()
    worker: WorkerReport = {
        "rank": dist.get_rank(),
        "pid": os.getpid(),
        "ip": ray.util.get_node_ip_address(),
        "node_id": ray.get_runtime_context().get_node_id(),
        "rows": len(seen),
        "params": nn.utils.parameters_to_vector(model.parameters()).detach().tolist(),
    }
    reports: list[WorkerReport | None] = [None] * world_size
    dist.all_gather_object(reports, worker)
    workers: list[WorkerReport] = [w for w in reports if w is not None]
    if len({w["node_id"] for w in workers}) != expected_nodes:
        raise RuntimeError("训练进程所在的节点数与配置不一致")
    if len({(w["node_id"], w["pid"]) for w in workers}) != world_size:
        raise RuntimeError(f"需要 {world_size} 个独立的训练进程")
    if any(w["rows"] != len(range(w["rank"], N, world_size)) for w in workers):
        raise RuntimeError("训练进程的有效样本数与分片不符")
    if any(w["params"] != worker["params"] for w in workers):
        raise RuntimeError("训练进程的模型参数不一致")
    return workers


def report_epoch(
    rank: int, model: nn.Module, history: list[float], workers: list[WorkerReport]
) -> None:
    """每轮所有进程都上报指标，最后只由 rank 0 保存模型。"""
    epoch: int = len(history)
    mse: float = history[-1]
    if rank == 0:
        rows: str = "+".join(str(w["rows"]) for w in workers)
        print(f"epoch={epoch} train_mse={mse:.6f} rows={rows} synced=yes")

    metrics: dict[str, float | list[float] | list[WorkerReport]] = {"train_mse": mse}
    if rank == 0 and epoch == EPOCHS:
        metrics.update(history=history, workers=workers)
        with tempfile.TemporaryDirectory() as tmp:
            torch.save(model.module.state_dict(), Path(tmp) / "model.pt")
            train.report(metrics, checkpoint=train.Checkpoint.from_directory(tmp))
    else:
        train.report(metrics)


def main():
    ray.init(address="auto")
    nodes = [n for n in ray.nodes() if n["Alive"] and n["Resources"].get("CPU", 0) >= 1]
    if len(nodes) < 2:
        raise RuntimeError("需要两个可训练节点，请先用 docker compose exec head ray status 检查集群")

    trainer = TorchTrainer(
        train_worker,
        train_loop_config={"expected_nodes": 2},
        scaling_config=train.ScalingConfig(
            num_workers=2, use_gpu=False, placement_strategy="STRICT_SPREAD"
        ),
        run_config=train.RunConfig(
            storage_path="/results", name=datetime.now().strftime("ddp-%Y%m%d-%H%M%S")
        ),
    )
    evaluate(trainer.fit())


def evaluate(result):
    # 在驱动进程中读取检查点，用未参加训练的样本测试。
    model = nn.Linear(2, 1)
    with result.checkpoint.as_directory() as folder:
        model.load_state_dict(torch.load(Path(folder) / "model.pt", weights_only=True))
    x, y = samples(1024, seed=2)
    with torch.no_grad():
        test_mse = nn.functional.mse_loss(model(x), y).item()
    if not test_mse < 0.02:
        raise RuntimeError(f"测试误差过大，test_mse={test_mse}")

    summary = {
        "workers": result.metrics["workers"],
        "train_mse": result.metrics["history"],
        "test_mse": test_mse,
        "checkpoint": result.checkpoint.path,
    }
    path = Path(result.path) / "summary.json"
    report = json.dumps(summary, indent=2)
    path.write_text(report, encoding="utf-8")
    print(report)
    print(f"PASS  {path}")


if __name__ == "__main__":
    main()
