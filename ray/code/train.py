"""用两个 Ray 训练进程和 PyTorch DDP 拟合 y = 3*x1 - 2*x2 + 0.5 + 噪声。"""

import json
import os
import tempfile
from datetime import datetime
from pathlib import Path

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


def train_worker(config):
    rank = dist.get_rank()
    torch.manual_seed(42)
    # 两边生成相同的训练集，分布式采样器决定各自实际读取的行。
    dataset = TensorDataset(torch.arange(N), *samples(N, seed=1))
    loader = prepare_data_loader(DataLoader(dataset, batch_size=64, shuffle=True))
    model = prepare_model(nn.Linear(2, 1))
    optimizer = torch.optim.SGD(model.parameters(), lr=0.05)
    node = {
        "rank": rank,
        "pid": os.getpid(),
        "ip": ray.util.get_node_ip_address(),
        "node_id": ray.get_runtime_context().get_node_id(),
    }
    print(f"rank={rank} pid={node['pid']} ip={node['ip']} backend={dist.get_backend()}")

    history = []
    for epoch in range(1, EPOCHS + 1):
        loader.sampler.set_epoch(epoch)
        seen = []
        squared_error = torch.zeros(())
        for ids, x, y in loader:
            optimizer.zero_grad()
            loss = nn.functional.mse_loss(model(x), y)
            loss.backward()  # DDP 在反向传播时同步梯度。
            optimizer.step()
            squared_error += loss.detach() * len(ids)
            seen.extend(ids.tolist())

        # 汇总两边的误差，逐个样本检查是否恰好参与了一次训练。
        dist.all_reduce(squared_error)
        counts = torch.bincount(torch.tensor(seen), minlength=N)
        dist.all_reduce(counts)
        if not torch.all(counts == 1):
            raise RuntimeError("本轮有样本遗漏或重复")

        params = nn.utils.parameters_to_vector(model.parameters()).detach()
        workers = [None] * dist.get_world_size()
        dist.all_gather_object(workers, {**node, "rows": len(seen), "params": params.tolist()})
        if len({w["node_id"] for w in workers}) != config["expected_nodes"]:
            raise RuntimeError("训练进程所在的节点数与配置不一致")
        if len({(w["node_id"], w["pid"]) for w in workers}) != 2:
            raise RuntimeError("需要两个独立的训练进程")
        if any(w["rows"] != N // 2 for w in workers):
            raise RuntimeError("两边的样本数不等")
        if workers[0]["params"] != workers[1]["params"]:
            raise RuntimeError("两个训练进程的模型参数不一致")

        mse = squared_error.item() / N
        history.append(mse)
        if rank == 0:
            print(
                f"epoch={epoch} train_mse={mse:.6f} "
                f"rows={workers[0]['rows']}+{workers[1]['rows']} synced=yes"
            )
        # 每轮所有进程都上报指标，最后只由 rank 0 写一份模型。
        metrics = {"train_mse": mse}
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
