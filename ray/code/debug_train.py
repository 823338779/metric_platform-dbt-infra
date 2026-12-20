"""在 PyCharm 主进程观察 rank 1 的训练，用本地计算模拟其余两个进程的梯度。"""

from collections.abc import Iterator, Sequence
from typing import TypeAlias

import torch
from torch import nn
from torch.utils.data import DataLoader, DistributedSampler, TensorDataset

from train import EPOCHS, N, samples

RANK: int = 1
WORLD_SIZE: int = 3
Batch: TypeAlias = Sequence[torch.Tensor]


def make_loader(dataset: TensorDataset, rank: int, epoch: int) -> DataLoader[Batch]:
    # 本地没有进程组，显式告诉采样器当前编号和进程总数。
    sampler: DistributedSampler[int] = DistributedSampler(
        dataset, num_replicas=WORLD_SIZE, rank=rank, shuffle=True
    )
    sampler.set_epoch(epoch)
    return DataLoader(dataset, batch_size=64, sampler=sampler)


def simulate_ddp(model: nn.Linear, batch0: Batch, batch2: Batch, batch_rows: int) -> None:
    """在 rank 1 的梯度上累加另外两份梯度，再取平均。此时模型参数还没更新。"""
    for rank, batch in ((0, batch0), (2, batch2)):
        _, x, y = batch
        rows: int = len(range(rank, batch_rows, WORLD_SIZE))
        error_sum: torch.Tensor = nn.functional.mse_loss(model(x[:rows]), y[:rows], reduction="sum")
        (error_sum * (WORLD_SIZE / batch_rows)).backward()
    for parameter in model.parameters():
        assert parameter.grad is not None
        parameter.grad.div_(WORLD_SIZE)


def train_one_epoch(
    dataset: TensorDataset, model: nn.Linear, optimizer: torch.optim.SGD, epoch: int
) -> None:
    loader: DataLoader[Batch] = make_loader(dataset, RANK, epoch)
    batches: Iterator[tuple[Batch, Batch, Batch]] = zip(
        make_loader(dataset, 0, epoch), loader, make_loader(dataset, 2, epoch), strict=True
    )
    remaining: int = N
    seen: list[int] = []
    for step, (batch0, batch1, batch2) in enumerate(batches, start=1):
        ids, x, y = batch1
        batch_rows: int = min(remaining, len(ids) * WORLD_SIZE)
        local_rows: int = len(range(RANK, batch_rows, WORLD_SIZE))
        remaining -= batch_rows
        valid_ids: torch.Tensor = ids[:local_rows]
        padding_ids: torch.Tensor = ids[local_rows:]
        if len(padding_ids):
            print(f"epoch={epoch} step={step} 有效={local_rows} 补位={padding_ids.tolist()}")

        optimizer.zero_grad()
        prediction: torch.Tensor = model(x[:local_rows])
        target: torch.Tensor = y[:local_rows]
        error_sum: torch.Tensor = nn.functional.mse_loss(prediction, target, reduction="sum")
        loss: torch.Tensor = error_sum * (WORLD_SIZE / batch_rows)
        loss.backward()  # 此时只有 rank 1 的梯度。
        simulate_ddp(model, batch0, batch2, batch_rows)  # 用 F8 跳过，观察平均后的梯度。
        optimizer.step()
        seen.extend(valid_ids.tolist())

    assert len(seen) == len(set(seen)) == len(range(RANK, N, WORLD_SIZE))
    params: list[float] = nn.utils.parameters_to_vector(model.parameters()).tolist()
    print(f"rank={RANK} 有效样本={len(seen)} 参数={params}")


def main() -> None:
    torch.manual_seed(42)
    dataset: TensorDataset = TensorDataset(torch.arange(N), *samples(N, seed=1))
    model: nn.Linear = nn.Linear(2, 1)
    optimizer: torch.optim.SGD = torch.optim.SGD(model.parameters(), lr=0.05)
    for epoch in range(1, EPOCHS + 1):
        train_one_epoch(dataset, model, optimizer, epoch)

    x_test: torch.Tensor
    y_test: torch.Tensor
    x_test, y_test = samples(1024, seed=2)
    with torch.no_grad():
        test_mse: float = nn.functional.mse_loss(model(x_test), y_test).item()
    assert test_mse < 0.02
    print(f"PASS  test_mse={test_mse:.6f}")


if __name__ == "__main__":
    main()
