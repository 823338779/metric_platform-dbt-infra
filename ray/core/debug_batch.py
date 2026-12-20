"""在 PyCharm 主进程里逐行复算双进程训练的第一次更新。"""

import ray
import torch
from torch import nn
from torch.utils.data import DistributedSampler

from train import N, samples
from train_local import start_ray


@ray.remote
def first_ids(rank):
    # 重现 train_worker 的第一轮分片顺序，每个分片取第一批。
    sampler = DistributedSampler(range(N), num_replicas=2, rank=rank, shuffle=True)
    sampler.set_epoch(1)
    return list(sampler)[:64]


def main():
    with start_ray():
        refs = [first_ids.remote(rank) for rank in range(2)]
        ids0, ids1 = ray.get(refs)

    torch.manual_seed(42)
    x, y = samples(N, seed=1)
    model = nn.Linear(2, 1)
    optimizer = torch.optim.SGD(model.parameters(), lr=0.05)

    # 两批大小相同。对两个损失的平均值求导，等价于 DDP 求平均梯度。
    optimizer.zero_grad()
    loss0 = nn.functional.mse_loss(model(x[ids0]), y[ids0])
    loss1 = nn.functional.mse_loss(model(x[ids1]), y[ids1])
    loss = (loss0 + loss1) / 2
    loss.backward()
    before = model.weight[0, 0].item()
    gradient = model.weight.grad[0, 0].item()
    optimizer.step()
    after = model.weight[0, 0].item()
    print(f"IDs: {ids0[:3]} / {ids1[:3]}")
    print(f"loss: {loss0.item():.6f} / {loss1.item():.6f}")
    print(f"w1: {before:.6f} -> {after:.6f}  gradient={gradient:.6f}")


if __name__ == "__main__":
    main()
