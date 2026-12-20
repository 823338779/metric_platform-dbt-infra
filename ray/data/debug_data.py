"""Ray Data 第一课。在 PyCharm 主进程里观察一条样本和一批样本。"""
import os
from collections.abc import Iterable
from typing import TypedDict, cast

import numpy as np
import ray
import torch
from numpy.typing import NDArray
from ray import data
from ray._private.worker import BaseContext

N: int = 4096
BATCH_SIZE: int = 64


class Sample(TypedDict):
    id: int
    x: NDArray[np.float32]
    y: NDArray[np.float32]


class Batch(TypedDict):
    id: NDArray[np.int64]
    x: NDArray[np.float32]
    y: NDArray[np.float32]


def main() -> None:
    x: torch.Tensor
    y: torch.Tensor
    x, y = samples(N, seed=1)
    rows: list[Sample] = [
        {"id": i, "x": x[i].numpy(), "y": y[i].numpy()} for i in range(N)
    ]
    print("第一条样本", rows[0])

    with connect_ray():
        dataset: data.Dataset = data.from_items(rows, override_num_blocks=10)
        print(f"样本数={dataset.count()}  数据块数={dataset.num_blocks()}")

        batches: Iterable[Batch] = cast(
            Iterable[Batch], dataset.iter_batches(batch_size=BATCH_SIZE, batch_format="numpy")
        )
        seen: list[int] = []
        step: int = 0
        for batch in batches:
            step += 1
            ids: NDArray[np.int64] = batch["id"]
            seen.extend(ids.tolist())
            if step == 1 or len(seen) == N:
                print(f"第 {step} 批  首尾编号={ids[0]}..{ids[-1]}  条数={len(ids)}")
                print(f"x.shape={batch['x'].shape}  y.shape={batch['y'].shape}")

        if sorted(seen) != list(range(N)):
            raise RuntimeError("样本编号有重复或遗漏")
        print(f"共 {step} 批，{len(seen)} 条样本各读取一次。")


def samples(size: int, seed: int) -> tuple[torch.Tensor, torch.Tensor]:
    """生成两列输入和一列带噪声的目标值。"""
    rng: torch.Generator = torch.Generator().manual_seed(seed)
    x: torch.Tensor = torch.rand((size, 2), generator=rng) * 2 - 1
    weights: torch.Tensor = torch.tensor([[3.0], [-2.0]])
    noise: torch.Tensor = 0.1 * torch.randn((size, 1), generator=rng)
    y: torch.Tensor = x @ weights + 0.5 + noise
    return x, y


def connect_ray() -> BaseContext:
    """优先连接常驻集群。没有运行中的集群时，仍可独立调试。"""
    try:
        return ray.init(address="auto", log_to_driver=False)
    except ConnectionError:
        return ray.init(address="local", num_cpus=3, include_dashboard=True, dashboard_port=8266, log_to_driver=False)


if __name__ == "__main__":
    if os.name == "nt":
        # 避免 Windows 非 ASCII 主机名导致本地 Ray 注册失败。
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    main()
