"""在 PyCharm 直接运行。单机 Ray Train、CPU 版 PyTorch DDP。"""
import os
from datetime import datetime
from pathlib import Path

import ray
from ray import train
from ray._private.worker import BaseContext
from ray.train.torch import TorchTrainer

from train import evaluate, train_worker


def start_ray() -> BaseContext:
    # Windows 的非 ASCII 主机名会让 raylet 注册失败，别名只对本次进程树生效。
    if os.name == "nt":
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    try:
        return ray.init(address="auto", log_to_driver=False)
    except ConnectionError:
        # 没启动常驻集群时，仍可在 PyCharm 里独立运行。
        return ray.init(
            address="local", num_cpus=3, include_dashboard=True, dashboard_port=8266, log_to_driver=False
        )


def main():
    # 退出 with 时断开连接，常驻集群继续运行。
    with start_ray():
        print("Ray CPU:", ray.cluster_resources()["CPU"])
        output: Path = Path(__file__).resolve().parents[1] / "results"
        trainer = TorchTrainer(
            train_worker,
            train_loop_config={"expected_nodes": 1},
            scaling_config=train.ScalingConfig(num_workers=3, use_gpu=False),
            run_config=train.RunConfig(
                storage_path=output.as_posix(),
                name=datetime.now().strftime("local-%Y%m%d-%H%M%S"),
            ),
        )
        print(f"Training with {trainer.scaling_config.num_workers} CPU workers on this PC...")
        result = trainer.fit()
        evaluate(result)


if __name__ == "__main__":
    main()
