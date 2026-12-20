"""Ray Data 第三课。先在 PyCharm 试算一批，再用两个 Actor 离线预测配送时间。"""
import os
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import ray
from numpy.typing import NDArray
from ray import data
from ray._private.worker import BaseContext
from ray.data.block import DataBatch

ORDER_COUNT: int = 4096
FILE_COUNT: int = 8
BATCH_SIZE: int = 64


def main() -> None:
    run: Path = Path(__file__).resolve().parent / "results" / datetime.now().strftime("orders-%Y%m%d-%H%M%S-%f")
    source: Path = run / "orders"
    model: Path = run / "delivery-v1.npy"
    output: Path = run / "predictions"
    sample: pd.DataFrame = prepare_demo(source, model)

    # 先在 Driver 调试同一个类。这里的预览不会写进正式结果。
    predictor: DeliveryPredictor = DeliveryPredictor(model)
    preview: pd.DataFrame = predictor(sample)
    print("本地试算（前四单）", preview.head(4).to_string(index=False), sep="\n")

    with connect_ray():
        data.DataContext.get_current().enable_progress_bars = False
        orders: data.Dataset = data.read_parquet(source.as_posix())
        features: data.Dataset = orders.select_columns(["order_id", "km", "kg"])
        # 小文件可能被合并读取。按 512 行重新分块，让两个 Actor 都有机会取到数据。
        blocks: data.Dataset = features.repartition(target_num_rows_per_block=512)
        # 传类名。每个 Actor 创建自己的实例，后续批次复用它。
        plan: data.Dataset = blocks.map_batches(
            DeliveryPredictor,
            fn_constructor_args=(model,),
            compute=data.ActorPoolStrategy(size=2),
            num_cpus=1,
            batch_format="pandas",
            batch_size=BATCH_SIZE,
        )
        plan.write_parquet(output.as_posix())  # 触发流水线，等待写完。
        predictions: data.Dataset = data.read_parquet(output.as_posix())
        reader: data.DataIterator = predictions.iterator()
        check_results(reader, preview)
    print("结果目录", output)


class DeliveryPredictor:
    def __init__(self, model: Path) -> None:
        self.weights: NDArray[np.float64] = np.load(model, allow_pickle=False)
        self.version: str = model.stem
        self.batch_no: int = 0

    def __call__(self, batch: DataBatch) -> pd.DataFrame:
        assert isinstance(batch, pd.DataFrame)
        self.batch_no += 1
        features: NDArray[np.float64] = batch[["km", "kg"]].to_numpy(dtype=np.float64)
        valid: NDArray[np.bool_] = np.isfinite(features).all(axis=1) & (features > 0).all(axis=1)
        # 异常订单保留编号和状态，预测值留空。
        minutes: NDArray[np.float64] = np.full(len(batch), np.nan)
        minutes[valid] = features[valid] @ self.weights[:2] + self.weights[2]
        return pd.DataFrame({
            "order_id": batch["order_id"].to_numpy(),
            "minutes": minutes.round(2),
            "status": np.where(valid, "ok", "invalid_input"),
            "model_version": self.version,
            "pid": os.getpid(),         # 调试用，标识本机进程。
            "batch_no": self.batch_no,  # 调试用，只在当前实例内递增。
        })


def prepare_demo(source: Path, model: Path) -> pd.DataFrame:
    """模拟上游提供的模型和当天订单文件。返回第一批，方便本地断点观察。"""
    source.mkdir(parents=True)
    # 四条历史订单，每行是距离、重量、常数 1（用于拟合偏置）。
    history: NDArray[np.float64] = np.array([[1., 1., 1.], [2., 1., 1.], [1., 2., 1.], [2., 2., 1.]])
    actual: NDArray[np.float64] = np.array([13., 16., 15., 18.])
    weights: NDArray[np.float64] = np.linalg.lstsq(history, actual, rcond=None)[0]
    np.save(model, weights)

    rng: np.random.Generator = np.random.default_rng(42)
    orders: pd.DataFrame = pd.DataFrame({
        "order_id": np.arange(1, ORDER_COUNT + 1),
        "km": rng.uniform(0.5, 20, ORDER_COUNT).round(2),
        "kg": rng.uniform(0.1, 10, ORDER_COUNT).round(2),
        "note": "只读预测需要的列，这一列会跳过",
    })
    orders.loc[0, ["km", "kg"]] = [2.0, 1.5]
    orders.loc[1, "km"] = np.nan
    orders.loc[2, "kg"] = -1.0
    for part, indices in enumerate(np.array_split(orders.index.to_numpy(), FILE_COUNT)):
        orders.iloc[indices].to_parquet(source / f"part-{part}.parquet", index=False)
    return orders.iloc[:BATCH_SIZE][["order_id", "km", "kg"]]


def check_results(reader: data.DataIterator, preview: pd.DataFrame) -> None:
    """在 Driver 按订单号检查结果。读回批次和预测批次可以有不同的大小、顺序。"""
    seen: list[int] = []
    bad: list[int] = []
    calls: dict[int, set[int]] = {}
    expected: pd.DataFrame = preview.set_index("order_id")
    for batch in reader.iter_batches(batch_size=256, batch_format="pandas"):
        assert isinstance(batch, pd.DataFrame)
        seen.extend(batch["order_id"].tolist())
        bad.extend(batch.loc[batch["status"] == "invalid_input", "order_id"].tolist())
        minutes: NDArray[np.float64] = batch["minutes"].to_numpy(dtype=np.float64, na_value=np.nan)
        np.testing.assert_array_equal(batch["status"], np.where(np.isnan(minutes), "invalid_input", "ok"))
        assert batch["model_version"].eq("delivery-v1").all()

        # 只对照本地试算过的订单。一个读回批次可能包含多个 Actor 的预测结果。
        mask: NDArray[np.bool_] = batch["order_id"].isin(expected.index).to_numpy(dtype=bool)
        ids: list[int] = batch.loc[mask, "order_id"].tolist()
        np.testing.assert_allclose(minutes[mask], expected.loc[ids, "minutes"], equal_nan=True)
        for pid, group in batch.groupby("pid"):
            calls.setdefault(int(pid), set()).update(group["batch_no"].tolist())

    assert sorted(seen) == list(range(1, ORDER_COUNT + 1))
    assert sorted(bad) == [2, 3]
    print(f"校验通过，共 {len(seen)} 单，成功 {len(seen) - len(bad)} 单，异常 {len(bad)} 单")
    for pid, numbers in calls.items():
        print(f"Actor PID={pid}  预测批数={len(numbers)}")


def connect_ray() -> BaseContext:
    """优先连接本机常驻集群。未启动时创建临时集群。"""
    try:
        return ray.init(address="auto", log_to_driver=False)
    except ConnectionError:
        return ray.init(address="local", num_cpus=3, include_dashboard=True, dashboard_port=8266, log_to_driver=False)


if __name__ == "__main__":
    if os.name == "nt":
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    main()
