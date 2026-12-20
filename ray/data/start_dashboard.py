"""在 PyCharm 里运行一次，启动独立于调试脚本的本机 Ray 集群。"""

import os
import subprocess
import sys


def main() -> None:
    if os.name == "nt":
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
        os.environ["RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER"] = "0"

    # 用当前解释器的 Ray CLI 启动，命令返回后集群继续运行。
    subprocess.run(
        [
            sys.executable, "-m", "ray.scripts.scripts", "start", "--head",
            "--node-ip-address=127.0.0.1", "--port=6380", "--num-cpus=3",
            "--include-dashboard=true", "--dashboard-host=127.0.0.1",
            "--dashboard-port=8266", "--disable-usage-stats",
        ],
        check=True,
    )
    print("Dashboard 已启动，打开 http://127.0.0.1:8266")


if __name__ == "__main__":
    main()
