"""第一课：GROUP BY 与窗口函数的区别。"""

import sqlite3
from contextlib import closing


def main() -> None:
    # 使用内存数据库，退出脚本之后自动释放；不连接真实业务库。
    with closing(sqlite3.connect(":memory:")) as conn:
        # 模拟订单表：每行代表一笔订单，amount 为订单金额。
        conn.execute("""
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                store TEXT NOT NULL,
                amount INTEGER NOT NULL
            )
        """)

        orders: list[tuple[int, str, int]] = [
            (1, "A", 100),
            (2, "A", 150),
            (3, "A", 150),
            (4, "B", 80),
            (5, "B", 120),
        ]
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?)", orders)

        print("原始订单：")
        for order_id, store, amount in orders:
            print(order_id, store, amount)

        # GROUP BY：每个门店聚合成一行，不再保留订单明细。
        grouped: list[tuple[str, int]] = conn.execute("""
            SELECT store, SUM(amount) AS store_total
            FROM orders
            GROUP BY store
            ORDER BY store
        """).fetchall()

        print("\nGROUP BY：门店、门店总金额")
        for row in grouped:
            print(row)

        # OVER：SUM 从普通聚合函数变成窗口函数。
        # PARTITION BY store：为当前订单找到同一个门店的所有订单。
        # 这里没有窗口内 ORDER BY，因此求整个分区的总金额。
        # 最外层 ORDER BY order_id 只控制结果展示顺序。
        windowed: list[tuple[int, str, int, int]] = conn.execute("""
            SELECT
                order_id,
                store,
                amount,
                SUM(amount) OVER (PARTITION BY store) AS store_total
            FROM orders
            ORDER BY order_id
        """).fetchall()

        print("\n窗口函数：订单ID、门店、订单金额、门店总金额")
        for row_with_total in windowed:
            print(row_with_total)

        # 用断言验证：普通聚合得到两行，窗口聚合保留五行。
        assert grouped == [("A", 400), ("B", 200)]
        assert windowed == [
            (1, "A", 100, 400),
            (2, "A", 150, 400),
            (3, "A", 150, 400),
            (4, "B", 80, 200),
            (5, "B", 120, 200),
        ]
        print("\nPASS")


if __name__ == "__main__":
    main()
