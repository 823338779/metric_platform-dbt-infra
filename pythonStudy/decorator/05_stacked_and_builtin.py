"""
05 - 进阶用法：多个装饰器叠加的执行顺序 & Python 常用内置装饰器
"""
from functools import lru_cache, wraps


# ==========================================
# 1. 多个装饰器叠加的执行顺序
#    装饰时（定义阶段）：从下往上
#    调用时（运行阶段）：从上往下（像剥洋葱）
# ==========================================
def dec_a(func):
    print("1) 正在用 dec_a 装饰")

    @wraps(func)
    def wrapper(*args, **kwargs):
        print("--> 进入 dec_a")
        res = func(*args, **kwargs)
        print("<-- 离开 dec_a")
        return res
    return wrapper


def dec_b(func):
    print("2) 正在用 dec_b 装饰")

    @wraps(func)
    def wrapper(*args, **kwargs):
        print("  --> 进入 dec_b")
        res = func(*args, **kwargs)
        print("  <-- 离开 dec_b")
        return res
    return wrapper


@dec_a   # 后装饰（外层）
@dec_b   # 先装饰（内层） -> 等价于 target = dec_a(dec_b(target))
def target():
    print("    *** 执行 target 本体 ***")


# ==========================================
# 2. 常用内置装饰器：@property / @staticmethod / @classmethod
# ==========================================
class Circle:
    pi = 3.1415926

    def __init__(self, radius):
        self._radius = radius

    @property
    def area(self):
        """把方法变成只读属性：用 c.area 而不是 c.area()"""
        return self.pi * self._radius ** 2

    @classmethod
    def from_diameter(cls, diameter):
        """类方法：第一个参数是类 cls，常用于替代构造函数"""
        return cls(diameter / 2)

    @staticmethod
    def is_valid_radius(r):
        """静态方法：不依赖实例 self 也不依赖类 cls 的工具函数"""
        return r > 0


# ==========================================
# 3. 标准库神器：@lru_cache 自动缓存函数结果（记忆化）
# ==========================================
@lru_cache(maxsize=128)
def fib(n):
    if n < 2:
        return n
    return fib(n - 1) + fib(n - 2)


if __name__ == "__main__":
    print("\n【1. 多装饰器叠加调用顺序】")
    target()

    print("\n【2. 内置类装饰器】")
    c = Circle.from_diameter(10)
    print(f"半径合法? {Circle.is_valid_radius(5)}, 面积 = {c.area:.2f}")

    print("\n【3. @lru_cache 加速递归】")
    print(f"fib(35) = {fib(35)}")
    print("缓存命中统计:", fib.cache_info())
