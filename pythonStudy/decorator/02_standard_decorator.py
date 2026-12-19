"""
02 - 实战标准模板：参数透传、返回值保留、@wraps 的作用，以及实用 @timer 示例
"""
import time
from functools import wraps


# ==========================================
# 1. 不用 @wraps vs 使用 @wraps 对比
# ==========================================
def bad_decorator(func):
    def wrapper(*args, **kwargs):
        return func(*args, **kwargs)
    return wrapper


def good_decorator(func):
    @wraps(func)  # 把原函数的 __name__, __doc__, __annotations__ 等元信息复制到 wrapper
    def wrapper(*args, **kwargs):
        return func(*args, **kwargs)
    return wrapper


@bad_decorator
def add_bad(a, b):
    """计算两数之和（未用 @wraps）"""
    return a + b


@good_decorator
def add_good(a, b):
    """计算两数之和（使用了 @wraps）"""
    return a + b


# ==========================================
# 2. 实用示例：计算函数执行耗时的 @timer 装饰器
# ==========================================
def timer(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        result = func(*args, **kwargs)  # 透传任意参数，并接住返回值
        elapsed = time.perf_counter() - start
        print(f"[timer] {func.__name__} 执行耗时: {elapsed:.4f}s")
        return result  # 必须把原函数的返回值返回出去
    return wrapper


@timer
def slow_sum(n, multiplier=1):
    """模拟耗时计算"""
    time.sleep(0.2)
    return sum(range(n)) * multiplier


if __name__ == "__main__":
    print("【1. @wraps 对比】")
    print(f"add_bad  -> __name__={add_bad.__name__!r}, __doc__={add_bad.__doc__!r}")
    print(f"add_good -> __name__={add_good.__name__!r}, __doc__={add_good.__doc__!r}")
    # 使用 @wraps 后，还能通过 __wrapped__ 绕过装饰器直接调用原函数
    print(f"绕过装饰器直接调用原函数: {add_good.__wrapped__(10, 20)}")

    print("\n【2. @timer 实战演示】")
    ans = slow_sum(1000, multiplier=2)
    print(f"计算结果: {ans}")
