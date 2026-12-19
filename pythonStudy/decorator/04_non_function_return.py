"""
04 - 装饰器不一定返回普通函数（类装饰器、返回对象、装饰类本身、直接返回值）
"""


# ==========================================
# 1. 用类实现装饰器（返回的是类实例，适合需要保存状态的场景）
# ==========================================
class Counter:
    def __init__(self, func):
        self.func = func
        self.count = 0

    def __call__(self, *args, **kwargs):
        """实现 __call__ 后，类实例可以像函数一样被调用"""
        self.count += 1
        print(f"[Counter] {self.func.__name__} 第 {self.count} 次被调用")
        return self.func(*args, **kwargs)


@Counter
def ping(host):
    return f"pong from {host}"


# ==========================================
# 2. 装饰一个类（接收类，加工后返回类）
# ==========================================
def add_repr(cls):
    """给任意类自动添加一个通用的 __repr__ 方法"""
    def __repr__(self):
        fields = ", ".join(f"{k}={v!r}" for k, v in self.__dict__.items())
        return f"{cls.__name__}({fields})"

    cls.__repr__ = __repr__
    return cls


@add_repr
class User:
    def __init__(self, name, age):
        self.name = name
        self.age = age


# ==========================================
# 3. 直接执行并返回结果（极少用，仅用于理解 @ 的本质：f = dec(f)）
# ==========================================
def run_immediately(func):
    return func()


@run_immediately
def answer():
    return 40 + 2


if __name__ == "__main__":
    print("【1. 类实现带状态装饰器】")
    print(ping("127.0.0.1"))
    print(ping("localhost"))
    print(f"type(ping) = {type(ping)}, 总调用次数 = {ping.count}")

    print("\n【2. 装饰类本身】")
    u = User("Bob", 25)
    print(u)

    print("\n【3. 返回非函数值】")
    print(f"answer = {answer}, type(answer) = {type(answer)}")
