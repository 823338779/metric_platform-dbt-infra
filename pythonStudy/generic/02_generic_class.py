"""
02 - 泛型类 Generic[T]、Python 3.12+ 新语法、以及何时不需要继承 Generic

要点：
1. 整个类围绕泛型 T 工作时（如 Stack[int]、Box[str]）：
   - 3.11 及以前：继承 Generic[T]
   - 3.12+：直接写 class C1[Q, W, E]:
2. 仅个别方法临时用泛型（如 Utils.first）：类本身不需要继承 Generic。
3. 已经继承了带 T 的泛型父类（如 list[T]）：不需要重复写 Generic[T]。
4. 类里只写 q: Q 不会创建属性，必须在 __init__ 里执行 self.q = q。
"""
from typing import Callable, Generic, TypeVar

T = TypeVar("T")
U = TypeVar("U")


# ==========================================
# 1. 经典泛型类：Stack[T] 与 Box[T]
# ==========================================
class Stack(Generic[T]):
    def __init__(self) -> None:
        self._items: list[T] = []

    def push(self, item: T) -> None:
        self._items.append(item)

    def pop(self) -> T:
        return self._items.pop()


class Box(Generic[T]):
    def __init__(self, value: T) -> None:
        self.value: T = value

    # 方法需要引入与类不同的新类型时，不能复用 T，必须使用 U
    def map(self, func: Callable[[T], U]) -> "Box[U]":
        return Box(func(self.value))


# ==========================================
# 2. Python 3.12+ 新语法：多泛型参数类
# ==========================================
class C1[Q, W, E]:
    def __init__(self, q: Q, w: W, e: E) -> None:
        self.q: Q = q
        self.w: W = w
        self.e: E = e

    def get_q(self) -> Q:
        return self.q


# ==========================================
# 3. 不需要继承 Generic 的 2 种情况
# ==========================================
class Utils:
    """情况 A：类本身不是泛型，只有某个方法用了泛型"""
    def first(self, items: list[T]) -> T:
        return items[0]


class MyList(list[T]):
    """情况 B：已继承带 T 的泛型父类 list[T]，无需再写 Generic[T]"""
    def first(self) -> T:
        return self[0]


if __name__ == "__main__":
    # __init__ 无参数时，无法自动推断，需要显式标注类型
    int_stack: Stack[int] = Stack()
    int_stack.push(100)
    int_stack.push(200)
    popped: int = int_stack.pop()
    print(f"Stack pop: {popped}")

    # __init__ 传入了实参，自动推断为 Box[int]
    b1: Box[int] = Box(42)
    b2: Box[str] = b1.map(str)
    print(f"Box map: {b1.value!r} -> {b2.value!r}")

    c1: C1[int, str, float] = C1(q=1, w="ok", e=3.14)
    print(f"C1.get_q(): {c1.get_q()}")

    utils: Utils = Utils()
    u_res: str = utils.first(["x", "y"])
    my_list: MyList[int] = MyList([7, 8, 9])
    print(f"Utils.first: {u_res}, MyList.first: {my_list.first()}")
