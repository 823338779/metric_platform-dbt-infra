from typing import Callable, Generic, TypeVar, overload

OwnerT = TypeVar("OwnerT")
ValueT = TypeVar("ValueT")


class C1[Q,W,E]:
    q: Q
    w: W
    e: E
    def getQ(self)->Q:
        return self.q

print(C1().getQ())

class MyProperty(Generic[OwnerT, ValueT]):
    def __init__(
        self,
        fget: Callable[[OwnerT], ValueT] | None = None,
        fset: Callable[[OwnerT, ValueT], None] | None = None,
        fdel: Callable[[OwnerT], None] | None = None,
    ) -> None:
        self.fget: Callable[[OwnerT], ValueT] | None = fget
        self.fset: Callable[[OwnerT, ValueT], None] | None = fset
        self.fdel: Callable[[OwnerT], None] | None = fdel

    @overload
    def __get__(self, instance: None, owner: type[OwnerT]) -> "MyProperty[OwnerT, ValueT]": ...

    @overload
    def __get__(self, instance: OwnerT, owner: type[OwnerT] | None = None) -> ValueT: ...

    def __get__(
        self,
        instance: OwnerT | None,
        owner: type[OwnerT] | None = None,
    ) -> "MyProperty[OwnerT, ValueT] | ValueT":
        if instance is None:
            return self
        if self.fget is None:
            raise AttributeError("属性不可读")
        return self.fget(instance)

    def __set__(self, instance: OwnerT, value: ValueT) -> None:
        if self.fset is None:
            raise AttributeError("属性只读，不能修改")
        self.fset(instance, value)

    def __delete__(self, instance: OwnerT) -> None:
        if self.fdel is None:
            raise AttributeError("属性不能删除")
        self.fdel(instance)

    # 这两个方法本身就是装饰器！用来把 setter / deleter 函数注册进来
    def setter(self, fset: Callable[[OwnerT, ValueT], None]) -> "MyProperty[OwnerT, ValueT]":
        return MyProperty(self.fget, fset, self.fdel)

    def deleter(self, fdel: Callable[[OwnerT], None]) -> "MyProperty[OwnerT, ValueT]":
        return MyProperty(self.fget, self.fset, fdel)


class Circle:
    def __init__(self, radius: float) -> None:
        self._radius: float = radius

    @MyProperty
    def radius(self) -> float:
        return self._radius

    @radius.setter  # 等价于 radius = radius.setter(新radius函数)
    def radius(self, value: float) -> None:
        if value <= 0:
            raise ValueError("半径必须大于 0")
        self._radius = value

    @radius.deleter
    def radius(self) -> None:
        print("删除 _radius")
        del self._radius


c: Circle = Circle(5.0)
print(c.radius)   # 5.0   -> 触发 __get__
c.radius = 10.0   # 合法  -> 触发 __set__
print(c.radius)   # 10.0
del c.radius      # 输出“删除 _radius” -> 触发 __delete__