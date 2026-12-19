"""
03 - 泛型约束：bound 上界约束、限定候选类型、以及 Protocol（鸭子类型协议）
"""
from typing import Protocol, TypeVar


# ==========================================
# 1. bound 上界约束：必须是某个类或其子类
# ==========================================
class Animal:
    def speak(self) -> str:
        return "..."


class Dog(Animal):
    def speak(self) -> str:
        return "Woof!"


AnimalT = TypeVar("AnimalT", bound=Animal)


def make_sound(pet: AnimalT) -> AnimalT:
    print(f"{type(pet).__name__}: {pet.speak()}")
    return pet


# ==========================================
# 2. 限定候选类型：只能是指定的几种类型之一
# ==========================================
NumberT = TypeVar("NumberT", int, float)


def double(x: NumberT) -> NumberT:
    return x * 2


# ==========================================
# 3. Protocol 协议约束：不要求继承父类，只要有指定属性/方法即可
# ==========================================
class HasLogin(Protocol):
    is_logged_in: bool


LoginObjT = TypeVar("LoginObjT", bound=HasLogin)


def check_status(obj: LoginObjT) -> bool:
    return obj.is_logged_in


class UserAccount:
    """没有继承 HasLogin，但拥有 is_logged_in: bool，依然满足 Protocol"""
    def __init__(self, username: str, is_logged_in: bool) -> None:
        self.username: str = username
        self.is_logged_in: bool = is_logged_in


if __name__ == "__main__":
    dog: Dog = make_sound(Dog())  # 返回类型依然精确保持为 Dog，不会退化成 Animal
    n1: int = double(5)
    n2: float = double(2.5)

    acc: UserAccount = UserAccount("Alice", is_logged_in=True)
    status: bool = check_status(acc)

    print(f"dog={type(dog).__name__}, n1={n1}, n2={n2}, logged_in={status}")
