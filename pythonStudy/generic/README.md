# Python 泛型（Generics）学习笔记与示例

本目录专注于 Python 泛型与静态类型系统核心知识，所有代码均标注了精确类型并可直接运行（Python 3.12+）。

## 文件目录

1. [01_typevar_and_generic_func.py](./01_typevar_and_generic_func.py) — `TypeVar` 规则、内置泛型容器、泛型函数、Python 3.12+ 新语法
2. [02_generic_class.py](./02_generic_class.py) — 泛型类 `Generic[T]`、`class C1[Q, W, E]:`、何时不需要继承 `Generic`
3. [03_bounds_and_protocol.py](./03_bounds_and_protocol.py) — 泛型约束（`bound` 上界、限定候选类型、`Protocol` 协议）
4. [04_callable_paramspec_concatenate.py](./04_callable_paramspec_concatenate.py) — `Callable`、`ParamSpec`、`Concatenate` 泛型高阶函数
5. [05_overload_and_type_inference.py](./05_overload_and_type_inference.py) — `@overload` 类型重载对照表（入参特例 → 精确返回值）

---

## 核心知识点速查

### 1. `TypeVar` 规则
- **名字一致**：`T = TypeVar("T")` 中的字符串必须与左侧变量名完全一致（PEP 484）。
- **复用原则**：不同函数/类可以共用同一个 `T`（各自独立推导）；但**同一个函数/类内**要表达两种可以不同的类型，必须定义不同的 `TypeVar`（如 `T` 与 `U`）。
- **Python 3.12+ 新语法**：可直接写 `def first[T](items: list[T]) -> T:` 和 `class C1[Q, W, E]:`，无需手动声明 `TypeVar` 和继承 `Generic`。

### 2. 何时需要继承 `Generic[T]`？
- 整个类围绕泛型工作（需要写成 `Stack[int]`）→ 3.11 及以前继承 `Generic[T]`；3.12+ 直接用 `class Stack[T]:`。
- 类本身不是泛型，只是个别方法用到了泛型 → **不需要**继承 `Generic`。
- 已继承带 `T` 的泛型父类（如 `class MyList(list[T]):`）→ **不需要**重复写 `Generic[T]`。
- **泛型参数推断**：能从 `__init__` 实参推出来的就自动推断（如 `Box(42)`）；推不出来的必须手动标注（如 `s: Stack[int] = Stack()`）。

### 3. 泛型约束
- **上界约束**：`AnimalT = TypeVar("AnimalT", bound=Animal)`，只能是 `Animal` 或其子类。
- **候选类型**：`NumberT = TypeVar("NumberT", int, float)`，只能是指定的几种类型之一。
- **协议约束（`Protocol`）**：不要求继承父类，只要具备指定属性或方法即满足约束。

### 4. `Callable`、`ParamSpec`、`Concatenate`
- **`Callable[[入参类型列表], 返回值类型]`**：只有左边入参带 `[]`，右边返回值不带 `[]`。
- **`ParamSpec("P")`**：捕获函数完整的 `(*args: P.args, **kwargs: P.kwargs)` 参数签名。
- **`Concatenate[T, P]`**：把前面几个固定参数类型与剩余参数 `P` 拼接在一起。

### 5. `@overload` 类型重载
- 前面带 `@overload` 且方法体为 `...` 的声明，只给 IDE / 类型检查器查表用（**入参特例 → 精确返回值**），运行时不执行。
- 最后一个不带 `@overload` 的实现才是运行时真正执行的代码，其入参和返回值必须是前面所有特例的**并集**。

### 6. Python 类字段注意事项
- 只写 `q: Q`（没有 `=` 赋值）不会在对象上创建属性，仅记录在 `__annotations__` 中；必须在 `__init__` 里执行 `self.q = q` 赋值才会真正创建实例属性。
