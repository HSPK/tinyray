"""Annotations are the schema.

A real framework hand-wrote a 56-line TypedDict validator because it needed typed RPC
and had none. Repeating that would defeat the purpose.
"""

from __future__ import annotations

import functools
import gc
import subprocess
import sys
import textwrap
import weakref
from dataclasses import dataclass

import pytest
import tinyray
from tinyray import _serve

SERVER = textwrap.dedent(
    """
    import sys
    from dataclasses import dataclass
    import tinyray

    @dataclass
    class Task:
        id: str
        weight: float

    class Dispatcher:
        def assign(self, task: Task, retries: int = 0) -> dict:
            return {"id": task.id, "weight": task.weight, "retries": retries}
        def add(self, a: int, b: int) -> int:
            return a + b
        def untyped(self, whatever):
            return repr(whatever)
        def gather(self, *shards: int) -> list:
            return [type(x).__name__ for x in shards]
        def opts(self, **kw: int) -> list:
            return sorted(f"{k}={type(v).__name__}" for k, v in kw.items())
        def head_then_rest(self, first: int, *rest: int) -> list:
            return [type(first).__name__] + [type(x).__name__ for x in rest]

    me = tinyray.join("typed", slot=0, serves=Dispatcher())
    me.publish(ready=True)
    print("READY", flush=True)
    sys.stdin.readline()
    """
)


@pytest.fixture
def typed(registry):
    me = tinyray.join("driver", slot=0)
    me.publish(ready=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", SERVER], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout.readline().strip() == "READY"
    tinyray.pool("typed").wait(count=1, timeout=10)
    try:
        yield tinyray.pool("typed").slot(0)
    finally:
        try:
            proc.stdin.write("\n")
            proc.stdin.flush()
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        me.leave()


def test_a_plain_dict_becomes_the_annotated_type(typed):
    got = typed.assign({"id": "t-1", "weight": 0.5})
    assert got == {"id": "t-1", "weight": 0.5, "retries": 0}


def test_a_bad_payload_is_the_callers_fault_not_a_business_failure(typed):
    with pytest.raises(TypeError, match="assign"):
        typed.assign({"id": "t-1"})  # missing a required field
    with pytest.raises(TypeError):
        typed.assign({"id": 7, "weight": "heavy"})  # wrong types
    # Not RemoteError: the method never ran.
    try:
        typed.add("x", 1)
    except TypeError:
        pass
    else:
        pytest.fail("a string where an int was declared must be rejected")


def test_checking_does_not_get_in_the_way_of_untyped_methods(typed):
    assert typed.untyped({"anything": [1, 2]}) == "{'anything': [1, 2]}"
    assert typed.add(2, 3) == 5


@pytest.mark.parametrize("annotation", ["steps", "return"])
def test_join_rejects_an_unresolved_service_annotation(registry, annotation):
    class Service:
        def run(self, steps: int) -> int:
            return steps

    Service.run.__annotations__[annotation] = "MissingRpcType"
    with pytest.raises(TypeError, match=r"Service\.run.*MissingRpcType") as error:
        with tinyray.join("bad-schema", slot=0, serves=Service()):
            pytest.fail("registered a method with an unresolved annotation")
    assert isinstance(error.value.__cause__, NameError)


def test_huge_finite_timeout_still_allows_delivery(typed):
    assert typed.add.timeout(1e308)(2, 3) == 5


def test_the_process_survives_a_rejected_call(typed):
    with pytest.raises(TypeError):
        typed.assign({"id": "t"})
    assert typed.add(1, 1) == 2


def test_a_property_on_a_served_object_is_never_evaluated(registry):
    """发现方法时读的是类，不是实例。

    `getattr` 会执行描述符，所以逐个读公开名字等于把每个 property 都求值一遍 ——
    而这个领域里的服务对象满是 `device`、`model`、`step` 这样的 property。

    实测过三种后果：有副作用的 property 在发现阶段被触发一次；会抛的那种直接
    把 `join(serves=...)` 带下水，报出 `RuntimeError: no GPU on this box` ——
    一次应用根本没发起的调用；返回 callable 的那种被登记成了可远程调用的方法。
    """
    fired = []

    class Worker:
        def ping(self) -> int:
            return 1

        @property
        def device(self) -> int:
            fired.append("device")
            return 0

        @property
        def gpu(self) -> int:
            raise RuntimeError("no GPU on this box")

        @property
        def handler(self):
            return lambda: "not a method"

        @functools.cached_property
        def expensive(self) -> int:
            fired.append("expensive")
            return 2

    found = _serve.scan(Worker())
    assert fired == [], f"发现方法时求值了 {fired}"
    assert sorted(found) == ["ping"], f"多收或少收了: {sorted(found)}"

    # 整条路走一遍：带这种对象 join 不能失败。
    with tinyray.join("svc", slot=0, serves=Worker()) as me:
        me.publish(ready=True)
        h = tinyray.pool("svc").wait(count=1, timeout=15)[0]
        assert h.ping() == 1
        assert fired == [], f"服务起来之后又求值了 {fired}"
        with pytest.raises(AttributeError):
            h.device()  # property 不是方法，不该出现在对面


def test_the_kinds_of_method_are_all_still_found(registry):
    """对偶：修复不能把真方法挡掉。classmethod 尤其容易 —— 它本身不可调用。"""

    class Every:
        def plain(self) -> int:
            return 1

        @staticmethod
        def stat() -> int:
            return 2

        @classmethod
        def cls_(cls) -> int:
            return 3

        def __init__(self) -> None:
            self.assigned = lambda: 4

    found = _serve.scan(Every())
    assert sorted(found) == ["assigned", "cls_", "plain", "stat"], sorted(found)


def test_a_proxy_that_answers_through_getattr_still_works(registry):
    """`__dir__` 加 `__getattr__` 的代理没有静态属性可查，只能问实例。
    修复不能顺手把这种也挡掉。"""

    class Proxy:
        def __dir__(self):
            return ["dynamic"]

        def __getattr__(self, name: str):
            if name == "dynamic":
                return lambda: "answered"
            raise AttributeError(name)

    found = _serve.scan(Proxy())
    assert sorted(found) == ["dynamic"], sorted(found)


@pytest.mark.parametrize(
    "value",
    ["http://10.0.0.5", "10.0.0.5:8080", "10.0.0.5/", "host name", "https://node7/x"],
)
def test_an_advertise_value_that_is_not_a_bare_host_is_refused(monkeypatch, value):
    """This setting is a host that the native listener's chosen port is added to."""
    monkeypatch.setenv("TINYRAY_ADVERTISE", value)
    with pytest.raises(ValueError, match="bare host"):
        tinyray._advertise()


@pytest.mark.parametrize("value", ["10.0.0.5", "node7", " 10.0.0.5 ", "\tnode7\n"])
def test_a_bare_host_is_taken_as_given(monkeypatch, value):
    """对偶：正常写法不能被挡掉。前后空白是无歧义的，直接修掉 —— .env 文件里
    很容易带上。"""
    monkeypatch.setenv("TINYRAY_ADVERTISE", value)
    assert tinyray._advertise() == value.strip()


@pytest.mark.parametrize("value", ["http://127.0.0.1:7", "tcp://node:7", "node", ""])
def test_old_or_incomplete_method_endpoints_are_rejected_at_join(registry, value):
    with pytest.raises(ValueError, match="method endpoint"):
        tinyray.join("bad-endpoint", slot=0, url=value)


@pytest.mark.parametrize("bad", ["有中文", "a/b", "a?b", "a b", "a-b"])
def test_a_method_name_that_cannot_be_protocol_metadata_is_refused(bad):
    """Method metadata is one public ASCII identifier on every implementation."""

    class Served:
        def fine(self) -> int:
            return 1

    setattr(Served, bad, lambda self: 2)
    with pytest.raises(ValueError, match="ASCII identifier"):
        _serve.scan(Served())


def test_ordinary_method_names_are_untouched():
    """对偶：正常的名字一个都不能少。"""

    class Served:
        def normal(self) -> int:
            return 1

        def with_underscore(self) -> int:
            return 2

        def n42(self) -> int:
            return 3

        def _private(self) -> int:
            return 4

    assert sorted(_serve.scan(Served())) == ["n42", "normal", "with_underscore"]


@pytest.mark.parametrize(
    "label,call",
    [
        ("位置参数太多", lambda h: h.add(1, 2, 3)),
        ("必填参数没给", lambda h: h.add(1)),
        ("关键字名字不认识", lambda h: h.add(1, 2, c=3)),
        ("同一个参数给两次", lambda h: h.add(1, a=2)),
        ("类型不对", lambda h: h.add(1, "不是数字")),
        ("方法没有注解也一样", lambda h: h.untyped(1, 2)),
    ],
)
def test_arguments_that_do_not_fit_are_the_callers_mistake(typed, label, call):
    """参数装不进签名，方法就没跑过 —— 这是调用方的错，不是远端的失败。

    原来只有**类型**不对走这条路。位置参数太多、少给必填、关键字名字不认识、
    同一个参数给两次，四种都回的是 `RemoteError`：那说的是"方法跑了并且抛了
    异常"，而它一次都没跑；`except TypeError` 也接不住。

    没有注解的方法更彻底 —— 整段检查会被跳过，任何形状的参数都直接送进方法。

    改法是拿签名 `bind()` 一次。签名和注解本来每次调用都要重算（11.26 µs 和
    3.63 µs），存下来之后 bind 只要 2.29 µs：整个 `_coerce` 从 20.05 µs 降到
    4.58 µs，检查反而更多了。
    """
    with pytest.raises(TypeError) as e:
        call(typed)
    assert not isinstance(e.value, tinyray.RemoteError), (
        f"{label}: 报成了远端方法抛异常，可它根本没跑"
    )


def test_a_class_on_the_served_object_is_not_a_method():
    """判据本来是"类上找到的东西自己可不可调用"。类恰好可调用，于是嵌套类、
    绑上去的枚举、留作 `Request = SomeDataclass` 的数据类，全都被当成远程方法
    发布了出去 —— 实测一个挂了三个类的对象，三个全在列表里。

    那份列表随每一拍心跳上行、按池存下来、是每个对端看到的东西，而且有体积
    上限；调用其中一个会在对面构造一个对象，然后编码失败。`serves=` 的人要的
    不是这些。

    可调用的**实例**是另一回事，要留着：partial、staticmethod、classmethod，
    以及自己定义了 `__call__` 的对象。
    """
    import enum
    import functools

    class Helper:
        def __init__(self, a: int = 1) -> None:
            self.a = a

    class Colour(enum.Enum):
        RED = 1

    class Callable_:
        def __call__(self) -> str:
            return "called"

    class Served:
        # 类体不参与闭包查找，所以绑定名不能和外面那个类同名
        helper_cls = Helper
        colour_cls = Colour
        instance = Callable_()
        make = staticmethod(lambda: "static")
        factory = functools.partial(lambda self: "partial", None)

        class Nested:
            pass

        @classmethod
        def cm(cls) -> str:
            return "cm"

        def ping(self) -> str:
            return "pong"

    got = set(_serve.scan(Served()))
    assert got == {"ping", "cm", "make", "factory", "instance"}, sorted(got)


def test_a_proxy_that_answers_with_a_class_is_not_serving_a_method():
    """代理走的是另一条分支：`__dir__` 和 `__getattr__` 一起作答，类上什么也
    没有，所以只能问实例。那条路上同样要挡住类。"""

    class Proxy:
        def __dir__(self):
            return ["real", "a_class"]

        def __getattr__(self, name: str):
            if name == "a_class":
                return dict  # 一个类，可调用，但不是方法
            if name == "real":
                return lambda: "yes"
            raise AttributeError(name)

    assert set(_serve.scan(Proxy())) == {"real"}


def test_the_annotation_covers_every_value_it_names(typed):
    """ "类型标注即校验表"对 `*args` 和 `**kwargs` 从前不成立。

    转换是按"第 i 个值取第 i 个**参数名**的注解"做的，而 `*nums: int` 只占
    一个名字 —— 于是它转掉第一个值，剩下的原样送进方法。实测 `gather("1",
    "2", "3")` 收到的是 `(1, '2', '3')`：**看着像标注生效了，其实只生效了
    一个**，三种可能的结果里最糟的一种。`**kw: int` 则一个都不转。

    这条走真实的调用链，不是直接戳 `_coerce`：注解要一路活到对面。
    """
    assert typed.gather("1", "2", "3") == ["int", "int", "int"]
    assert typed.head_then_rest("1", "2", "3") == ["int", "int", "int"]
    assert typed.opts(a="1", b=2) == ["a=int", "b=int"]

    # 放宽的只是形式，不是类型：转不过去的照样是调用方的错，且方法没跑过。
    with pytest.raises(TypeError):
        typed.gather("1", "not a number")


class ContextSignatures:
    def variadic(self, head: int, ctx: tinyray.CallContext, *nums: int, **opts: int):
        return [head, list(nums), opts, ctx.identity]

    def positional(self, value: int, ctx: tinyray.CallContext, /, tail: int = 3):
        return [value, tail, ctx.identity]

    def keyword_context(self, *nums: int, ctx: tinyray.CallContext, **opts: int):
        return [list(nums), opts, ctx.identity]

    def defaults(self, value: int = 7, ctx: tinyray.CallContext = None, /):
        return [value, ctx.identity]

    def ordinary(self, ctx: tinyray.CallContext, value: int):
        return value


def test_context_injection_preserves_python_binding_and_conversion(registry):
    with tinyray.join("signatures", slot=0, serves=ContextSignatures()) as me:
        me.publish(ready=True).flush()
        handle = tinyray.pool(me.pool).pick()
        assert handle.variadic("1", "2", "3", extra="4") == [
            1,
            [2, 3],
            {"extra": 4},
            me.identity,
        ]
        assert handle.positional("1", tail="2") == [1, 2, me.identity]
        assert handle.keyword_context("1", "2", extra="3") == [
            [1, 2],
            {"extra": 3},
            me.identity,
        ]
        assert handle.defaults() == [7, me.identity]
        assert handle.ordinary("1", ctx="not the real caller") == 1
        for call in (
            lambda: handle.ordinary(1, value=2),
            lambda: handle.positional(value=1),
            lambda: handle.variadic(1, 2, "not a number"),
            lambda: handle.ordinary(),
            lambda: handle.ordinary(1, 2),
        ):
            with pytest.raises(TypeError):
                call()


def test_a_return_annotation_is_not_an_injected_parameter():
    def identity(value: int) -> tinyray.CallContext:
        return tinyray.CallContext(f"p/{value}#1")

    args, kwargs = _serve._coerce(_serve._shape(identity, "identity"), {"args": ["7"]})
    assert identity(*args, **kwargs).identity == "p/7#1"


def test_callable_handlers_follow_the_service_lifetime(registry):
    @dataclass
    class Increment:
        offset: int

        def __call__(self, value: int):
            return self.offset + value

    class Service:
        def __init__(self):
            self.step = Increment(1)
            self.double = functools.partial(self._multiply, 2)

        def _multiply(self, factor, value: int):
            return factor * value

    service = Service()
    owner = weakref.ref(service)
    with tinyray.join("callables", slot=0, serves=service) as me:
        me.publish(ready=True).flush()
        handle = tinyray.pool(me.pool).pick()
        assert handle.step("2") == 3 and handle.double("3") == 6
    del service
    gc.collect()
    assert owner() is None


def test_handles_keep_identity_and_can_call_shadowed_methods(registry):
    class Service:
        def ready(self):
            return "served"

    with tinyray.join("shadow", slot=0, serves=Service()) as me:
        me.publish(ready=True).flush()
        handle = tinyray.pool(me.pool).pick()
        keyed = {handle: "value"}
        for field in ("pool", "id", "incarnation", "slot"):
            with pytest.raises(AttributeError):
                setattr(handle, field, None)
        assert keyed[handle] == "value"
        assert handle.ready is True
        assert handle["ready"]() == "served"
