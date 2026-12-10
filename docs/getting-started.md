# 上手

十分钟，从装上到两个进程互相找到、互相调用。

## 装

```bash
pip install tinyray
```

wheel 里带着注册中心，不用再装第二个东西。这里的接口使用注册协议 v5；
升级时注册中心、Python 和 Rust 客户端要配套，不能与旧版混部。
如果装到的 wheel 早于 v5，请在虚拟环境中从当前 checkout 执行 `maturin develop --release`。

### 嵌入式 Rust 服务

源码或 workspace 用户可以直接使用受支持的 `tinyray` crate，不依赖 Python/PyO3：

```rust
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tinyray::{MemberBuilder, Router};

#[derive(Deserialize, Serialize)]
struct Job { step: u64 }

let mut router = Router::new();
router.typed_arg("run", |context, job: Job| async move {
    println!("request {} from {}", context.request_id, context.caller);
    Ok(Job { step: job.step + 1 })
})?;

let member = MemberBuilder::new("127.0.0.1:8760", "workers", 0)
    .router(router)
    .join(Duration::from_secs(15))?;
member.publish(Some(&serde_json::json!({"language": "rust"})), false, Some(true))?;
member.flush(Duration::from_secs(5))?;
```

它发布的 method metadata 与 Python `join(serves=...)` 完全相同；Python 和 Rust
handle 通过同一套 framed MessagePack 协议调用。

普通 `bytes` 随 MessagePack 帧传输。模型权重等大对象应放在接收端可访问的存储中，
调用只传对象的键或 URI。

```bash
tinyray --listen 127.0.0.1:8760 --ttl-ms 20000
```

它没有配置文件、没有数据目录、不写磁盘。所有状态都由成员每次心跳重新声明，
所以**它挂了重启就行** —— 一个心跳间隔之内自己就长回来了。

!!! tip "在集群里"
    注册中心是**一份**，由 supervisor 拉起来就够。不做副本是刻意的：它的状态
    是软的，丢了只是一段发现能力的空档，不是丢数据。

## 四个概念

| 概念 | 一句话 |
|---|---|
| **member** | 一个进程。`join()` 之后它在册，心跳停了它就出局。 |
| **pool** | 一组同类进程。按名字找。 |
| **slot**（座位） | pool 内的编号。替补复用原座位，新任期不同。 |
| **incarnation**（任期） | 一次进程生命。同一个座位换了人，任期号就变。 |

一个进程加入一个 pool。要多种角色就多起几个进程，别把逻辑组件都注册成成员。

## 报到

```python
import tinyray

me = tinyray.join("collector", slot=0)
me.publish({"model_version": 17}, ready=True)
```

`join()` 会**阻塞到第一拍落地**，返回即代表注册中心确实收下了你。联系不上会抛
`Unreachable`，不会假装成功。

同池并发运行的 worker 需要不同座位，例如 2 和 9，不要求连续。可以显式传 `slot=`，
也可以让 Python 读 `TINYRAY_SLOT`、`RANK` 等启动器变量；两者都没有就无法报到。
torchrun 已设置 `RANK`，所以可以直接 `tinyray.join("trainer")`。
TinyRay 不读 `WORLD_SIZE`；应用可以在等待其他成员时使用它。
`publish(..., ready=True)` 是挂牌子：报的东西写进你的 state，别人查得到。

## 让别人能调你

把一个普通对象交给 `serves=`，它的公开方法就是接口 —— 不用装饰器，不用 IDL。

```python
import threading

import tinyray

class Collector:
    def __init__(self):
        self.slots = threading.Semaphore(64)

    def assign(self, task: str) -> dict:
        with self.slots:
            return {"took": task}

with tinyray.join("collector", slot=0, serves=Collector()) as me:
    me.publish({"model_version": 17}, ready=True)
    ...
```

并发控制由方法自己负责。上例只限制 `assign()` 同时执行的数量，其他方法不受
这把信号量影响；异步方法可在应用事件循环中用 `asyncio.Semaphore` 配合 `async with`。

登记的是原生 `host:port` 端点。调用复用持久 TCP，每帧是 `u32` 大端长度加
MessagePack envelope：

```text
{v: 1, id, from, to, op: "call", method, body: <MessagePack bytes>}
```

没有 HTTP listener 或 JSON fallback。正常调用用 Python API；要手工看帧，运行
`examples/15_native_rpc.py`。

## 找人，然后调用

```python
import tinyray

me = tinyray.join("driver", slot=0)
me.publish(ready=True)

pool = tinyray.pool("collector")
engine = pool.wait(count=1, timeout=20)[0]

engine.assign("task-7")          # {'took': 'task-7'}
pool.pick(model_version=17)      # 按 state 过滤，随机挑一个
pool.slot(0)                     # 按座位号取，空座会抛 NotFound
```

**查询读的是本地缓存，不走网络。** 所以查多少次都不会给注册中心加压，也不会有
超时。缓存落后真相约一个 RTT（默认配置实测 21 毫秒）—— 注册中心是在变化发生时
把答复送回来的，不是等你下一拍来问。

## 谁在调我

方法签名里标一个 `CallContext`，库会替你填：

```python
class Collector:
    def assign(self, task: str, ctx: tinyray.CallContext) -> dict:
        # ctx.identity / ctx.pool / ctx.slot / ctx.incarnation
        return {"took": task, "for": ctx.identity}
```

调用方那边什么都不用写。

!!! warning "这不是认证"
    身份是**自称的** —— 这个系统里任期号也是成员自己生成的。它买到的是"调用方
    不会忘了传、也不会传错"，不是"对方无法伪造"。别拿它当权限边界。

## 调用失败了，能重试吗

这是最要紧的一件事。**只有"确实没送到"才能原样重试。**

```python
try:
    engine.assign("task-7")
except tinyray.NotDelivered:
    # 根本没到对面，方法一定没跑。换一个人重试就行，不需要 request id。
    ...
except tinyray.OutcomeUnknown:
    # 可能已经跑了。除非操作幂等，或业务按同一 request id 去重，否则先核对结果。
    ...
except tinyray.Fenced:
    # 那个座位换人了。重新查地址再说。
    ...
except tinyray.RemoteError as e:
    # 送到了，对方的方法自己抛了。tinyray 绝不替你重试这个。
    print(e.type, e.message, e.traceback)
```

前两个都是 `Unreachable` 的子类，所以老代码里的 `except Unreachable` 照常工作。

| 异常 | 送到了吗 | 你该干嘛 |
|---|---|---|
| `NotDelivered` | **确实没有** | 直接重试 |
| `OutcomeUnknown` | **不知道** | 非幂等操作先核对结果；同一个 ID 本身不会去重 |
| `Fenced` | 送到了 | 重新查地址 |
| `RemoteError` | 送到了 | 业务问题，你自己定 |

## 等变化，不要轮询

```python
snap = pool.snapshot(include_unready=True)

for snap in pool.watch(since=snap.revision):
    print(snap.revision, len(snap), len(snap.ready()))
```

`watch()` 阻塞在事件上，池子不动就一直不返回，**不烧 CPU**。异步用
`AsyncPool.awatch()`。

循环安静地结束，意味着超时到了或者有人调了 `close()` —— 都没事。但如果**本进程
被顶替**，它会抛 `Fenced`：那不是"看完了"，那是座位没了、缓存从此冻结，得停掉
手里的东西再重新 `join()`。

```python
try:
    for snap in pool.watch():
        ...
except tinyray.Fenced:
    ...   # 座位没了
```

`snapshot()` 和 `all()` 的区别值得记住：

- `all()` 回答"**谁能用**" —— 只给 ready 的
- `snapshot()` 回答"**谁在座**" —— 包括入座了还没 ready 的

准备阶段常见的坑就在这：成员已经占了座位（别人拿不走），但还没 ready，这时
`all()` 会说它不在。`snapshot()` 才是那个问题的答案。每条记录都带
`incarnation` 和 `ready`，所以比对两份快照就能分清"人还在只是没 ready"、
"原来那个走了"和"同一个座位换了人"。

## 被别人顶替了

旧租约还在时，重启的进程来报到会收到 `SeatTaken`。原任期告别，或一个 TTL 都
没有续租后，较新的任期才能接手。注册中心分不清网络分区和进程崩溃；旧进程可能
还攥着 GPU 或在提供推理服务。恢复联系后，它能得知座位已经换人：

```python
if me.wait_fenced(timeout=60):
    shutdown_my_inference_server()   # tinyray 只挡得住走它的调用
```

异步用 `await me.await_fenced()`。

!!! warning "它防不了脑裂"
    要知道自己被换了，得**联系得上注册中心**。分区期间即使座位已经换人，
    设置了超时的等待仍可能返回 `False`。

## 发布状态并确认

```python
me.publish({"weights": "v9"}, replace=True, ready=True)   # 整体替换，不是合并
me.flush(timeout=10)              # 等到注册中心确实收下
```

`publish()` 默认按键合并。要换掉整张图就传 `replace=True`。
`flush()` 免得你发完再反查自己。

## 一起点名

建通信组需要所有 rank 拿到**同一份名单**。先等到足够多的 trainer 就绪，
再让各 rank 核对身份：

```python
import os

RANK = int(os.environ["RANK"])
WORLD_SIZE = int(os.environ["WORLD_SIZE"])
me = tinyray.join("trainer", slot=RANK)
me.publish(ready=True)

trainers = tinyray.pool("trainer")
members = trainers.all(wait=True, min=WORLD_SIZE)
identities = [h.identity for h in members]
# 伪代码：启动器的独立 rendezvous 按轮次向每个 rank 各收一票；
# 所有人拿到同一份结果，否则超时，不建组。
votes = rendezvous.all_gather(round_id, RANK, identities, timeout=30)
if len(votes) != WORLD_SIZE or any(vote != identities for vote in votes):
    raise RuntimeError("各 rank 没有就训练名单达成一致")
pg = build_process_group(members)
```

`all(wait=True, min=WORLD_SIZE)` 只看本地人数，不保证新鲜或一致。它返回普通列表，不跟踪后续变化。
后台线程可以用现在看到的 ready 身份和当初建组的成员比较。Handle 相等性包括
任期号，所以同一座位换人也能区分，单纯的进度更新则不影响比较。

```python
def watchdog():  # 单独开线程：卡在 NCCL 的 rank 无法自行检查
    try:
        while trainers.all() == members:
            time.sleep(0.5)
    finally:
        pg._abort()
```

## 走之前

```python
me.leave()
```

正常退出会自动 `leave()`，座位立刻空出来而不用等租约到期。被 SIGKILL 就退回
租约过期，两条路都通，只是快慢不同。

## 接下来

- [API 参考](api.md) —— 完整接口
- [为什么](01-why.md) —— 问题、代价、现有工具为何不合身
- [是什么](02-design.md) —— 座位、边界、规模与保证
