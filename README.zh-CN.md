# tinyray

*[English](README.md)*

**一本通讯录，加一次点名。** 给异步 ML 作业用的成员关系层。

它不启动进程、不分配 GPU、不搬运 tensor。只回答三个问题：
**谁在？还活着吗？我该找谁？**

```python
import tinyray

me = tinyray.join("engine", slot=0)
me.publish({"model_version": 17}, ready=True)

engine = tinyray.pool("engine").pick(model_version=17)
print(engine.identity)
```

每个成员都有座位。同池并发运行的 worker 各用不同的 slot，编号可以不连续。
Python 也能从启动器的 `TINYRAY_SLOT`、`RANK` 等变量读取座位号；提供服务或组建
集体通信都不用指定注册策略。
重启不能抢占未到期的座位。只有原任期告别或租约到期后，较新的任期才能接手。
到期只说明注册中心没收到续租，并不能判定进程已经死亡。

## 它做什么

报到、租约、本地缓存、找人，以及调用层：

```python
class Collector:
    def assign(self, task: str) -> dict:
        return {"took": task}

me = tinyray.join("collector", slot=0, serves=Collector())
me.publish(ready=True)

# 另一个进程里
caller = tinyray.join("driver", slot=0)
tinyray.pool("collector").slot(0).assign("task-7")
await tinyray.apool("collector").slot(0).assign("task-7")
```

从 0.18 起，方法调用和注册中心都走原生持久 TCP。端点写成裸 `host:port`；
每条消息都是 `u32` 大端长度加 MessagePack，不再提供 HTTP/JSON 兼容监听。
注册协议 v5 是硬切换：注册中心和所有 worker 必须一起升级，不支持新旧混部。

```text
call  = {v: 1, id, from, to, op: "call", method, body: <MessagePack bytes>}
batch = {v: 1, id, from, to, op: "batch", batch: count, body: <MessagePack bytes>}
reply = {v: 1, id, status, body: <MessagePack bytes>, error?, batch_index?, completed?}
```

Rust 负责 framing、持久连接池、请求关联和准入；Python 负责标准 dataclass 与
类型化容器转换。原始 socket 排障示例见
[`examples/15_native_rpc.py`](examples/15_native_rpc.py)。
方法 frame 的硬上限是每帧 32 MiB。连接数和在途帧数有限制，并发帧不共享字节预算。

启动器提供 `RANK` 和 `WORLD_SIZE`。只有 rank 用来登记座位；应用按自己的进程数
等待 trainer 就绪，再协商通信组：

```python
me = tinyray.join("trainer", slot=RANK)
me.publish(ready=True)

trainers = tinyray.pool("trainer")
members = trainers.all(wait=True, min=WORLD_SIZE)
# 启动器提供的 rendezvous：本轮各 rank 的身份名单不一致或等待超时就失败。
require_agreed_roster(round_id, RANK, [h.identity for h in members], WORLD_SIZE)
pg = build_process_group(members)
```

`members` 是普通列表，不保证名单新鲜或持续有效。以后拿 `trainers.all()` 与它
比较，就能发现本进程所见的 ready 身份变化，包括同一座位换了任期。

## 文档

**<https://hspk.github.io/tinyray/>**

| 文档 | 内容 |
|---|---|
| [上手](docs/getting-started.md) | 十分钟，从装上到两个进程互相调用 |
| [API 参考](docs/api.md) | 完整接口，对着实现写的 |
| [基准](docs/bench.md) | 它花多少钱，量出来的，以及量它时的坑 |
| [为什么](docs/01-why.md) | 问题、真实代价、现有工具为何不合身 |
| [是什么](docs/02-design.md) | API、数据结构、进程模型与座位语义 |

## 安装

```bash
pip install tinyray                    # wheel 里带着注册中心
tinyray --listen 127.0.0.1:8760
```

如果装到的 wheel 早于协议 v5，请先按下面的开发命令从当前 checkout 构建，再运行这些示例。

## 开发

```bash
cargo build --release          # 需要 rustup 的 rustc，系统自带的太旧
maturin develop --release
pytest tests/ -q               # 默认集
pytest tests/ -q -m examples   # 示例，几分钟
cargo test --workspace         # registry 与线上消息类型
python bench.py                # 基准套件
python bench.py --check        # 与记录下来的基线比对
python mutation_check.py       # 把每个 bug 放回去，证明有测试会变红
mkdocs serve                   # 文档站，需要 pip install mkdocs-material
```

Python 测试按子系统组织：

| 目录 | 覆盖范围 |
|---|---|
| `tests/membership/` | 加入、就绪、座位、身份、清理和 fork 所有权 |
| `tests/discovery/` | 缓存查询、筛选、订阅和等待 |
| `tests/collectives/` | 注册中心的名单指纹 |
| `tests/registry/` | 协议、准入、租约、发布顺序和网络恢复 |
| `tests/rpc/` | 调用、校验、framed transport、载荷、并发和调用统计 |
| `tests/examples/` | 示例程序及其领域逻辑 |
| `tests/project/` | 公开 API、文档和 CI 契约 |

共享 fixture 在 `tests/conftest.py`，注册中心进程和网络代理在 `tests/support/`。
回归用例放在对应功能旁边，不再按里程碑或审查批次分文件。例如
`pytest tests/rpc/ -q` 只跑 RPC 子系统。Rust 测试仍放在各自的 crate 中。

## 它是怎么搭的

Rust workspace 分成 fork-safe runtime 基础件（`tinyray-core`）、共享 wire 类型
（`tinyray-proto`）、原生 membership/cache 核心（`tinyray-membership`）、
注册中心（`tinyray-registry`）、公开 Rust SDK（`tinyray`）和一层很薄的 PyO3
适配器（`tinyray-client`）。易用的 Python API 与 Python 特有的类型语义放在
`python/tinyray/`。

Rust 应用也可以直接嵌入公开 `tinyray` crate。`MemberBuilder`、`DiscoveryPool`、
`Snapshot`、`Router`、`Service`、`Client`、`Target` 使用同一注册中心、
Arc-backed discovery cache、事件驱动等待与多路复用 MessagePack 传输，不依赖
Python/PyO3；见
[`crates/tinyray/examples/rust_service.rs`](crates/tinyray/examples/rust_service.rs)。

这里每一条行为都是先量后改的，而且每一条都在 `mutation_check.py` 里有条目 ——
把 bug 放回去，某条指名的测试就会变红。**一条不可能失败的测试不是测试。**
