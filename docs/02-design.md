# 是什么

> 0.5.0 已实现并发布。

## 1. 它干三件事

1. **谁在？** 每个进程启动时自己报个到
2. **还活着吗？** 每隔几秒说一声，不说就当没了
3. **我该找谁？** 查通讯录，只查你需要的那几个

**它不替换任何东西。** Slurm、torchrun、Megatron、SGLang 全都留着，
每个进程只加一行。

东西只有一个：**`tinyray` 这个 Python 包**。`pip install` 之后客户端和注册中心
都有了 —— 注册中心就是包里那个同名命令，不是另一个要单独编译和分发的产物：

```bash
pip install tinyray
tinyray --listen 0.0.0.0:8760
```

### 三个词：pool、slot、incarnation

| 词 | 大白话 | 例子 |
|---|---|---|
| **pool** | 一群人 | `"engine"` |
| **slot** | 一个**带编号的座位** | `3` |
| **incarnation** | 这座位上的**第几任** | `#7` |

`engine/3#7` 念作：engine 那群人里、3 号座位、第 7 任。

**座位不是人。人会走，座位还在。** 进程挂了，替补接的是同一个座位。

有些东西必须认座位 —— trainer 的 3 号找错人，NCCL 直接死。
有些完全不用 —— **根本没有「3 号 env worker」这回事**，谁都行。

**座位号 tinyray 不发，只登记。** 号是 launcher 早就给好的：
`RANK`、DP 编号、shard 编号、K8s StatefulSet 的序号。

**为什么还要「第几任」？** 一台机器卡了 30 秒被当成死了，替补坐上 3 号，
然后老进程又缓过来 —— **它也觉得自己坐在 3 号**。有了任期号，
收消息的一方能分清：`#6` 发来的东西，在 `#7` 上任之后**直接拒收**。

### 它不做什么

| 不做 | 谁做 |
|---|---|
| 拉起进程、分配 GPU | Slurm / Kubernetes / torchrun |
| 搬 tensor、权重、流式 token | NCCL / UCX / HTTP |
| task、sample、model version 是**什么意思** | 你的应用 |

tinyray 知道「engine/17 说自己没准备好」，但不知道 model version 是什么意思。
**它给你工具，怎么用你定。**

## 2. 全部 API 和数据结构

### 要记的名字：19 个 + 几个异常

| 在哪 | 名字 | 干什么 |
|---|---|---|
| 模块 | `join` | 报到，拿到自己的身份 |
| | `pool` / `apool` | 拿到一群人的视图（后者是 async 版） |
| | `request_id` | 一段调用共用一个幂等键，重试时不变 |
| Member | `ready` | 挂个牌子：我能接活了，顺带写上状态 |
| | `leave` | 主动走人，替补不用等租约过期 |
| | `stats` | 心跳和服务端的计数，好拿数字说话而不是拍脑袋 |
| Pool | `pick` | 要一个能用的 |
| | `slot` | 要 3 号座位那个 |
| | `all` | 要全部能用的 |
| | `epoch` | 把名单冻住 |
| 等条件 | `until` | 等到快照满足你给的判断为止，别的等待都建在它上面 |
| | `wait_departure` | 等某一任期离场（不是等谁来接手） |
| | `wait_replacement` | 等某个座位换人，拿到新任期 |
| Handle | `url` | 逃生口：流式、大包、长任务自己发 |
| | `label` | 短身份，给日志看（`identity` 是精确的 fencing 令牌） |
| | `timeout` | 改这一次调用的超时 |
| Epoch | `members` | 冻住的那份名单 |
| | `valid` | 这份名单还作不作数 |
| `join()` | `timeout=` | 等注册中心多久，默认 30 秒 |

`apool` 上每个等待都有 async 双胞胎（`auntil` / `await_ready` /
`await_departure` / `await_replacement`）—— 阻塞版在事件循环上不只是难看，它会
**停住整个循环**：实测 `pool.wait()` 一秒钟只放过 5 个 10ms 的 tick，本该有一百个。
| 异常 | `Unreachable` / `Fenced` / `RemoteError` / `TypeError` | 见 §5 |
| | `Stale` / `SeatTaken` / `NotFound` | 断线开轮 / 座位被占 / 找不到人 |

```python
import tinyray

# ── 报到 ───────────────────────────────────────────
me = tinyray.join("engine", policy="serving", slot=3, serves=svc)
me.ready(model_version=17)
me.leave()                        # 或者 with tinyray.join(...) as me

# join() 会等注册中心 —— launcher 常常比它先起来。等多久你说了算：
tinyray.join("engine", timeout=120)   # 注册中心起得慢，或者链路差
tinyray.join("engine", timeout=2)     # 地址写错了要立刻知道

# ── 找人 ───────────────────────────────────────────
p = tinyray.pool("engine")
p.pick(model_version=17)          # 要一个活着的、装了 17 的
p.slot(3)
p.all(model_version=17)
p.epoch(min=6)                    # min 不写就等齐 size 个

# ── 调用 ───────────────────────────────────────────
h = p.slot(3)
h.assign(task)
h.assign.timeout(5)(task)
h.url
```

注册中心的地址从 `TINYRAY_REGISTRY=host:port` 读，或者 `join(registry_url=)`。
只接受一个地址 —— 给一串会被明确拒绝，理由见后面「为什么不做副本」。

### 数据结构：6 个

**membership 线上只有两种 payload**：

```python
Beat:                             # 我发出去的
    pool, slot, incarnation       # 我是谁
    policy, size                  # 第一个报到的人定下，后面不一样就报错
    url, state, ready, leaving    # 我的牌子上写了什么
    watch: list[str]              # 我想看哪几群人
    seen:  dict[str, int]         # 我手上这几份名单是第几版

BeatAck:                          # 回给我的
    ttl_ms
    accepted: bool                # false = 你的座位被别人接了，退出吧
    pools:    dict[str, PoolDelta]
```

```python
PoolDelta:
    version: int                  # 第几版：用来算你落后了哪些
    roster:  int                  # 名单指纹：用来看还是不是这批人
    policy, methods, size
    changed: list[Member]         # 只回你还没见过的
    removed: list[int]
    full:    bool                 # true = 你落后太多了，这是全量
```

它们外面统一套 registry envelope，并用 `u32` 大端长度前缀加 MessagePack。
方法 RPC 是另一组 request/reply envelope，但复用同一个 framing helper；应用参数
在 `body` 里是 opaque MessagePack bytes，transport 不解释 Python 类型。

```python
Member:                           # 你看得到的
    slot, incarnation, url, state, ready
```

在名单里就说明它活着，所以没有 `alive` 字段。

**服务端自己多存一个到期时间，你永远看不到它。**
它要是也算进版本号，那每个人每次心跳都会让版本号涨，
**于是每个人每次心跳都收到一份全量名单** —— 这正是上一版
8,192 个 worker 传 **2.275 GB** 的老 bug。谁过期了由服务端判断，放进 `removed`。

**本地两个对象**：

```python
Handle:    NativeMember(Arc<Member>) + 可写覆盖
           state: dict              # 第一次访问才复制并缓存
           <方法名> → 调用代理
Snapshot:  Arc<Member> 名单 + 原生 id/slot 索引
           members: tuple[Handle]   # 第一次访问/迭代时才物化一次
Epoch:     同一份冻结原生视图
           members: tuple[Handle]   # 同样懒物化
           valid:   bool            # 现在的名单指纹 == 冻住时的指纹
```

每个缓存 pool 最多保留 all/ready 两份原生视图。成员更新时换一个 `Arc<Member>` 并
同时失效序列化快照、摘要和原生视图；已经交出去的 Snapshot/Epoch 继续持有旧 Arc，
所以 state 很大时也不复制，缓存变化或注册中心重启也改不动冻结值。

### 为什么要两个数字

举个具体的：**trainer 那群人有 128 个，5 号报了一句 `ready(step=100)`。**

现在两个地方要判断「变了没有」：

| 谁在问 | 该答什么 | 答错的后果 |
|---|---|---|
| **缓存**：我要不要更新手上的信息？ | **变了** | 别人永远看不到进度 |
| **名单**：这份名单还作数吗？ | **没变** | 128 张卡白跑一轮 |

**同一件事，一边要算「变了」，一边要算「没变」。一个数字说不了两句话。**

而且第二个**不该是个计数器**。计数器要靠人记得加 —— 以后往 `Member` 里
加个 `last_error`，写代码的人得停下来想「这算不算人变了」。
想错了不会报错，要等到某次训练平白作废才发现。

**名单指纹是算出来的**，只看座位号和任期号：

```
指纹 = hash(座位1,任期1) XOR hash(座位2,任期2) XOR ...
```

以后加多少字段都不会算错，因为它们根本没参与计算。
XOR 是自反的，所以进来和出去是同一个 O(1) 操作，不用重算整份名单。
**只有认座位的 pool 才需要维护它**，`churn` 和 `serving` 从来不冻名单。

### 几条说死的行为

- `pick()` 找不到人**报错**，不返回 `None`。
- `slot(k)` 的人不在**报错**，绝不悄悄换一个人给你。
- `ready()` **不给任何人发消息**，只写在自己身上，随下一次心跳捎过去。
  想让某个人马上知道，就直接调他的方法。
- 不给 `size()` / `count()`。要数数就 `len(p.all())`。

## 3. join 之后，你的进程里多了什么

### 代码分层

```text
tinyray-core
  └─ fork-safe FdTable

tinyray-proto
  ├─ registry / RPC envelope
  └─ framing、大小限制、listener helper

tinyray-membership
  ├─ cache.rs       roster、索引、冻结视图
  ├─ wait.rs        count/departure/replacement waiter
  ├─ shared.rs      publication、revision、通知域
  └─ heartbeat.rs   persistent registry connection + long poll

tinyray-registry
  └─ lease、fencing、publication ordering、delta log

tinyray
  ├─ Member / DiscoveryPool
  ├─ transport/client.rs
  ├─ transport/server.rs
  ├─ Router / Service
  └─ BlobRef

tinyray-client
  └─ PyO3 adapter；不再维护第二套 RPC transport

python/tinyray
  └─ Python API、签名绑定、类型恢复和异常语义
```

`tinyray-core` / `proto` 是叶子层；membership 和 registry 互不依赖；公开
`tinyray` crate 组合 membership 与 method RPC；`tinyray-client` 只负责把这套
Rust 内核交给 Python，并把 registry binary 一起装进 wheel。

### 进程和线程

典型 Python 进程有两套不依赖 GIL 的 native runtime：

```text
一个 Python 进程
├─ 主线程 / event loop
│   └─ 你的代码（Megatron / SGLang / agent）
├─ [Rust membership] 固定 2 个 worker
│   ├─ heartbeat + persistent registry connection
│   └─ roster cache / long-poll wakeup
├─ [Rust RPC] 进程共享 4 个 worker（第一次调用或 serves= 时创建）
│   ├─ multiplexed client connections
│   └─ native listener / framing / admission
└─ [Python handler adapter] 只在 serves= 时存在
    └─ Rust listener 进入 blocking worker，再拿 GIL 执行签名与方法
```

旧实现只有 heartbeat 在 Rust，方法 listener、连接和 framing 在 Python。现在凡是
**必须在 GIL 被占住时继续推进的状态机**都在 Rust：heartbeat、long poll、cache、
RPC reader/writer、timeout、cancel、fencing、backpressure 和 Blob ACK。

Python 只保留必须知道动态语言语义的部分：签名绑定、dataclass/TypedDict 恢复、
Python exception 和真正的应用 handler。Rust `Service` 则从 listener 直接在 Tokio
上 await，完全不进 Python。

**不给 `serves=` 就不起 listener，连端口都不占。** 出站 RPC client 按需创建并
复用进程级 runtime。

### 为什么不能用 Python 线程

这是最初引入 Rust 的理由，也是后来把 transport/state machine 继续下沉的判断标准。

Python 线程要跑任何一行代码，都得先拿到 GIL。假设主线程正卡在
`dist.all_reduce()` 里 —— Megatron **通常**会把 GIL 放开，心跳线程能跑。
但碰上一次长时间垃圾回收，或者一段纯 Python 的重活，**心跳就是跑不了**。

停的时间超过租约，这个 rank 被当成死了。它是 `collective` 的成员，
**后果是整轮训练作废**。

Rust 起的是系统线程，**只要它不去调 Python，主线程在干嘛跟它没关系**。
心跳不调 Python。**实测**：抢 GIL 的时候，系统线程只慢 **1.04 倍**，
Python 发起的慢 **49 倍**。

一句话：**「再忙也必须继续推进」的放 Rust；必须理解 Python 对象的才留 Python。**

（也想过起个独立的小进程。放弃了：方法调用要跨进程传参数，
又绕回序列化；而且那个小进程被 OOM killer 干掉，主进程根本不知道。）

### 心跳只证明「进程还在」

必须说清的边界：**它证明进程还在，不证明进程还在干活。**
主线程陷进一个 Python 死循环，Rust 线程照样按时发心跳。

**我们试过补这个洞，实测之后放弃了。** 做法是让 Python 侧起个线程定期「盖章」，
把「解释器多久没动了」一起报上去。问题是**盖章线程自己会被 GIL 饿死**：

| CPU 密集线程数 | 盖章间隔设 200 毫秒，实际观察到的中位 | 最大 |
|---|---|---|
| 1 | 205 毫秒 | 205 |
| 8 | 577 毫秒 | 1,460 |
| **16** | **949 毫秒** | **3,870** |

**一切正常的时候它就能飙到 3.9 秒。** 它的误报比它要抓的故障更常见 ——
而误杀正是我们批评别人的那个毛病，不能自己再犯一遍。

那卡死的进程谁来发现？**调用超时。** 调它超时 → 拿到 `Unreachable` → 换一个。
系统本来就会自愈。

> **tinyray 回答「这个进程还在吗」。**
> **「它还干活吗」由调用超时回答 —— 那是应用的事。**

想证明「业务真的在推进」只有一个办法：**应用自己报**，
比如每步调一次 `me.ready(step=N)`。没有任何自动机制能替它做这件事。

**但绝不能拿它当 barrier 用 —— 不是慢，是做不对。**
`state` 是「此刻的值」，不是「到过哪些地方的日志」。实测：三个 rank 各自
`ready(step=N)` 然后等所有人到齐，rank1 看到人齐了、通过、离开；
rank0 再去看时只剩两个人，**rank1 曾经到过 step 2 的证据已经蒸发了**，
于是它永远等不到。

barrier 要的是单调的证据（「到过至少 N」），通讯录给的是当前快照。
**这两样东西不匹配，换什么写法都补不上。** 要同步就用 NCCL。

### 所以 collective 的成员几乎不该暴露方法

心跳和方法 transport 都在 Rust 那边，进程再忙仍能续租、收 frame、执行 fencing
和 timeout；但 Python 业务方法最终仍要 GIL，**卡在 Python 里就跑不了 handler**。
如果服务本身实现为 Rust `Service`，则没有这层限制。
所以一个 trainer rank 卡在 `all_reduce` 里的时候，
它**活着，但你叫不动它**。

真实的框架正好印证：训练 worker 通常**不起独立的 RPC 服务**，只有负责派发的
那几个 rank 才起 server。它们能工作是因为训练框架在 C 扩展里放开了 GIL，
**这是运气，不是设计**。

**那训练进程收 batch 怎么办？batch 根本不走这一层。**
常见做法是先发一条元数据，**然后用 `dist.send` 发张量**。
控制通道上走的只有那条元数据。

### 四个容易踩的坑

- **Rust 那边的线程数写死成 2。** 它默认等于 CPU 核数 ——
  在 128 核的机器上就是 128 个线程跟你抢 CPU。
- **端口填 0，让内核分。** 拿到实际端口再写进注册记录。
  少一个配置项，也不会撞端口。
- **fork 之后必须重新 join。** `fork()` 只保留调用它的那个线程，
  Rust 的线程全没了。**PyTorch DataLoader 开 `num_workers>0` 就会踩这个。**
  用 `os.register_at_fork` 把旧的标成失效，**让它明确报错，而不是悄悄卡住**。
- **走的时候发一条带 `leaving` 的心跳**，替补马上能上，不用等租约过期。
  被 `SIGKILL` 就没这一步，靠租约兜底。

## 4. 四种人，四套管法

### 先拆成三个问题

一开始只有三种，但 Dispatcher 没地方放 —— 它挂了不用叫停全场（像 serving），
可你必须找到 DP 3 那一个（像 collective）。**「谁受影响」和「怎么找人」
是两件事，得分开问。**

| 问题 | 几种答案 |
|---|---|
| **换个人行不行？** | 谁来都行 / **必须是坐那个座位的** |
| **少一个，别人受影响吗？** | 不受 / 记一笔 / **全体停** |
| **怎么算「能用」？** | 心跳还在 / 还得自己报状态 / **得全员到齐** |

| 预设 | 换人 | 少一个 | 能用 | 谁是这样 |
|---|---|---|---|---|
| `churn` | 谁都行 | 不受影响 | 心跳还在 | env worker |
| `serving` | 谁都行 | 记一笔 | 自己报状态 | SGLang engine |
| `stateful` | 认座位 | 记一笔 | 自己报状态 | dispatcher / replay buffer |
| `collective` | 认座位 | **全体停** | **全员到齐** | trainer rank |

`stateful` 就是原来漏掉的那一族：**认座位，但不用叫停全场。**

**「只能有一个」不用第五个预设**，但要注意默认语义是**后来者居上**：
一个重启的 rank 必须能抢回自己的座位，哪怕死掉那个的租约还没过期。
选主要的恰好相反，所以它得显式要 `exclusive=True` —— 座位有人就拒绝，
等租约过期再来。

### 两条不能破的规矩

**认座位的，不许偷偷换人。** 座位空着就报错。悄悄给你另一个人，
比报错糟得多 —— 数据写错地方，你还查不出来。

**登记的是进程，不是任务。** 一个 env worker 长期在跑，
里面跑成千上万个 sandbox。**登记 worker（几千到几万），
不登记 sandbox（几十万）**，不然通讯录直接被淹。

### 为什么要「把名单冻住」

**主要原因跟故障没关系，是每次启动都会遇到的问题。**

`p.all()` 给的是「此刻还活着的人」。两个 rank 隔 50 毫秒调用它，
中间刚好有人租约到期 —— 3 号看到 128 个人，5 号看到 127 个。
**两边拿着不同的名单去建 process group，NCCL 当场死锁。**

collective 要的不是「一份活人名单」，是**所有人手上是同一份**。

```python
me = tinyray.join("trainer", policy="collective", slot=RANK, size=WORLD_SIZE)

ep = tinyray.pool("trainer").epoch()   # 等，直到人齐
require_agreed_roster(round_id, RANK, ep.roster, WORLD_SIZE)  # 启动器的独立协商
build_process_group(ep.members)
```

每个客户端独立冻结当前看到的完整名单；是否跨 rank 一致，要在建组前核对这一轮的指纹。
这也就是 `collective` 那条「全员到齐」的意思 —— 不是「我活着」，是「人齐了」。

### 附带一个好处：有人没了你能知道。但用法极容易写错

**在训练循环里查 `ep.valid` 是没用的。** 走一遍时间线：

```
t=0    7 号被 SIGKILL
t=0+   其余 127 个进入 all_reduce，卡住 —— 等不到 7 号
t=5s   租约到期，ep.valid 变成 False
       但没人读得到，他们全卡在 NCCL 里
```

**出事那一刻，所有人恰好都在到不了检查点的地方。** 正确写法是后台线程：

```python
def watchdog():
    while ep.valid:
        time.sleep(0.5)
    pg._abort()          # 主线程的 all_reduce 会抛出来

threading.Thread(target=watchdog, daemon=True).start()
```

能跑通是因为 **NCCL 阻塞时会放开 GIL**。

它比 NCCL 自带超时多的不是「更快」，是**一个 NCCL 拿不到的信号**：
NCCL 只知道「这次通信超时了」，分不清对方是死了还是就是慢，
所以超时必须长过最慢的正常操作；tinyray 看的是**进程在不在**，
跟通信多久无关，所以 5 秒是安全的。

**但要诚实：你也可以直接把 NCCL 超时调小。** 所以这个好处有多大，
**取决于你的超时被迫设多长** —— collective 路径里有存 checkpoint 的价值就大，
否则就小。

### 联系不上注册中心的时候

**不让你判断，让危险的操作自己失败：**

| 操作 | 断了的时候 |
|---|---|
| `pick()` / `all()` | **照常用缓存** —— 这是说好的降级 |
| 已经冻住的 `ep.valid` | **保持 True** —— 128 个人都活着，group 好好的，凭什么杀它 |
| **`epoch()`** | **报错** —— 拿过期名单建新 group，各家可能对不上 |

**已经建好的不动，要新建的拒绝。**

想知道自己是不是断着，看 metric `tinyray_last_beat_age_seconds`，
**不给 API** —— 一个要求十五个地方记得先查的标志位，会被十四个忘掉。

### 异步 DP：两层 pool，不用加预设

一个全局的 collective 池表达不了异步 DP —— 那意味着任何一个 rank 挂了全场停。
拆成两层就行：

```python
tinyray.join(f"dp{d}_ranks", policy="collective", slot=local_rank, size=tp*pp)
tinyray.join("dp_groups",    policy="stateful",   slot=d)   # 每组派 rank 0 代表
```

| 层 | 预设 | 少一个的后果 |
|---|---|---|
| 组内 `dp3_ranks` | `collective` | **这一组**作废 |
| 组间 `dp_groups` | `stateful` | 少个座位，**别的组照跑** |

**「整轮作废」还是「用剩下的人接着跑」，不是 tinyray 的区别，是你的选择** ——
它只翻一个布尔值，你看到 `valid=False` 之后是退出还是重新 `epoch(min=6)`，随你。
所以不用第五个预设，只要 `epoch()` 上那一个可选参数。

### push 还是 pull：你自己定

两种都行，因为它俩只是「谁调谁」。但有条规矩可以从上面推出来：

**谁来都行的 → pull；认座位的 → push。**

原因是**队列有多深**。异步 RL 里一次 rollout 的时长能差几十倍，
任务在 worker 的队列里排队的每一秒，它对应的模型版本就更旧一分。
pull 天生队列深度 ≤ 1 —— **任务被领走的那一刻才绑定模型版本。**

| 谁找谁 | 用哪种 |
|---|---|
| dispatcher → env worker | **pull**（env 谁来都行） |
| collector → dispatcher | **push**（必须是我这个 DP 的那一个） |
| agent → engine | **push + 亲和**（按前缀哈希找，复用 KV cache） |
| trainer 之间 | 都不是，走 NCCL |

pull 的经典反驳是轮询太贵 —— 一万个 worker 每秒问 10 次就是 100k 次/秒，
超过实测的 57k。解法是长轮询，而长轮询仍意味着每个成员有一条在途 TCP 请求；
这也是注册中心传输必须原生、有界、低开销的原因。

## 5. 互相调用

### 方法就是普通的类，一个装饰器都不用

```python
class CollectorService:
    def assign(self, task: TaskAssignment) -> TaskData: ...
    def _internal(self): ...            # 下划线开头的不对外

me = tinyray.join("collector", policy="stateful", slot=k,
                  serves=CollectorService())
```

`serves=` 在 `join()` 的时候：扫出不带下划线的方法、读它们的类型标注建一张
检查表、起一个 Tokio TCP listener、把裸 `host:port` 和方法名单写进注册记录。

### `h.assign(task)` 到底发生了什么

```
你这边   查方法名单 → 没这个名字当场报错
         application value 打包成 MessagePack → 超过 1 MB 出一句警告，照发
         写一帧 call envelope，target=collector/3#7
对方     对一下任期号 → 对不上返回 fenced status
         查方法表 → 按类型标注检查参数 → 调你写的那个方法
```

有三处是故意这么做的，不是实现细节：

- **`hasattr(h, "assign")` 查池公布的方法名单，不探测单个成员。**
  这样拼错未公布的方法名会在本地报错；滚动升级时，即使名字在名单里，
  也不能据此断定选中的成员实现了它。
- **1 MB 是「控制面不搬大数据」的提示线，不是闸门。** 光写在文档里没人看，
  所以超了要**出声**；但它不拦 —— 一次调用是点对点的，超了只是两端慢，
  不波及第三方。在阈值上硬失败，会把一个从 900 KB 长到 1.1 MB 的返回值
  变成一次停机，那比它要防的慢更糟。用 `tinyray.OversizeWarning` 可以静默。
  （注册中心的 state 预算相反，是硬限：state 要复制给每一个订阅者，
  实测 6 MB 到 20 个订阅者变成 120 MB，它保护的是别人。）
- **认任期号在库里拦掉，不在你的代码里。** 一个要十五个调用点记得的检查，会被十四个忘掉。

### 分得清「一定没跑」「可能跑了」「跑了但抛了」和「你写错了」

| 异常 | 送到了吗 | 你该干嘛 |
|---|---|---|
| `NotDelivered` | **确实没有** | 直接重试，不需要 request id |
| `OutcomeUnknown` | **不知道** | 先核对结果，除非操作幂等或业务按稳定 ID 去重 |
| `Fenced` | 送到了，但那边换人了 | **重新查地址再试** |
| `RemoteError` | 送到了，你的方法自己抛了 | **tinyray 绝不自动重试** |
| `TypeError` | 参数拒绝时没跑；返回类型转换失败时已跑 | 区分输入和输出错误，不要据此重放副作用 |

前两个都是 `Unreachable` 的子类，所以 `except Unreachable` 照旧能同时接住。

分界线是**对面读完这个请求了没有**，不是它答了什么码。对面在读完之前放弃的每
一条路 —— 长度读不懂、body 发到一半停住 —— 方法都还没被调用过，所以都是
`NotDelivered`。这几条原来掉进 `OutcomeUnknown`，等于把话说反了：本来可以原样
重发的非幂等调用被迫当成不安全。用带计数器的真实 callee 量过，这些情况下方法
被调用 **0 次**。

参数装不进签名同理：位置参数太多、少给必填、关键字名字不认识、同一个参数给两次
—— 方法一次都没跑，所以是**你的错**，走 `TypeError`，和类型不匹配同一条路。
它们原来回的是 `RemoteError`，那句话的意思是"方法跑了并且抛了异常"，而且
`except TypeError` 根本接不住。

这里原本只有三类，`Unreachable` 一个类兼管「连不上」和「超时」，文档还写着
「重试」—— 而超时恰恰意味着对面**可能已经做完了**。照着那句话重试就会做两遍。
连接被拒是确实没送到，读超时是不知道；**只有前者能盲目重试**，也只有后者需要
request id。这是这两类必须分开的全部理由。

**只在确定没送到的时候才盲目重试。** 业务异常一律原样抛给你 ——
只有你知道这个操作重复做行不行。

`RemoteError` 带着 `.type` / `.message` / `.traceback`，但**不还原成原来的异常类**，
因为那要求两边都有这个类，是种看不见的耦合。

### 超时和同步异步

```python
h.assign(task)                     # 用这个 pool 的默认值
h.assign.timeout(5)(task)          # 这一次改成 5 秒
```

超时挂在方法代理上，不当关键字参数传 —— 否则对方的方法自己有个 `timeout`
参数就撞了。**精调过的超时不能被统一掉** —— 真实的框架里明文写着「每次请求都必须
显式传超时」，那是吃过亏才立的规矩。

```python
tinyray.pool("collector").slot(3).assign(task)          # 阻塞
await tinyray.apool("collector").slot(3).assign(task)   # 异步
```

对方不用区分：`async def` 的方法会被投递到 `join()` 时所在的事件循环，
同步方法走 blocking worker。**不自己新建 Python 循环** —— 应用已有的 client、
锁和 task 都可能绑定在原来的循环上。

### 边界：30 秒、1 MB

这条线是量出来的。一个真实框架的十二条超时策略里，控制面是 2–30 秒，
数据面是 1800–3600 秒，**中间完全是空的**。

1 MB 那条是警告线不是上限：超了会出声，但东西照送。
超出的建议用 `.url` 自己发。**永远不会被替代的**：那个假装成 OpenAI 的代理端点、
SGLang 自己的端点、权重同步 —— 这些都是数据面。

### ttl 只管失联判定和流量，不管变化多久可见

早先这三件事绑在同一个数上：租约是 `ttl`，心跳间隔是 `ttl/4`，而那也是**发现
延迟的上界**。于是万卡规模下两个诉求直接打架 —— 调大 ttl 免得把 GC 停顿判成
失联，调小 ttl 才能让事件驱动及时。同一个旋钮，两个反方向。

标准做法是把「活着吗」和「变了吗」拆成两套机制：etcd 用 lease 加 watch 推送，
ZooKeeper 用 session timeout 加 watch，Consul 用健康检查加 blocking query。
共同点是租约管失效检测，另一套东西管变化通知。

tinyray 走的是 Consul 那条路，因为**它的协议里本来就有那个游标** —— 心跳带的
`seen: {池子: 版本}` 就是 blocking query 的 `index`。要加的只有「挂起」：

```text
客户端                      注册中心
  │── beat(seen={pub:7}) ──▶│
  │                          │ 续租 ✅（请求一到就做，不等）
  │                          │ 版本还是 7 → 不回，挂起
  │         （等待中）        │
  │                          │ ← pub 变成 8，唤醒
  │◀──── ack(delta) ────────│ 立刻回
```

那条持久 TCP 请求本来就在飞，只是先不回 frame。应答本身成了推送通道。

**关键是同一个请求身兼两职，而它的延迟会自适应**：没事发生时它是一次很长的租约
续期，有事发生时它是一次即时推送。所以客户端请求挂起的时长，就设成它本来要睡的
那个间隔 —— 请求数量一个不多，答复却从「定时返回」变成「有事就返回」。

**用户面对的仍然只有 `ttl_ms` 一个数**，但它现在只决定失联判定和流量。

| ttl | 旧的发现延迟上界 | 实测发现延迟 | 心跳/秒 |
|---|---|---|---|
| 2 s | 500 ms | 21 ms | 2.06 |
| 8 s | 2,000 ms | 19 ms | 0.75 |
| 20 s（默认） | 5,000 ms | **21 ms** | 0.44 |

**实测**，40,000 个成员静默态：

| | RSS | CPU |
|---|---|---|
| 固定间隔轮询 | 163 MiB | **622%** |
| 长轮询 | 325 MiB | **20.5%** |

约 4 KB 一条挂起请求。CPU 差 30 倍，因为那些请求原本都在空转 —— 跑去问一句
「变了吗」，得到「没有」。

三件事必须一起做对，少一件收益就没了：

- **续租在请求到达时做，不在回复时做。** 否则挂起 10 秒就是 10 秒不续租，
  成员会在等待中过期。
- **每个池子一个等待者列表，不是一个全局的铃。** 原型阶段实测：一个共享的铃
  在 4 万挂起下是 70.8% CPU，改成只唤醒真正变化的那个池子降到 10.3%。
- **发布要能取消在途的挂起请求。** 心跳循环现在的休息姿势就是挂在请求里，
  如果发布只能等它结束，`ready()` 的延迟就从即时退化到一个 hold —— 等于用一条
  即时通道换来另一条，净收益为零。心跳是幂等的，丢掉一个在途请求无害。
  实测发布延迟 0.6 毫秒。

代价是**惊群**：今天 5,000 个订阅方各自在自己的拍上收到变化，天然摊开在一个
间隔里；长轮询下它们会同时醒。实测 4 万人同时被唤醒共 1.75 核秒（约 44 微秒
一个）。注册中心按调用方 id 加抖动摊开，「大池子只该被少数人订阅」这条原则在
长轮询下变得更硬。

0.18 以后方法调用与注册中心统一为 `u32` 大端长度加 MessagePack。方法连接持久
多路复用：一条串行 writer、一个 reader 和 request ID -> waiter 表让同一 socket
最多承载 128 个在途调用，回复可乱序；端点/进程上限为 256/512 个在途调用，
物理连接上限为每端点 4 条、每进程 256 条。客户端按负载最小选择连接；当每条现有
连接都已有两个预留调用时就开下一条，避免单 writer/reader 队列过深。完整写出后
取消或超时只删自己的 waiter，迟到回复按已知 ID 丢弃；未知/重复 ID、坏 frame
或协议错才毒掉整条连接。每个
客户端的心跳循环仍持有一条**严格串行**连接：完整相关的 ack 才交回下一拍，取消
或任何协议/网络错误直接 drop socket，所以 beat 不需要 response map。端点是裸
`host:port`，
没有 HTTP/JSON listener。手工排障时用 socket 读写 frame，完整例子见
`examples/15_native_rpc.py`。两个 listener 都用 socket2 请求内核的 SOMAXCONN，
不再把 accept queue 固定在 128。方法 frame 在分配前受 32 MiB 硬上限、连接数/
在途 frame 数和 global/per-server 字节预算约束；大 frame 与普通控制消息分预算。
方法客户端池的 10 秒复用窗口短于方法服务端 15 秒 idle deadline；注册中心连接
另有 35 秒 idle deadline，覆盖客户端最多 30 秒的合并间隔，同时让沉默连接必然
收场。

方法 client 与 listener 的 framing、连接池、admission、multiplexing、fencing、
stats、fork 和 shutdown 现在都位于不依赖 PyO3 的公开 `tinyray` crate。Python
同步/异步调用只把参数、取消句柄和带 Blob ACK guard 的 reply 适配到这一个
`Client`；不会再维护第二份 socket/writer/reader 状态机。listener 接
`Arc<dyn Service>`：Rust router future 直接在 Tokio worker 上 await，不拿 GIL、
不经过 `spawn_blocking`；Python `serves=` 只在应用 handler adapter 内进入
blocking pool 并拿 GIL。因此 mixed Python/Rust pool 的连接语义、方法表、
request ID、错误分类与 batch 语义完全一致，差别只在应用 handler 从哪里执行。

连接 reader 的首字节边界只竞争 `readable()` readiness，不把 consuming `read()`
future 放进可能被 request completion、Blob activity 或 shutdown 取消的 `select!`。
readiness 分支胜出后再用 `try_read` 取首字节，`WouldBlock` 回到事件循环。这样即使
handler 完成和下一 frame 同时到达，也不会丢 prefix 的第一个 byte。

大 payload 另有显式 `BlobRef` 路径，但只承诺 Linux 同机。descriptor 不带任意
路径，只带 boot fingerprint、pid/fd、size、device/inode 和 sealed header token；
接收端按这个顺序先验证再只读 mmap。发送端的 memfd 没有 `/dev/shm` 名字，最后
一个 fd/mapping 消失时由内核回收，进程 SIGKILL 也一样。跨 boot、没有 `/proc`、
权限不符或未 seal 都直接失败，不会偷换成复制 bytes 或网络传输。普通 bytes 路径
仍走原 MessagePack frame。每条消息限制 64 个 BlobRef 和 512 MiB 不重复映射，
重复 descriptor 共享同一 `Arc<BlobInner>`；进程级兜底准入继续限制直接 serde 与
公开 descriptor 打开。调用参数 owner 随 pending/abandoned RPC 保留到迟到 reply
或断连，响应 owner 则先通过 reply/connection/server/process 四层准入，再由
request-ID 相关的 `blob_ack` 在接收方完成解码后释放。Rust raw API 返回带 ACK
guard 的 `ReceivedRawReply` / `ReceivedRpcReply`，不在调用方解码前提前释放；
guard 存活期间 client/server 都暂停普通 idle eviction，server 仍用 60 秒硬上限
约束恶意不确认连接。client connect 在 await 前创建并登记非阻塞 socket，fork
child 因而能连同 established socket 一起关闭正在连接的 fd。

## 6. 撑得住吗，靠谱吗

### 它撑的是人数，不是卡数

**实测**（24 核机器，压测器与服务端同机）：

| 指标 | 实测 |
|---|---|
| 峰值吞吐 | **327,000 次/秒**，零错误 |
| 峰值时服务端 CPU | **700% / 2400%** —— 瓶颈在压测器，不在它 |
| 10 万成员 | 跑通，订阅方看到全部 100,000 |
| 10 万成员时的 version | **恰好 100,000** —— 空转心跳一次都没算作变更 |

一个真实作业（1,024 GPU 训练 + 512 GPU 推理 + 5,000 个 env worker）：

| pool | 人数 | 心跳 | 次/秒 |
|---|---|---|---|
| trainer | 1,024 | 1 秒 | 1,024 |
| env | 5,000 | 10 秒 | 500 |
| engine | 64（TP=8） | 5 秒 | 13 |
| dispatcher | 8 | 5 秒 | 2 |
| **合计** | | | **约 1,540** |

占实测峰值的 **0.5%**。带宽约 600 KB/秒，而一次权重同步要广播几十 GB
—— **差五个数量级**。

**所以不分层、不分片，也不起第二份。** 见下面「为什么只有一份」。

撑不住的两样：**按任务登记**（会被淹）和**数据面**（本来就不经过它）。

### 内存看的是「成员数 × 订阅者数」

**实测**。这条比吞吐更容易踩：

| 场景 | 成员 × 订阅 | 内存 |
|---|---:|---:|
| 64 个 engine，8 个 dispatcher 订阅 | 512 | **2 MB** |
| 1 千成员，8 个订阅 | 8,000 | 9 MB |
| 1 万成员，8 个订阅 | 80,000 | 86 MB |
| 4 万成员，4 个订阅 | 160,000 | 367 MB |
| 10 万成员，4 个订阅 | 400,000 | **1.5 GB** |
| **8 个成员，2 千个订阅** | 16,000 | **0 MB** |

最后一行是反直觉的地方：**订阅者多不要紧，被订阅的池子大才要紧。**
代价来自「每个新订阅者第一次同步时，服务端把整个池子复制一份」——
池子小，复制两千次也还是小的。

没人订阅时一个成员占 **1.3 KB**。其中一半是 `state`：`{"shard": 3}` 只有一个键，
但底下的 BTreeMap 第一次插入就要占一整个 **632 字节**的叶节点。

**危险线：乘积超过 10 万要留意，超过 40 万就该改结构。**
改结构通常不是加机器，是**把订阅方向倒过来**，或者别把上万个东西塞进同一个池子。

这也是推荐 pull 的原因之一：一万个 agent 订阅 8 个 dispatcher，乘积只有 8 万；
反过来要 86 MB，而且 **pull 模式下那个上万人的池子根本没人需要订阅**。

**规矩：人多的 pool 只能被少数人看。**
破了不会报错 —— 只会内存爆炸，而且分配器不把它还给系统。

### 为什么只有一份

**因为挂了本来就不贵，而多起几份要付的代价比省下的多。**

它没有需要恢复的东西 —— 所有记录都是各人每个周期重新说一遍的。
所以杀掉再拉起，**一个心跳周期之后自己长回来**（**实测**）。
期间已经连上的照常工作，查地址走本地缓存。
「注册中心挂了」不是一次故障，是一个十几秒的空窗。

而多起几份要解决一个很难的问题：**增量同步的游标是每份各自递增的**。
客户端手上记着「我在第 100 版」，切到另一份（它在第 7 版）之后，
那边找不到第 100 版之后的变更，于是**什么都不发，客户端的缓存就此冻住**，
而且没有任何报错。要修就得给每份注册中心一个身份，客户端发现换人了就丢弃全量重来。

**这些代价换来的，只是把十几秒的空窗变成零。** 不值，所以不做。
`TINYRAY_REGISTRY` 只接受一个地址。

### 会被拒绝的心跳

注册中心没有鉴权，也不打算有。它只拦一件事：**一个出错的对端不能让状态坏掉。**

| 拒绝 | 不拒会怎样 |
|---|---|
| 任期号大得离谱（超过几百年后） | 高水位线是永久的，**那个座位再也没人能接** —— 对 trainer rank 就是作业永远起不来 |
| 池子名或 watch 名超过 512 字节 | 名字是 map 的键，还要回给每个订阅者 |
| watch 超过 64 个池子 | 订阅者会收到每个池子的完整名单 |
| 请求体超过 512 KiB | 任何人都能声明一个任意大的 body，注册中心会一路读进内存。**实测**：600 KiB 得到 413；400 KiB 进得来但因为**内容**超标被拒，两件事没有混为一谈 |

自家客户端撞不到后三条 —— 状态有 16 KiB 上限、watch 最多 64 个、名字有长度限制。
它们防的是手写请求，而协议是公开的。

**实测**：把畸形 JSON、错类型、负数 id、超大字段灌进去，全部 400 或拒绝，
进程不崩、不留脏池子，之后照常服务。

### join() 当场拒绝的东西

有些错不该等到心跳发出去才发现，因为发出去也不会有人替你拦：

| 拒绝 | 不拒会怎样 |
|---|---|
| `WORLD_SIZE=0` | 声明零个座位的池子会让 `epoch()` **冻结在"此刻在场的人"**身上 —— 实测一个孤零零的成员 82ms 就冻结了一整轮 |
| `slot >= size` | 4 个座位的世界里报 9 号，之后每一次凑齐判断都不可能成立 |
| 负数或超大的 `RANK` | 原来会漏出 `OverflowError: can't convert negative int to unsigned` |
| 非 ASCII 的池名、方法名、request id | 它们是 protocol identity/metadata；统一限制为可打印 ASCII，避免各语言构造出不同字节 |

报错点名是哪个环境变量 —— 这类问题十有八九出在 launcher 的模板里。

### 保证什么，不保证什么

| 保证 | 凭什么 |
|---|---|
| 注册中心**挂了**，已经连上的照常工作 | **实测**：杀掉它，查询和调用照走缓存；`stats()` 里的 `silence_ms` 和 `beats_failed` 让你**知道**手上的数据已经陈旧 |
| 它回来之后不会留下幻影 | **实测**：断线期间死掉的成员，注册中心一恢复 **0.00s** 就从缓存清掉 |
| 重启不会让活着的池子看起来是空的 | **实测**：3 次重启共采样 1180 次，**0 次**读到空池子 |
| 不会分裂成两派，不会抢着当老大 | 只有一份，没有共识，没有日志，没得可分裂 |
| 不会有两个进程冒充同一个座位 | 认任期号，而且在 transport 层强制。**注册中心重启会抹掉"这个座位最后归谁"的记忆，挡住越权的其实是客户端**：`accepted` 一旦为假就永不回真 —— 实测把它改成可恢复，一个冻住的旧主人醒来就把座位抢了回去 |
| 绝不无限期卡住 | 每次等待都有期限。挂起一个心跳最长半个租约 —— **实测**要求挂 60 秒、租约 2 秒，实际 1057ms |
| 走一趟不留东西 | **实测**：join、干活、leave 之后，线程、文件描述符和对象计数都回到起点；四种形态（普通、带调用、带 watch、带事件循环）各 12 轮 |
| 数据丢光了会自己长回来 | 各人每个周期重新说一遍 |

| 不保证 | 为什么能接受 |
|---|---|
| 强一致 —— 会读到过期地址 | 认任期号让它是安全的。但不白拿：调用会失败，得重查再试 |
| 广播一定全都到 | 要求全都到，等于要求失败（单次 99.9999%，做 500 万次全对的概率是 0.67%） |
| 一件事只做一次 | 重复做会出问题的操作，不重试 |
| 拦住两个进程抢同一张卡 | 没有账本就拦不住，那该调度器管 |

### 多久发现有人没了：按 pool 定

trainer 挂了每多等一秒就在烧全组 128 张卡，env 挂了等一分钟也没人在乎。

| pool | 心跳 | 租约 |
|---|---|---|
| `churn` | 10 秒 | 60 秒 |
| `serving` / `stateful` | 5 秒 | 20 秒 |
| `collective` | 1 秒 | 5 秒 |

**这张表自己跟自己有矛盾**：collective 想早点发现，但它的动作是叫停全场，
一次长时间垃圾回收就可能误判，代价是整轮作废。
**这个平衡点没有在真实负载上验证过。**
