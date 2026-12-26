# 读请求的重试与解锁：改为一个发送器

基线：client-go `c3b50791b9fb`（TiDB v8.5.8 使用的版本）；client-rust `6ef94dd4`。下文 Go 的行号都指这个版本，`rr` = `internal/locate/region_request.go`，`rs` = `internal/locate/replica_selector.go`，`snap` = `txnkv/txnsnapshot/snapshot.go`，`lr` = `txnkv/txnlock/lock_resolver.go`。

## 1. 要解决的问题

client-go 只有**一份**“把请求发给一个 region、遇错重试”的代码：`RegionRequestSender`。点查、批量点查、扫描、coprocessor、解锁都用它。它只负责一个 region；region 变了，就返回 region error，由调用方重新定位。

client-rust 里同一段逻辑有**三份**，彼此已经不一致：

| 副本 | 位置 | 谁在用 |
|---|---|---|
| 通用框架 | `request/plan.rs`（`RetryableMultiRegion`） | 点查和批量点查的重试、解锁、全部写请求 |
| 扫描 | `transaction/transaction/scanner.rs`（`scan_round_inner`） | `Scanner` |
| coprocessor | `transaction/copr_sender.rs`（`CopSender`） | coprocessor |

后果有两个。第一，每修一处都要修三遍，漏一遍就是 bug。第二，通用框架把“发送、重试、拆分、解锁、合并”叠成多层，为每个 region 复制整个请求，错误也在合并时丢过（#164–#167 修了性能，#166 修了漏行）。

## 2. 目标与范围

- 读请求和解锁请求只经过一个发送器，行为与 client-go 相同。
- 删除 `scanner.rs` 和 `copr_sender.rs` 里各自的重试循环，以及 `plan.rs` 里只为读服务的部分。
- 点查、批量点查的第一次请求仍走现有的快速路径，CPU 不增加。

不在范围内：写请求（prewrite、commit、悲观锁、回滚、心跳），它们留在通用框架上，等写入阶段再迁；raw 接口、GC、`scan_locks` 等 tidb-rs 不用的公开接口，保持原样。因此通用框架这次不会整个删掉。

## 3. 设计

### 3.1 分层

```
调用方（点查 / 批量点查 / 扫描 / coprocessor / 解锁）
    定位 region；处理返回的 region error（退避、重新定位、重新分组）；处理锁
        │
RegionRequestSender::send(bo, request, region, timeout, options)
    在一个 region 内选副本、发送、按错误决定重试；不查 PD 重新定位
        │
ReplicaSelector（已有） / 存活检查（已有） / KvClient（已有）
```

这就是 client-go 的分层。`CopSender` 今天已经遵守这个约定：缓存里没有这个 region 或副本都试完时，返回一个假的 `EpochNotMatch`，由调用方重新定位。

### 3.2 发送器

```rust
pub(crate) struct RegionRequestSender<PdC> { /* pd_client, 观测器, 资源管控 */ }

impl<PdC: PdClient> RegionRequestSender<PdC> {
    // go: client-go locate.RegionRequestSender.SendReqCtx L2
    async fn send<R: KvRequest>(
        &mut self,
        bo: &mut Backoff,
        request: &mut R,
        region: &RegionVerId,
        timeout: Duration,
        options: &SendOptions,
    ) -> Result<Sent<R::Response>>;

    // go: client-go locate.RegionRequestSender.GetRPCError L1
    fn rpc_error(&self) -> Option<&Error>;
}

struct Sent<T> { response: T, region_error: Option<errorpb::Error>, target: Option<RpcContext> }
```

- 循环照 `sendReqState.next`（rr:901）逐步翻译：先处理上次的发送错误（`onSendFail` rr:1599）或 region error（`onRegionError` rr:1789），再选副本（`rs` 的 `next`），再退避，再发送。不再有“一轮候选副本”这个 Go 里没有的概念。
- 请求只借用，不复制；每次发送只改 `context`。
- `rpc_error` 给写请求以后迁移时用：提交时回复丢失，要靠它判断结果是否未知。

### 3.3 调用方

| 调用方 | 照着 Go 的哪个函数写 |
|---|---|
| 点查 | `KVSnapshot.get` snap:779 |
| 批量点查 | `batchGetSingleRegion` snap:590、`handleBatchGetRegionError` snap:557、`relocate` snap:353 |
| 扫描 | `Scanner.getData` scan.go:195、`resolveCurrentLock` scan.go:184 |
| coprocessor | `CopSender` 保留公开接口，内部改为调用发送器 |
| 解锁 | `getTxnStatus` lr:802、`checkSecondaries` lr:974、`resolveRegionLocks` lr:1112、`resolveLock` lr:1204、`resolvePessimisticLock` lr:1279 |

快速路径（`send_first` 等）的第一次请求如果失败，把结果作为“已经发过一次”交给发送器，由它从 `onSendFail` / `onRegionError` 继续，不重复发送。

## 4. 会改变的行为

都改成与 Go 相同，所以不需要新增例外。标“已核对”的，两边源码都逐行看过；其余来自对照阅读，实现时先写出能复现的测试再改。

| # | 情形 | 现在 | 改后（Go） | 依据 |
|---|---|---|---|---|
| 1 | 连接出错，但 leader 所在的机器还能连上 | 立刻换其他副本；都不行就清掉 region 缓存 | 退避后重试 leader，最多 10 次，再试其他副本；不清缓存 | rr:1599、rs 的 `onSendFailure`；已核对 |
| 2 | 请求超时（默认 30/60 秒） | 不检查机器是否存活 | 检查；连不上就标记，后续请求绕开它 | rs 的 `onSendFailure`；已核对 |
| 3 | TiKV 或网络层返回 `InvalidArgument`、`ResourceExhausted` 等状态 | 立即报错给用户 | 在预算内重试 | rr:1599；已核对 |
| 4 | leader 一直忙 | 探测一次 follower，之后只等 leader，不重新加载 region | leader 试 10 次后换其他副本，都不行就重新定位 | rs 的 `onServerIsBusy`、`isLeaderCandidate`；已核对 |
| 5 | 读请求没有设置超时 | 告诉 TiKV 的执行时限是 0（不限） | 点查 30 秒，批量点查和扫描 60 秒，查事务状态 20 秒 | snap:590、:779；点查和批量点查已核对 |
| 6 | 等完锁以后 | 发回原来的副本 | 重新定位、重新选副本 | snap:779；已核对 |
| 7 | 批量点查遇到锁，重试时又遇到 region 变化 | 丢掉已经读到的，整段重读 | 只重读还没读到的 key | snap:590；已核对 |
| 8 | 清理 async commit 事务的锁 | 逐个 region 扫描清理 | 按 region 分组、带 key、并发清理 | lr:1026、:1112；已核对 |
| 9 | 清锁时 leader 连不上 | 只试缓存里的 leader；取连接失败就结束 | 与其他请求一样换副本 | lr:1204；已核对 |
| 10 | `NotLeader` 指向一台连不上的机器 | 仍写进缓存 | 不改缓存 | rr:787；Go 一侧已核对 |
| 11 | 定位 region 时 PD 不可用 | 另有固定 20 秒预算 | 用这条读请求自己的预算 | `retry_pd_rpc`；Rust 一侧已核对 |
| 12 | `region_error` 等指标 | 有几种情况漏记，三份副本漏的不同 | 每次都记 | 对照阅读 |

第 1 条是主动放弃一个局部优势：现在换副本更快。但如果 leader 没有变，换副本只会得到 `NotLeader`，网络一抖动就给 follower 和 PD 增加请求；leader 真的不可用时，第 2 条的存活检查会让请求绕开它。

## 5. 步骤

每一步单独一个 PR，都能单独合并和回退。

| 步 | 内容 | 完成条件 |
|---|---|---|
| A | 发送器，先让 `CopSender` 用它；删 `copr_sender.rs` 的循环 | §6 的向量全过；coprocessor 的 CPU 不变 |
| B | 点查、批量点查的重试 | 同上；点查和批量点查的 CPU 不变 |
| C | 扫描；`Transaction::scan` 改用 `Scanner` | 同上；删掉扫描自己的循环 |
| D | 解锁的五种请求 | 混合集群的真实锁测试通过 |
| E | 删掉 `plan.rs`、`plan_builder.rs` 里只为读服务的代码 | 写请求的测试不变 |

A 先做，因为它的约定与 Go 最接近，改动最小，又能先把第 1、2、4 条改对。B 依赖 A。C、D 都只依赖 A，可以并行。

## 6. 验证

1. **与 Go 逐步对照的向量**。已有的 `region_error.jsonl` 只覆盖“一种错误重复出现”。新增“一串不同的错误”：在 client-go 的 `SendReqCtx` 上，用模拟的 TiKV 依次返回（连接错误、超时、忙、换 leader、region 变化……），记录每次发给哪个副本、`replica_read`、退避类型和次数、缓存是否失效。Rust 重放，要求逐项相同。这是主要的验收依据。
2. **每条行为变化**（§4）各有一个修改前失败、修改后通过的测试。
3. **真实集群**：读的同时切 leader、分裂和合并 region、杀 TiKV、断网络；比较 Go TiDB 与 tidb-rs 的结果和错误。
4. **性能**：点查、批量点查、索引回表、扫描的 CPU，允许 1% 以内的误差。

## 7. 风险

| 风险 | 对策 |
|---|---|
| 发送器对请求类型泛型，编译出多份，影响 PGO 和代码大小 | 选副本、处理错误等不依赖请求类型的部分写成非泛型函数 |
| 行为变化同时影响 coprocessor（重查询的主要路径） | A 步只改重试，不改成功路径；用真实集群的故障测试把关 |
| 重试次数变多，故障时尾延迟变化 | 预算不变（点查 20 秒等）；故障测试里记录 p99，与 Go 比 |
| 与正在进行的 `pinned` 工作冲突 | 发送器只调用 `KvClient`，不碰连接层 |

## 8. 维护者已定

- 不改公开接口：`CopSender`、`Transaction`、`Snapshot`、`Scanner` 的签名不变。
- Go 里 TiFlash、代理转发（`enableForwarding`）的分支不移植，在代码里写明；tidb-rs 目前没有用到。
- 已知差异继续记在 `specs/retry`、`specs/locate`、`specs/txnlock`；每步合并时删掉已经消除的条目。
