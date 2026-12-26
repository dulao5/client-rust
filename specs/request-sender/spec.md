# 读请求的重试与解锁：改为一个发送器

基线：client-go `c3b50791b9fb`（TiDB v8.5.8 使用的版本）；client-rust `6ef94dd4`。下文 Go 的行号都指这个版本，`rr` = `internal/locate/region_request.go`，`rs` = `internal/locate/replica_selector.go`，`snap` = `txnkv/txnsnapshot/snapshot.go`，`lr` = `txnkv/txnlock/lock_resolver.go`。

## 1. 要解决的问题

client-go 只有**一份**“把请求发给一个 region、遇错重试”的代码：`RegionRequestSender`。点查、批量点查、扫描、coprocessor、解锁都用它。它只负责一个 region；region 变了，就返回 region error，由调用方重新定位。

client-rust 里同一段逻辑有**三份**，彼此已经不一致：

| 副本 | 位置 | 谁在用 |
|---|---|---|
| 通用框架 | `request/plan.rs`（`RetryableMultiRegion`） | 点查和批量点查的重试、解锁（B、D 步已迁走，E 步已删）、全部写请求 |
| 扫描 | `transaction/transaction/scanner.rs`（`scan_round_inner`，C 步已删） | `Scanner` |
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

每次发送除了把请求发出去，还要做下面这些事。今天 `Dispatch::send` 做一份，`CopSender` 另有一份，做得不全；合并后只有发送器做，一件都不能少：

| 事项 | Go 的位置 | 现在：通用框架 | 现在：`CopSender` |
|---|---|---|---|
| store 并发上限（`tidb_store_limit`） | `getStoreToken` rr:1577 | 有 | 有 |
| 资源管控：发送前 `on_request`，收到响应后 `on_response`，累计 RU；填 `override_priority` | `client_interceptor.go` | 有 | 有，但副本数固定传 1（读请求不用这个数，结果不受影响） |
| 重试时置 `is_retry_request` | rr:937 | 有 | 有 |
| 按目标副本改 `request_source` | rr:990 | 有 | 有 |
| 附上已知可跳过、可读的锁（`resolved_locks`、`committed_locks`） | `ClientHelper.SendReqCtx` | 有 | 有 |
| `source_stmt` | tidb 侧拦截器 | 有 | 有 |
| 目标地址观测、链路跟踪（含 `capture_batch_receive`） | 拦截器、OpenTracing | 有 | 有 |
| 本条语句的执行细节（`ExecDetails` 的 task-local，退避和等待都记在里面） | `util.ExecDetails` | 由调用方的作用域提供；发送器不另起 task，否则会丢 | 同左 |
| 读请求自己的超时（`tikv_client_read_timeout`）：到期就换下一个副本，不退避 | `onReadReqConfigurableTimeout` rs:580 | 有 | 有 |
| 运行时统计：每种请求的次数与耗时、每种错误的次数，`EXPLAIN ANALYZE` 和慢日志要打印 | `RegionRequestRuntimeStats` rr:129 | 有（`SnapshotRuntimeStats`） | **没有**；tidb-rs 的 coprocessor 统计因此缺这一项（`ReqStats`） |
| 指标：重试次数、陈旧读命中与未命中 | `SendReqCtx` 的 defer | 分散 | 分散 |

最后两行说明合并不只是搬代码：发送器统一记运行时统计，`CopSender` 新增一个可选的统计出口，A 步同时补上 coprocessor 缺的那一项。

### 3.3 调用方

| 调用方 | 照着 Go 的哪个函数写 |
|---|---|
| 点查 | `KVSnapshot.get` snap:779 |
| 批量点查 | `batchGetSingleRegion` snap:590、`handleBatchGetRegionError` snap:557、`relocate` snap:353 |
| 扫描 | `Scanner.getData` scan.go:195、`resolveCurrentLock` scan.go:184 |
| coprocessor | `CopSender` 保留公开接口，内部改为调用发送器 |
| 解锁 | `getTxnStatus` lr:802、`checkSecondaries` lr:974、`resolveRegionLocks` lr:1112、`resolveLock` lr:1204、`resolvePessimisticLock` lr:1279 |

没有单独的快速路径：第一次请求和重试走同一条代码，与 Go 相同（负责人已定，2026-12-26）。原来的 `send_first`、`execute_point_get` 等在 B 步删除。条件是点查和批量点查的 CPU 增加不超过 1%，超过才把快速路径加回来；B 步实测没有超过（§5）。

## 4. 会改变的行为

都改成与 Go 相同，所以不需要新增例外。标“已核对”的，两边源码都逐行看过；其余来自对照阅读，实现时先写出能复现的测试再改。

| # | 情形 | 现在 | 改后（Go） | 依据 |
|---|---|---|---|---|
| 1 | 连接出错，但 leader 所在的机器还能连上 | 立刻换其他副本；都不行就清掉 region 缓存 | 退避后重试 leader，最多 10 次，再试其他副本；不清缓存 | rr:1599、rs 的 `onSendFailure`；已核对 |
| 2 | 请求超时（默认 30/60 秒） | 不检查机器是否存活 | 检查；连不上就标记，后续请求绕开它 | rs 的 `onSendFailure`；已核对 |
| 3 | TiKV 或网络层返回 `InvalidArgument`、`ResourceExhausted` 等状态 | 立即报错给用户 | 在预算内重试 | rr:1599；已核对 |
| 4 | leader 一直忙 | 探测一次 follower，之后只等 leader，不重新加载 region | leader 试 10 次后换其他副本，都不行就重新定位 | rs 的 `onServerIsBusy`、`isLeaderCandidate`；已核对 |
| 5 | 读请求没有设置超时 | 告诉 TiKV 的执行时限是 0（不限） | 点查 30 秒，批量点查和扫描 60 秒，查事务状态 20 秒 | snap:590、:779；三种读都已核对 |
| 6 | 等完锁以后 | 发回原来的副本 | 重新定位、重新选副本 | snap:779；已核对 |
| 7 | 批量点查遇到锁，重试时又遇到 region 变化 | 丢掉已经读到的，整段重读 | 只重读还没读到的 key | snap:590；已核对 |
| 8 | 清理 async commit 事务的锁 | 逐个 region 扫描清理 | 按 region 分组、带 key、并发清理 | lr:1026、:1112；已核对 |
| 9 | 清锁时 leader 连不上 | 只试缓存里的 leader；取连接失败就结束 | 与其他请求一样换副本 | lr:1204；已核对 |
| 10 | `NotLeader` 指向一台连不上的机器 | coprocessor 不写；通用框架的 `handle_region_error` 仍写进缓存。另外我们只排除“确定连不上”，“状态未知”的也会写 | 只有确定连得上才写 | rr:787；已核对 |
| 11 | 定位 region 时 PD 不可用 | 另有固定 20 秒预算 | 用这条读请求自己的预算 | `retry_pd_rpc`；Rust 一侧已核对 |
| 12 | `region_error` 等指标 | 有几种情况漏记，三份副本漏的不同 | 每次都记 | 对照阅读 |

第 3 条说“都重试”，下面是 Go 明确不重试或另作处理的情形（都在 `onSendFail`，rr:1599-1656，已核对）：

| # | 情形 | 现在 | 改后（Go） |
|---|---|---|---|
| 3a | 我们自己取消（KILL、`max_execution_time`、语句结束） | 调用方丢弃 future，请求和退避一起停，不会走到重试 | 相同，不需要对应的分支；Go 是检查 ctx |
| 3b | `Canceled`，但不是我们取消的（keepalive 断开、TiKV 正在退出） | 查存活、丢掉这个地址的连接、清 region 缓存、换副本 | 关掉出错的那条连接，退避后重试；是否换副本按第 1 条 |
| 3c | 进程正在退出 | 没有这个判断，会一直重试到预算用完 | 不重试，返回 `ErrTiDBShuttingDown`。新增一个与 `StoreShuttingDown` 对应的公开函数，由 tidb-rs 在退出时调用（Go 在 `cmd/tidb-server/main.go:902`） |
| 3d | 资源组的错误 | 取资源组失败时立即返回；限流错误不会出现，因为我们没有实现客户端限流 | 相同：不重试。发送器把它和发送失败分开，不让它落进第 3 条 |

3b 的细节：Go 用版本号保证只关出错的那条连接（`CloseAddrVer`）。我们的批量流断开时，连接内部会自己重建流，这与 Go 的 `batchRecvLoop` 相同，但不能代替这里的关连接：keepalive 失败后，底层的 HTTP/2 连接也可能是坏的。现在按地址丢连接，可能误丢别的请求刚建好的新连接；改为只在缓存里仍是出错的那一条时才丢。

第 3 条的副作用：`ResourceExhausted` 也包括“响应超过大小上限”，重试多少次都一样。Go 会重试到预算用完，我们照做，但用户最后看到的错误会变，所以 §6 第 3 项要比较错误文本。

第 5 条的超时，在 Go 里是同一个数用在两处：既是本次 RPC 的等待时限，也写进 `max_execution_duration_ms`，让 TiKV 不再执行没人等的请求。设了 `tikv_client_read_timeout` 时用它代替。`max_execution_time` 不改这个数，到时由取消（3a）结束语句。

第 1 条是主动放弃一个局部优势：现在换副本更快。但如果 leader 没有变，换副本只会得到 `NotLeader`，网络一抖动就给 follower 和 PD 增加请求；leader 真的不可用时，第 2 条的存活检查会让请求绕开它。

### 4.1 过渡期：读和写的行为不同

写请求留在旧框架上，读请求逐步迁走，所以第 1、2、3、4、10 条在一段时间内只对读生效。两边共用 region 缓存、store 缓存和存活状态，影响如下：

| 共用的状态 | 旧的写路径会做什么 | 对新的读路径的影响 |
|---|---|---|
| 存活标记 | 连接出错时也调用同一个检查；它只会把“能连上”改成“连不上” | 不会互相抵消。只有健康检查循环能改回“能连上”，两条路径都不能 |
| region 缓存里的 leader | `NotLeader` 指向连不上的机器时仍写进缓存 | 读请求选副本时会再查存活，跳过这个 leader，多一次选择，不会反复撞它 |
| region 缓存 | 连接一出错就清掉这个 region | 下一个读要去 PD 重新加载。读不出错，但网络抖动时 PD 的请求仍来自写 |
| store 缓存与连接 | 连接一出错就丢掉 | 读会重新建连接；正在途中的请求持有旧连接，不受影响 |

结论：过渡期的读在有写请求时，不能完全得到第 1 条“不打扰 PD”的好处，但结果正确，也不会死循环。第 10 条不必等到写路径迁移：`handle_region_error` 里加同样的判断即可，A 步一起改，读写都生效。这张表在 A 步合并时写进 `specs/retry` 和 `specs/locate` 的已知差异，写请求迁走时删除。对应的测试：同一个客户端上，写请求和读请求交替遇到“leader 连不上”，检查存活标记不被改回、读请求不再发往那台机器。

## 5. 步骤

每一步单独一个 PR，都能单独合并和回退。

| 步 | 内容 | 完成条件 |
|---|---|---|
| A | 先做向量的录制器和重放器（§6 第 1 项），再写发送器，让 `CopSender` 用它；删 `copr_sender.rs` 的循环；`handle_region_error` 的第 10 条 | §6 的向量全过；`EXPLAIN ANALYZE` 的执行信息与 Go 相同；**合并前**在真实集群上跑完 §6 第 3 项的故障测试；coprocessor 的 CPU 不变 |
| B | 点查、批量点查：`src/transaction/snapshot_read.rs`，按 `KVSnapshot.get` 和 `batchGetKeysByRegions` 写 | 同上；点查和批量点查的 CPU 不变 |
| C | 扫描：`KVScanner` 按 `Scanner.getData` 写；`Transaction::scan` 改用它，因此逐个 region 读，不再并发 | 同上；删掉扫描自己的循环 |
| D | 解锁的五种请求 | 混合集群的真实锁测试通过 |
| E | 删掉 `plan.rs`、`plan_builder.rs`、`replica.rs` 里只为读服务的代码；`replica_selector.jsonl` 改由 `SendSelector` 重放 | 写请求的测试不变 |

A 先做，因为它的约定与 Go 最接近，改动最小，又能先把第 1、2、4 条改对。B 依赖 A。C、D 都只依赖 A，可以并行。

## 6. 验证

1. **与 Go 逐步对照的向量**。已有的 `region_error.jsonl` 只覆盖“一种错误重复出现”。新增“一串不同的错误”：在 client-go 的 `SendReqCtx` 上，用模拟的 TiKV 依次返回（连接错误、超时、忙、换 leader、region 变化……），记录每次发给哪个副本、`replica_read`、退避类型和次数、缓存是否失效。Rust 重放，要求逐项相同。这是主要的验收依据。
2. **每条行为变化**（§4）各有一个修改前失败、修改后通过的测试。
3. **真实集群**：读的同时切 leader、分裂和合并 region、杀 TiKV、断网络；比较 Go TiDB 与 tidb-rs 的结果和错误，包括完整的错误文本。
4. **性能**：点查、批量点查、索引回表、扫描的 CPU，允许 1% 以内的误差。

## 7. 风险

| 风险 | 对策 |
|---|---|
| 发送器对请求类型泛型，编译出多份，影响 PGO 和代码大小 | 选副本、处理错误等不依赖请求类型的部分写成非泛型函数 |
| 行为变化同时影响 coprocessor（重查询的主要路径） | A 步只改重试，不改成功路径；用真实集群的故障测试把关 |
| 重试次数变多，故障时尾延迟变化 | 预算不变（点查 20 秒等）；故障测试里记录 p99，与 Go 比 |
| 与正在进行的 `pinned` 工作冲突 | 发送器只调用 `KvClient`，不碰连接层 |

## 8. 维护者已定

- 不改公开接口：`CopSender`、`Transaction`、`Snapshot`、`Scanner` 已有的签名不变；只新增两处：coprocessor 的运行时统计出口（§3.2），进程退出标记（§4 的 3c）。
- Go 里 TiFlash、代理转发（`enableForwarding`）的分支不移植，在代码里写明；tidb-rs 目前没有用到。
- 已知差异继续记在 `specs/retry`、`specs/locate`、`specs/txnlock`；每步合并时删掉已经消除的条目。
