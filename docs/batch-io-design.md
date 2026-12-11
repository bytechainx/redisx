# 批量读写 API 设计稿（评审用）

> 状态：**已按 §10 裁定实施（v0.2.0）**。本文记录 API 签名、语义边界与测试面。

## 1. 背景与目标

redisx 现状：

- `RedisClient` 已有 `mget` / `mset`（`RedisOperation::Mget/Mset` 路由 + 重试矩阵），
  但 `del` 仍是单 key。
- `RedisPool` / `RedisPoolPermit` 只有单 key KV 命令（get/set/set_ex/del/exists/incr/expire/ttl/ping），
  **没有任何批量读写**。
- `structures.rs` 全部是单元素变体；`hdel` 已接受 `&[&str]`、`xdel`/`xack` 已接受多 id，
  其余结构无批量形式。
- `transaction.rs` 的 `multi_exec` 是 `MULTI`/`EXEC` 事务（`pipe.atomic()`），
  **没有非原子 `PIPELINE`**。

目标：三层（`RedisClient` / `RedisPool` / `RedisPoolPermit`）都支持批量读写；
命令面覆盖 KV 批量、四大结构批量变体、非原子 pipeline。

## 2. 设计原则

1. **签名风格对齐现状**：key 用 `&str`，value 用 `Vec<u8>` / `&[u8]`，
   批量入参用切片，返回与 Redis 原生命令语义一致（计数 / 逐位结果）。
2. **空入参短路**：`RedisClient` 与 `RedisPoolPermit` 的批量方法空入参直接返回 `Ok`（空 Vec / `0` / `()`），
   不触碰连接；`RedisPool` 侧方法先 `acquire()` 后转发（未建连池 fail-closed）。
3. **重试分类单一来源**：凡走 `route()` 的新命令必须先在 `RedisOperation`
   归类；结构命令与 pipeline 沿用 `with_pool_conn`（不自动重试），与现有
   `hset`/`sadd`/`multi_exec` 行为一致，不新增分类负担。
4. **Cluster 边界不变**：跨 slot 批量命令不做自动拆分，文档标注
   `MultiKeySingleSlot`，调用方用 hash tag 保证同槽（与 `mget`/`mset` 现状一致）。
5. **不引入新依赖**：全部基于 `redis` 0.27 `AsyncCommands` 与 `redis::cmd`/`redis::pipe`。

## 3. KV 批量（Pool / Permit 补齐 + Client 补 del_many）

### 3.1 `pool/kv.rs` 新增原语（`pub(crate)`）

```rust
pub(crate) async fn mget(conn: RedisBackend, keys: &[String])
    -> RedisResult<Vec<Option<Vec<u8>>>>;
pub(crate) async fn mset(conn: RedisBackend, items: &[(String, Vec<u8>)])
    -> RedisResult<()>;
pub(crate) async fn del_many(conn: RedisBackend, keys: &[String])
    -> RedisResult<i64>;
```

实现走 `AsyncCommands::get(Vec<String>)`（MGET）、`mset`、`del(Vec<String>)`（DEL 多 key）。
`client.rs` 现有 `mget_once`/`mset_once` 可改为复用这两个原语，消除重复。

### 3.2 `RedisPoolPermit` 新增

```rust
pub async fn mget(&self, keys: &[&str]) -> RedisResult<Vec<Option<Vec<u8>>>>;
pub async fn mset(&self, items: &[(&str, &[u8])]) -> RedisResult<()>;
pub async fn del_many(&self, keys: &[&str]) -> RedisResult<i64>;
```

模式与现有 `get`/`set`/`del` 完全一致：入参 owned 化 → `run_timed` 单命令预算。

### 3.3 `RedisPool` 新增

同名三个方法，`self.acquire().await?.<method>(...).await` 转发。

### 3.4 `RedisClient` 新增

```rust
pub async fn del_many(&self, keys: &[&str]) -> RedisResult<i64>;
```

- 路由：新增 `RedisOperation::DeleteMany` → `retry_safety() = AmbiguousWrite`，
  `atomicity() = MultiKeySingleSlot`（与 `Mset` 同档：结果未知不自动重试）。
- `mget`/`mset` 已存在，不动签名。

### 3.5 语义备注

- `mget` 返回 `Vec<Option<Vec<u8>>>`，与 keys 等长对齐，缺失位 `None`。
- `mset` 无 TTL。需要 TTL 的批量写走 `RedisClient::pipeline_set`，实现位于 `src/ext/pipeline.rs`。`TxCmd` 不含 TTL 变体。
- `del_many` 返回实际删除的 key 数（`i64`），与单 `del` 的 `bool` 不同——
  批量语义用计数，与 Redis DEL 原生返回一致。

## 4. 结构批量变体（仅 `RedisClient`，经 `with_pool_conn`）

全部沿用 structures.rs 现有模式：owned 化入参 → `with_pool_conn` → `map_redis_result`。
空入参短路 `Ok`。**不进 `route()`，无自动重试**（与 `hget`/`sadd`/`zscore` 一致）。

### 4.1 Hash

```rust
/// HMGET：返回与 fields 等长对齐的 Vec<Option<Vec<u8>>>
pub async fn hget_multi(&self, key: &str, fields: &[&str])
    -> RedisResult<Vec<Option<Vec<u8>>>>;
/// HSET 多字段：返回新增字段数
pub async fn hset_multi(&self, key: &str, items: &[(&str, &[u8])])
    -> RedisResult<i64>;
```

- `hget_multi` 用 `redis::cmd("HMGET")`（redis-rs `hget` 只发单字段 HGET，无 hmget 助手）。
- `hset_multi` 用 `redis::cmd("HSET").arg(key).arg(items)`：**不用** redis-rs
  `hset_multiple`——它发的是已废弃的 `HMSET`；`&[(field, value)]` 的
  `ToRedisArgs` 展开为 `f1 v1 f2 v2`，HSET 原生支持多字段并返回新增字段数。
- 已有 `hdel(&[&str])`、`hgetall` 即批量，不重复。

### 4.2 List

```rust
/// LPUSH key v1 v2 ...：返回推送后长度
pub async fn lpush_multi(&self, key: &str, values: &[Vec<u8>]) -> RedisResult<i64>;
/// RPUSH 同上
pub async fn rpush_multi(&self, key: &str, values: &[Vec<u8>]) -> RedisResult<i64>;
```

`conn.lpush(key, values)` / `rpush`：`Vec<Vec<u8>>` 作 `ToRedisArgs` 展开为多 value 参数。

### 4.3 Set

```rust
/// SADD 多成员：返回新增成员数
pub async fn sadd_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64>;
/// SREM 多成员：返回移除成员数
pub async fn srem_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64>;
/// SMISMEMBER：返回与 members 等长对齐的 Vec<bool>
pub async fn smismember(&self, key: &str, members: &[Vec<u8>])
    -> RedisResult<Vec<bool>>;
```

redis-rs 均有对应 `AsyncCommands`（`sadd`/`srem` 的 member 参数接受 `Vec` 展开，
`smismember` 原生存在）。

### 4.4 ZSet

```rust
/// ZADD 多成员（member, score 对）：返回新增成员数
pub async fn zadd_multi(&self, key: &str, items: &[(Vec<u8>, f64)]) -> RedisResult<i64>;
/// ZMSCORE：返回与 members 等长对齐的 Vec<Option<f64>>
pub async fn zmscore(&self, key: &str, members: &[Vec<u8>])
    -> RedisResult<Vec<Option<f64>>>;
/// ZREM 多成员：返回移除成员数
pub async fn zrem_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64>;
```

- `zadd_multi` 用 `conn.zadd_multiple(key, items)`——注意 redis-rs 参数序为
  `&[(score, member)]`，本 API 用 `(member, score)` 对外，对内转换。
- `zmscore` 用 `redis::cmd("ZMSCORE")`（redis-rs 无此助手）。

### 4.5 Streams / 事务 / PubSub

- Streams 已有 `xdel`/`xack` 多 id 与 `xrange`/`xread` 批量读，不新增。
- `multi_exec`/`multi_set` 已是事务批量，不动。
- PubSub 与批量读写无关，不动。

## 5. 非原子 PIPELINE

### 5.1 `TxCmd` 扩展

```rust
pub enum TxCmd {
    Set { key: String, value: Vec<u8> },
    Del { key: String },
    Incr { key: String },
    Get { key: String },   // 新增：让批量读可进 pipeline / MULTI
}
```

同步补 `TxCmd::get(key)` 构造器；`command_name()`/`key()` 加 `Get` 分支。
`#[non_exhaustive]` 已开，新增变体不算破坏性变更，但 `match` 穷尽性由编译器兜底。

### 5.2 `RedisClient::pipe_exec`

```rust
/// 非原子 PIPELINE：命令按序发出，不保证中间不被其它客户端插入；
/// 返回与 cmds 等长对齐的 Vec<redis::Value>。
pub async fn pipe_exec(&self, cmds: &[TxCmd]) -> RedisResult<Vec<redis::Value>>;
```

- 实现：`redis::pipe()`（**不**调 `.atomic()`），逐条 `pipe.cmd(...)`，
  `query_async` 返回 `Vec<redis::Value>`。
- 任一命令服务端报错时整体返回 `Err`（与 `multi_exec` 一致；逐条错误容忍不在本期）。
- 与 `multi_exec` 共享 `TxCmd` 与空入参语义（`multi_exec` 空 → `Config` 错；
  `pipe_exec` 空 → 直接 `Ok(vec![])`，pipeline 空提交无意义）。

### 5.3 `RedisPoolPermit::pipe_exec` / `RedisPool::pipe_exec`

```rust
pub async fn pipe_exec(&self, cmds: &[TxCmd]) -> RedisResult<Vec<redis::Value>>;
```

- Permit 侧经 `execute_with_total_deadline`/`run_timed` 在单命令预算内执行整条 pipeline
  （pipeline 在服务端视角是一段连续请求，计入一次命令预算合理）。
- Pool 侧 `acquire()` 转发。
- `TxCmd` 定义在 `crate::tx_cmd`（叶子模块），permit/pool 经 `crate::tx_cmd` 引用，
  避免 `client → pool → transaction → client` 模块环（module-rules MR-DEP-001）。

## 6. 重试 / 原子性矩阵影响

| 新公开入口 | 走 route()? | RedisOperation | retry_safety | atomicity |
| --- | --- | --- | --- | --- |
| `Client::del_many` | 是 | `DeleteMany`（新增） | AmbiguousWrite | MultiKeySingleSlot |
| `Client::mget/mset` | 已有 | Mget/Mset | 不变 | 不变 |
| 结构批量 10 个方法 | 否（with_pool_conn） | — | 不自动重试（同现有结构命令） | — |
| `Client::pipe_exec` | 否 | — | 不自动重试（同 multi_exec） | None（非原子） |
| `Permit/Pool::pipe_exec` | 否 | — | 不自动重试 | None |

`resilience.rs` 矩阵测试 `atomicity_contract_matrix` 需补 `DeleteMany` 断言。

## 7. 测试面

### 7.1 离线（无 Redis）

- 空入参短路：`mget(&[])`/`mset(&[])`/`del_many(&[])`/各结构批量空入参/`pipe_exec(&[])`
  在未建连状态下返回 `Ok`——进 `tests/pure_behavior.rs` 或 client/pool 内联测试。
- `TxCmd::get` 的 `command_name()`/`key()` 断言（transaction.rs 内联测试）。
- `RedisOperation::DeleteMany` 矩阵断言（resilience.rs 内联测试）。
- `tests/tdd_contracts.rs`：新公开入口各加一条 TDD-PROBE（红=未建连返回 Ok / 绿=fail-closed）。
- `tests/public_api.rs` / `tests/sdd_spec.rs`：按既有表结构补登记行。

### 7.2 真连（live / e2e）

- `tests/live_redis.rs` 新增用例：
  - pool/permit `mget`/`mset`/`del_many` 往返；
  - `hget_multi`/`hset_multi`、`lpush_multi`/`rpush_multi`、`sadd_multi`/`srem_multi`/`smismember`、
    `zadd_multi`/`zmscore`/`zrem_multi` 往返；
  - `client.del_many`、`client.pipe_exec`（GET+SET 混合、含 `TxCmd::get`）、
    `permit.pipe_exec` / `pool.pipe_exec`。
- `tests/e2e_redis.rs`：按 `E2E_MANIFEST` 对齐要求评估是否登记新公开面
  （`scripts/verify-e2e-coverage.mjs` 会核对）。

### 7.3 工作区侧连带（crate MR 之外，另行授权）

- `specs/features/002-*/contracts/public-api-contract.md` redisx 段：
  新增公开入口逐条登记（特性 002 门禁要求入口覆盖）。
- `specs/repos/infra/redisx/`：读数漂移与规格根回写按既有流程。

## 8. 文档与版本

- `docs/API.md`：新增方法逐条补签名与语义。
- `docs/标准.md`：§5 测试分层已覆盖，无需改；如评审认为 §1/§2 需点名批量面再议。
- `CHANGELOG.md`：新增「批量读写 API」条目。
- 版本：`0.1.2` → **`0.2.0`**（新增公开 API，0.x 语义下 minor bump；待评审确认，
  也可选 `0.1.3` 若按 patch 处理）。
- `Cargo.toml` `version` 与 `Cargo.lock` 同步。

## 9. 非目标（本期不做）

- 不做客户端侧 pipeline 流式句柄（逐条 yield 的 `Stream`），只做一次性 `pipe_exec`。
- 不做逐条命令错误容忍（pipeline 中单条失败整体 `Err`）。
- 不做 `WATCH`/乐观锁、Lua 批量封装扩展。
- 不做 Cluster 跨 slot 自动拆分 / hashtag 推断。
- 不做 Streams `xadd_multi`、`XPENDING` 批量等 streams 增量。
- 不做 `exists` 批量变体：Redis `EXISTS key [key ...]` 只返回聚合计数，无逐 key
  结果，与 `mget`/`smismember` 逐位语义不同；逐 key 存在性用 `pipe_exec` +
  `TxCmd::get` 替代。
- 不改 pubsub、lock、config 解析面。
- Cluster 下非原子 pipeline 可能按 slot 拆分路由、跨 slot 顺序不保证
  （与 `multi_exec` 的 Cluster 边界同级），由调用方 hash tag 兜底。

## 10. 裁定记录（2026-12-04，Agent 裁定，待人审复核）

1. **命令面清单**：批准。KV 3 个 + 结构 10 个 + `pipe_exec` 三层 + `TxCmd::Get`
   覆盖本 crate 已暴露结构的全部 Redis 原生批量命令；streams/pubsub 无缺口。
2. **`del_many` 返回 `i64`**：批准。与 Redis DEL 原生返回一致，与
   `sadd`/`zrem` 等计数型批量返回同档；`bool` 会丢失「删了几个」的信息。
3. **结构批量与 pipeline 不经 `route()`、无自动重试**：批准。与现有
   `hget`/`sadd`/`multi_exec` 行为一致；批量读失去 ReadOnly 重试属已知边界，
   须在 `docs/API.md` 对应条目注明。
4. **`TxCmd` 增加 `Get` 变体**：批准。`#[non_exhaustive]` 已开；GET 在
   MULTI/EXEC 与 PIPELINE 中均合法，使批量读可进事务与管道。
5. **`pipe_exec` 空入参返回 `Ok(vec![])`**：批准。空 pipeline 无副作用；
   `multi_exec` 空报 `Config` 错是因空 MULTI/EXEC 属逻辑错误，语义不同，不对齐。
6. **版本 `0.2.0`**：批准。0.x 语义下新增公开 API 走 minor bump。
7. **`zadd_multi` 对外 `(member, score)`**：批准。与 `zadd(key, member, score)`
   单值签名同序，降低学习成本；对内转 `(score, member)` 适配 redis-rs。

裁定后本稿转为实施基线；实施分支自 `origin/main` 新建，不依赖本 MR 合入顺序
（本 MR 仅含本文档）。
