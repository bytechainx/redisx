# redisx 公开 API

**版本 / 角色**：`redisx 0.2.0` · 生产可用的异步 Redis 适配器（三种拓扑 + 连接池背压 + 核心数据结构 + Streams 原语 + 批量读写）

## 公开消费面

| 面 | 类型 / 函数 | 说明 |
|----|-------------|------|
| 配置 | `RedisConfig`、`RedisConfigBuilder`、`RedisMode`、`ENV_*` 常量 | `from_env` / `from_toml` / `from_url` / `validate` / `builder`；密码在 `Debug` 与 `display_endpoint()` 中脱敏 |
| 连接池 | `RedisPool`、`RedisPoolPermit`、`RedisPoolStats`、`RedisMetricsSnapshot`、`RedisHealth` | `connect` / `new` / `acquire` / `ping` / `health_check` / `stats` / `metrics_snapshot` / `close`；`max_in_flight` + `acquire_timeout` 有界背压 |
| 命令客户端 | `RedisClient` | KV、Hash/List/Set/ZSet、Streams、事务、Lua、分布式锁 |
| 锁与脚本 | `RedisLock`、`generate_lock_token`、`lock_token_matches` | 带 token 校验的分布式锁 |
| Streams | `StreamEntry` | 流条目 |
| 事务 | `TxCmd` | MULTI/EXEC 事务命令 |
| 重试 | `RetryConfig`、`with_retry`、`RedisOperation`、`RedisRetrySafety`、`RedisAtomicity` | 指数退避 + 抖动 + 总 deadline；按副作用分类准入 |
| 错误 | `RedisError`（`is_retryable`）、`RedisResult`、`map_redis_error`、`map_redis_result` | thiserror 枚举 + 上游错误映射 |
| feature `pubsub`（默认开启） | `RedisPubSub`、`RedisPubSubMessage` | 原始 Pub/Sub 会话 |

## 最小用法

```rust,no_run
use redisx::{RedisConfig, RedisPool};

# async fn run() -> redisx::RedisResult<()> {
let pool = RedisPool::connect(RedisConfig::from_url("redis://127.0.0.1:6379")?).await?;
pool.set("hello", b"world".to_vec()).await?;
let value = pool.get("hello").await?;
assert_eq!(value.as_deref(), Some(b"world".as_slice()));
pool.ping().await?;
pool.close(std::time::Duration::from_secs(1)).await?;
# Ok(())
# }
```

## 拓扑

| 模式 | 连接方式 | 说明 |
| --- | --- | --- |
| `RedisMode::Standalone` | `ConnectionManager` | 单机；自动重连 + 指数退避 |
| `RedisMode::Cluster` | `ClusterConnection` | 种子节点发现；`MOVED`/`ASK` 由驱动跟随 |
| `RedisMode::Sentinel` | 哨兵发现 master + `ConnectionManager` | 必须提供 `sentinel_master`，否则 `validate()` 失败 |

Cluster 不支持非 0 逻辑库。

## 批量读写

三层均提供批量面。`RedisClient` 与 `RedisPoolPermit` 的批量入口**空入参短路 `Ok`**（空 `Vec` / `0` / `Ok(())`），不触碰连接；`RedisPool` 侧方法先 `acquire()` 再转发，未建连池上空批量同样报错（fail-closed）。

| 面 | 方法 | 说明 |
| --- | --- | --- |
| `RedisClient` | `mget` / `mset`（已有）/ `del_many` | `del_many` 返回实际删除的 key 数（`i64`），经 `route()`，分类 `RedisOperation::DeleteMany`（`AmbiguousWrite` + `MultiKeySingleSlot`），结果未知时不自动重试 |
| `RedisClient` | `hget_multi` / `hset_multi`、`lpush_multi` / `rpush_multi`、`sadd_multi` / `srem_multi` / `smismember`、`zadd_multi` / `zmscore` / `zrem_multi` | 结构批量变体，经 `with_pool_conn` 执行，**不经 `route()`、无自动重试**（与单条结构命令一致）；Cluster 下多 key 命令须落在同一 hash slot |
| `RedisClient` / `RedisPool` / `RedisPoolPermit` | `pipe_exec(&[TxCmd]) -> Vec<redis::Value>` | 非原子 `PIPELINE`（不加 `.atomic()`），命令按序发出、不保证原子性；任一命令服务端报错整体 `Err`；空入参 `Ok(vec![])`。`TxCmd` 新增 `Get` 变体与 `TxCmd::get` 构造器。Cluster 下 pipeline 可能按 slot 拆分路由，跨 slot 命令间顺序不保证（与 `multi_exec` 的 Cluster 边界同级） |
| `RedisPool` / `RedisPoolPermit` | `mget` / `mset` / `del_many` | permit 侧单命令预算执行；pool 侧 `acquire()` 转发；均**不经自动重试** |

`mget` / `hget_multi` / `smismember` / `zmscore` 返回与入参等长对齐的逐位结果；
`zadd_multi` 对外签名为 `(member, score)` 对（与 `zadd` 同序）。

未提供 `exists` 批量变体：Redis `EXISTS key [key ...]` 只返回聚合计数而非逐 key
结果，与 `mget` / `smismember` 的逐位语义不同；需要逐 key 存在性时用 `pipe_exec`
排 `TxCmd::get` 或循环单 `exists`。

## 重试与副作用安全

`RedisClient::with_retry` 只在命令的 `RedisRetrySafety` 为只读（`ReadOnly`）或幂等（`Idempotent`）时进入重试环；`SET`、`MSET`、`DEL`、`DeleteMany`、`PEXPIRE`、`INCR`、`PUBLISH` 等结果不明（`AmbiguousWrite`）或非幂等（`NeverAutomatic`）的命令**永远**只执行一次，避免超时后重复副作用。`RedisOperation::retry_safety()` / `atomicity()` 为 `const fn`，可在编译期归类。

## 能力边界

本 crate 提供 Redis 协议内的连接、命令、池化与重试治理；**不提供**Redis 服务端、缓存语义层（如 stale-while-revalidate）、跨 shard 事务或二级索引。TLS 经 rustls（webpki 根证书），不依赖 OpenSSL。
