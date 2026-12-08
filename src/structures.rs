//! 一等数据结构 API：Hash / List / Set / Sorted Set。
//!
//! 全部走 [`RedisClient`] 的生产路径（池背压 + 命令超时 + 可选调用级 deadline），
//! 不提供绕过池的 raw 旁路。

use redis::AsyncCommands;

use crate::client::RedisClient;
use crate::error::RedisResult;
use crate::error_map::map_redis_result;

impl RedisClient {
    // ── Hash ──────────────────────────────────────────────────────────────

    /// `HSET key field value`；返回是否新建字段。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hset(&self, key: &str, field: &str, value: Vec<u8>) -> RedisResult<bool> {
        let key = key.to_owned();
        let field = field.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            let added: i64 = map_redis_result(conn.hset(key, field, value).await)?;
            Ok(added > 0)
        })
        .await
    }

    /// `HGET`；字段缺失返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hget(&self, key: &str, field: &str) -> RedisResult<Option<Vec<u8>>> {
        let key = key.to_owned();
        let field = field.to_owned();
        self.with_pool_conn(
            move |mut conn| async move { map_redis_result(conn.hget(key, field).await) },
        )
        .await
    }

    /// `HDEL`；返回删除字段数（`fields` 为空直接返回 0）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hdel(&self, key: &str, fields: &[&str]) -> RedisResult<i64> {
        if fields.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let fields: Vec<String> = fields.iter().map(|field| (*field).to_owned()).collect();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.hdel(key, fields).await)
        })
        .await
    }

    /// `HMGET`；返回与 `fields` 等长对齐的 `Vec<Option<Vec<u8>>>`，缺失字段为 `None`。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::hget`] 一致）。
    /// 空入参返回空结果，不触碰连接。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hget_multi(
        &self,
        key: &str,
        fields: &[&str],
    ) -> RedisResult<Vec<Option<Vec<u8>>>> {
        if fields.is_empty() {
            return Ok(Vec::new());
        }
        let key = key.to_owned();
        let fields: Vec<String> = fields.iter().map(|field| (*field).to_owned()).collect();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(
                redis::cmd("HMGET")
                    .arg(&key)
                    .arg(fields.as_slice())
                    .query_async(&mut conn)
                    .await,
            )
        })
        .await
    }

    /// `HSET` 多字段；返回新增字段数（`items` 为空直接返回 0）。
    ///
    /// 用原生 `HSET` 多字段形式（redis-rs `hset_multiple` 发的是已废弃的 `HMSET`，
    /// 故此处显式构造命令）。结构批量命令不经 `route()`，**无自动重试**。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hset_multi(&self, key: &str, items: &[(&str, &[u8])]) -> RedisResult<i64> {
        if items.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let items: Vec<(String, Vec<u8>)> = items
            .iter()
            .map(|(field, value)| ((*field).to_owned(), (*value).to_vec()))
            .collect();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(
                redis::cmd("HSET")
                    .arg(&key)
                    .arg(items.as_slice())
                    .query_async(&mut conn)
                    .await,
            )
        })
        .await
    }

    /// `HGETALL` → `(field, value)` 列表。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn hgetall(&self, key: &str) -> RedisResult<Vec<(String, Vec<u8>)>> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            let map: std::collections::HashMap<String, Vec<u8>> =
                map_redis_result(conn.hgetall(key).await)?;
            Ok(map.into_iter().collect())
        })
        .await
    }

    // ── List ──────────────────────────────────────────────────────────────

    /// `LPUSH`；返回推入后列表长度。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn lpush(&self, key: &str, value: Vec<u8>) -> RedisResult<i64> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.lpush(key, value).await)
        })
        .await
    }

    /// `RPUSH`；返回推入后列表长度。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn rpush(&self, key: &str, value: Vec<u8>) -> RedisResult<i64> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.rpush(key, value).await)
        })
        .await
    }

    /// `LPUSH key v1 v2 ...`；返回推送后列表长度（`values` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::lpush`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn lpush_multi(&self, key: &str, values: &[Vec<u8>]) -> RedisResult<i64> {
        if values.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let values = values.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.lpush(key, values).await)
        })
        .await
    }

    /// `RPUSH key v1 v2 ...`；返回推送后列表长度（`values` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::rpush`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn rpush_multi(&self, key: &str, values: &[Vec<u8>]) -> RedisResult<i64> {
        if values.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let values = values.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.rpush(key, values).await)
        })
        .await
    }

    /// `LPOP`；空列表返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn lpop(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        let key = key.to_owned();
        self.with_pool_conn(
            move |mut conn| async move { map_redis_result(conn.lpop(key, None).await) },
        )
        .await
    }

    /// `LRANGE start stop`（含端点）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn lrange(&self, key: &str, start: isize, stop: isize) -> RedisResult<Vec<Vec<u8>>> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.lrange(key, start, stop).await)
        })
        .await
    }

    /// `BLPOP` 阻塞弹出；返回 `(key, value)`，超时无元素返回 `Ok(None)`。
    ///
    /// Redis 的 `BLPOP` 超时精度为秒，因此 `timeout` 会被向上取整到至少 1 秒；阻塞预算取
    /// `command_timeout.max(timeout + 1s)`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或阻塞预算超时时返回错误。
    pub async fn blpop(
        &self,
        key: &str,
        timeout: std::time::Duration,
    ) -> RedisResult<Option<(String, Vec<u8>)>> {
        let seconds = timeout.as_secs().max(1);
        let key = key.to_owned();
        let budget = self
            .pool()
            .command_timeout()
            .max(timeout + std::time::Duration::from_secs(1));
        self.pool()
            .with_conn_budget(budget, move |mut conn| async move {
                map_redis_result(
                    redis::cmd("BLPOP")
                        .arg(&key)
                        .arg(seconds)
                        .query_async(&mut conn)
                        .await,
                )
            })
            .await
    }

    // ── Set ───────────────────────────────────────────────────────────────

    /// `SADD`；返回新增成员数。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn sadd(&self, key: &str, member: Vec<u8>) -> RedisResult<i64> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.sadd(key, member).await)
        })
        .await
    }

    /// `SADD` 多成员；返回新增成员数（`members` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::sadd`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn sadd_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64> {
        if members.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let members = members.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.sadd(key, members).await)
        })
        .await
    }

    /// `SREM` 多成员；返回移除成员数（`members` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::srem`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn srem_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64> {
        if members.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let members = members.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.srem(key, members).await)
        })
        .await
    }

    /// `SMISMEMBER`；返回与 `members` 等长对齐的 `Vec<bool>`。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::sismember`] 一致）。
    /// 空入参返回空结果，不触碰连接。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn smismember(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<Vec<bool>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let key = key.to_owned();
        let members = members.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.smismember(key, members).await)
        })
        .await
    }

    /// `SISMEMBER`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn sismember(&self, key: &str, member: &[u8]) -> RedisResult<bool> {
        let key = key.to_owned();
        let member = member.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.sismember(key, member).await)
        })
        .await
    }

    /// `SREM`；返回移除成员数。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn srem(&self, key: &str, member: &[u8]) -> RedisResult<i64> {
        let key = key.to_owned();
        let member = member.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.srem(key, member).await)
        })
        .await
    }

    // ── Sorted Set ────────────────────────────────────────────────────────

    /// `ZADD`；返回新增成员数。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zadd(&self, key: &str, member: Vec<u8>, score: f64) -> RedisResult<i64> {
        let key = key.to_owned();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.zadd(key, member, score).await)
        })
        .await
    }

    /// `ZADD` 多成员（`(member, score)` 对，与 [`RedisClient::zadd`] 同序）；
    /// 返回新增成员数（`items` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::zadd`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zadd_multi(&self, key: &str, items: &[(Vec<u8>, f64)]) -> RedisResult<i64> {
        if items.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        // redis-rs `zadd_multiple` 入参为 `(score, member)` 对，对内转换适配。
        let converted: Vec<(f64, Vec<u8>)> = items
            .iter()
            .map(|(member, score)| (*score, member.clone()))
            .collect();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.zadd_multiple(key, converted.as_slice()).await)
        })
        .await
    }

    /// `ZMSCORE`；返回与 `members` 等长对齐的 `Vec<Option<f64>>`，缺失成员为 `None`。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::zscore`] 一致）。
    /// 空入参返回空结果，不触碰连接。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zmscore(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<Vec<Option<f64>>> {
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let key = key.to_owned();
        let members = members.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(
                redis::cmd("ZMSCORE")
                    .arg(&key)
                    .arg(members.as_slice())
                    .query_async(&mut conn)
                    .await,
            )
        })
        .await
    }

    /// `ZREM` 多成员；返回移除成员数（`members` 为空直接返回 0）。
    ///
    /// 结构批量命令不经 `route()`，**无自动重试**（与 [`RedisClient::zrem`] 一致）。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zrem_multi(&self, key: &str, members: &[Vec<u8>]) -> RedisResult<i64> {
        if members.is_empty() {
            return Ok(0);
        }
        let key = key.to_owned();
        let members = members.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.zrem(key, members).await)
        })
        .await
    }

    /// `ZSCORE`；成员缺失返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zscore(&self, key: &str, member: &[u8]) -> RedisResult<Option<f64>> {
        let key = key.to_owned();
        let member = member.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.zscore(key, member).await)
        })
        .await
    }

    /// `ZREM`；返回移除成员数。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn zrem(&self, key: &str, member: &[u8]) -> RedisResult<i64> {
        let key = key.to_owned();
        let member = member.to_vec();
        self.with_pool_conn(move |mut conn| async move {
            map_redis_result(conn.zrem(key, member).await)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::error::RedisError;
    use crate::pool::RedisPool;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn empty_hdel_short_circuits() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        assert_eq!(client.hdel("k", &[]).await.expect("空 fields"), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn structure_commands_enter_driver() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        let err = client
            .hset("k", "f", b"v".to_vec())
            .await
            .expect_err("probe");
        assert!(matches!(err, RedisError::Connection(_)), "{err}");
        let _ = client.hget("k", "f").await;
        let _ = client.hgetall("k").await;
        let _ = client.hdel("k", &["f1", "f2"]).await;
        let _ = client.lpush("k", b"v".to_vec()).await;
        let _ = client.rpush("k", b"v".to_vec()).await;
        let _ = client.lpop("k").await;
        let _ = client.lrange("k", 0, -1).await;
        let _ = client
            .blpop("k", std::time::Duration::from_millis(10))
            .await;
        let _ = client.sadd("k", b"m".to_vec()).await;
        let _ = client.sismember("k", b"m").await;
        let _ = client.srem("k", b"m").await;
        let _ = client.zadd("k", b"m".to_vec(), 1.5).await;
        let _ = client.zscore("k", b"m").await;
        let _ = client.zrem("k", b"m").await;
        let _ = client.hget_multi("k", &["f1", "f2"]).await;
        let _ = client
            .hset_multi("k", &[("f1", b"v".as_slice()), ("f2", b"w".as_slice())])
            .await;
        let _ = client
            .lpush_multi("k", &[b"a".to_vec(), b"b".to_vec()])
            .await;
        let _ = client
            .rpush_multi("k", &[b"a".to_vec(), b"b".to_vec()])
            .await;
        let _ = client
            .sadd_multi("k", &[b"m1".to_vec(), b"m2".to_vec()])
            .await;
        let _ = client
            .srem_multi("k", &[b"m1".to_vec(), b"m2".to_vec()])
            .await;
        let _ = client
            .smismember("k", &[b"m1".to_vec(), b"m2".to_vec()])
            .await;
        let _ = client
            .zadd_multi("k", &[(b"m1".to_vec(), 1.0), (b"m2".to_vec(), 2.0)])
            .await;
        let _ = client.zmscore("k", &[b"m1".to_vec(), b"m2".to_vec()]).await;
        let _ = client
            .zrem_multi("k", &[b"m1".to_vec(), b"m2".to_vec()])
            .await;
        assert!(
            calls.load(Ordering::SeqCst) >= 24,
            "结构命令应进入池连接路径"
        );
    }

    #[tokio::test]
    async fn empty_batch_structure_ops_short_circuit() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        assert_eq!(
            client.hget_multi("k", &[]).await.expect("空 HMGET"),
            Vec::<Option<Vec<u8>>>::new()
        );
        assert_eq!(client.hset_multi("k", &[]).await.expect("空 HSET"), 0);
        assert_eq!(client.lpush_multi("k", &[]).await.expect("空 LPUSH"), 0);
        assert_eq!(client.rpush_multi("k", &[]).await.expect("空 RPUSH"), 0);
        assert_eq!(client.sadd_multi("k", &[]).await.expect("空 SADD"), 0);
        assert_eq!(client.srem_multi("k", &[]).await.expect("空 SREM"), 0);
        assert_eq!(
            client.smismember("k", &[]).await.expect("空 SMISMEMBER"),
            Vec::<bool>::new()
        );
        assert_eq!(client.zadd_multi("k", &[]).await.expect("空 ZADD"), 0);
        assert_eq!(
            client.zmscore("k", &[]).await.expect("空 ZMSCORE"),
            Vec::<Option<f64>>::new()
        );
        assert_eq!(client.zrem_multi("k", &[]).await.expect("空 ZREM"), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 0, "空入参不得触达 driver");
    }
}
