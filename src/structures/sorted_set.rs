//! 有序集合的单成员与批量命令。
// [INPUT]: 依赖 RedisClient 的连接执行入口和 Redis 有序集合命令。
// [OUTPUT]: 提供成员写入、分值查询与移除方法。
// [POS]: 在客户端接口中保留成员与分值的参数和结果顺序。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use redis::AsyncCommands;

use crate::client::RedisClient;
use crate::error::RedisResult;
use crate::error_map::map_redis_result;

impl RedisClient {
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
}

impl RedisClient {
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
