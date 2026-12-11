//! 客户端的键值命令与命令级重试路由。
// [INPUT]: 依赖 RedisClient 的重试路由与 pool::kv 的单次执行原语。
// [OUTPUT]: 提供 RedisClient 的单键、批量与过期操作。
// [POS]: 将键值命令映射到重试策略和底层命令。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use crate::error::RedisResult;
use crate::pool::kv;
use crate::resilience::{RedisOperation, RedisRetrySafety};

use super::RedisClient;

impl RedisClient {
    /// `GET`；缺失返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn get(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Get, "redis.get", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.get_once(&key).await }
        })
        .await
    }

    /// 二进制安全 `GET`（等价 [`RedisClient::get`]）。
    ///
    /// # Errors
    ///
    /// 同 [`RedisClient::get`]。
    pub async fn get_bytes(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        self.get(key).await
    }

    /// `SET`（无 TTL）。
    ///
    /// 重试安全分类经 [`RedisOperation::Set`] 矩阵单一来源（`AmbiguousWrite`）：
    /// 写入结果未知（超时/断连）时**不自动重试**，与 `RedisPool::set` 及
    /// `retry_safety()` 的矩阵语义一致，避免重试环在调用方不知情下覆盖并发
    /// 写入者的中间值。确需自动重试时，调用方应自行判定幂等性并显式包装。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn set(&self, key: &str, value: Vec<u8>) -> RedisResult<()> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Set, "redis.set", move || {
            let this = this.clone();
            let key = key.clone();
            let value = value.clone();
            async move { this.set_once(&key, value).await }
        })
        .await
    }

    /// 二进制安全 `SET`（等价 [`RedisClient::set`]）。
    ///
    /// # Errors
    ///
    /// 同 [`RedisClient::set`]。
    pub async fn set_bytes(&self, key: &str, value: Vec<u8>) -> RedisResult<()> {
        self.set(key, value).await
    }

    /// `PSETEX`（毫秒精度 TTL）。
    ///
    /// 相对 TTL 写入在超时/断连后结果未知，因此**不会**被自动重试。
    ///
    /// # Errors
    ///
    /// TTL 为 0 或小于 1ms 返回 [`RedisError::Config`](crate::RedisError::Config)；其余同 [`RedisClient::set`]。
    pub async fn set_ex(&self, key: &str, value: Vec<u8>, ttl: Duration) -> RedisResult<()> {
        let this = self.clone();
        let key = key.to_owned();
        self.route_with_safety(
            RedisRetrySafety::AmbiguousWrite,
            "redis.set_ex",
            move || {
                let this = this.clone();
                let key = key.clone();
                let value = value.clone();
                async move { this.set_ex_once(&key, value, ttl).await }
            },
        )
        .await
    }
}

impl RedisClient {
    /// `DEL`；返回是否真的删除了 key。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn del(&self, key: &str) -> RedisResult<bool> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Delete, "redis.del", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.del_once(&key).await }
        })
        .await
    }

    /// `DEL` 多 key；返回实际删除的 key 数（与 Redis `DEL` 原生返回一致）。
    ///
    /// 重试安全分类经 [`RedisOperation::DeleteMany`] 矩阵单一来源（`AmbiguousWrite`，
    /// 与 [`RedisClient::del`] 一致）：写入结果未知时**不自动重试**；Cluster 下多 key
    /// 须落在同一 hash slot（`MultiKeySingleSlot`），不做跨 slot 自动拆分。
    /// 空入参返回 `Ok(0)`，不触碰连接。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn del_many(&self, keys: &[&str]) -> RedisResult<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let this = self.clone();
        let owned: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
        self.route(RedisOperation::DeleteMany, "redis.del_many", move || {
            let this = this.clone();
            let owned = owned.clone();
            async move { this.del_many_once(owned).await }
        })
        .await
    }

    /// `EXISTS`。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn exists(&self, key: &str) -> RedisResult<bool> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Exists, "redis.exists", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.exists_once(&key).await }
        })
        .await
    }

    /// `INCRBY`（`delta = 1` 即 `INCR`）；返回自增后的值。
    ///
    /// # Errors
    ///
    /// 连接/协议失败、类型不匹配或超时时返回错误。
    pub async fn incr(&self, key: &str, delta: i64) -> RedisResult<i64> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Incr, "redis.incr", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.incr_once(&key, delta).await }
        })
        .await
    }

    /// `PEXPIRE`；key 不存在返回 `Ok(false)`。
    ///
    /// # Errors
    ///
    /// TTL 非法返回 [`RedisError::Config`](crate::RedisError::Config)；其余同 [`RedisClient::set`]。
    pub async fn expire(&self, key: &str, ttl: Duration) -> RedisResult<bool> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Expire, "redis.expire", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.expire_once(&key, ttl).await }
        })
        .await
    }
}

impl RedisClient {
    /// `PTTL`：key 不存在 → [`RedisError::Missing`](crate::RedisError::Missing)；无过期 → `Ok(None)`。
    ///
    /// # Errors
    ///
    /// key 不存在、连接/协议失败或超时时返回错误。
    pub async fn ttl(&self, key: &str) -> RedisResult<Option<Duration>> {
        let this = self.clone();
        let key = key.to_owned();
        self.route(RedisOperation::Ttl, "redis.ttl", move || {
            let this = this.clone();
            let key = key.clone();
            async move { this.ttl_once(&key).await }
        })
        .await
    }

    /// `MGET`；空入参返回空结果。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn mget(&self, keys: &[&str]) -> RedisResult<Vec<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let this = self.clone();
        let owned: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
        self.route(RedisOperation::Mget, "redis.mget", move || {
            let this = this.clone();
            let owned = owned.clone();
            async move { this.mget_once(owned).await }
        })
        .await
    }

    /// `MSET`（无 TTL；跨 Cluster slot 不承诺原子性）。
    ///
    /// 重试安全分类经 [`RedisOperation::Mset`] 矩阵单一来源（`AmbiguousWrite`，
    /// 与 [`RedisClient::set`] 一致）：写入结果未知时**不自动重试**。
    ///
    /// # Errors
    ///
    /// 连接/协议失败或超时时返回错误。
    pub async fn mset(&self, items: &[(&str, &[u8])]) -> RedisResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        let this = self.clone();
        let owned: Vec<(String, Vec<u8>)> = items
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_vec()))
            .collect();
        self.route(RedisOperation::Mset, "redis.mset", move || {
            let this = this.clone();
            let owned = owned.clone();
            async move { this.mset_once(owned).await }
        })
        .await
    }
}

impl RedisClient {
    async fn get_once(&self, key: &str) -> RedisResult<Option<Vec<u8>>> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::get(conn, &key).await })
            .await
    }

    async fn set_once(&self, key: &str, value: Vec<u8>) -> RedisResult<()> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::set(conn, &key, value).await })
            .await
    }

    async fn set_ex_once(&self, key: &str, value: Vec<u8>, ttl: Duration) -> RedisResult<()> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::set_ex(conn, &key, value, ttl).await })
            .await
    }

    async fn del_once(&self, key: &str) -> RedisResult<bool> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::del(conn, &key).await })
            .await
    }

    async fn exists_once(&self, key: &str) -> RedisResult<bool> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::exists(conn, &key).await })
            .await
    }

    async fn incr_once(&self, key: &str, delta: i64) -> RedisResult<i64> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::incr(conn, &key, delta).await })
            .await
    }

    async fn expire_once(&self, key: &str, ttl: Duration) -> RedisResult<bool> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::expire(conn, &key, ttl).await })
            .await
    }

    async fn ttl_once(&self, key: &str) -> RedisResult<Option<Duration>> {
        let key = key.to_owned();
        self.with_pool_conn(move |conn| async move { kv::ttl(conn, &key).await })
            .await
    }

    async fn del_many_once(&self, keys: Vec<String>) -> RedisResult<i64> {
        self.with_pool_conn(move |conn| async move { kv::del_many(conn, &keys).await })
            .await
    }

    async fn mget_once(&self, keys: Vec<String>) -> RedisResult<Vec<Option<Vec<u8>>>> {
        self.with_pool_conn(move |conn| async move { kv::mget(conn, &keys).await })
            .await
    }

    async fn mset_once(&self, items: Vec<(String, Vec<u8>)>) -> RedisResult<()> {
        self.with_pool_conn(move |conn| async move { kv::mset(conn, &items).await })
            .await
    }
}
