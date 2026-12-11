//! 连接池的命令执行入口与超时预算。
// [INPUT]: 依赖连接池许可与 RedisPoolPermit 的执行方法。
// [OUTPUT]: 提供独立命令预算和调用级总预算两类连接执行入口。
// [POS]: 衔接许可获取与命令执行，分配排队和执行的预算。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::future::Future;
use std::time::{Duration, Instant};

use crate::error::{RedisError, RedisResult};

use super::{RedisBackend, RedisPool};

impl RedisPool {
    pub(crate) async fn with_conn<F, Fut, T>(&self, f: F) -> RedisResult<T>
    where
        F: FnOnce(RedisBackend) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        self.run(None, f).await
    }

    pub(crate) async fn with_conn_budget<F, Fut, T>(
        &self,
        command_budget: Duration,
        f: F,
    ) -> RedisResult<T>
    where
        F: FnOnce(RedisBackend) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        self.run(Some(command_budget), f).await
    }

    pub(crate) async fn with_conn_total_deadline<F, Fut, T>(
        &self,
        total: Duration,
        f: F,
    ) -> RedisResult<T>
    where
        F: FnOnce(RedisBackend) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        if total.is_zero() {
            return Err(RedisError::Timeout("redis 调用总 deadline 为 0".to_owned()));
        }
        self.run_total(Some(total), f).await
    }

    async fn run<F, Fut, T>(&self, command_budget: Option<Duration>, f: F) -> RedisResult<T>
    where
        F: FnOnce(RedisBackend) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        if let Some(budget) = command_budget {
            if budget.is_zero() {
                return Err(RedisError::Timeout("redis 命令预算为 0".to_owned()));
            }
        }
        let permit = self.acquire().await?;
        permit
            .execute_with_budget(Instant::now(), command_budget, f)
            .await
    }

    async fn run_total<F, Fut, T>(&self, total: Option<Duration>, f: F) -> RedisResult<T>
    where
        F: FnOnce(RedisBackend) -> Fut,
        Fut: Future<Output = RedisResult<T>>,
    {
        let started_at = Instant::now();
        let acquire_budget = match total {
            Some(total) => total.min(self.inner.acquire_timeout),
            None => self.inner.acquire_timeout,
        };
        let permit = self.acquire_with_timeout(acquire_budget).await?;
        permit
            .execute_with_total_deadline(started_at, total, f)
            .await
    }
}
