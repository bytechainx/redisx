//! 统一过期时间的管道批量写入。
// [INPUT]: 依赖 RedisClient 的连接执行入口与 Redis Pipeline。
// [OUTPUT]: 提供 RedisClient::pipeline_set。
// [POS]: 用 MULTI/EXEC 执行批量 SET 或 PSETEX。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use crate::client::RedisClient;
use crate::error::{RedisError, RedisResult};
use crate::error_map::map_redis_result;
use crate::pool::RedisBackend;

impl RedisClient {
    /// 管道批量 `SET`（可选统一 TTL）；单次网络往返，按 `MULTI/EXEC` 执行。
    ///
    /// 跨 Cluster slot **不**承诺原子性。
    ///
    /// # Errors
    ///
    /// TTL 为 0 或亚毫秒返回 [`RedisError::Config`]；其余为连接/协议/超时错误。
    pub async fn pipeline_set(
        &self,
        items: &[(&str, Vec<u8>)],
        ttl: Option<Duration>,
    ) -> RedisResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        if let Some(ttl) = ttl {
            if ttl.is_zero() || ttl.as_millis() == 0 {
                return Err(RedisError::Config(
                    "pipeline TTL 不能为 0 或亚毫秒".to_owned(),
                ));
            }
        }
        let owned: Vec<(String, Vec<u8>)> = items
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect();
        let ttl_ms = match ttl {
            None => None,
            Some(ttl) => Some(
                u64::try_from(ttl.as_millis())
                    .map_err(|_| RedisError::Config("TTL 过大".to_owned()))?,
            ),
        };
        self.with_pool_conn(move |mut conn: RedisBackend| async move {
            let mut pipe = redis::pipe();
            pipe.atomic();
            for (key, value) in &owned {
                if let Some(millis) = ttl_ms {
                    pipe.cmd("PSETEX")
                        .arg(key)
                        .arg(millis)
                        .arg(value.as_slice())
                        .ignore();
                } else {
                    pipe.cmd("SET").arg(key).arg(value.as_slice()).ignore();
                }
            }
            let _: () = map_redis_result(pipe.query_async(&mut conn).await)?;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use crate::error::RedisError;
    use crate::pool::RedisPool;

    #[tokio::test]
    async fn pipeline_ttl_is_validated_and_empty_is_noop() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        client.pipeline_set(&[], None).await.expect("空 pipeline");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let err = client
            .pipeline_set(&[("k", b"v".to_vec())], Some(Duration::ZERO))
            .await
            .expect_err("ttl=0");
        assert!(matches!(err, RedisError::Config(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
