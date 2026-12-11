//! 分布式锁的所有权令牌、获取、释放与续租。
// [INPUT]: 依赖 RedisClient 执行 SET、INCR 与 Lua，依赖 script_value 解析整数结果。
// [OUTPUT]: 提供 RedisLock、令牌生成与校验函数，以及客户端锁操作。
// [POS]: 持有锁对象的私有字段与所有权校验脚本。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use std::time::Duration;

use redis::AsyncCommands;

use crate::client::RedisClient;
use crate::error::{RedisError, RedisResult};
use crate::error_map::map_redis_result;
use crate::pool::RedisBackend;

use super::script_value::redis_value_as_i64;

/// 持有锁时的所有权令牌 + fencing 序号。
#[derive(Clone, PartialEq, Eq)]
pub struct RedisLock {
    key: String,
    token: String,
    fence: u64,
}

impl std::fmt::Debug for RedisLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisLock")
            .field("key", &self.key)
            .field("token", &"***")
            .field("fence", &self.fence)
            .finish()
    }
}

impl RedisLock {
    /// 锁键。
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// 所有权令牌（禁止写入常规日志）。
    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    /// fencing 序号（关键写应携带并校验单调递增）。
    #[must_use]
    pub fn fence(&self) -> u64 {
        self.fence
    }

    /// 常量时间校验候选令牌是否为本锁的所有者。
    ///
    /// 使用常量时间比较，避免通过响应时间侧信道逐字节猜测令牌。
    #[must_use]
    pub fn verify_token(&self, candidate: &str) -> bool {
        lock_token_matches(&self.token, candidate)
    }
}

/// 常量时间比较两个锁令牌（[`RedisLock::verify_token`] 的纯函数形式）。
///
/// 长度不同立即返回 `false`；长度相同时逐字节异或累加，耗时与首个不同字节的位置无关。
///
/// # Examples
///
/// ```
/// use redisx::lock_token_matches;
///
/// assert!(lock_token_matches("lock-abc", "lock-abc"));
/// assert!(!lock_token_matches("lock-abc", "lock-abd"));
/// assert!(!lock_token_matches("lock-abc", "lock-ab"), "长度不同直接不匹配");
/// ```
#[must_use]
pub fn lock_token_matches(expected: &str, candidate: &str) -> bool {
    constant_time_eq(expected.as_bytes(), candidate.as_bytes())
}

/// 生成锁所有权令牌。
///
/// 令牌由进程内计数器、当前时间与进程标识混合而成，无需外部 RNG 依赖；不同进程、不同时刻
/// 的令牌不会碰撞（同一纳秒内的同进程调用由计数器区分）。
#[must_use]
pub fn generate_lock_token() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |delta| delta.as_nanos());
    format!("lk-{nanos:x}-{:x}-{seq:x}", std::process::id())
}

/// 常量时间字节比较（长度不同立即返回不相等）。
fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

/// 释放锁 Lua：仅 owner 可 `DEL`。
const RELEASE_LUA: &str = r"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
else
  return 0
end
";

/// 续租 Lua：仅 owner 可 `PEXPIRE`。
const EXTEND_LUA: &str = r"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
else
  return 0
end
";

impl RedisClient {
    /// 获取分布式锁：`SET key token NX PX ttl` + fencing `INCR fence:{key}`。
    ///
    /// 竞争失败返回 [`RedisError::Conflict`]。
    ///
    /// # Errors
    ///
    /// key 为空或 TTL 非法返回 [`RedisError::Config`]；竞争失败返回
    /// [`RedisError::Conflict`]；其余为连接/协议/超时错误。
    pub async fn lock_acquire(&self, key: &str, ttl: Duration) -> RedisResult<RedisLock> {
        if key.is_empty() {
            return Err(RedisError::Config("锁 key 不能为空".to_owned()));
        }
        if ttl.is_zero() || ttl.as_millis() == 0 {
            return Err(RedisError::Config("锁 TTL 不能为 0 或亚毫秒".to_owned()));
        }
        let millis = u64::try_from(ttl.as_millis())
            .map_err(|_| RedisError::Config("锁 TTL 过大".to_owned()))?;
        let token = generate_lock_token();
        let key_owned = key.to_owned();
        let fence_key = format!("fence:{key}");

        let acquired = self
            .with_pool_conn({
                let key = key_owned.clone();
                let token = token.clone();
                move |mut conn: RedisBackend| async move {
                    let reply: Option<String> = map_redis_result(
                        redis::cmd("SET")
                            .arg(&key)
                            .arg(&token)
                            .arg("NX")
                            .arg("PX")
                            .arg(millis)
                            .query_async(&mut conn)
                            .await,
                    )?;
                    Ok(reply.is_some())
                }
            })
            .await?;

        if !acquired {
            return Err(RedisError::Conflict(format!(
                "redis 锁竞争失败: {key_owned}"
            )));
        }

        let fence: i64 = self
            .with_pool_conn(move |mut conn: RedisBackend| async move {
                map_redis_result(conn.incr(fence_key, 1_i64).await)
            })
            .await?;

        if fence < 0 {
            return Err(RedisError::Internal(format!("redis fencing 异常: {fence}")));
        }

        Ok(RedisLock {
            key: key_owned,
            token,
            fence: fence.unsigned_abs(),
        })
    }
}

impl RedisClient {
    ///
    /// # Errors
    ///
    /// 脚本执行失败或超时时返回错误。
    pub async fn lock_release(&self, lock: &RedisLock) -> RedisResult<bool> {
        let value = self
            .eval_script(RELEASE_LUA, &[lock.key.as_str()], &[lock.token.as_bytes()])
            .await?;
        Ok(redis_value_as_i64(&value)? > 0)
    }

    /// 续租（compare-and-expire）；非 owner 返回 `Ok(false)`。
    ///
    /// # Errors
    ///
    /// TTL 非法返回 [`RedisError::Config`]；脚本执行失败或超时时返回错误。
    pub async fn lock_extend(&self, lock: &RedisLock, ttl: Duration) -> RedisResult<bool> {
        if ttl.is_zero() || ttl.as_millis() == 0 {
            return Err(RedisError::Config("续租 TTL 不能为 0 或亚毫秒".to_owned()));
        }
        let millis = u64::try_from(ttl.as_millis())
            .map_err(|_| RedisError::Config("续租 TTL 过大".to_owned()))?;
        let millis_bytes = millis.to_string().into_bytes();
        let value = self
            .eval_script(
                EXTEND_LUA,
                &[lock.key.as_str()],
                &[lock.token.as_bytes(), millis_bytes.as_slice()],
            )
            .await?;
        Ok(redis_value_as_i64(&value)? > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use crate::error::RedisError;
    use crate::pool::RedisPool;

    use super::{constant_time_eq, generate_lock_token, RedisLock};

    #[tokio::test]
    async fn lock_ttl_and_key_are_validated() {
        let client = RedisPool::test_probe(Arc::new(AtomicUsize::new(0))).client();
        let err = client
            .lock_acquire("k", Duration::ZERO)
            .await
            .expect_err("ttl=0");
        assert!(matches!(err, RedisError::Config(_)));
        let err = client
            .lock_acquire("k", Duration::from_nanos(1))
            .await
            .expect_err("亚毫秒");
        assert!(matches!(err, RedisError::Config(_)));
        let err = client
            .lock_acquire("", Duration::from_secs(1))
            .await
            .expect_err("空 key");
        assert!(matches!(err, RedisError::Config(_)));

        let lock = RedisLock {
            key: "k".into(),
            token: "t".into(),
            fence: 1,
        };
        let err = client
            .lock_extend(&lock, Duration::ZERO)
            .await
            .expect_err("续租 ttl=0");
        assert!(matches!(err, RedisError::Config(_)));
    }

    #[tokio::test]
    async fn lock_and_script_paths_reach_driver() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        let err = client
            .lock_acquire("lk", Duration::from_secs(1))
            .await
            .expect_err("probe");
        assert!(
            err.is_retryable() || matches!(err, RedisError::Internal(_)),
            "{err}"
        );

        let lock = RedisLock {
            key: "lk".into(),
            token: "t".into(),
            fence: 1,
        };
        // probe 返回非整数值 → 解析失败
        let _ = client.lock_release(&lock).await;
        let _ = client.lock_extend(&lock, Duration::from_secs(1)).await;
        let _ = client.eval_script("return 1", &["k"], &[b"1"]).await;
        let _ = client
            .script_load_and_eval("return 1", &["k"], &[b"1"])
            .await;
        let _ = client.eval_sha("deadbeef", &["k"], &[b"1"]).await;
        let _ = client
            .pipeline_set(&[("a", b"1".to_vec())], Some(Duration::from_secs(1)))
            .await;
        assert!(
            calls.load(Ordering::SeqCst) >= 6,
            "扩展命令应进入池连接路径"
        );
    }

    #[test]
    fn lock_accessors_and_token_verification() {
        let token = generate_lock_token();
        let lock = RedisLock {
            key: "k".into(),
            token: token.clone(),
            fence: 7,
        };
        assert_eq!(lock.key(), "k");
        assert_eq!(lock.token(), &token);
        assert_eq!(lock.fence(), 7);
        assert!(lock.verify_token(&token));
        assert!(!lock.verify_token("other"));
        assert!(!lock.verify_token(""));
        assert!(!lock.verify_token(&token[..token.len() - 1]));

        // 常量时间比较矩阵
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn generated_tokens_are_unique_and_well_formed() {
        let first = generate_lock_token();
        let second = generate_lock_token();
        assert!(first.starts_with("lk-"));
        assert!(first.contains('-'));
        assert_ne!(first, second);
        assert!(first.len() > 8);

        let other = generate_lock_token();
        assert!(!RedisLock {
            key: "k".into(),
            token: first,
            fence: 0
        }
        .verify_token(&other));
    }

    #[test]
    fn lock_debug_redacts_token() {
        let lock = RedisLock {
            key: "lock:k".into(),
            token: "secret-lock-token-value".into(),
            fence: 42,
        };
        let debug = format!("{lock:?}");
        assert!(debug.contains("lock:k"), "debug={debug}");
        assert!(debug.contains("***"), "debug={debug}");
        assert!(!debug.contains("secret-lock-token-value"), "debug={debug}");
    }
}
