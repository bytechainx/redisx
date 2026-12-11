//! Lua 脚本执行、缓存回退与字符串返回接口。
// [INPUT]: 依赖 RedisClient 的连接执行入口与 script_value 的字符串转换。
// [OUTPUT]: 提供脚本文本、SHA 和类型化返回的客户端方法。
// [POS]: 封装 Redis 脚本缓存命令与 ACL 回退条件。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use redis::Script;

use crate::client::RedisClient;
use crate::error::{RedisError, RedisResult};
use crate::error_map::map_redis_result;
use crate::pool::RedisBackend;

use super::script_value::{redis_value_as_optional_string, redis_value_as_strings};

impl RedisClient {
    /// 执行 Lua 脚本（固定脚本体 + KEYS/ARGV；禁止拼接不可信输入进脚本源）。
    ///
    /// 优先使用 `EVALSHA`。若 ACL 拒绝 `EVALSHA` 或脚本加载，则用单条 `EVAL` 执行同一脚本。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；其余为连接/协议/超时错误。
    pub async fn eval_script(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<redis::Value> {
        if script.trim().is_empty() {
            return Err(RedisError::Config("redis Lua 脚本不能为空".to_owned()));
        }
        let keys: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
        let args: Vec<Vec<u8>> = args.iter().map(|arg| arg.to_vec()).collect();
        let body = script.to_owned();
        self.with_pool_conn(move |mut conn: RedisBackend| async move {
            let script = Script::new(&body);
            let mut invocation = script.prepare_invoke();
            for key in &keys {
                invocation.key(key);
            }
            for arg in &args {
                invocation.arg(arg.as_slice());
            }
            let result = match invocation.invoke_async(&mut conn).await {
                Err(err) if should_fallback_to_eval(&err) => {
                    redis::cmd("EVAL")
                        .arg(&body)
                        .arg(keys.len())
                        .arg(&keys)
                        .arg(&args)
                        .query_async(&mut conn)
                        .await
                }
                result => result,
            };
            map_redis_result(result)
        })
        .await
    }
}

impl RedisClient {
    /// 先 `SCRIPT LOAD` 再按 SHA 调用，返回 `(sha, value)`。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；`SCRIPT LOAD` 或调用失败时返回对应错误。
    pub async fn script_load_and_eval(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<(String, redis::Value)> {
        if script.trim().is_empty() {
            return Err(RedisError::Config("redis Lua 脚本不能为空".to_owned()));
        }
        let body = script.to_owned();
        let sha: String = self
            .with_pool_conn(move |mut conn: RedisBackend| async move {
                let sha: String = map_redis_result(
                    redis::cmd("SCRIPT")
                        .arg("LOAD")
                        .arg(body)
                        .query_async(&mut conn)
                        .await,
                )?;
                Ok(sha)
            })
            .await?;
        let value = self.eval_sha(&sha, keys, args).await?;
        Ok((sha, value))
    }

    /// `EVALSHA`：仅接受已加载的 SHA；脚本不存在 → [`RedisError::Missing`]。
    ///
    /// # Errors
    ///
    /// SHA 为空返回 [`RedisError::Config`]；脚本未加载返回 [`RedisError::Missing`]。
    pub async fn eval_sha(
        &self,
        sha: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<redis::Value> {
        if sha.trim().is_empty() {
            return Err(RedisError::Config("EVALSHA sha 不能为空".to_owned()));
        }
        let sha = sha.to_owned();
        let keys: Vec<String> = keys.iter().map(|key| (*key).to_owned()).collect();
        let args: Vec<Vec<u8>> = args.iter().map(|arg| arg.to_vec()).collect();
        self.with_pool_conn(move |mut conn: RedisBackend| async move {
            let mut cmd = redis::cmd("EVALSHA");
            cmd.arg(&sha).arg(keys.len());
            for key in &keys {
                cmd.arg(key);
            }
            for arg in &args {
                cmd.arg(arg.as_slice());
            }
            map_redis_result(cmd.query_async(&mut conn).await)
        })
        .await
    }
}

impl RedisClient {
    /// 执行 Lua 脚本并将返回值转换为可选 UTF-8 字符串（`Nil` → `Ok(None)`）。
    ///
    /// 支持 `Nil`、`SimpleString`、`BulkString`、`Int` 与 `Okay`；下游无需直接依赖 `redis` crate。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；非标量字符串或非 UTF-8 返回错误；其余为连接/协议/超时错误。
    pub async fn eval_script_string(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<Option<String>> {
        let value = self.eval_script(script, keys, args).await?;
        redis_value_as_optional_string(&value)
    }

    /// 执行 Lua 脚本并将返回值转换为字符串数组。
    ///
    /// 支持 `Nil`（空 `Vec`）、`Array`（元素为标量字符串/整数）以及单个标量值。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；元素非标量或非 UTF-8 返回错误；其余为连接/协议/超时错误。
    pub async fn eval_script_strings(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<Vec<String>> {
        let value = self.eval_script(script, keys, args).await?;
        redis_value_as_strings(&value)
    }

    /// 先 `SCRIPT LOAD` 再按 SHA 调用，并将返回值转换为可选 UTF-8 字符串，返回 `(sha, value)`。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；类型转换失败或连接/协议/超时错误返回对应错误。
    pub async fn script_load_and_eval_string(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<(String, Option<String>)> {
        let (sha, value) = self.script_load_and_eval(script, keys, args).await?;
        Ok((sha, redis_value_as_optional_string(&value)?))
    }

    /// 先 `SCRIPT LOAD` 再按 SHA 调用，并将返回值转换为字符串数组，返回 `(sha, values)`。
    ///
    /// # Errors
    ///
    /// 脚本体为空返回 [`RedisError::Config`]；类型转换失败或连接/协议/超时错误返回对应错误。
    pub async fn script_load_and_eval_strings(
        &self,
        script: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<(String, Vec<String>)> {
        let (sha, value) = self.script_load_and_eval(script, keys, args).await?;
        Ok((sha, redis_value_as_strings(&value)?))
    }
}

impl RedisClient {
    /// `EVALSHA` 并将返回值转换为可选 UTF-8 字符串（`Nil` → `Ok(None)`）。
    ///
    /// # Errors
    ///
    /// SHA 为空返回 [`RedisError::Config`]；脚本未加载返回 [`RedisError::Missing`]；类型转换失败返回对应错误。
    pub async fn eval_sha_string(
        &self,
        sha: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<Option<String>> {
        let value = self.eval_sha(sha, keys, args).await?;
        redis_value_as_optional_string(&value)
    }

    /// `EVALSHA` 并将返回值转换为字符串数组。
    ///
    /// # Errors
    ///
    /// SHA 为空返回 [`RedisError::Config`]；脚本未加载返回 [`RedisError::Missing`]；类型转换失败返回对应错误。
    pub async fn eval_sha_strings(
        &self,
        sha: &str,
        keys: &[&str],
        args: &[&[u8]],
    ) -> RedisResult<Vec<String>> {
        let value = self.eval_sha(sha, keys, args).await?;
        redis_value_as_strings(&value)
    }
}

fn should_fallback_to_eval(error: &redis::RedisError) -> bool {
    if error.code() != Some("NOPERM") {
        return false;
    }
    let Some((_, denied)) = error
        .detail()
        .and_then(|detail| detail.rsplit_once(" to run the "))
    else {
        return false;
    };
    let Some((command, _)) = denied.split_once(" command") else {
        return false;
    };
    ["script", "script|load", "evalsha"]
        .iter()
        .any(|name| command.trim_matches('\'').eq_ignore_ascii_case(name))
}
#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::error::RedisError;
    use crate::pool::RedisPool;

    use super::should_fallback_to_eval;

    #[test]
    fn eval_fallback_requires_noperm_for_script_cache_command() {
        for (reply, fallback) in [
            (
                "NOPERM User binance has no permissions to run the 'script|load' command",
                true,
            ),
            (
                "NOPERM User binance has no permissions to run the script|load command",
                true,
            ),
            (
                "NOPERM this user has no permissions to run the 'SCRIPT' command or its subcommand",
                true,
            ),
            (
                "NOPERM User binance has no permissions to run the 'evalsha' command",
                true,
            ),
            (
                "NOPERM User script has no permissions to run the 'get' command",
                false,
            ),
            (
                "NOPERM User binance has no permissions to access a key",
                false,
            ),
            (
                "NOPERM User binance has no permissions to run the 'eval' command",
                false,
            ),
            (
                "ERR User binance has no permissions to run the 'evalsha' command",
                false,
            ),
        ] {
            let error = redis::parse_redis_value(format!("-{reply}\r\n").as_bytes())
                .expect("解析 RESP 错误回复")
                .extract_error()
                .expect_err("服务端错误");
            assert_eq!(should_fallback_to_eval(&error), fallback, "{reply}");
        }
    }

    #[tokio::test]
    async fn script_arguments_are_validated() {
        let client = RedisPool::test_probe(Arc::new(AtomicUsize::new(0))).client();
        let err = client
            .eval_script("  ", &[], &[])
            .await
            .expect_err("空脚本");
        assert!(matches!(err, RedisError::Config(_)));
        let err = client
            .script_load_and_eval("", &[], &[])
            .await
            .expect_err("空脚本");
        assert!(matches!(err, RedisError::Config(_)));
        let err = client.eval_sha(" ", &[], &[]).await.expect_err("空 sha");
        assert!(matches!(err, RedisError::Config(_)));
    }

    #[tokio::test]
    async fn typed_lua_wrappers_validate_inputs_before_driver() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = RedisPool::test_probe(Arc::clone(&calls)).client();
        assert!(matches!(
            client.eval_script_string("  ", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert!(matches!(
            client.eval_script_strings("", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert!(matches!(
            client.script_load_and_eval_string(" ", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert!(matches!(
            client.script_load_and_eval_strings("", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert!(matches!(
            client.eval_sha_string("", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert!(matches!(
            client.eval_sha_strings("  ", &[], &[]).await,
            Err(RedisError::Config(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
