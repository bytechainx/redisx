//! Lua 返回值到整数与 UTF-8 字符串的转换。
// [INPUT]: 依赖 redis::Value 与 RedisError 表达脚本结果及转换错误。
// [OUTPUT]: 提供整数、可选字符串与字符串数组转换。
// [POS]: 供 lock 与 script 共用的纯转换模块。
// [PROTOCOL]: 变更时更新此头部，然后检查 CLAUDE.md

use crate::error::{RedisError, RedisResult};

/// 将 Lua 返回的整数语义值解析为 `i64`。
pub(super) fn redis_value_as_i64(value: &redis::Value) -> RedisResult<i64> {
    match value {
        redis::Value::Int(number) => Ok(*number),
        redis::Value::Okay => Ok(1),
        redis::Value::Nil => Ok(0),
        redis::Value::BulkString(bytes) => std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| RedisError::Internal("redis Lua 返回值无法解析为整数".to_owned())),
        redis::Value::SimpleString(text) => text
            .parse()
            .map_err(|_| RedisError::Internal(format!("redis Lua status 无法解析: {text}"))),
        _ => Err(RedisError::Internal(
            "redis Lua 返回了非整数类型".to_owned(),
        )),
    }
}

/// 将单个 Lua 标量返回值解析为 UTF-8 `String`。
fn redis_value_as_scalar_string(value: &redis::Value) -> RedisResult<String> {
    match value {
        redis::Value::SimpleString(text) => Ok(text.clone()),
        redis::Value::BulkString(bytes) => {
            std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| {
                RedisError::Serialization("redis Lua 返回值非有效 UTF-8 字符串".to_owned())
            })
        }
        redis::Value::Int(number) => Ok(number.to_string()),
        redis::Value::Okay => Ok("OK".to_owned()),
        _ => Err(RedisError::Internal(
            "redis Lua 返回了非标量字符串类型".to_owned(),
        )),
    }
}

/// 将 Lua 返回值解析为 `Option<String>`（`Nil` → `Ok(None)`）。
pub(super) fn redis_value_as_optional_string(value: &redis::Value) -> RedisResult<Option<String>> {
    match value {
        redis::Value::Nil => Ok(None),
        other => redis_value_as_scalar_string(other).map(Some),
    }
}

/// 将 Lua 返回值解析为 `Vec<String>`（支持 `Nil`、标量与标量数组）。
pub(super) fn redis_value_as_strings(value: &redis::Value) -> RedisResult<Vec<String>> {
    match value {
        redis::Value::Nil => Ok(Vec::new()),
        redis::Value::Array(items) => items.iter().map(redis_value_as_scalar_string).collect(),
        other => Ok(vec![redis_value_as_scalar_string(other)?]),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::RedisError;

    use super::{redis_value_as_i64, redis_value_as_optional_string, redis_value_as_strings};

    #[test]
    fn lua_value_conversion_matrix() {
        assert_eq!(redis_value_as_i64(&redis::Value::Int(42)).expect("int"), 42);
        assert_eq!(redis_value_as_i64(&redis::Value::Okay).expect("ok"), 1);
        assert_eq!(redis_value_as_i64(&redis::Value::Nil).expect("nil"), 0);
        assert_eq!(
            redis_value_as_i64(&redis::Value::BulkString(b"9".to_vec())).expect("bulk"),
            9
        );
        assert_eq!(
            redis_value_as_i64(&redis::Value::SimpleString("3".into())).expect("simple"),
            3
        );
        assert!(redis_value_as_i64(&redis::Value::BulkString(b"not-int".to_vec())).is_err());
        assert!(redis_value_as_i64(&redis::Value::SimpleString("x".into())).is_err());
        assert!(redis_value_as_i64(&redis::Value::Array(vec![])).is_err());
    }

    #[test]
    fn lua_typed_string_conversion_matrix() {
        assert_eq!(
            redis_value_as_optional_string(&redis::Value::Nil).expect("nil"),
            None
        );
        assert_eq!(
            redis_value_as_optional_string(&redis::Value::SimpleString("hello".into()))
                .expect("simple"),
            Some("hello".to_owned())
        );
        assert_eq!(
            redis_value_as_optional_string(&redis::Value::BulkString(b"world".to_vec()))
                .expect("bulk"),
            Some("world".to_owned())
        );
        assert_eq!(
            redis_value_as_optional_string(&redis::Value::Int(-7)).expect("int"),
            Some("-7".to_owned())
        );
        assert_eq!(
            redis_value_as_optional_string(&redis::Value::Okay).expect("okay"),
            Some("OK".to_owned())
        );
        assert!(matches!(
            redis_value_as_optional_string(&redis::Value::BulkString(vec![0xff, 0xfe])),
            Err(RedisError::Serialization(_))
        ));
        assert!(matches!(
            redis_value_as_optional_string(&redis::Value::Array(vec![])),
            Err(RedisError::Internal(_))
        ));

        assert_eq!(
            redis_value_as_strings(&redis::Value::Nil).expect("nil array"),
            Vec::<String>::new()
        );
        assert_eq!(
            redis_value_as_strings(&redis::Value::Array(vec![])).expect("empty array"),
            Vec::<String>::new()
        );
        assert_eq!(
            redis_value_as_strings(&redis::Value::Int(42)).expect("scalar int"),
            vec!["42".to_owned()]
        );
        assert_eq!(
            redis_value_as_strings(&redis::Value::Array(vec![
                redis::Value::SimpleString("ok".into()),
                redis::Value::BulkString(b"val".to_vec()),
                redis::Value::Int(0),
                redis::Value::Okay,
            ]))
            .expect("mixed array"),
            vec![
                "ok".to_owned(),
                "val".to_owned(),
                "0".to_owned(),
                "OK".to_owned()
            ]
        );
        assert!(redis_value_as_strings(&redis::Value::Array(vec![redis::Value::Nil])).is_err());
        assert!(
            redis_value_as_strings(&redis::Value::Array(vec![redis::Value::Array(vec![])]))
                .is_err()
        );
        assert!(matches!(
            redis_value_as_strings(&redis::Value::Array(vec![redis::Value::BulkString(vec![
                0xff
            ])])),
            Err(RedisError::Serialization(_))
        ));
    }
}
