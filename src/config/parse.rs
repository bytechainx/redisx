//! 配置低层解析辅助：地址 / 种子 / 布尔 / 部署模式解析与凭据脱敏。
//!
//! 仅供 `config` 及其子模块使用，故可见性为 `pub(super)`。

use super::RedisMode;
use crate::error::{RedisError, RedisResult};

/// 种子 URL 保留用户名并脱敏密码。无协议头的种子隐藏 @ 前的全部内容。
#[must_use]
pub(super) fn redact_seed_url(raw: &str) -> String {
    let s = raw.trim();
    if let Some((scheme, rest)) = s.split_once("://").filter(|(scheme, _)| {
        scheme
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
            && scheme
                .bytes()
                .skip(1)
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    }) {
        let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, suffix) = rest.split_at(auth_end);
        if let Some((creds, host_port)) = authority.rsplit_once('@') {
            if let Some((user, _)) = creds.split_once(':') {
                return format!("{scheme}://{user}:***@{host_port}{suffix}");
            }
            return format!("{scheme}://***@{host_port}{suffix}");
        }
        if url::Url::parse(s).is_ok() {
            return s.to_owned();
        }
    }
    if let Some((_, host)) = s.rsplit_once('@') {
        return format!("***@{host}");
    }
    s.to_owned()
}

/// 读取非空环境变量；未设置或全空白返回 `None`。
pub(super) fn env_nonempty(key: &str) -> Option<String> {
    match std::env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value),
        _ => None,
    }
}

/// 解析 `host:port`（缺省端口 6379，支持 `[ipv6]:port`）。
pub(super) fn parse_host_port(addr: &str) -> RedisResult<(String, u16)> {
    let addr = addr.trim();
    if addr.is_empty() || addr.contains("://") || addr.contains('@') {
        return Err(RedisError::Config("地址必须使用 host:port".to_owned()));
    }
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port_part) = rest
            .split_once("]:")
            .ok_or_else(|| RedisError::Config("非法 IPv6 地址".to_owned()))?;
        if host.trim().is_empty() {
            return Err(RedisError::Config("非法 IPv6 地址".to_owned()));
        }
        let port: u16 = port_part
            .parse()
            .map_err(|e| RedisError::Config(format!("非法端口: {e}")))?;
        return Ok((host.to_owned(), port));
    }
    match addr.rsplit_once(':') {
        Some((host, port_part)) => {
            let host = host.trim();
            if host.is_empty() {
                return Err(RedisError::Config("地址必须使用 host:port".to_owned()));
            }
            if host.contains(':') && host.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(RedisError::Config("非法 IPv6 地址".to_owned()));
            }
            let port: u16 = port_part
                .parse()
                .map_err(|e| RedisError::Config(format!("非法端口: {e}")))?;
            Ok((host.to_owned(), port))
        }
        None => Ok((addr.to_owned(), 6379)),
    }
}

/// 校验 URL query 是否包含 `insecure` 开关（除显式 `false` / `0` 外一律拒绝）。
pub(super) fn url_has_insecure_param(parsed: &url::Url) -> bool {
    parsed.query_pairs().any(|(key, value)| {
        key.eq_ignore_ascii_case("insecure")
            && !matches!(value.trim().to_ascii_lowercase().as_str(), "0" | "false")
    })
}

/// 校验种子节点：非空、URL 可解析、且不使用 insecure TLS。
pub(super) fn validate_seed(seed: &str) -> RedisResult<()> {
    let seed = seed.trim();
    if seed.is_empty() {
        return Err(RedisError::Config("种子节点不能为空字符串".to_owned()));
    }
    if seed.starts_with("redis://") || seed.starts_with("rediss://") {
        use redis::IntoConnectionInfo;

        let parsed =
            url::Url::parse(seed).map_err(|e| RedisError::Config(format!("非法节点 URL: {e}")))?;
        if parsed.host_str().unwrap_or("").is_empty() {
            return Err(RedisError::Config("节点 URL 缺少主机名".to_owned()));
        }
        if url_has_insecure_param(&parsed) {
            return Err(RedisError::Config("拒绝 insecure TLS 节点 URL".to_owned()));
        }
        let info = seed
            .into_connection_info()
            .map_err(|_| RedisError::Config("非法节点 URL".to_owned()))?;
        if let redis::ConnectionAddr::TcpTls { insecure: true, .. } = info.addr {
            return Err(RedisError::Config("拒绝 insecure TLS 节点 URL".to_owned()));
        }
        return Ok(());
    }
    parse_host_port(seed).map(|_| ())
}

/// 逗号分隔节点列表 → 去空白、去空项。
pub(super) fn split_nodes(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// 解析宽松布尔字面量。
pub(super) fn parse_bool(value: &str) -> RedisResult<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(RedisError::Config(format!(
            "布尔环境变量非法: {other}（期望 true/false）"
        ))),
    }
}

/// 解析部署模式（不区分大小写）。
pub(super) fn parse_mode(value: &str) -> RedisResult<RedisMode> {
    match value.trim().to_ascii_lowercase().as_str() {
        "standalone" | "single" => Ok(RedisMode::Standalone),
        "cluster" => Ok(RedisMode::Cluster),
        "sentinel" => Ok(RedisMode::Sentinel),
        other => Err(RedisError::Config(format!(
            "未知 Redis 模式 `{other}`（期望 standalone|cluster|sentinel）"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers_parse_and_validate() {
        assert_eq!(
            parse_host_port("localhost").expect("port"),
            ("localhost".to_owned(), 6379)
        );
        assert_eq!(
            parse_host_port("[::1]:6380").expect("ipv6"),
            ("::1".to_owned(), 6380)
        );
        assert_eq!(
            parse_host_port("::1:6380").expect("兼容无括号 IPv6"),
            ("::1".to_owned(), 6380)
        );
        assert!(parse_host_port("10.1.2.3:not-a-port").is_err());
        for addr in [
            "redis://127.0.0.1:6379",
            "http://127.0.0.1:6379",
            ":x:6380",
            "u:p@h:1",
            "[u:p@::1]:1",
            "p@h",
            "[]:1",
            "[ ]:1",
            ":1",
            ":6380",
            " :6379",
            ":",
            "",
            "   ",
        ] {
            assert!(parse_host_port(addr).is_err(), "必须拒绝非法地址");
        }

        assert!(validate_seed("127.0.0.1:6379").is_ok());
        assert!(validate_seed("redis://127.0.0.1:6379").is_ok());
        assert!(validate_seed("").is_err());
        assert!(validate_seed("redis://").is_err());

        assert!(parse_bool("ON").expect("on"));
        assert!(!parse_bool("0").expect("off"));
        assert!(parse_bool("maybe").is_err());

        assert_eq!(parse_mode("cluster").expect("cluster"), RedisMode::Cluster);
        assert_eq!(
            parse_mode("SENTINEL").expect("sentinel"),
            RedisMode::Sentinel
        );
        assert_eq!(parse_mode("single").expect("single"), RedisMode::Standalone);
        assert!(parse_mode("wat").is_err());

        assert_eq!(
            split_nodes(" a:1 , ,b:2 "),
            vec!["a:1".to_owned(), "b:2".to_owned()]
        );
    }

    #[test]
    fn redaction_helper_matrix() {
        assert_eq!(redact_seed_url("redis://u:p@h:1"), "redis://u:***@h:1");
        assert_eq!(redact_seed_url("redis://p@h:1"), "redis://***@h:1");
        assert_eq!(redact_seed_url("u:p@h:1"), "***@h:1");
        assert_eq!(redact_seed_url("p@h"), "***@h");
        assert_eq!(redact_seed_url("u:p@part@h:1"), "***@h:1");
        assert_eq!(redact_seed_url("u:p@h/path://x"), "***@h/path://x");
        assert_eq!(
            redact_seed_url("u:p@redis://127.0.0.1:6379"),
            "***@redis://127.0.0.1:6379"
        );
        assert_eq!(
            redact_seed_url("u:p@redis://u2:p2@127.0.0.1:6379"),
            "***@127.0.0.1:6379"
        );
        assert_eq!(
            redact_seed_url("redis://TOKEN@h:6379/0?tag=a@b"),
            "redis://***@h:6379/0?tag=a@b"
        );
        assert_eq!(
            redact_seed_url("redis://alice:pw@h:6379/0?tag=a@b"),
            "redis://alice:***@h:6379/0?tag=a@b"
        );
        assert_eq!(
            redact_seed_url("redis://TOKEN@h:6379#a@b"),
            "redis://***@h:6379#a@b"
        );
        assert_eq!(
            redact_seed_url("redis://h:6379/0?tag=a@b"),
            "redis://h:6379/0?tag=a@b"
        );
        assert_eq!(
            redact_seed_url("redis://alice:pw/part@h:6379"),
            "***@h:6379"
        );
        assert_eq!(redact_seed_url("redis://alice:pw?q@h:6379"), "***@h:6379");
        assert_eq!(redact_seed_url("redis://alice:pw#f@h:6379"), "***@h:6379");
        assert_eq!(redact_seed_url("1://alice:pw@h"), "***@h");
        assert_eq!(redact_seed_url("h:1"), "h:1");
    }
}
