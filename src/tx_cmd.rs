//! `MULTI`/`EXEC` 与非原子 `PIPELINE` 共用的排队命令类型。
//!
//! 本模块是叶子模块（只依赖 `redis`），供 `transaction`（`MULTI`/`EXEC`）、
//! `pool`/`permit`（`pipe_exec`）共同引用，避免 `client → pool → transaction →
//! client` 的模块环（module-rules MR-DEP-001）。

/// 事务 / 管道内排队的一条命令。
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TxCmd {
    /// `SET key value`（无 TTL）。
    Set {
        /// 键。
        key: String,
        /// 值。
        value: Vec<u8>,
    },
    /// `DEL key`。
    Del {
        /// 键。
        key: String,
    },
    /// `INCR key`。
    Incr {
        /// 键。
        key: String,
    },
    /// `GET key`。
    Get {
        /// 键。
        key: String,
    },
}

impl TxCmd {
    /// 构造 `SET key value`。
    #[must_use]
    pub fn set(key: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        Self::Set {
            key: key.into(),
            value: value.into(),
        }
    }

    /// 构造 `DEL key`。
    #[must_use]
    pub fn del(key: impl Into<String>) -> Self {
        Self::Del { key: key.into() }
    }

    /// 构造 `INCR key`。
    #[must_use]
    pub fn incr(key: impl Into<String>) -> Self {
        Self::Incr { key: key.into() }
    }

    /// 构造 `GET key`。
    #[must_use]
    pub fn get(key: impl Into<String>) -> Self {
        Self::Get { key: key.into() }
    }

    /// 该命令对应的 Redis 命令名。
    #[must_use]
    pub const fn command_name(&self) -> &'static str {
        match self {
            Self::Set { .. } => "SET",
            Self::Del { .. } => "DEL",
            Self::Incr { .. } => "INCR",
            Self::Get { .. } => "GET",
        }
    }

    /// 该命令涉及的 key。
    #[must_use]
    pub fn key(&self) -> &str {
        match self {
            Self::Set { key, .. } | Self::Del { key } | Self::Incr { key } | Self::Get { key } => {
                key
            }
        }
    }

    /// 把该命令按序追加到 pipeline（`MULTI/EXEC` 与非原子 `PIPELINE` 共用）。
    pub(crate) fn append_to_pipe(&self, pipe: &mut redis::Pipeline) {
        match self {
            Self::Set { key, value } => {
                pipe.cmd("SET").arg(key).arg(value.as_slice());
            }
            Self::Del { key } => {
                pipe.cmd("DEL").arg(key);
            }
            Self::Incr { key } => {
                pipe.cmd("INCR").arg(key);
            }
            Self::Get { key } => {
                pipe.cmd("GET").arg(key);
            }
        }
    }
}
