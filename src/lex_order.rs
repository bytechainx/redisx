//! 保序字节编码工具（面向 Redis `ZRANGEBYLEX` / 精确整数排序）。
//!
//! Redis ZSET 原生 score 为 IEEE 754 `f64`（仅 53 位尾数精度），超过 `2^53` 的
//! 64 位/128 位整数（如纳秒时间戳、雪花 ID、定点价量）会产生静默精度截断。
//! 本模块使用大端符号位翻转编码（big-endian sign-bit-flipped），将有符号整数
//! 无损映射为严格保序的定长字节数组，从而在所有成员共用同分（如 `score = 0.0`）时
//! 借助 `ZRANGEBYLEX` 实现精确排序与同分稳定区分。

/// 将有符号 `i64` 编码为严格保序的 8 字节大端数组（翻转最高符号位）。
///
/// 对任意 `a < b`，恒有 `encode_i64_lex(a) < encode_i64_lex(b)`（按字节切片字典序）。
#[must_use]
pub const fn encode_i64_lex(v: i64) -> [u8; 8] {
    (v.cast_unsigned() ^ (1_u64 << 63)).to_be_bytes()
}

/// 将 [`encode_i64_lex`] 产出的 8 字节数组无损还原为原始 `i64`。
#[must_use]
pub const fn decode_i64_lex(bytes: &[u8; 8]) -> i64 {
    (u64::from_be_bytes(*bytes) ^ (1_u64 << 63)).cast_signed()
}

/// 将有符号 `i128` 编码为严格保序的 16 字节大端数组（翻转最高符号位）。
///
/// 对任意 `a < b`，恒有 `encode_i128_lex(a) < encode_i128_lex(b)`（按字节切片字典序）。
#[must_use]
pub const fn encode_i128_lex(v: i128) -> [u8; 16] {
    (v.cast_unsigned() ^ (1_u128 << 127)).to_be_bytes()
}

/// 将 [`encode_i128_lex`] 产出的 16 字节数组无损还原为原始 `i128`。
#[must_use]
pub const fn decode_i128_lex(bytes: &[u8; 16]) -> i128 {
    (u128::from_be_bytes(*bytes) ^ (1_u128 << 127)).cast_signed()
}

/// 构造带 8 字节保序整数前缀与稳定身份 `tie_breaker` 的 ZSET 字典序成员。
///
/// 布局：`encode_i64_lex(score_i64) || tie_breaker`。
/// - 不同 `score_i64` 严格按整数升序排列（不受 `tie_breaker` 字节内容干扰）；
/// - 相同 `score_i64` 下不同 `tie_breaker` 生成互异成员（避免 ZSET 成员互相覆盖），
///   并按 `tie_breaker` 字典序确定性排序。
#[must_use]
pub fn encode_lex_member(score_i64: i64, tie_breaker: &[u8]) -> Vec<u8> {
    let prefix = encode_i64_lex(score_i64);
    let mut out = Vec::with_capacity(prefix.len() + tie_breaker.len());
    out.extend_from_slice(&prefix);
    out.extend_from_slice(tie_breaker);
    out
}

/// 从 [`encode_lex_member`] 编码的成员字节切片还原 `(score_i64, tie_breaker)`。
///
/// 若输入长度不足 8 字节，返回 `None`。
#[must_use]
pub fn decode_lex_member(member: &[u8]) -> Option<(i64, &[u8])> {
    if member.len() < 8 {
        return None;
    }
    let (prefix, tie_breaker) = member.split_at(8);
    let bytes: [u8; 8] = prefix.try_into().ok()?;
    Some((decode_i64_lex(&bytes), tie_breaker))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn i64_lex_order_is_strictly_monotonic_and_lossless() {
        let ordered = [
            i64::MIN,
            i64::MIN + 1,
            -(1_i64 << 53) - 1,
            -(1_i64 << 53),
            -1_000_000_000_000,
            -10,
            -2,
            -1,
            0,
            1,
            2,
            10,
            1_000_000_000_000,
            1_i64 << 53,
            (1_i64 << 53) + 1,
            i64::MAX - 1,
            i64::MAX,
        ];

        assert_eq!(encode_i64_lex(i64::MIN), [0x00; 8]);
        assert_eq!(
            encode_i64_lex(-1),
            [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
        );
        assert_eq!(
            encode_i64_lex(0),
            [0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]
        );
        assert_eq!(encode_i64_lex(i64::MAX), [0xFF; 8]);

        let encoded: Vec<[u8; 8]> = ordered.iter().copied().map(encode_i64_lex).collect();
        for (&value, bytes) in ordered.iter().zip(&encoded) {
            assert_eq!(decode_i64_lex(bytes), value, "i64 往返失真: {value}");
        }
        for window in encoded.windows(2) {
            assert!(
                window[0].as_slice() < window[1].as_slice(),
                "字节字典序必须严格递增: {:?} vs {:?}",
                window[0],
                window[1]
            );
        }
    }

    #[test]
    fn i128_lex_order_is_strictly_monotonic_and_lossless() {
        let ordered = [
            i128::MIN,
            i128::MIN + 1,
            i128::from(i64::MIN) - 1,
            i128::from(i64::MIN),
            -10,
            -2,
            -1,
            0,
            1,
            2,
            10,
            i128::from(i64::MAX),
            i128::from(i64::MAX) + 1,
            i128::MAX - 1,
            i128::MAX,
        ];

        assert_eq!(encode_i128_lex(i128::MIN), [0x00; 16]);
        assert_eq!(encode_i128_lex(i128::MAX), [0xFF; 16]);

        let encoded: Vec<[u8; 16]> = ordered.iter().copied().map(encode_i128_lex).collect();
        for (&value, bytes) in ordered.iter().zip(&encoded) {
            assert_eq!(decode_i128_lex(bytes), value, "i128 往返失真: {value}");
        }
        for window in encoded.windows(2) {
            assert!(
                window[0].as_slice() < window[1].as_slice(),
                "i128 字节字典序必须严格递增: {:?} vs {:?}",
                window[0],
                window[1]
            );
        }
    }

    #[test]
    fn lex_member_preserves_score_order_and_disambiguates_ties() {
        // 即使较小分数的 tie_breaker 全部为 0xFF，仍严格排在较大分数（tie_breaker=0x00）之前。
        let lower_score_high_tie = encode_lex_member(-1, &[0xFF, 0xFF, 0xFF]);
        let zero_score_a = encode_lex_member(0, b"order-001");
        let zero_score_b = encode_lex_member(0, b"order-002");
        let higher_score_low_tie = encode_lex_member(1, &[0x00]);
        // 超越 f64 53 位精度上限的相邻整数仍严格保序且互异。
        let beyond_f64_a = encode_lex_member((1_i64 << 53) + 1, b"id-z");
        let beyond_f64_b = encode_lex_member((1_i64 << 53) + 2, b"id-a");

        assert_ne!(zero_score_a, zero_score_b, "同分不同 tie_breaker 不可覆盖");

        let members = [
            lower_score_high_tie.as_slice(),
            zero_score_a.as_slice(),
            zero_score_b.as_slice(),
            higher_score_low_tie.as_slice(),
            beyond_f64_a.as_slice(),
            beyond_f64_b.as_slice(),
        ];
        for window in members.windows(2) {
            assert!(window[0] < window[1]);
        }

        assert_eq!(
            decode_lex_member(&zero_score_a),
            Some((0, b"order-001".as_slice()))
        );
        assert_eq!(
            decode_lex_member(&encode_lex_member(i64::MIN, b"")),
            Some((i64::MIN, b"".as_slice()))
        );
        assert_eq!(decode_lex_member(&[0_u8; 7]), None);
    }
}
