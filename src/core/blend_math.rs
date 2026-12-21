//! Pure integer alpha-blending arithmetic shared by `subtitle::blend` and
//! `SIMD-ARITH-001` Kani/Miri verification.

#[cfg_attr(
    not(any(feature = "subtitle", test, kani)),
    expect(dead_code, reason = "used by subtitle feature gate and SIMD-ARITH-001 proofs")
)]
#[inline(always)]
pub(crate) fn alpha_fixed_u8(opacity: u8) -> u32 {
    (0x10307u32 * u32::from(opacity) + 0x3) >> 8
}

#[cfg_attr(
    not(any(feature = "subtitle", test, kani)),
    expect(dead_code, reason = "used by subtitle feature gate and SIMD-ARITH-001 proofs")
)]
#[inline(always)]
pub(crate) fn alpha_fixed_u16(opacity: u8) -> u32 {
    (0x101u32 * u32::from(opacity) + 0x2) >> 8
}

#[cfg_attr(
    not(any(feature = "subtitle", test, kani)),
    expect(dead_code, reason = "used by subtitle feature gate and SIMD-ARITH-001 proofs")
)]
#[inline(always)]
pub(crate) fn blend_u8_sample(dst: u32, src: u32, alpha: u32) -> u32 {
    ((0x0101_0101 - alpha) * dst + alpha * src) >> 24
}

#[cfg_attr(
    not(any(feature = "subtitle", test, kani)),
    expect(dead_code, reason = "used by subtitle feature gate and SIMD-ARITH-001 proofs")
)]
#[inline(always)]
pub(crate) fn blend_u16_sample(dst: u32, src: u32, alpha: u32) -> u32 {
    ((0x0001_0001 - alpha) * dst + alpha * src) >> 16
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn verify_blend_u8_arithmetic_and_identity() {
        let opacity: u8 = kani::any();
        let mask: u8 = kani::any();
        let dst: u8 = kani::any();
        let src: u8 = kani::any();

        let alpha_fixed = alpha_fixed_u8(opacity);
        let alpha = u32::from(mask) * alpha_fixed;
        let out = blend_u8_sample(u32::from(dst), u32::from(src), alpha);
        let ref_num = (0x0101_0101u64 - u64::from(alpha)) * u64::from(dst)
            + u64::from(alpha) * u64::from(src);
        let ref_out = (ref_num >> 24) as u32;

        kani::assert(
            alpha_fixed <= 0x10203 && alpha <= 0x0101_0101 && out <= u8::MAX as u32 && out == ref_out,
            "[PROP:SIMD-U8-NO-OVERFLOW] 8-bit blend must match u64 reference and stay within 0..=255",
        );
        let id = blend_u8_sample(u32::from(dst), u32::from(src), 0);
        kani::assert(
            id == u32::from(dst),
            "[PROP:SIMD-ZERO-ID] zero coverage must preserve 8-bit destination bit-exactly",
        );
    }

    #[kani::proof]
    fn verify_blend_u16_arithmetic_and_identity() {
        let opacity: u8 = kani::any();
        let mask: u8 = kani::any();
        let dst: u16 = kani::any();
        let src: u16 = kani::any();

        let alpha_fixed = alpha_fixed_u16(opacity);
        let alpha = u32::from(mask) * alpha_fixed;
        let out = blend_u16_sample(u32::from(dst), u32::from(src), alpha);
        let ref_num = (0x0001_0001u64 - u64::from(alpha)) * u64::from(dst)
            + u64::from(alpha) * u64::from(src);
        let ref_out = (ref_num >> 16) as u32;

        kani::assert(
            alpha_fixed <= 0x100 && alpha <= 0x0001_0001 && out <= u16::MAX as u32 && out == ref_out,
            "[PROP:SIMD-U16-NO-OVERFLOW] 16-bit blend must match u64 reference and stay within 0..=65535",
        );
        let id = blend_u16_sample(u32::from(dst), u32::from(src), 0);
        kani::assert(
            id == u32::from(dst),
            "[PROP:SIMD-ZERO-ID] zero coverage must preserve 16-bit destination bit-exactly",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn miri_blend_extremes_match_u64_without_overflow() {
        assert_eq!(alpha_fixed_u8(0), 0);
        assert_eq!(alpha_fixed_u8(255), 0x10203);
        assert_eq!(alpha_fixed_u16(0), 0);
        assert_eq!(alpha_fixed_u16(255), 0x100);

        let a8_max = 255u32 * alpha_fixed_u8(255);
        assert_eq!(0x0101_0101u32 * 255, u32::MAX);
        assert_eq!(blend_u8_sample(255, 255, a8_max), 255);
        assert_eq!(blend_u8_sample(0, 255, a8_max), 255);
        assert_eq!(blend_u8_sample(255, 0, a8_max), 0);

        let a16_max = 255u32 * alpha_fixed_u16(255);
        assert_eq!(0x0001_0001u32 * 65535, u32::MAX);
        assert_eq!(blend_u16_sample(65535, 65535, a16_max), 65535);
        assert_eq!(blend_u16_sample(0, 65535, a16_max), 65279);
        assert_eq!(blend_u16_sample(65535, 0, a16_max), 256);
    }

    #[test]
    fn miri_zero_alpha_preserves_sample_identity() {
        for dst in [0u32, 1, 127, 128, 254, 255] {
            for src in [0u32, 128, 255] {
                assert_eq!(blend_u8_sample(dst, src, 0), dst);
            }
        }
        for dst in [0u32, 1, 32767, 32768, 65534, 65535] {
            for src in [0u32, 943, 65535] {
                assert_eq!(blend_u16_sample(dst, src, 0), dst);
            }
        }
    }
}
