//! Pure-Rust video plane bounds arithmetic aligned with FFmpeg 9.0.2
//! `libavutil/frame.h` (`data[]` / `linesize[]`) and `libavutil/imgutils.h`
//! (`bytewidth`, `height`, `AV_CEIL_RSHIFT`).
//!
//! This module computes and checks byte offsets relative to a plane's base
//! `data[plane]` pointer without constructing slices or dereferencing pointers.
//! Callers remain responsible for allocation validity, initialization, aliasing,
//! and mapping errors into their own error types.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Policy controlling whether negative `linesize` (bottom-up video planes as
/// documented in `libavutil/frame.h`) is accepted.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NegativeStridePolicy {
    Allow,
    Reject,
}

/// Failure modes for plane layout geometry checks.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlaneLayoutError {
    NonPositiveDimensions,
    InvalidStride,
    StrideTooSmall,
    ShiftOutOfRange,
    ArithmeticOverflow,
    AddressRangeExceedsLimit,
}

/// Validated byte span of a video plane region relative to `data[plane]`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PlaneLayout {
    pub(crate) linesize: isize,
    pub(crate) bytewidth: usize,
    pub(crate) height: usize,
    pub(crate) origin_offset: isize,
    pub(crate) min_offset: isize,
    pub(crate) max_end_offset: isize,
    pub(crate) tight_byte_len: usize,
}

/// Checked equivalent of FFmpeg's `AV_CEIL_RSHIFT(dim, log2_shift)`.
#[cfg_attr(
    not(any(feature = "subtitle", feature = "opengl", test, kani)),
    expect(dead_code, reason = "used by subtitle/opengl feature gates and verification proofs")
)]
pub(crate) fn ceil_rshift(dim: usize, log2_shift: u32) -> Result<usize, PlaneLayoutError> {
    if log2_shift >= usize::BITS {
        return Err(PlaneLayoutError::ShiftOutOfRange);
    }
    let addend = (1usize << log2_shift) - 1;
    let rounded = dim
        .checked_add(addend)
        .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
    Ok(rounded >> log2_shift)
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ret =>
        requires usize::BITS == 32 || usize::BITS == 64,
        ensures
            ret as int == if linesize >= 0 { linesize as int } else { -(linesize as int) },
            linesize != 0 ==> ret > 0,
))]
fn stride_magnitude(linesize: isize) -> usize {
    if linesize >= 0 {
        linesize as usize
    } else {
        (-(linesize + 1)) as usize + 1
    }
}

fn checked_limit_isize(addr_limit: usize) -> Result<isize, PlaneLayoutError> {
    isize::try_from(addr_limit).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)
}

fn checked_span_against_base(
    min_offset: isize,
    max_end_offset: isize,
    addr_limit: usize,
) -> Result<(), PlaneLayoutError> {
    let limit_i = checked_limit_isize(addr_limit)?;
    if min_offset < -limit_i || max_end_offset > limit_i {
        return Err(PlaneLayoutError::AddressRangeExceedsLimit);
    }
    let envelope_min = min_offset.min(0);
    let envelope_max = max_end_offset.max(0);
    let envelope_span = envelope_max
        .checked_sub(envelope_min)
        .ok_or(PlaneLayoutError::AddressRangeExceedsLimit)?;
    if envelope_span > limit_i {
        return Err(PlaneLayoutError::AddressRangeExceedsLimit);
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ret =>
        requires
            usize::BITS == 32 || usize::BITS == 64,
            limit_i >= 0,
        ensures
            match ret {
                Ok(off) => {
                    &&& off as int == (row as int) * (linesize as int)
                    &&& -(limit_i as int) <= off as int <= limit_i as int
                },
                Err(_) => true,
            },
))]
fn checked_row_offset_i(
    row: usize,
    linesize: isize,
    limit_i: isize,
) -> Result<isize, PlaneLayoutError> {
    if row == 0 {
        return Ok(0);
    }
    let abs_stride = stride_magnitude(linesize);
    let mag = row
        .checked_mul(abs_stride)
        .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
    let limit_u = limit_i as usize;
    if mag > limit_u {
        return Err(PlaneLayoutError::AddressRangeExceedsLimit);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(if linesize >= 0 { (mag as int) == (row as int) * (linesize as int) } else { -(mag as int) == (row as int) * (linesize as int) })
            by (nonlinear_arith)
            requires
                mag as int == (row as int) * (abs_stride as int),
                abs_stride as int == if linesize >= 0 { linesize as int } else { -(linesize as int) };
    }
    if linesize >= 0 {
        Ok(mag as isize)
    } else {
        Ok(-(mag as isize))
    }
}

fn checked_end_offset(start: isize, bytewidth: usize, limit_i: isize) -> Result<isize, PlaneLayoutError> {
    let bw_i = isize::try_from(bytewidth).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)?;
    if bw_i > limit_i {
        return Err(PlaneLayoutError::AddressRangeExceedsLimit);
    }
    let end = start
        .checked_add(bw_i)
        .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
    if end > limit_i {
        return Err(PlaneLayoutError::AddressRangeExceedsLimit);
    }
    Ok(end)
}

impl PlaneLayout {
    /// Validate a full uncropped plane using the host `isize::MAX` offset limit.
    pub(crate) fn validate(
        bytewidth: usize,
        height: usize,
        linesize: isize,
        policy: NegativeStridePolicy,
    ) -> Result<Self, PlaneLayoutError> {
        Self::validate_with_limit(bytewidth, height, linesize, policy, isize::MAX as usize)
    }

    /// Validate a full uncropped plane against an explicit addressable byte limit.
    ///
    /// Note that `height * |linesize|` is intentionally NOT enforced here so a
    /// single-row plane (`height == 1`) with a large stride (even `i32::MIN` on
    /// 32-bit targets) remains valid as long as `tight_byte_len <= addr_limit`.
    /// Callers requiring a full stride-padded slice must additionally call
    /// [`Self::full_stride_byte_len`].
    pub(crate) fn validate_with_limit(
        bytewidth: usize,
        height: usize,
        linesize: isize,
        policy: NegativeStridePolicy,
        addr_limit: usize,
    ) -> Result<Self, PlaneLayoutError> {
        if bytewidth == 0 || height == 0 {
            return Err(PlaneLayoutError::NonPositiveDimensions);
        }
        if linesize == 0 {
            return Err(PlaneLayoutError::InvalidStride);
        }
        if linesize < 0 && policy == NegativeStridePolicy::Reject {
            return Err(PlaneLayoutError::InvalidStride);
        }
        let abs_stride = stride_magnitude(linesize);
        if abs_stride < bytewidth {
            return Err(PlaneLayoutError::StrideTooSmall);
        }

        let limit_i = checked_limit_isize(addr_limit)?;
        let span = (height - 1)
            .checked_mul(abs_stride)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let tight_byte_len = span
            .checked_add(bytewidth)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if tight_byte_len > addr_limit {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let first_row = 0isize;
        let span_i =
            isize::try_from(span).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)?;
        let last_row = if linesize >= 0 { span_i } else { -span_i };
        let min_offset = first_row.min(last_row);
        let max_row = first_row.max(last_row);
        let max_end_offset = checked_end_offset(max_row, bytewidth, limit_i)?;
        checked_span_against_base(min_offset, max_end_offset, addr_limit)?;

        Ok(Self {
            linesize,
            bytewidth,
            height,
            origin_offset: 0,
            min_offset,
            max_end_offset,
            tight_byte_len,
        })
    }

    /// Validate a cropped sub-rectangle relative to the original `data[plane]`
    /// using the host `isize::MAX` offset limit.
    pub(crate) fn validate_cropped(
        alloc_row_bytes: usize,
        visible_row_bytes: usize,
        visible_height: usize,
        crop_top: usize,
        crop_left_bytes: usize,
        linesize: isize,
        policy: NegativeStridePolicy,
    ) -> Result<Self, PlaneLayoutError> {
        Self::validate_cropped_with_limit(
            alloc_row_bytes,
            visible_row_bytes,
            visible_height,
            crop_top,
            crop_left_bytes,
            linesize,
            policy,
            isize::MAX as usize,
        )
    }

    /// Validate a cropped sub-rectangle against an explicit addressable byte
    /// limit, checking both the visible origin (`crop_top * linesize` and
    /// `+ crop_left_bytes`) and the full rectangle envelope relative to `data[0]`.
    pub(crate) fn validate_cropped_with_limit(
        alloc_row_bytes: usize,
        visible_row_bytes: usize,
        visible_height: usize,
        crop_top: usize,
        crop_left_bytes: usize,
        linesize: isize,
        policy: NegativeStridePolicy,
        addr_limit: usize,
    ) -> Result<Self, PlaneLayoutError> {
        if alloc_row_bytes == 0 || visible_row_bytes == 0 || visible_height == 0 {
            return Err(PlaneLayoutError::NonPositiveDimensions);
        }
        if linesize == 0 {
            return Err(PlaneLayoutError::InvalidStride);
        }
        if linesize < 0 && policy == NegativeStridePolicy::Reject {
            return Err(PlaneLayoutError::InvalidStride);
        }
        let abs_stride = stride_magnitude(linesize);
        if abs_stride < alloc_row_bytes {
            return Err(PlaneLayoutError::StrideTooSmall);
        }
        let visible_end_in_row = crop_left_bytes
            .checked_add(visible_row_bytes)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if visible_end_in_row > alloc_row_bytes {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let limit_i = checked_limit_isize(addr_limit)?;
        let span = (visible_height - 1)
            .checked_mul(abs_stride)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let tight_byte_len = span
            .checked_add(visible_row_bytes)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if tight_byte_len > addr_limit {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let crop_left_i =
            isize::try_from(crop_left_bytes).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)?;
        if crop_left_i > limit_i {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let first_row_base = checked_row_offset_i(crop_top, linesize, limit_i)?;
        let origin_offset = first_row_base
            .checked_add(crop_left_i)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if origin_offset < -limit_i || origin_offset > limit_i {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let last_row_idx = crop_top
            .checked_add(visible_height - 1)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let last_row_base = checked_row_offset_i(last_row_idx, linesize, limit_i)?;
        let last_row_offset = last_row_base
            .checked_add(crop_left_i)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if last_row_offset < -limit_i || last_row_offset > limit_i {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        let min_offset = origin_offset.min(last_row_offset);
        let max_row = origin_offset.max(last_row_offset);
        let max_end_offset = checked_end_offset(max_row, visible_row_bytes, limit_i)?;
        checked_span_against_base(min_offset, max_end_offset, addr_limit)?;

        Ok(Self {
            linesize,
            bytewidth: visible_row_bytes,
            height: visible_height,
            origin_offset,
            min_offset,
            max_end_offset,
            tight_byte_len,
        })
    }

    /// Validate an interleaved component view (positive `linesize` only) using
    /// the host `isize::MAX` offset limit.
    #[cfg_attr(
        not(feature = "subtitle"),
        expect(dead_code, reason = "used by subtitle feature gate; unit tests call *_with_limit directly")
    )]
    pub(crate) fn validate_component_view(
        plane_w: usize,
        plane_h: usize,
        offset: usize,
        pixel_step: usize,
        sample_bytes: usize,
        linesize: isize,
    ) -> Result<Self, PlaneLayoutError> {
        Self::validate_component_view_with_limit(
            plane_w,
            plane_h,
            offset,
            pixel_step,
            sample_bytes,
            linesize,
            isize::MAX as usize,
        )
    }

    /// Validate an interleaved component view against an explicit addressable
    /// byte limit before performing `data.add(offset)` or slicing.
    pub(crate) fn validate_component_view_with_limit(
        plane_w: usize,
        plane_h: usize,
        offset: usize,
        pixel_step: usize,
        sample_bytes: usize,
        linesize: isize,
        addr_limit: usize,
    ) -> Result<Self, PlaneLayoutError> {
        if plane_w == 0 || plane_h == 0 || pixel_step == 0 || sample_bytes == 0 {
            return Err(PlaneLayoutError::NonPositiveDimensions);
        }
        if sample_bytes > pixel_step {
            return Err(PlaneLayoutError::InvalidStride);
        }
        if linesize <= 0 {
            return Err(PlaneLayoutError::InvalidStride);
        }
        let abs_stride = linesize as usize;
        let row_prefix = (plane_w - 1)
            .checked_mul(pixel_step)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let row_span = row_prefix
            .checked_add(sample_bytes)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let row_end = offset
            .checked_add(row_span)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if row_end > abs_stride {
            return Err(PlaneLayoutError::StrideTooSmall);
        }

        let limit_i = checked_limit_isize(addr_limit)?;
        let height_span = (plane_h - 1)
            .checked_mul(abs_stride)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        let tight_byte_len = height_span
            .checked_add(row_span)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if tight_byte_len > addr_limit {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }
        let max_end_u = offset
            .checked_add(tight_byte_len)
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if max_end_u > addr_limit {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }
        let origin_offset =
            isize::try_from(offset).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)?;
        let max_end_offset =
            isize::try_from(max_end_u).map_err(|_| PlaneLayoutError::AddressRangeExceedsLimit)?;
        checked_span_against_base(origin_offset, max_end_offset, addr_limit)?;
        if max_end_offset > limit_i {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }

        Ok(Self {
            linesize,
            bytewidth: row_span,
            height: plane_h,
            origin_offset,
            min_offset: origin_offset,
            max_end_offset,
            tight_byte_len,
        })
    }

    /// Checked full-stride length (`height * |linesize|`) for callers whose
    /// external API requires a slice spanning trailing padding on the last row.
    #[cfg_attr(
        not(any(feature = "opengl", feature = "wgpu", test, kani)),
        expect(dead_code, reason = "used by opengl/wgpu feature gates and verification proofs")
    )]
    pub(crate) fn full_stride_byte_len(&self, addr_limit: usize) -> Result<usize, PlaneLayoutError> {
        let _ = checked_limit_isize(addr_limit)?;
        let len = self
            .height
            .checked_mul(stride_magnitude(self.linesize))
            .ok_or(PlaneLayoutError::ArithmeticOverflow)?;
        if len > addr_limit {
            return Err(PlaneLayoutError::AddressRangeExceedsLimit);
        }
        Ok(len)
    }

    /// Byte offset of logical row `row` relative to `data[plane] + origin_offset`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ret =>
            requires
                usize::BITS == 32 || usize::BITS == 64,
            ensures
                match ret {
                    Some(off) => {
                        &&& row < self.height
                        &&& off as int == (row as int) * (self.linesize as int)
                    },
                    None => true,
                },
    ))]
    pub(crate) fn row_offset(&self, row: usize) -> Option<isize> {
        if row >= self.height {
            return None;
        }
        if row == 0 {
            return Some(0);
        }
        let abs_stride = stride_magnitude(self.linesize);
        let mag = row.checked_mul(abs_stride)?;
        let mag_i = isize::try_from(mag).ok()?;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(if self.linesize >= 0 { (mag_i as int) == (row as int) * (self.linesize as int) } else { -(mag_i as int) == (row as int) * (self.linesize as int) })
                by (nonlinear_arith)
                requires
                    mag_i as int == mag as int,
                    mag as int == (row as int) * (abs_stride as int),
                    abs_stride as int == if self.linesize >= 0 { self.linesize as int } else { -(self.linesize as int) };
        }
        if self.linesize >= 0 {
            Some(mag_i)
        } else {
            Some(-mag_i)
        }
    }

    /// Half-open byte span `[start, end)` of logical row `row` relative to
    /// the original `data[plane]` pointer.
    #[cfg(any(test, kani))]
    pub(crate) fn checked_row_byte_span(&self, row: usize) -> Option<(isize, isize)> {
        let rel = self.row_offset(row)?;
        let start = self.origin_offset.checked_add(rel)?;
        let bw_i = isize::try_from(self.bytewidth).ok()?;
        let end = start.checked_add(bw_i)?;
        Some((start, end))
    }
}

#[cfg(verus_keep_ghost)]
mod verus_proofs {
    use super::*;
    use vstd::prelude::*;

    verus! {
        pub proof fn lemma_row_offset_monotone_i32(r1: i32, r2: i32, linesize: i32)
            requires
                0 <= r1 <= r2,
                linesize != 0,
            ensures
                linesize > 0 ==> (r1 as int) * (linesize as int) <= (r2 as int) * (linesize as int),
                linesize < 0 ==> (r2 as int) * (linesize as int) <= (r1 as int) * (linesize as int),
        {
            if linesize > 0 {
                assert((r1 as int) * (linesize as int) <= (r2 as int) * (linesize as int))
                    by (nonlinear_arith)
                    requires 0 <= r1 <= r2, linesize > 0;
            } else {
                assert((r2 as int) * (linesize as int) <= (r1 as int) * (linesize as int))
                    by (nonlinear_arith)
                    requires 0 <= r1 <= r2, linesize < 0;
            }
        }

        pub proof fn lemma_row_in_envelope_unbounded(
            row: int,
            height: int,
            linesize: int,
            bytewidth: int,
        )
            requires
                height > 0,
                bytewidth > 0,
                0 <= row < height,
                linesize != 0,
                (linesize > 0 ==> linesize >= bytewidth),
                (linesize < 0 ==> -linesize >= bytewidth),
            ensures
                linesize > 0 ==> 0 <= row * linesize && row * linesize + bytewidth <= (height - 1) * linesize + bytewidth,
                linesize < 0 ==> (height - 1) * linesize <= row * linesize && row * linesize + bytewidth <= bytewidth,
        {
            if linesize > 0 {
                assert(0 <= row * linesize && row * linesize <= (height - 1) * linesize)
                    by (nonlinear_arith)
                    requires 0 <= row < height, linesize > 0;
            } else {
                assert((height - 1) * linesize <= row * linesize && row * linesize <= 0)
                    by (nonlinear_arith)
                    requires 0 <= row < height, linesize < 0;
            }
        }

        pub proof fn lemma_i32_mul_fits_i64(row: i32, linesize: i32)
            requires
                0 <= row <= i32::MAX,
                i32::MIN <= linesize <= i32::MAX,
            ensures
                i64::MIN as int <= (row as int) * (linesize as int) <= i64::MAX as int,
        {
            assert(i64::MIN as int <= (row as int) * (linesize as int) <= i64::MAX as int)
                by (nonlinear_arith)
                requires 0 <= row <= i32::MAX, i32::MIN <= linesize <= i32::MAX;
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    fn verify_plane_layout_bounds_and_tight_accept() {
        let tight_pos = PlaneLayout::validate_with_limit(
            4,
            2,
            4,
            NegativeStridePolicy::Reject,
            i32::MAX as usize,
        );
        kani::assert(
            tight_pos.is_ok(),
            "[PROP:PLANE-TIGHT-ACCEPT] positive tight stride (|linesize| == bytewidth) must be accepted",
        );

        let tight_neg = PlaneLayout::validate_with_limit(
            4,
            2,
            -4,
            NegativeStridePolicy::Allow,
            i32::MAX as usize,
        );
        kani::assert(
            tight_neg.is_ok(),
            "[PROP:PLANE-TIGHT-ACCEPT] negative tight stride (linesize=-4, height=2, bytewidth=4) must be accepted",
        );
        if let Ok(layout) = tight_neg {
            kani::assert(
                layout.min_offset == -4 && layout.max_end_offset == 4 && layout.tight_byte_len == 8,
                "[PROP:PLANE-TIGHT-ACCEPT] negative tight layout span must be [-4, 4) len 8",
            );
        }

        let single_row_min = PlaneLayout::validate_with_limit(
            1,
            1,
            i32::MIN as isize,
            NegativeStridePolicy::Allow,
            i32::MAX as usize,
        );
        kani::assert(
            single_row_min.is_ok(),
            "[PROP:PLANE-SINGLE-ROW-MIN] height=1 with linesize=i32::MIN and bytewidth=1 must succeed",
        );
        if let Ok(layout) = single_row_min {
            kani::assert(
                layout.full_stride_byte_len(i32::MAX as usize).is_err(),
                "[PROP:PLANE-FULL-STRIDE-LIMIT] full_stride_byte_len must reject i32::MIN magnitude > i32::MAX",
            );
        }

        let bytewidth: usize = kani::any();
        let height: usize = kani::any();
        let linesize: isize = kani::any();
        let allow_neg: bool = kani::any();
        let use_32bit_limit: bool = kani::any();
        let policy = if allow_neg {
            NegativeStridePolicy::Allow
        } else {
            NegativeStridePolicy::Reject
        };
        let addr_limit = if use_32bit_limit {
            i32::MAX as usize
        } else {
            isize::MAX as usize
        };
        let limit_i = addr_limit as isize;

        if let Ok(layout) =
            PlaneLayout::validate_with_limit(bytewidth, height, linesize, policy, addr_limit)
        {
            kani::assert(
                bytewidth > 0 && height > 0 && linesize != 0,
                "[PROP:PLANE-01] validated layout must have positive dimensions and non-zero stride",
            );
            kani::assert(
                allow_neg || linesize > 0,
                "[PROP:PLANE-02] negative stride must be rejected under Reject policy",
            );
            kani::assert(
                linesize.unsigned_abs() >= bytewidth,
                "[PROP:PLANE-03] |linesize| must cover bytewidth",
            );
            kani::assert(
                layout.tight_byte_len <= addr_limit
                    && layout.min_offset >= -limit_i
                    && layout.max_end_offset <= limit_i,
                "[PROP:PLANE-05] validated offsets and tight length must stay within addr_limit",
            );
        }
    }

    #[kani::proof]
    fn verify_plane_layout_row_spans() {
        let bytewidth: usize = kani::any();
        let height: usize = kani::any();
        let linesize: isize = kani::any();
        let allow_neg: bool = kani::any();
        let use_32bit_limit: bool = kani::any();
        let policy = if allow_neg {
            NegativeStridePolicy::Allow
        } else {
            NegativeStridePolicy::Reject
        };
        let addr_limit = if use_32bit_limit {
            i32::MAX as usize
        } else {
            isize::MAX as usize
        };
        if let Ok(layout) =
            PlaneLayout::validate_with_limit(bytewidth, height, linesize, policy, addr_limit)
        {
            kani::assert(
                layout.checked_row_byte_span(0).is_some()
                    && layout.checked_row_byte_span(height - 1).is_some(),
                "[PROP:PLANE-06] first and last row spans must be representable",
            );
        }
    }

    #[kani::proof]
    fn verify_cropped_plane_negative_stride_bounds() {
        let counterexample = PlaneLayout::validate_cropped_with_limit(
            2,
            2,
            2,
            1,
            0,
            -1_200_000_000,
            NegativeStridePolicy::Allow,
            i32::MAX as usize,
        );
        kani::assert(
            counterexample.is_err(),
            "[PROP:PLANE-CROP-SPAN] 32-bit negative-stride crop counterexample must be rejected",
        );

        let alloc_row: i32 = kani::any();
        let vis_row: i32 = kani::any();
        let vis_h: i32 = kani::any();
        let crop_top: i32 = kani::any();
        let crop_left: i32 = kani::any();
        let linesize: i32 = kani::any();
        kani::assume(alloc_row > 0 && vis_row > 0 && vis_h > 0 && crop_top >= 0 && crop_left >= 0);
        let addr_limit = i32::MAX as usize;
        let limit_i = addr_limit as isize;

        if let Ok(layout) = PlaneLayout::validate_cropped_with_limit(
            alloc_row as usize,
            vis_row as usize,
            vis_h as usize,
            crop_top as usize,
            crop_left as usize,
            linesize as isize,
            NegativeStridePolicy::Allow,
            addr_limit,
        ) {
            let env_min = layout.min_offset.min(0);
            let env_max = layout.max_end_offset.max(0);
            kani::assert(
                layout.min_offset >= -limit_i
                    && layout.max_end_offset <= limit_i
                    && (env_max - env_min) <= limit_i
                    && layout.tight_byte_len <= addr_limit,
                "[PROP:PLANE-CROP-SPAN] cropped envelope relative to data[0] must fit addr_limit",
            );
            kani::assert(
                layout.origin_offset >= layout.min_offset
                    && layout.origin_offset + (vis_row as isize) <= layout.max_end_offset,
                "[PROP:PLANE-CROP-SPAN] visible origin row must lie inside [min_offset, max_end_offset)",
            );
            kani::assert(
                layout.checked_row_byte_span(0).is_some(),
                "[PROP:PLANE-CROP-SPAN] row 0 span must stay representable",
            );
        }
    }

    #[kani::proof]
    fn verify_interleaved_component_view_bounds() {
        let dim: usize = kani::any();
        let shift: u32 = kani::any();
        if let Ok(res) = ceil_rshift(dim, shift) {
            kani::assert(
                shift < usize::BITS && (res << shift) >= dim,
                "[PROP:PLANE-CEIL-RSHIFT] ceil_rshift must reject invalid shifts and never under-count",
            );
        }

        let plane_w: i32 = kani::any();
        let plane_h: i32 = kani::any();
        let offset: u16 = kani::any();
        let pixel_step: u16 = kani::any();
        let sample_bytes: u8 = kani::any();
        let linesize: i32 = kani::any();
        let use_32bit_limit: bool = kani::any();
        kani::assume(plane_w > 0 && plane_h > 0 && pixel_step > 0 && sample_bytes > 0);
        let addr_limit = if use_32bit_limit {
            i32::MAX as usize
        } else {
            isize::MAX as usize
        };

        if let Ok(layout) = PlaneLayout::validate_component_view_with_limit(
            plane_w as usize,
            plane_h as usize,
            offset as usize,
            pixel_step as usize,
            sample_bytes as usize,
            linesize as isize,
            addr_limit,
        ) {
            kani::assert(
                linesize > 0 && (sample_bytes as usize) <= (pixel_step as usize),
                "[PROP:PLANE-COMP-CAPACITY] component view must enforce positive stride and sample <= step",
            );
            kani::assert(
                (offset as usize) + layout.bytewidth <= linesize as usize,
                "[PROP:PLANE-COMP-CAPACITY] offset + row_span must fit within linesize",
            );
            kani::assert(
                (offset as usize) + layout.tight_byte_len <= addr_limit,
                "[PROP:PLANE-COMP-CAPACITY] offset + view_len must fit within addr_limit",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positive_and_negative_stride_read_expected_rows() {
        let backing: Vec<u8> = vec![
            10, 11, 12, 99, 99,
            20, 21, 22, 88, 88,
            30, 31, 32, 77, 77,
        ];

        let pos = PlaneLayout::validate(3, 3, 5, NegativeStridePolicy::Reject).unwrap();
        assert_eq!((pos.min_offset, pos.max_end_offset, pos.tight_byte_len), (0, 13, 13));
        assert_eq!(pos.checked_row_byte_span(0), Some((0, 3)));
        assert_eq!(pos.checked_row_byte_span(2), Some((10, 13)));
        assert_eq!(pos.checked_row_byte_span(3), None);
        let mut out_pos = Vec::new();
        for row in 0..pos.height {
            let off = pos.row_offset(row).unwrap();
            // SAFETY: `pos` bounds every row inside `backing`.
            let slice = unsafe { std::slice::from_raw_parts(backing.as_ptr().offset(off), 3) };
            out_pos.extend_from_slice(slice);
        }
        assert_eq!(out_pos, vec![10, 11, 12, 20, 21, 22, 30, 31, 32]);

        let neg = PlaneLayout::validate(3, 3, -5, NegativeStridePolicy::Allow).unwrap();
        assert_eq!((neg.min_offset, neg.max_end_offset, neg.tight_byte_len), (-10, 3, 13));
        // SAFETY: `backing` has 15 bytes; offset 10 points to the last stored row.
        let top_row_ptr = unsafe { backing.as_ptr().add(10) };
        let mut out_neg = Vec::new();
        for row in 0..neg.height {
            let off = neg.row_offset(row).unwrap();
            // SAFETY: `neg` bounds every row inside `backing` relative to `top_row_ptr`.
            let slice = unsafe { std::slice::from_raw_parts(top_row_ptr.offset(off), 3) };
            out_neg.extend_from_slice(slice);
        }
        assert_eq!(out_neg, vec![30, 31, 32, 20, 21, 22, 10, 11, 12]);
    }

    #[test]
    fn cropped_negative_stride_rejects_32bit_counterexample_and_allows_valid_crop() {
        let err = PlaneLayout::validate_cropped_with_limit(
            2,
            2,
            2,
            1,
            0,
            -1_200_000_000,
            NegativeStridePolicy::Allow,
            i32::MAX as usize,
        );
        assert_eq!(err, Err(PlaneLayoutError::AddressRangeExceedsLimit));

        let backing: Vec<u8> = vec![
            1, 2, 3, 4, 0xAA, 0xAA,
            5, 6, 7, 8, 0xBB, 0xBB,
            9, 10, 11, 12, 0xCC, 0xCC,
        ];
        // SAFETY: `backing` has 18 bytes; offset 12 points to stored row 2 (display row 0).
        let base = unsafe { backing.as_ptr().add(12) };
        let crop = PlaneLayout::validate_cropped(
            4,
            2,
            2,
            1,
            1,
            -6,
            NegativeStridePolicy::Allow,
        )
        .unwrap();
        assert_eq!(crop.origin_offset, -5);
        assert_eq!((crop.min_offset, crop.max_end_offset), (-11, -3));
        // SAFETY: `crop.origin_offset` (-5) lands at byte 7 inside `backing`.
        let origin = unsafe { base.offset(crop.origin_offset) };
        // SAFETY: bytes 7..9 are initialized within `backing`.
        let r0 = unsafe { std::slice::from_raw_parts(origin, 2) };
        // SAFETY: `origin + row_offset(1)` (7 - 6 = 1) reads bytes 1..3 inside `backing`.
        let r1 = unsafe { std::slice::from_raw_parts(origin.offset(crop.row_offset(1).unwrap()), 2) };
        assert_eq!(r0, &[6, 7]);
        assert_eq!(r1, &[2, 3]);
    }

    #[test]
    fn single_row_i32_min_allowed_but_full_stride_rejected() {
        let layout = PlaneLayout::validate_with_limit(
            1,
            1,
            i32::MIN as isize,
            NegativeStridePolicy::Allow,
            i32::MAX as usize,
        )
        .unwrap();
        assert_eq!(layout.tight_byte_len, 1);
        assert_eq!(
            layout.full_stride_byte_len(i32::MAX as usize),
            Err(PlaneLayoutError::AddressRangeExceedsLimit)
        );
    }

    #[test]
    fn nv12_interleaved_component_view_and_ceil_rshift() {
        assert_eq!(ceil_rshift(5, 1), Ok(3));
        assert_eq!(ceil_rshift(3, 1), Ok(2));
        assert_eq!(ceil_rshift(10, usize::BITS), Err(PlaneLayoutError::ShiftOutOfRange));
        assert_eq!(ceil_rshift(usize::MAX, 1), Err(PlaneLayoutError::ArithmeticOverflow));

        let v = PlaneLayout::validate_component_view_with_limit(
            3,
            2,
            1,
            2,
            1,
            6,
            i32::MAX as usize,
        )
        .unwrap();
        assert_eq!(v.bytewidth, 5);
        assert_eq!(v.tight_byte_len, 11);
        assert_eq!(v.max_end_offset, 12);

        let too_narrow = PlaneLayout::validate_component_view_with_limit(
            3,
            2,
            2,
            2,
            1,
            6,
            i32::MAX as usize,
        );
        assert_eq!(too_narrow, Err(PlaneLayoutError::StrideTooSmall));
    }
}
