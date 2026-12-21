//! Shared FFmpeg format/AVIO teardown control flow aligned with upstream
//! `libavformat/avformat.h`, `libavformat/avio.h`,
//! `doc/examples/avio_read_callback.c`, and `fftools/ffmpeg_mux.c`.
//!
//! Production code binds zero-sized live FFmpeg ops to these helpers, while
//! Kani and Miri bind a generation-tracked resource model to the exact same
//! control-flow functions.

/// Minimal 1:1 operation surface for format context and custom AVIO cleanup.
///
/// Method names follow upstream FFmpeg 9.0.2 C APIs where a direct counterpart
/// exists. `av_freep_avio_buffer` is a Rust field-operation helper for
/// `av_freep(&avio->buffer)`, not a standalone FFmpeg symbol.
pub(in crate::core::context) trait FfiFormatAvioOps {
    type FmtHandle: Copy;
    type AvioHandle: Copy;
    type BufHandle: Copy;
    type OpaqueHandle: Copy;

    fn fmt_is_null(&self, fmt: Self::FmtHandle) -> bool;
    fn avio_is_null(&self, avio: Self::AvioHandle) -> bool;
    fn fmt_pb(&self, fmt: Self::FmtHandle) -> Self::AvioHandle;
    fn fmt_take_pb(&mut self, fmt: Self::FmtHandle) -> Self::AvioHandle;
    fn fmt_is_oformat_nofile(&self, fmt: Self::FmtHandle) -> bool;
    /// Upstream counterpart: `avformat_close_input(&s)` (`libavformat/avformat.h:2570`).
    fn avformat_close_input(&mut self, fmt: &mut Self::FmtHandle);
    /// Upstream counterpart: `avformat_free_context(s)` (`libavformat/avformat.h:2028`).
    fn avformat_free_context(&mut self, fmt: Self::FmtHandle);
    /// Upstream counterpart: `avio_closep(&oc->pb)` (`fftools/ffmpeg_mux.c`).
    fn avio_closep_fmt_pb(&mut self, fmt: Self::FmtHandle);
    fn avio_take_opaque(&mut self, avio: Self::AvioHandle) -> Self::OpaqueHandle;
    /// Field helper for `av_freep(&avio->buffer)` (`libavformat/avio.h:381-383`).
    fn av_freep_avio_buffer(&mut self, avio: Self::AvioHandle);
    /// Upstream counterpart: `avio_context_free(&s)` (`libavformat/avio.h:413`).
    fn avio_context_free(&mut self, avio: &mut Self::AvioHandle);
    fn av_freep_raw_buffer(&mut self, buf: &mut Self::BufHandle);
    fn dispose_opaque_callbacks(&mut self, opaque: Self::OpaqueHandle) -> bool;
}

/// Reclaim a custom `AVIOContext`, its current `buffer`, and its `opaque` box.
/// Returns `true` if a callback destructor panicked on a healthy path.
pub(in crate::core::context) fn teardown_avio<O: FfiFormatAvioOps>(
    ops: &mut O,
    mut avio: O::AvioHandle,
    already_panicking: bool,
) -> bool {
    if ops.avio_is_null(avio) {
        return false;
    }
    let opaque = ops.avio_take_opaque(avio);
    let callback_panicked = ops.dispose_opaque_callbacks(opaque);
    ops.av_freep_avio_buffer(avio);
    ops.avio_context_free(&mut avio);
    callback_panicked && !already_panicking
}

/// Close an opened or armed input `AVFormatContext` and, for custom I/O,
/// reclaim its `pb` only after `avformat_close_input` returns.
pub(in crate::core::context) fn teardown_input_format_ctx<O: FfiFormatAvioOps>(
    ops: &mut O,
    mut fmt: O::FmtHandle,
    is_custom_io: bool,
    already_panicking: bool,
) -> bool {
    if ops.fmt_is_null(fmt) {
        return false;
    }
    let avio = if is_custom_io {
        Some(ops.fmt_pb(fmt))
    } else {
        None
    };
    ops.avformat_close_input(&mut fmt);
    if let Some(avio) = avio {
        teardown_avio(ops, avio, already_panicking)
    } else {
        false
    }
}

/// Roll back a custom-I/O input open/probe failure where `avformat_open_input`
/// may already have freed `fmt` and nulled its slot while leaving
/// `standalone_avio` live (`libavformat/avformat.h:2264-2275`).
pub(in crate::core::context) fn rollback_custom_input_open<O: FfiFormatAvioOps>(
    ops: &mut O,
    fmt: &mut O::FmtHandle,
    standalone_avio: O::AvioHandle,
    already_panicking: bool,
) -> bool {
    ops.avformat_close_input(fmt);
    teardown_avio(ops, standalone_avio, already_panicking)
}

/// Roll back when `avio_alloc_context` returns null and never takes ownership
/// of the initial `av_malloc` buffer or callback `Box`.
pub(in crate::core::context) fn rollback_avio_alloc_failure<O: FfiFormatAvioOps>(
    ops: &mut O,
    fmt: Option<&mut O::FmtHandle>,
    raw_buf: &mut O::BufHandle,
    opaque: O::OpaqueHandle,
    already_panicking: bool,
) -> bool {
    ops.av_freep_raw_buffer(raw_buf);
    let callback_panicked = ops.dispose_opaque_callbacks(opaque);
    if let Some(fmt_slot) = fmt {
        ops.avformat_close_input(fmt_slot);
    }
    callback_panicked && !already_panicking
}

/// Free an output `AVFormatContext` while keeping custom-I/O callback panic
/// propagation deferred until after both AVIO and format context reclamation.
pub(in crate::core::context) fn teardown_output_format_ctx<O: FfiFormatAvioOps>(
    ops: &mut O,
    fmt: O::FmtHandle,
    is_custom_io: bool,
    already_panicking: bool,
) -> bool {
    if ops.fmt_is_null(fmt) {
        return false;
    }
    let should_repanic = if is_custom_io {
        let avio = ops.fmt_take_pb(fmt);
        teardown_avio(ops, avio, already_panicking)
    } else {
        if !ops.fmt_is_oformat_nofile(fmt) {
            ops.avio_closep_fmt_pb(fmt);
        }
        false
    };
    ops.avformat_free_context(fmt);
    should_repanic
}

#[cfg(any(test, kani))]
pub(crate) mod model {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) struct Handle {
        pub(crate) slot: u8,
        pub(crate) gen: u16,
    }

    impl Handle {
        pub(crate) const NULL: Self = Self { slot: 0, gen: 0 };
        pub(crate) const fn is_null(self) -> bool {
            self.slot == 0
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum BufState {
        Empty,
        Live(u16),
        Freed(u16),
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum OpaqueState {
        Empty,
        Live { gen: u16, cb1_panics: bool, cb2_panics: bool },
        Disposed(u16),
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum AvioState {
        Empty,
        Live {
            gen: u16,
            buf: Handle,
            opaque: Handle,
        },
        Freed(u16),
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum FmtState {
        Empty,
        Live {
            gen: u16,
            pb: Handle,
            custom_io: bool,
            oformat_nofile: bool,
            file_pb_live: bool,
        },
        Freed(u16),
    }

    pub(crate) const VIOL_DOUBLE_FREE: u32 = 1 << 0;
    pub(crate) const VIOL_CLOSE_ORDER: u32 = 1 << 1;
    pub(crate) const VIOL_AVIO_CURR_BUF: u32 = 1 << 2;
    pub(crate) const VIOL_OUTPUT_TEARDOWN: u32 = 1 << 3;
    pub(crate) const VIOL_POOL_EXHAUSTED: u32 = 1 << 4;

    #[derive(Clone, Copy, Debug)]
    pub(crate) struct ResourceModel {
        next_gen: u16,
        fmt: FmtState,
        avio: AvioState,
        bufs: [BufState; 3],
        opaque: OpaqueState,
        pub(crate) violations: u32,
        pub(crate) file_pb_closed: bool,
        pub(crate) saw_fmt_close_before_avio_free: bool,
        pub(crate) saw_null_close_noop: bool,
    }

    impl ResourceModel {
        pub(crate) fn new() -> Self {
            Self {
                next_gen: 1,
                fmt: FmtState::Empty,
                avio: AvioState::Empty,
                bufs: [BufState::Empty; 3],
                opaque: OpaqueState::Empty,
                violations: 0,
                file_pb_closed: false,
                saw_fmt_close_before_avio_free: false,
                saw_null_close_noop: false,
            }
        }

        fn bump_gen(&mut self) -> u16 {
            let g = self.next_gen;
            self.next_gen = self.next_gen.wrapping_add(1).max(1);
            g
        }

        pub(crate) fn av_malloc(&mut self) -> Handle {
            let g = self.bump_gen();
            for (idx, slot) in self.bufs.iter_mut().enumerate() {
                if matches!(slot, BufState::Empty) {
                    *slot = BufState::Live(g);
                    return Handle {
                        slot: (idx as u8) + 1,
                        gen: g,
                    };
                }
            }
            self.violations |= VIOL_POOL_EXHAUSTED;
            Handle::NULL
        }

        pub(crate) fn alloc_opaque(&mut self, cb1_panics: bool, cb2_panics: bool) -> Handle {
            let g = self.bump_gen();
            self.opaque = OpaqueState::Live {
                gen: g,
                cb1_panics,
                cb2_panics,
            };
            Handle { slot: 1, gen: g }
        }

        pub(crate) fn avio_alloc_context(
            &mut self,
            buf: Handle,
            opaque: Handle,
            succeeds: bool,
        ) -> Handle {
            if !succeeds {
                return Handle::NULL;
            }
            let g = self.bump_gen();
            self.avio = AvioState::Live { gen: g, buf, opaque };
            Handle { slot: 1, gen: g }
        }

        pub(crate) fn simulate_ffmpeg_buffer_realloc(&mut self, avio: Handle) -> Handle {
            let old_buf = match self.avio {
                AvioState::Live { gen, buf, .. } if gen == avio.gen && avio.slot == 1 => buf,
                _ => {
                    self.violations |= VIOL_AVIO_CURR_BUF;
                    return Handle::NULL;
                }
            };
            self.free_buf(old_buf, VIOL_AVIO_CURR_BUF);
            let new_buf = self.av_malloc();
            if let AvioState::Live { ref mut buf, .. } = self.avio {
                *buf = new_buf;
            }
            new_buf
        }

        pub(crate) fn alloc_fmt(&mut self, custom_io: bool, oformat_nofile: bool, pb: Handle) -> Handle {
            let g = self.bump_gen();
            let file_pb_live = !custom_io && !oformat_nofile;
            self.fmt = FmtState::Live {
                gen: g,
                pb,
                custom_io,
                oformat_nofile,
                file_pb_live,
            };
            Handle { slot: 1, gen: g }
        }

        pub(crate) fn simulate_avformat_open_input_failure(&mut self, fmt: &mut Handle) {
            if fmt.is_null() {
                return;
            }
            match self.fmt {
                FmtState::Live { gen, .. } if gen == fmt.gen && fmt.slot == 1 => {
                    self.fmt = FmtState::Freed(gen);
                    *fmt = Handle::NULL;
                }
                _ => {
                    self.violations |= VIOL_DOUBLE_FREE;
                }
            }
        }

        fn free_buf(&mut self, h: Handle, flag: u32) {
            if h.is_null() {
                return;
            }
            let idx = (h.slot as usize).saturating_sub(1);
            if idx >= self.bufs.len() {
                self.violations |= flag;
                return;
            }
            match self.bufs[idx] {
                BufState::Live(g) if g == h.gen => {
                    self.bufs[idx] = BufState::Freed(g);
                }
                _ => self.violations |= flag,
            }
        }

        pub(crate) fn all_resources_reclaimed(&self) -> bool {
            let fmt_clean = !matches!(
                self.fmt,
                FmtState::Live { .. }
            );
            let avio_clean = !matches!(self.avio, AvioState::Live { .. });
            let opaque_clean = !matches!(self.opaque, OpaqueState::Live { .. });
            let bufs_clean = self
                .bufs
                .iter()
                .all(|b| !matches!(b, BufState::Live(_)));
            fmt_clean && avio_clean && opaque_clean && bufs_clean
        }

        pub(crate) fn file_pb_was_cleared(&self) -> bool {
            match self.fmt {
                FmtState::Live { file_pb_live, .. } => !file_pb_live,
                _ => true,
            }
        }
    }

    impl FfiFormatAvioOps for ResourceModel {
        type FmtHandle = Handle;
        type AvioHandle = Handle;
        type BufHandle = Handle;
        type OpaqueHandle = Handle;

        fn fmt_is_null(&self, fmt: Handle) -> bool {
            fmt.is_null()
        }

        fn avio_is_null(&self, avio: Handle) -> bool {
            avio.is_null()
        }

        fn fmt_pb(&self, fmt: Handle) -> Handle {
            match self.fmt {
                FmtState::Live { gen, pb, .. } if gen == fmt.gen && fmt.slot == 1 => pb,
                _ => Handle::NULL,
            }
        }

        fn fmt_take_pb(&mut self, fmt: Handle) -> Handle {
            match self.fmt {
                FmtState::Live {
                    gen, ref mut pb, ..
                } if gen == fmt.gen && fmt.slot == 1 => {
                    let taken = *pb;
                    *pb = Handle::NULL;
                    taken
                }
                _ => Handle::NULL,
            }
        }

        fn fmt_is_oformat_nofile(&self, fmt: Handle) -> bool {
            match self.fmt {
                FmtState::Live {
                    gen,
                    oformat_nofile,
                    ..
                } if gen == fmt.gen && fmt.slot == 1 => oformat_nofile,
                _ => true,
            }
        }

        fn avformat_close_input(&mut self, fmt: &mut Handle) {
            if fmt.is_null() {
                self.saw_null_close_noop = true;
                return;
            }
            match self.fmt {
                FmtState::Live {
                    gen,
                    pb,
                    custom_io,
                    ..
                } if gen == fmt.gen && fmt.slot == 1 => {
                    if custom_io && !pb.is_null() {
                        match self.avio {
                            AvioState::Live { gen: ag, .. } if ag == pb.gen && pb.slot == 1 => {
                                self.saw_fmt_close_before_avio_free = true;
                            }
                            _ => {
                                self.violations |= VIOL_CLOSE_ORDER;
                            }
                        }
                    }
                    self.fmt = FmtState::Freed(gen);
                    *fmt = Handle::NULL;
                }
                _ => self.violations |= VIOL_DOUBLE_FREE,
            }
        }

        fn avformat_free_context(&mut self, fmt: Handle) {
            if fmt.is_null() {
                return;
            }
            match self.fmt {
                FmtState::Live {
                    gen,
                    custom_io,
                    oformat_nofile,
                    file_pb_live,
                    ..
                } if gen == fmt.gen && fmt.slot == 1 => {
                    if !custom_io && !oformat_nofile && file_pb_live {
                        self.violations |= VIOL_OUTPUT_TEARDOWN;
                    }
                    self.fmt = FmtState::Freed(gen);
                }
                _ => self.violations |= VIOL_DOUBLE_FREE,
            }
        }

        fn avio_closep_fmt_pb(&mut self, fmt: Handle) {
            if let FmtState::Live {
                gen,
                ref mut pb,
                ref mut file_pb_live,
                ..
            } = self.fmt
            {
                if gen == fmt.gen && fmt.slot == 1 && *file_pb_live {
                    *file_pb_live = false;
                    *pb = Handle::NULL;
                    self.file_pb_closed = true;
                }
            }
        }

        fn avio_take_opaque(&mut self, avio: Handle) -> Handle {
            match self.avio {
                AvioState::Live {
                    gen,
                    ref mut opaque,
                    ..
                } if gen == avio.gen && avio.slot == 1 => {
                    let taken = *opaque;
                    *opaque = Handle::NULL;
                    taken
                }
                _ => {
                    self.violations |= VIOL_DOUBLE_FREE;
                    Handle::NULL
                }
            }
        }

        fn av_freep_avio_buffer(&mut self, avio: Handle) {
            let cur_buf = match self.avio {
                AvioState::Live {
                    gen,
                    ref mut buf,
                    ..
                } if gen == avio.gen && avio.slot == 1 => {
                    let taken = *buf;
                    *buf = Handle::NULL;
                    taken
                }
                _ => {
                    self.violations |= VIOL_AVIO_CURR_BUF;
                    return;
                }
            };
            self.free_buf(cur_buf, VIOL_AVIO_CURR_BUF);
        }

        fn avio_context_free(&mut self, avio: &mut Handle) {
            if avio.is_null() {
                return;
            }
            match self.avio {
                AvioState::Live { gen, .. } if gen == avio.gen && avio.slot == 1 => {
                    self.avio = AvioState::Freed(gen);
                    *avio = Handle::NULL;
                }
                _ => self.violations |= VIOL_DOUBLE_FREE,
            }
        }

        fn av_freep_raw_buffer(&mut self, buf: &mut Handle) {
            let cur = *buf;
            *buf = Handle::NULL;
            self.free_buf(cur, VIOL_DOUBLE_FREE);
        }

        fn dispose_opaque_callbacks(&mut self, opaque: Handle) -> bool {
            if opaque.is_null() {
                return false;
            }
            match self.opaque {
                OpaqueState::Live {
                    gen,
                    cb1_panics,
                    cb2_panics,
                } if gen == opaque.gen && opaque.slot == 1 => {
                    self.opaque = OpaqueState::Disposed(gen);
                    cb1_panics || cb2_panics
                }
                _ => {
                    self.violations |= VIOL_DOUBLE_FREE;
                    false
                }
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::model::*;
    use super::*;

    #[kani::proof]
    fn verify_custom_input_open_failure_and_buffer_realloc() {
        let open_fails: bool = kani::any();
        let realloc_buf: bool = kani::any();
        let cb1_panics: bool = kani::any();
        let cb2_panics: bool = kani::any();
        let already_panicking: bool = kani::any();

        let mut m = ResourceModel::new();
        let init_buf = m.av_malloc();
        let opaque = m.alloc_opaque(cb1_panics, cb2_panics);
        let avio = m.avio_alloc_context(init_buf, opaque, true);
        let mut fmt = m.alloc_fmt(true, false, avio);

        if realloc_buf {
            let _ = m.simulate_ffmpeg_buffer_realloc(avio);
        }

        let repanic = if open_fails {
            m.simulate_avformat_open_input_failure(&mut fmt);
            rollback_custom_input_open(&mut m, &mut fmt, avio, already_panicking)
        } else {
            teardown_input_format_ctx(&mut m, fmt, true, already_panicking)
        };

        kani::assert(
            m.violations & VIOL_CLOSE_ORDER == 0,
            "[PROP:FFI-CLOSE-ORDER] avio must remain live until avformat_close_input returns",
        );
        kani::assert(
            m.violations & VIOL_AVIO_CURR_BUF == 0,
            "[PROP:FFI-AVIO-CURR-BUF] teardown must free current AVIOContext.buffer generation",
        );
        kani::assert(
            m.violations & (VIOL_DOUBLE_FREE | VIOL_POOL_EXHAUSTED) == 0,
            "[PROP:FFI-NO-DOUBLE-FREE] custom input teardown must never violate generation or double-free",
        );
        kani::assert(
            m.all_resources_reclaimed(),
            "[PROP:FFI-OPEN-FAIL-AVIO] all format, AVIO, buffer, and opaque resources must be reclaimed",
        );
        if open_fails {
            kani::assert(
                m.saw_null_close_noop,
                "[PROP:FFI-OPEN-FAIL-AVIO] rollback after nulled fmt must tolerate null close",
            );
        } else {
            kani::assert(
                m.saw_fmt_close_before_avio_free,
                "[PROP:FFI-CLOSE-ORDER] avformat_close_input must run while AVIOContext is still live",
            );
        }
        kani::assert(
            repanic == ((cb1_panics || cb2_panics) && !already_panicking),
            "[PROP:FFI-PANIC-PROPAGATION] deferred panic must match callback panic and unwind state",
        );

        let repeat = teardown_input_format_ctx(&mut m, Handle::NULL, true, already_panicking);
        kani::assert(!repeat && m.violations == 0, "[PROP:FFI-NO-DOUBLE-FREE] repeat close of null is a no-op");
    }

    #[kani::proof]
    fn verify_avio_alloc_failure_rollback() {
        let with_fmt: bool = kani::any();
        let cb1_panics: bool = kani::any();
        let cb2_panics: bool = kani::any();
        let already_panicking: bool = kani::any();

        let mut m = ResourceModel::new();
        let mut init_buf = m.av_malloc();
        let opaque = m.alloc_opaque(cb1_panics, cb2_panics);
        let avio = m.avio_alloc_context(init_buf, opaque, false);
        kani::assert(avio.is_null(), "[PROP:FFI-AVIO-ALLOC-FAIL] failed allocation returns null");

        let mut fmt = if with_fmt {
            m.alloc_fmt(false, false, Handle::NULL)
        } else {
            Handle::NULL
        };
        let repanic = rollback_avio_alloc_failure(
            &mut m,
            if with_fmt { Some(&mut fmt) } else { None },
            &mut init_buf,
            opaque,
            already_panicking,
        );

        kani::assert(
            m.violations == 0 && m.all_resources_reclaimed(),
            "[PROP:FFI-AVIO-ALLOC-FAIL] failed avio_alloc_context rollback must reclaim buffer, opaque, and optional fmt",
        );
        kani::assert(
            init_buf.is_null() && (!with_fmt || fmt.is_null()),
            "[PROP:FFI-AVIO-ALLOC-FAIL] rollback must null released handles",
        );
        kani::assert(
            repanic == ((cb1_panics || cb2_panics) && !already_panicking),
            "[PROP:FFI-PANIC-PROPAGATION] rollback panic flag must honor already_panicking",
        );
    }

    #[kani::proof]
    fn verify_output_teardown_and_callback_panic_ordering() {
        let custom_io: bool = kani::any();
        let oformat_nofile: bool = kani::any();
        let realloc_buf: bool = kani::any();
        let cb1_panics: bool = kani::any();
        let cb2_panics: bool = kani::any();
        let already_panicking: bool = kani::any();

        let mut m = ResourceModel::new();
        let (avio, opaque) = if custom_io {
            let init_buf = m.av_malloc();
            let op = m.alloc_opaque(cb1_panics, cb2_panics);
            let a = m.avio_alloc_context(init_buf, op, true);
            if realloc_buf {
                let _ = m.simulate_ffmpeg_buffer_realloc(a);
            }
            (a, op)
        } else {
            (Handle::NULL, Handle::NULL)
        };
        let fmt = m.alloc_fmt(custom_io, oformat_nofile, avio);
        let _ = opaque;

        let repanic = teardown_output_format_ctx(&mut m, fmt, custom_io, already_panicking);

        kani::assert(
            m.violations == 0 && m.all_resources_reclaimed(),
            "[PROP:FFI-OUTPUT-TEARDOWN] output teardown must reclaim every resource with zero violations",
        );
        kani::assert(
            m.file_pb_was_cleared(),
            "[PROP:FFI-OUTPUT-TEARDOWN] output pb must be closed and cleared before avformat_free_context",
        );
        if !custom_io && !oformat_nofile {
            kani::assert(
                m.file_pb_closed,
                "[PROP:FFI-OUTPUT-TEARDOWN] file-backed output must call avio_closep on fmt->pb",
            );
        }
        let expected_repanic = custom_io && (cb1_panics || cb2_panics) && !already_panicking;
        kani::assert(
            repanic == expected_repanic,
            "[PROP:FFI-PANIC-PROPAGATION] output repanic decision must match custom callback panic state",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::model::*;
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct DropBomb {
        drops: Arc<AtomicUsize>,
        should_panic: bool,
    }

    impl Drop for DropBomb {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
            if self.should_panic {
                panic!("simulated callback drop panic");
            }
        }
    }

    struct HeapOpaque {
        cb1: DropBomb,
        cb2: DropBomb,
    }

    struct HeapAvio {
        buffer: *mut Vec<u8>,
        opaque: *mut HeapOpaque,
    }

    struct HeapFmt {
        pb: *mut HeapAvio,
        custom_io: bool,
        oformat_nofile: bool,
        file_pb_live: bool,
    }

    struct HeapModelOps {
        freed_buffers: usize,
        freed_avios: usize,
        freed_fmts: usize,
        closed_file_pbs: usize,
        events: Vec<&'static str>,
    }

    impl HeapModelOps {
        fn new() -> Self {
            Self {
                freed_buffers: 0,
                freed_avios: 0,
                freed_fmts: 0,
                closed_file_pbs: 0,
                events: Vec::new(),
            }
        }
    }

    impl FfiFormatAvioOps for HeapModelOps {
        type FmtHandle = *mut HeapFmt;
        type AvioHandle = *mut HeapAvio;
        type BufHandle = *mut Vec<u8>;
        type OpaqueHandle = *mut HeapOpaque;

        fn fmt_is_null(&self, fmt: Self::FmtHandle) -> bool {
            fmt.is_null()
        }

        fn avio_is_null(&self, avio: Self::AvioHandle) -> bool {
            avio.is_null()
        }

        fn fmt_pb(&self, fmt: Self::FmtHandle) -> Self::AvioHandle {
            // SAFETY: caller passes a live `HeapFmt` owned by this test.
            unsafe { (*fmt).pb }
        }

        fn fmt_take_pb(&mut self, fmt: Self::FmtHandle) -> Self::AvioHandle {
            // SAFETY: caller passes a live exclusively owned `HeapFmt`.
            unsafe {
                let pb = (*fmt).pb;
                (*fmt).pb = std::ptr::null_mut();
                pb
            }
        }

        fn fmt_is_oformat_nofile(&self, fmt: Self::FmtHandle) -> bool {
            // SAFETY: caller passes a live `HeapFmt` owned by this test.
            unsafe { (*fmt).oformat_nofile }
        }

        fn avformat_close_input(&mut self, fmt: &mut Self::FmtHandle) {
            if fmt.is_null() {
                self.events.push("close_input_null");
                return;
            }
            self.events.push("close_input");
            // SAFETY: `fmt` was allocated by `Box::into_raw` in this test.
            let owned = unsafe { Box::from_raw(*fmt) };
            if owned.custom_io && !owned.pb.is_null() {
                // SAFETY: `pb` must remain alive while `avformat_close_input` runs.
                let _read_during_close = unsafe { (*owned.pb).opaque };
            }
            *fmt = std::ptr::null_mut();
            self.freed_fmts += 1;
        }

        fn avformat_free_context(&mut self, fmt: Self::FmtHandle) {
            if fmt.is_null() {
                return;
            }
            self.events.push("free_context");
            // SAFETY: `fmt` was allocated by `Box::into_raw` in this test.
            let owned = unsafe { Box::from_raw(fmt) };
            assert!(!owned.file_pb_live);
            self.freed_fmts += 1;
        }

        fn avio_closep_fmt_pb(&mut self, fmt: Self::FmtHandle) {
            self.events.push("avio_closep");
            // SAFETY: `fmt` is exclusively owned by this test.
            unsafe {
                if (*fmt).file_pb_live {
                    (*fmt).file_pb_live = false;
                    (*fmt).pb = std::ptr::null_mut();
                    self.closed_file_pbs += 1;
                }
            }
        }

        fn avio_take_opaque(&mut self, avio: Self::AvioHandle) -> Self::OpaqueHandle {
            // SAFETY: `avio` is exclusively owned by this test.
            unsafe {
                let op = (*avio).opaque;
                (*avio).opaque = std::ptr::null_mut();
                op
            }
        }

        fn av_freep_avio_buffer(&mut self, avio: Self::AvioHandle) {
            self.events.push("free_current_buf");
            // SAFETY: `avio` and its current `buffer` were allocated via `Box::into_raw`.
            unsafe {
                if !(*avio).buffer.is_null() {
                    let b = (*avio).buffer;
                    (*avio).buffer = std::ptr::null_mut();
                    drop(Box::from_raw(b));
                    self.freed_buffers += 1;
                }
            }
        }

        fn avio_context_free(&mut self, avio: &mut Self::AvioHandle) {
            if avio.is_null() {
                return;
            }
            self.events.push("avio_context_free");
            // SAFETY: `avio` was allocated via `Box::into_raw` in this test.
            unsafe { drop(Box::from_raw(*avio)) };
            *avio = std::ptr::null_mut();
            self.freed_avios += 1;
        }

        fn av_freep_raw_buffer(&mut self, buf: &mut Self::BufHandle) {
            if buf.is_null() {
                return;
            }
            self.events.push("free_raw_buf");
            // SAFETY: `buf` was allocated via `Box::into_raw` in this test.
            unsafe { drop(Box::from_raw(*buf)) };
            *buf = std::ptr::null_mut();
            self.freed_buffers += 1;
        }

        fn dispose_opaque_callbacks(&mut self, opaque: Self::OpaqueHandle) -> bool {
            if opaque.is_null() {
                return false;
            }
            self.events.push("dispose_opaque");
            // SAFETY: `opaque` was allocated via `Box::into_raw` in this test.
            let HeapOpaque { cb1, cb2 } = unsafe { *Box::from_raw(opaque) };
            let p1 = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(cb1))).is_err();
            let p2 = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(cb2))).is_err();
            p1 || p2
        }
    }

    #[test]
    fn miri_heap_custom_input_open_failure_and_buffer_realloc() {
        let drops = Arc::new(AtomicUsize::new(0));
        let init_buf = Box::into_raw(Box::new(vec![1u8; 16]));
        let opaque = Box::into_raw(Box::new(HeapOpaque {
            cb1: DropBomb {
                drops: Arc::clone(&drops),
                should_panic: true,
            },
            cb2: DropBomb {
                drops: Arc::clone(&drops),
                should_panic: true,
            },
        }));
        let avio = Box::into_raw(Box::new(HeapAvio {
            buffer: init_buf,
            opaque,
        }));
        let mut fmt = Box::into_raw(Box::new(HeapFmt {
            pb: avio,
            custom_io: true,
            oformat_nofile: false,
            file_pb_live: false,
        }));

        // SAFETY: replace `buffer` the same way libavformat may replace AVIOContext.buffer.
        unsafe {
            let old = (*avio).buffer;
            let replacement = Box::into_raw(Box::new(vec![2u8; 64]));
            (*avio).buffer = replacement;
            drop(Box::from_raw(old));
        }

        let mut ops = HeapModelOps::new();
        ops.avformat_close_input(&mut fmt);
        assert!(fmt.is_null());

        let repanic = rollback_custom_input_open(&mut ops, &mut fmt, avio, false);
        assert!(repanic);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        assert_eq!(ops.freed_buffers, 1);
        assert_eq!(ops.freed_avios, 1);
        assert_eq!(ops.freed_fmts, 1);
        assert_eq!(
            ops.events,
            vec![
                "close_input",
                "close_input_null",
                "dispose_opaque",
                "free_current_buf",
                "avio_context_free",
            ]
        );
    }

    #[test]
    fn miri_heap_output_teardown_and_unwind_suppression() {
        let drops = Arc::new(AtomicUsize::new(0));
        let buf = Box::into_raw(Box::new(vec![0u8; 8]));
        let opaque = Box::into_raw(Box::new(HeapOpaque {
            cb1: DropBomb {
                drops: Arc::clone(&drops),
                should_panic: true,
            },
            cb2: DropBomb {
                drops: Arc::clone(&drops),
                should_panic: false,
            },
        }));
        let avio = Box::into_raw(Box::new(HeapAvio {
            buffer: buf,
            opaque,
        }));
        let fmt = Box::into_raw(Box::new(HeapFmt {
            pb: avio,
            custom_io: true,
            oformat_nofile: false,
            file_pb_live: false,
        }));
        let mut ops = HeapModelOps::new();
        let repanic = teardown_output_format_ctx(&mut ops, fmt, true, true);
        assert!(!repanic);
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        assert_eq!(ops.freed_buffers, 1);
        assert_eq!(ops.freed_avios, 1);
        assert_eq!(ops.freed_fmts, 1);
        assert_eq!(
            ops.events,
            vec![
                "dispose_opaque",
                "free_current_buf",
                "avio_context_free",
                "free_context",
            ]
        );
    }

    #[test]
    fn miri_resource_model_handles_realloc_and_file_backed_output() {
        let mut m = ResourceModel::new();
        let b1 = m.av_malloc();
        let op = m.alloc_opaque(false, false);
        let avio = m.avio_alloc_context(b1, op, true);
        let _b2 = m.simulate_ffmpeg_buffer_realloc(avio);
        let fmt = m.alloc_fmt(true, false, avio);
        let repanic = teardown_input_format_ctx(&mut m, fmt, true, false);
        assert!(!repanic && m.violations == 0 && m.all_resources_reclaimed());
        assert!(m.saw_fmt_close_before_avio_free);

        let mut m_out = ResourceModel::new();
        let out_fmt = m_out.alloc_fmt(false, false, Handle::NULL);
        assert!(!teardown_output_format_ctx(&mut m_out, out_fmt, false, false));
        assert!(m_out.file_pb_closed && m_out.file_pb_was_cleared() && m_out.violations == 0);

        let mut m_fail = ResourceModel::new();
        let bf = m_fail.av_malloc();
        let opf = m_fail.alloc_opaque(false, false);
        let avio_f = m_fail.avio_alloc_context(bf, opf, true);
        let mut fmt_f = m_fail.alloc_fmt(true, false, avio_f);
        m_fail.simulate_avformat_open_input_failure(&mut fmt_f);
        assert!(fmt_f.is_null());
        assert!(!rollback_custom_input_open(&mut m_fail, &mut fmt_f, avio_f, false));
        assert!(m_fail.violations == 0 && m_fail.all_resources_reclaimed());
    }
}
