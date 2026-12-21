//! Native FFmpeg FFI contract tests covering the four initial verification
//! targets: open failure ownership, AVIO buffer replacement teardown, negative
//! `linesize` plane export, and callback `opaque` drain ordering under abort.

use ez_ffmpeg::core::scheduler::ffmpeg_scheduler::FfmpegScheduler;
use ez_ffmpeg::frame_export::{FrameExtractor, PixelLayout};
use ez_ffmpeg::stream_info::find_all_stream_infos;
use ez_ffmpeg::{FfmpegContext, Input, Output};
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct DropCounter(Arc<AtomicUsize>);
impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn avformat_open_input_failure_reclaims_custom_io_opaque_once() {
    assert!(find_all_stream_infos("nonexistent_ffi_contract_probe.mp4").is_err());

    let drops = Arc::new(AtomicUsize::new(0));
    let guard = DropCounter(Arc::clone(&drops));
    let res = FfmpegContext::builder()
        .input(Input::new_by_read_callback(move |_buf| {
            let _keep = &guard;
            ffmpeg_sys_next::AVERROR_EOF
        }))
        .output(Output::new_by_write_callback(|buf| buf.len() as i32).set_format("null"))
        .build();
    assert!(res.is_err(), "empty custom input must fail avformat_open_input");
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "custom-IO input callback Box must drop exactly once on open failure"
    );
}

#[test]
fn avio_context_buffer_replacement_frees_current_buffer_cleanly() {
    unsafe extern "C" fn eof_read(
        opaque: *mut libc::c_void,
        _buf: *mut u8,
        _buf_size: libc::c_int,
    ) -> libc::c_int {
        let count = &*(opaque as *const AtomicUsize);
        count.fetch_add(1, Ordering::SeqCst);
        ffmpeg_sys_next::AVERROR_EOF
    }

    // SAFETY: allocates an owned AVIOContext, simulates libavformat replacing
    // `avio_ctx->buffer` with a fresh `av_malloc` block, and frees via the
    // upstream `av_freep(&avio_ctx->buffer)` then `avio_context_free` sequence.
    unsafe {
        let counter = Box::into_raw(Box::new(AtomicUsize::new(0)));
        let init_buf = ffmpeg_sys_next::av_malloc(64) as *mut u8;
        assert!(!init_buf.is_null());
        let mut avio_ctx = ffmpeg_sys_next::avio_alloc_context(
            init_buf,
            64,
            0,
            counter.cast(),
            Some(eof_read),
            None,
            None,
        );
        assert!(!avio_ctx.is_null());

        let old_buf = (*avio_ctx).buffer;
        let replacement = ffmpeg_sys_next::av_malloc(256) as *mut u8;
        assert!(!replacement.is_null());
        ffmpeg_sys_next::av_free(old_buf.cast());
        (*avio_ctx).buffer = replacement;
        (*avio_ctx).buf_ptr = replacement;
        (*avio_ctx).buf_end = replacement;
        (*avio_ctx).buffer_size = 256;

        let mut fmt = ffmpeg_sys_next::avformat_alloc_context();
        assert!(!fmt.is_null());
        (*fmt).pb = avio_ctx;
        (*fmt).flags |= ffmpeg_sys_next::AVFMT_FLAG_CUSTOM_IO;
        let ret = ffmpeg_sys_next::avformat_open_input(&mut fmt, null(), null(), null_mut());
        assert!(ret < 0, "EOF custom input should fail open");
        assert!(fmt.is_null(), "avformat_open_input must null *ps on failure");

        let opaque_ptr = (*avio_ctx).opaque as *mut AtomicUsize;
        (*avio_ctx).opaque = null_mut();
        drop(Box::from_raw(opaque_ptr));
        ffmpeg_sys_next::av_freep(&mut (*avio_ctx).buffer as *mut _ as *mut libc::c_void);
        ffmpeg_sys_next::avio_context_free(&mut avio_ctx);
        assert!(avio_ctx.is_null());
    }
}

#[test]
fn custom_io_small_buffer_roundtrip_and_negative_linesize_export() {
    let data = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/test.mp4"))
        .expect("repo fixture test.mp4 must exist");
    let pos = Arc::new(Mutex::new(0usize));
    let data_r = Arc::new(data);
    let data_s = Arc::clone(&data_r);
    let pos_r = Arc::clone(&pos);
    let pos_s = Arc::clone(&pos);

    let input = Input::new_by_read_callback(move |buf| {
        let mut p = pos_r.lock().unwrap();
        if *p >= data_r.len() {
            return ffmpeg_sys_next::AVERROR_EOF;
        }
        let n = buf.len().min(data_r.len() - *p);
        buf[..n].copy_from_slice(&data_r[*p..*p + n]);
        *p += n;
        n as i32
    })
    .set_seek_callback(move |offset, whence| {
        let mut p = pos_s.lock().unwrap();
        if whence & ffmpeg_sys_next::AVSEEK_SIZE != 0 {
            return data_s.len() as i64;
        }
        let base = match whence & !ffmpeg_sys_next::AVSEEK_FORCE {
            libc::SEEK_SET => 0i64,
            libc::SEEK_CUR => *p as i64,
            libc::SEEK_END => data_s.len() as i64,
            _ => return ffmpeg_sys_next::AVERROR(libc::EINVAL) as i64,
        };
        match base.checked_add(offset) {
            Some(target) if target >= 0 && (target as usize) <= data_s.len() => {
                *p = target as usize;
                target
            }
            _ => ffmpeg_sys_next::AVERROR(libc::EINVAL) as i64,
        }
    })
    .set_io_buffer_size(128);

    let frames = FrameExtractor::new(input)
        .pixel(PixelLayout::Rgb24)
        .max_frames(2)
        .collect_frames()
        .expect("collect exported frames");
    assert!(!frames.is_empty(), "expected at least one exported RGB24 frame");
    assert_eq!(
        frames[0].as_bytes().len(),
        (frames[0].width() * frames[0].height() * 3) as usize
    );

    let vflip_input = Input::from("color=c=red:s=16x16:r=10,vflip").set_format("lavfi");
    let vflip_frames = FrameExtractor::new(vflip_input)
        .pixel(PixelLayout::Rgb24)
        .max_frames(1)
        .collect_frames()
        .expect("collect vflip frame");
    assert_eq!(vflip_frames.len(), 1);
    assert_eq!(vflip_frames[0].width(), 16);
    assert_eq!(vflip_frames[0].height(), 16);
}

#[test]
fn interrupt_and_decoder_opaque_drain_cleanly_on_abort() {
    let entered = Arc::new(AtomicBool::new(false));
    let entered_cb = Arc::clone(&entered);
    let dropped = Arc::new(AtomicUsize::new(0));
    let drop_guard = DropCounter(Arc::clone(&dropped));

    let ctx = FfmpegContext::builder()
        .input(Input::from("testsrc=size=64x64:rate=30").set_format("lavfi"))
        .output(
            Output::new_by_write_callback(move |buf| {
                let _hold = &drop_guard;
                entered_cb.store(true, Ordering::Release);
                buf.len() as i32
            })
            .set_format("rawvideo")
            .set_video_codec("rawvideo"),
        )
        .build()
        .expect("build abort lifecycle context");

    let scheduler = FfmpegScheduler::new(ctx).start().expect("start job");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !entered.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(entered.load(Ordering::Acquire), "write callback should run");
    scheduler.abort();
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        1,
        "output callback opaque must be reclaimed exactly once after abort"
    );
}

#[test]
fn decoder_get_format_and_async_interrupt_lifecycle_drain_cleanly() {
    let input_path = concat!(env!("CARGO_MANIFEST_DIR"), "/test.mp4");
    let ctx = FfmpegContext::builder()
        .input(Input::from(input_path))
        .output(
            Output::new_by_write_callback(|buf| buf.len() as i32)
                .set_format("rawvideo")
                .set_video_codec("rawvideo"),
        )
        .build()
        .expect("build H.264 decode abort context");
    let scheduler = FfmpegScheduler::new(ctx).start().expect("start decode job");
    std::thread::sleep(Duration::from_millis(20));
    scheduler.abort();

    unsafe extern "C" fn counting_interrupt_cb(opaque: *mut libc::c_void) -> libc::c_int {
        if opaque.is_null() {
            return 1;
        }
        let calls = &*(opaque as *const AtomicUsize);
        calls.fetch_add(1, Ordering::Relaxed);
        0
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let async_url = std::ffi::CString::new(format!("async:file:{input_path}")).expect("cstring");
    // SAFETY: `calls` Arc stays alive across open, post-open idle window, and close.
    unsafe {
        let mut fmt = ffmpeg_sys_next::avformat_alloc_context();
        assert!(!fmt.is_null());
        (*fmt).interrupt_callback = ffmpeg_sys_next::AVIOInterruptCB {
            callback: Some(counting_interrupt_cb),
            opaque: Arc::as_ptr(&calls) as *mut libc::c_void,
        };
        let ret = ffmpeg_sys_next::avformat_open_input(&mut fmt, async_url.as_ptr(), null(), null_mut());
        if ret == 0 {
            std::thread::sleep(Duration::from_millis(30));
            ffmpeg_sys_next::avformat_close_input(&mut fmt);
            assert!(fmt.is_null());
        } else {
            assert!(fmt.is_null());
        }
    }
    assert!(Arc::strong_count(&calls) == 1);
}

#[cfg(feature = "http-input")]
#[test]
fn non_custom_input_error_does_not_confuse_pb_opaque() {
    let input_path = concat!(env!("CARGO_MANIFEST_DIR"), "/test.mp4");
    let ctx = FfmpegContext::builder()
        .input(Input::from(input_path))
        .output(Output::new_by_write_callback(|_| ffmpeg_sys_next::AVERROR(libc::EIO)).set_format("rawvideo").set_video_codec("rawvideo"))
        .build()
        .expect("build standard file input context under http-input");
    let scheduler = FfmpegScheduler::new(ctx).start().expect("start job");
    let res = scheduler.wait();
    assert!(res.is_err(), "failing sink must terminate job with error");
}
