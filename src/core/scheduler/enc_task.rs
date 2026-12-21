use crate::core::context::encoder_stream::EncoderStream;
use crate::core::context::obj_pool::ObjPool;
use crate::core::context::pre_mux_queue::{packet_payload_size, PreMuxQueueSender};
use crate::core::context::{CodecContext, FrameBox, PacketBox, PacketData};
use crate::core::scheduler::ffmpeg_scheduler::{
    frame_is_null, is_stopping, packet_is_null, set_scheduler_error, wait_until_not_paused,
    STATUS_ABORT,
};
use crate::core::scheduler::input_controller::InputController;
use crate::core::scheduler::sync_queue::SyncQueue;
use crate::error::Error::{Encoding, OpenEncoder};
use crate::error::{
    AllocPacketError, EncodeSubtitleError, EncodingError, EncodingOperationError, OpenEncoderError,
    OpenEncoderOperationError, OpenOutputError,
};
use crate::hwaccel::hw_device_get_by_type;
use crate::util::ffmpeg_utils::{av_err2str, hashmap_to_avdictionary, DictGuard};
use crate::util::thread_synchronizer::{ThreadDoneGuard, ThreadSynchronizer};
use crossbeam_channel::{Receiver, RecvTimeoutError, SendError, Sender};
use ffmpeg_next::packet::Mut;
use ffmpeg_next::{Frame, Packet};
#[cfg(all(not(docsrs), not(ffmpeg_8_0)))]
use ffmpeg_sys_next::av_frame_side_data_desc;
use ffmpeg_sys_next::av_mallocz;
use ffmpeg_sys_next::AVCodecID::{
    AV_CODEC_ID_ASS, AV_CODEC_ID_CODEC2, AV_CODEC_ID_DVB_SUBTITLE, AV_CODEC_ID_MJPEG,
};
use ffmpeg_sys_next::AVFieldOrder::{
    AV_FIELD_BB, AV_FIELD_BT, AV_FIELD_PROGRESSIVE, AV_FIELD_TB, AV_FIELD_TT,
};
use ffmpeg_sys_next::AVMediaType::{AVMEDIA_TYPE_AUDIO, AVMEDIA_TYPE_SUBTITLE, AVMEDIA_TYPE_VIDEO};
use ffmpeg_sys_next::AVPictureType::{AV_PICTURE_TYPE_I, AV_PICTURE_TYPE_NONE};
use ffmpeg_sys_next::AVPixelFormat::AV_PIX_FMT_NONE;
use ffmpeg_sys_next::AVSampleFormat::AV_SAMPLE_FMT_NONE;
#[cfg(all(not(docsrs), not(ffmpeg_8_0)))]
use ffmpeg_sys_next::AVSideDataProps::AV_SIDE_DATA_PROP_GLOBAL;
use ffmpeg_sys_next::{
    av_add_q, av_buffer_ref, av_compare_ts, av_cpu_max_align, av_frame_copy_props,
    av_frame_get_buffer, av_frame_ref, av_get_bytes_per_sample, av_get_pix_fmt_name,
    av_opt_set_dict2, av_rescale_q, av_sample_fmt_is_planar, av_samples_copy, av_shrink_packet,
    avcodec_alloc_context3, avcodec_encode_subtitle, avcodec_get_hw_config, avcodec_open2,
    avcodec_parameters_from_context, avcodec_receive_packet, avcodec_send_frame, AVBufferRef,
    AVCodecContext, AVFrame, AVHWFramesContext, AVMediaType, AVRational, AVStream, AVSubtitle,
    AVERROR, AVERROR_EOF, AVERROR_EXPERIMENTAL, AV_CODEC_CAP_ENCODER_REORDERED_OPAQUE,
    AV_CODEC_CAP_PARAM_CHANGE, AV_CODEC_FLAG_INTERLACED_DCT, AV_CODEC_FLAG_INTERLACED_ME,
    AV_CODEC_HW_CONFIG_METHOD_HW_DEVICE_CTX, AV_CODEC_HW_CONFIG_METHOD_HW_FRAMES_CTX,
    AV_NOPTS_VALUE, AV_OPT_SEARCH_CHILDREN, AV_PKT_FLAG_TRUSTED, AV_TIME_BASE_Q, EAGAIN,
};
#[cfg(not(docsrs))]
use ffmpeg_sys_next::{
    av_channel_layout_copy, av_frame_side_data_clone, AV_CODEC_FLAG_COPY_OPAQUE,
    AV_CODEC_FLAG_FRAME_DURATION, AV_FRAME_FLAG_INTERLACED, AV_FRAME_FLAG_TOP_FIELD_FIRST,
    AV_FRAME_SIDE_DATA_FLAG_UNIQUE,
};
use log::{debug, error, info, trace, warn};
use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString};
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[cfg(docsrs)]
pub(crate) fn enc_init(
    mux_idx: usize,
    mut enc_stream: EncoderStream,
    ready_sender: Option<Sender<i32>>,
    start_time_us: Option<i64>,
    recording_time_us: Option<i64>,
    bits_per_raw_sample: Option<i32>,
    max_video_frames: Option<i64>,
    max_audio_frames: Option<i64>,
    max_subtitle_frames: Option<i64>,
    video_codec_opts: &Option<HashMap<CString, CString>>,
    audio_codec_opts: &Option<HashMap<CString, CString>>,
    subtitle_codec_opts: &Option<HashMap<CString, CString>>,
    oformat_flags: i32,
    frame_pool: ObjPool<Frame>,
    packet_pool: ObjPool<Packet>,
    scheduler_status: Arc<AtomicUsize>,
    pause_epoch: Arc<AtomicUsize>,
    thread_sync: ThreadSynchronizer,
    enc_handle_sender: Sender<std::thread::JoinHandle<()>>,
    scheduler_result: Arc<Mutex<Option<crate::error::Result<()>>>>,
    _input_controller: Arc<InputController>,
) -> crate::error::Result<()> {
    Ok(())
}

#[cfg(not(docsrs))]
pub(crate) fn enc_init(
    mux_idx: usize,
    mut enc_stream: EncoderStream,
    ready_sender: Option<Sender<i32>>,
    start_time_us: Option<i64>,
    recording_time_us: Option<i64>,
    bits_per_raw_sample: Option<i32>,
    max_video_frames: Option<i64>,
    max_audio_frames: Option<i64>,
    max_subtitle_frames: Option<i64>,
    video_codec_opts: &Option<HashMap<CString, CString>>,
    audio_codec_opts: &Option<HashMap<CString, CString>>,
    subtitle_codec_opts: &Option<HashMap<CString, CString>>,
    oformat_flags: i32,
    frame_pool: ObjPool<Frame>,
    packet_pool: ObjPool<Packet>,
    scheduler_status: Arc<AtomicUsize>,
    pause_epoch: Arc<AtomicUsize>,
    thread_sync: ThreadSynchronizer,
    enc_handle_sender: Sender<std::thread::JoinHandle<()>>,
    scheduler_result: Arc<Mutex<Option<crate::error::Result<()>>>>,
    input_controller: Arc<InputController>,
) -> crate::error::Result<()> {
    let enc_ctx = unsafe { avcodec_alloc_context3(enc_stream.encoder) };
    if enc_ctx.is_null() {
        return Err(OpenEncoder(
            OpenEncoderOperationError::ContextAllocationError(OpenEncoderError::OutOfMemory),
        ));
    }

    if let Some(qscale) = enc_stream.qscale {
        if qscale > 0 {
            unsafe {
                (*enc_ctx).flags |= ffmpeg_sys_next::AV_CODEC_FLAG_QSCALE as i32;
                (*enc_ctx).global_quality = ffmpeg_sys_next::FF_QP2LAMBDA * qscale;
            }
        }
    }

    if oformat_flags & ffmpeg_sys_next::AVFMT_GLOBALHEADER != 0 {
        unsafe {
            (*enc_ctx).flags |= ffmpeg_sys_next::AV_CODEC_FLAG_GLOBAL_HEADER as i32;
        }
    }
    let enc_ctx_box = CodecContext::new(enc_ctx);

    let max_frames = get_max_frames(
        enc_stream.codec_type,
        max_video_frames,
        max_audio_frames,
        max_subtitle_frames,
    );

    set_encoder_opts(
        &enc_stream,
        video_codec_opts,
        audio_codec_opts,
        subtitle_codec_opts,
        &enc_ctx_box,
    )?;

    // Apply `-tag` after AVOptions so the typed setter wins over a `tag=`
    // codec option. Must land on enc_ctx before avcodec_open2: afterwards
    // avcodec_parameters_from_context copies the encoder default (hev1 vs
    // hvc1) onto codecpar.
    if enc_stream.codec_tag != 0 {
        unsafe {
            (*enc_ctx_box.as_mut_ptr()).codec_tag = enc_stream.codec_tag;
        }
    }

    let receiver = enc_stream.take_src();
    let pkt_sender = enc_stream.take_dst();
    let pre_pkt_sender = enc_stream.take_dst_pre();
    let mux_start_gate = enc_stream.take_mux_start_gate();

    // Forced-keyframe plan rides inside EncoderStream (video only, Off = feature off).
    // Move it out before the encoder thread starts, mirroring take_src() above.
    let forced_kf_plan = std::mem::take(&mut enc_stream.forced_kf);

    // -shortest frame-level sync-queue handle: `Some` only for an encoded-A/V
    // member of a mux built with `sq_enc`. Moved into the encoder thread; drives
    // the Architecture-B producer-then-drainer loop below. `None` keeps today's
    // verbatim encode path byte-for-byte.
    let enc_sync = enc_stream.take_sync_queue();

    let stream_box = enc_stream.stream.clone();
    let stream_index = enc_stream.stream_index;

    let encoder_name = unsafe {
        CStr::from_ptr((*enc_stream.encoder).name)
            .to_str()
            .unwrap_or("unknown")
    };

    // Slot claimed before spawn; the guard releases it on any exit path.
    thread_sync.thread_start();
    let thread_done_guard = ThreadDoneGuard::adopt(
        thread_sync.clone(),
        scheduler_status.clone(),
        scheduler_result.clone(),
    );

    let result = std::thread::Builder::new().name(format!("encoder{stream_index}:{mux_idx}:{encoder_name}")).spawn(move || unsafe {
        let _thread_done = thread_done_guard.activate();
        let enc_ctx_box = enc_ctx_box;
        let stream_box = stream_box;
        // rebind the frame-owning channel CAPTURES as body locals declared
        // AFTER the guard so they drop BEFORE it (the same drop-order invariant the
        // other workers hold). The muxer's teardown join already backstops a late
        // encoder teardown, but this keeps the local `counter==0 => this worker is
        // fully torn down` invariant true here too: an undrained `FrameBox` in
        // `receiver` (a `crossbeam_channel::bounded` endpoint) is released before the
        // slot, not after.
        let receiver = receiver;
        let enc_sync = enc_sync;

        let mut opened = false;
        let mut finished = false;
        let mut frames_sent = 0;
        let mut samples_sent = 0;

        // audio
        let mut frame_samples = 0;
        let mut align_mask = 0;
        let mut samples_queued = 0;
        let mut audio_frame_queue: VecDeque<FrameBox> = VecDeque::new();
        let mut is_finished = false;

        // Per-encoder forced-keyframe cursor (fftools KeyframeForceCtx list
        // subset, plus typed periodic mode).
        let mut forced_kf = ForcedKeyframes::from_plan(forced_kf_plan);

        // ===== Architecture B (sq_enc / -shortest): producer-then-drainer =====
        // Runs only for an encoded-A/V member of an sq_enc mux. The encoder both
        // produces (receive -> queue) and drains (pop its own now-releasable frames
        // and encode them). It never exits at producer-EOF while it still holds
        // frames a slower peer will later release: it enters a drain phase and waits
        // on the queue Condvar. The sync-queue lock is held ONLY for in-memory
        // VecDeque/timestamp ops, never across frame_encode (which may park on the
        // pre-mux queue), so it lies on no wait-for cycle. `enc_sync == None` skips
        // this entirely and runs the verbatim loop below, byte-for-byte.
        if let Some(h) = enc_sync.as_ref() {
            let (sq_lock, sq_cv, sq_waiters) = (&h.queue.0, &h.queue.1, &h.queue.2);
            let sq_idx = h.sq_idx;
            let sq_finished: &[AtomicBool] = &h.sq_finished;
            // This stream's own balancer flag, published at producer-EOF below.
            let source_finished = h.source_finished.as_ref();
            const DRAIN_TICK: Duration = Duration::from_millis(100);
            let mut last_tb = AVRational { num: 1, den: 1 };
            let mut producer_eof = false;
            // recording_time hit or natural encoder EOF while the job is
            // HEALTHY: stop feeding, but the sync queue must still be told
            // this stream is finished (H1) — unlike `stop`, which is only
            // for hard errors / shutdown, where is_stopping unblocks peers.
            let mut enc_done = false;
            // hard error or shutdown -> skip the queue EOF and the drain
            // wait entirely, proceed straight to the shared flush.
            let mut stop = false;
            // Hoisted scratch reused across the producer loop and both drain
            // loops below. Every use `drain(..)`s it, so it re-enters empty
            // (capacity retained); avoids the per-frame Vec alloc/free that
            // mux_task.rs already hoists as `released`/`nf`.
            let mut local: Vec<FrameBox> = Vec::new();

            // ---- producer + live drain ----
            while !stop {
                // (0) cascade-finish: a shorter peer truncated this stream — but
                // only once this encoder has opened. Opening publishes the ready
                // signal the muxer waits on, so breaking before enc_open would
                // strand the muxer on a stream that never becomes ready (a
                // 0-frame cap finished at sync-queue setup, or a heartbeat-then-
                // cascade, can set sq_finished before the first frame arrives).
                if should_cascade_break(opened, sq_finished[sq_idx].load(Ordering::Acquire)) {
                    break; // -> drain phase (the peer already signalled the finish)
                }
                let sync_frame = receive_frame(&mut opened, &receiver, &frame_pool, enc_ctx_box.as_mut_ptr(), stream_box.inner,
                                                   &ready_sender, &bits_per_raw_sample, &mut frame_samples, &mut align_mask, &mut samples_queued, &mut audio_frame_queue,
                                                   &mut samples_sent, &mut frames_sent, &mut is_finished,
                                                   &scheduler_status, &scheduler_result);
                let frame_box_opt = match sync_frame {
                    SyncFrame::FrameBox(fb) => {
                        // A null frame is the upstream EOF marker (the filtergraph
                        // sends it explicitly; the audio path also re-emits it out
                        // of `process_audio_queue`), NOT a real frame — it must not
                        // enter the sync queue (`sq_frame_end_tb` would deref a null
                        // AVFrame). Release it and treat it exactly like `Break`:
                        // producer-EOF -> drain phase, then the encoder is flushed
                        // (send NULL) by the shared flush below since `finished`
                        // stays false.
                        if frame_is_null(&fb.frame) {
                            frame_pool.release(fb.frame);
                            producer_eof = true;
                            break;
                        }
                        Some(fb)
                    }
                    // timeout/dummy: no new frame, but a peer may have advanced the
                    // head -> still drain our own now-releasable frames.
                    SyncFrame::Continue => None,
                    SyncFrame::Break => { producer_eof = true; break; }
                };

                {
                    let mut q = sq_lock.lock().unwrap();
                    if let Some(fb) = frame_box_opt {
                        let (end_ts, tb, nb_samples) = sq_frame_end_tb(&fb);
                        last_tb = tb;
                        q.send(sq_idx, Some(fb), end_ts, tb, nb_samples);
                    }
                    q.drain_releasable_into(sq_idx, &mut local);
                    if local.is_empty() {
                        // nothing released -> the true EAGAIN point: heartbeat may
                        // fake-advance a stalled laggard, then retry (FFmpeg sq_receive).
                        q.heartbeat();
                        q.drain_releasable_into(sq_idx, &mut local);
                    }
                    sq_propagate_and_notify(&mut q, sq_finished, sq_cv, sq_waiters);
                }
                for fb in local.drain(..) {
                    if enc_done || stop {
                        // Terminal already hit mid-batch: a flushed encoder
                        // must not be fed again (send_frame -> AVERROR_EOF ->
                        // spurious SendFrameError), and past-limit frames are
                        // discardable by FIFO/pts order. Recycle, don't feed.
                        frame_pool.release(fb.frame);
                        continue;
                    }
                    match sq_encode_drained(enc_ctx_box.as_mut_ptr(), fb, start_time_us, recording_time_us,
                                            &pkt_sender, &pre_pkt_sender, &mux_start_gate, stream_box.inner,
                                            &packet_pool, &mut forced_kf, &frame_pool,
                                            &scheduler_status, &pause_epoch, &scheduler_result, &mut finished) {
                        SqEncodeOutcome::Continue => {}
                        SqEncodeOutcome::Finished => enc_done = true,
                        SqEncodeOutcome::Aborted => stop = true,
                    }
                }
                if enc_done {
                    break; // healthy finish: the drain phase still runs below
                }
            }

            // H2: this encoder will never receive again — producer-EOF,
            // cascade-cut, limit, encoder EOF, or error alike. Hand the input
            // channel back BEFORE any drain wait: a SHARED filtergraph parked
            // in send() on this stream's full bounded channel wakes with
            // SendError, marks this output EOF, and keeps producing for the
            // live peers this drain is waiting on; an output-side frame
            // pipeline likewise retires the sender. Holding it wedges the
            // trio: graph->this send, this->peer head-advance, peer->graph
            // starvation. fftools closes the encoder's input thread-queue
            // when the enc task returns (ffmpeg_sched.c task_cleanup); this
            // is the same edge, taken before the drain instead of after it.
            drop(receiver);

            // ---- drain phase: my producer is done — I hit producer-EOF or a
            // shorter peer cascade-cut me — but I may still hold frames a slower
            // peer will release. Do not exit until my FIFO is drained. ----
            if !stop {
                // Publish this stream's balancer flag and re-balance BEFORE
                // draining. A stream that has stopped producing MUST leave the
                // input balancer at once — whether it hit producer-EOF or was
                // cascade-cut by a shorter peer (`sq_finished`) — or its now-stale
                // `last_dts` keeps choking a peer this drain waits on, deadlocking
                // a job with 2+ encoded streams. FFmpeg reaches the same publish
                // for both cases: it forwards the sync-queue EOF up the pipeline
                // into `send_to_enc_sq(!frame)` (ffmpeg_sched.c:1916-1933, plus the
                // decoder/filter EOF forwards at :2423-2435 / :2694-2698). The mux
                // also publishes on its side, but only after this drain completes —
                // too late to break the choke.
                if let Some(sf) = source_finished {
                    sf.store(true, Ordering::Release);
                    input_controller.update_locked(&scheduler_status);
                }

                // H1: an encoder-side finish (recording_time / natural EOF)
                // must ALSO finish this SqStream — the engine only learns of
                // finishes through send(None) or a peer's cascade; a frozen
                // unfinished head gates every sibling's packets forever and
                // the heartbeat cannot rescue a stuck window smaller than
                // buf_size_us (or a tail==head single-frame FIFO).
                if (producer_eof || enc_done) && !sq_finished[sq_idx].load(Ordering::Acquire) {
                    {
                        let mut q = sq_lock.lock().unwrap();
                        q.send(sq_idx, None, None, last_tb, 0); // finish + cascade
                        if !enc_done {
                            // A closed encoder must not be fed its own
                            // leftovers; they are all at-or-past the boundary.
                            q.drain_releasable_into(sq_idx, &mut local);
                        }
                        sq_propagate_and_notify(&mut q, sq_finished, sq_cv, sq_waiters);
                    }
                    for fb in local.drain(..) {
                        if stop {
                            frame_pool.release(fb.frame);
                            continue;
                        }
                        match sq_encode_drained(enc_ctx_box.as_mut_ptr(), fb, start_time_us, recording_time_us,
                                                &pkt_sender, &pre_pkt_sender, &mux_start_gate, stream_box.inner,
                                                &packet_pool, &mut forced_kf, &frame_pool,
                                                &scheduler_status, &pause_epoch, &scheduler_result, &mut finished) {
                            SqEncodeOutcome::Continue => {}
                            SqEncodeOutcome::Finished => enc_done = true,
                            SqEncodeOutcome::Aborted => stop = true,
                        }
                    }
                }
                // A closed encoder skips the wait too: its remaining FIFO
                // frames would each re-return LimitReached (send order ==
                // presentation order) or be rejected by a flushed encoder;
                // abandoning them is the engine's documented over-bound
                // doctrine. Peers only need the queue STATE (finished flag +
                // heads), never this thread — each runs its own heartbeat.
                while !stop && !enc_done {
                    let done;
                    {
                        let mut q = sq_lock.lock().unwrap();
                        q.heartbeat();
                        q.drain_releasable_into(sq_idx, &mut local);
                        sq_propagate_and_notify(&mut q, sq_finished, sq_cv, sq_waiters);
                        done = q.is_stream_drained(sq_idx)
                            || is_stopping(scheduler_status.load(Ordering::Acquire));
                        if !done && local.is_empty() {
                            // wait for a peer's head advance; wait_timeout atomically
                            // releases the lock while blocked (deadlock-proof Lemma 1).
                            // Register under the lock so every peer's
                            // sq_propagate_and_notify from here on sees the waiter;
                            // deregister under the reacquired guard.
                            sq_waiters.fetch_add(1, Ordering::Relaxed);
                            let (q, _) = sq_cv.wait_timeout(q, DRAIN_TICK).unwrap();
                            sq_waiters.fetch_sub(1, Ordering::Relaxed);
                            drop(q);
                            continue;
                        }
                    }
                    for fb in local.drain(..) {
                        if enc_done || stop {
                            frame_pool.release(fb.frame);
                            continue;
                        }
                        match sq_encode_drained(enc_ctx_box.as_mut_ptr(), fb, start_time_us, recording_time_us,
                                                &pkt_sender, &pre_pkt_sender, &mux_start_gate, stream_box.inner,
                                                &packet_pool, &mut forced_kf, &frame_pool,
                                                &scheduler_status, &pause_epoch, &scheduler_result, &mut finished) {
                            SqEncodeOutcome::Continue => {}
                            SqEncodeOutcome::Finished => enc_done = true,
                            SqEncodeOutcome::Aborted => stop = true,
                        }
                    }
                    if done { break; }
                }
            }
        } else {
        // Non-`-shortest` path, byte-for-byte the pre-sync-queue loop; the
        // `enc_sync.is_none()` condition is loop-invariant here, the arm just
        // makes the receiver ownership split explicit for the borrow checker
        // (the sq arm above drops it before its drain wait).
        while enc_sync.is_none() {
            let sync_frame = receive_frame(&mut opened, &receiver, &frame_pool, enc_ctx_box.as_mut_ptr(), stream_box.inner,
                                               &ready_sender, &bits_per_raw_sample, &mut frame_samples, &mut align_mask, &mut samples_queued, &mut audio_frame_queue,
                                               &mut samples_sent, &mut frames_sent, &mut is_finished,
                                               &scheduler_status, &scheduler_result);

            let mut receive_frame_box = match sync_frame {
                SyncFrame::FrameBox(frame_box) => frame_box,
                SyncFrame::Continue => continue,
                SyncFrame::Break => break
            };

            let result = frame_encode(
                enc_ctx_box.as_mut_ptr(),
                receive_frame_box.frame.as_mut_ptr(),
                start_time_us,
                recording_time_us,
                &pkt_sender,
                &pre_pkt_sender,
                &mux_start_gate,
                &scheduler_status,
                &pause_epoch,
                stream_box.inner,
                &packet_pool,
                &mut forced_kf,
            );
            frame_pool.release(receive_frame_box.frame);
            let status = match result {
                Err(e) => {
                    if is_stopping(scheduler_status.load(Ordering::Acquire))
                        && matches!(e, Encoding(EncodingOperationError::MuxerFinished))
                    {
                        // stop()/abort(): the muxer legitimately exited first; a
                        // user-requested shutdown must not be recorded as a failure.
                        debug!("Encoder stopping: muxer already finished");
                    } else {
                        error!("Error encoding a frame: {}", e);
                        set_scheduler_error(&scheduler_status, &scheduler_result, e);
                    }
                    break;
                }
                Ok(status) => status,
            };

            match status {
                EncodeStatus::Eof => {
                    trace!("Encoder returned EOF, finishing");
                    finished = true;
                    break;
                }
                EncodeStatus::LimitReached => {
                    // recording_time hit: stop feeding the encoder, but frames
                    // already sent may still sit in its reorder buffer — leave
                    // `finished` false so the flush below drains them.
                    debug!("sq: {stream_index} recording_time reached");
                    break;
                }
                EncodeStatus::Continue => {}
            }

            if let Some(max_frames) = max_frames.as_ref() {
                if frames_sent >= *max_frames {
                    // Same as LimitReached: the last frames sent are still
                    // buffered inside the encoder; do not skip the flush.
                    debug!("sq: {stream_index} frames_max {max_frames} reached");
                    break;
                }
            }
        }
        }

        // Encoder flush logic - handles three different exit scenarios:
        //
        // SCENARIO 1: finished=true (normal completion)
        //   - Encoder received NULL frame from upstream (frame_encode() processed it)
        //   - encode_frame() already called avcodec_send_frame(NULL)
        //   - All buffered packets (B-frames, etc.) have been drained via receive_packet() loop
        //   - Encoder is completely flushed, no additional flush needed
        //
        // SCENARIO 2: finished=false, limit reached (max_frames / recording_time)
        //   - Every accepted frame is within the limit, but the last ones may
        //     still sit in the encoder's reorder buffer (B-frame lookahead)
        //   - Flush, or the tail of the output is silently dropped; drained
        //     packets only cover frames sent before the limit, so the limit
        //     still holds (fftools flushes after its encode loop the same way)
        //
        // SCENARIO 3: finished=false (early exit: abort or disconnect)
        //   - Encoder did NOT receive NULL frame (thread exited early via abort() or Disconnected)
        //   - Encoder buffer may still contain unencoded frames (B-frames waiting for future frames)
        //   - If NOT abort: actively flush encoder to drain buffered frames
        //   - If abort: skip flush (user doesn't care about incomplete output)
        //
        // Subtitle encoders buffer nothing (avcodec_encode_subtitle is
        // stateless) and do not implement the send_frame API: flushing one
        // would only produce a spurious EINVAL — fftools' frame_encode notes
        // "no flushing for subtitles".
        if !finished && opened && (*enc_ctx_box.as_mut_ptr()).codec_type != AVMEDIA_TYPE_SUBTITLE {
            let status = scheduler_status.load(Ordering::Acquire);

            if status != STATUS_ABORT {
                // Actively flush encoder: send NULL frame and drain all buffered packets
                let enc_ctx = enc_ctx_box.as_mut_ptr();

                // Send NULL frame to signal EOF
                let ret = avcodec_send_frame(enc_ctx, null_mut());
                if ret < 0 && ret != AVERROR_EOF {
                    error!("Error flushing encoder: {}", av_err2str(ret));
                } else {
                    // Drain all buffered packets (B-frames, delayed frames, etc.)
                    // Note: These are real packets with data, NOT empty marker packets
                    loop {
                        let packet_result = packet_pool.get();
                        if packet_result.is_err() {
                            error!("Failed to allocate packet for flushing");
                            break;
                        }
                        let mut packet = packet_result.unwrap();
                        let pkt = packet.as_mut_ptr();

                        let ret = avcodec_receive_packet(enc_ctx, pkt);
                        if ret == AVERROR_EOF {
                            trace!("Encoder flushing completed");
                            packet_pool.release(packet);
                            break;
                        }
                        if ret == AVERROR(EAGAIN) {
                            packet_pool.release(packet);
                            break;
                        }
                        if ret < 0 {
                            error!("Error receiving flushed packet: {}", av_err2str(ret));
                            packet_pool.release(packet);
                            break;
                        }

                        (*pkt).time_base = (*enc_ctx).time_base;
                        (*pkt).flags |= AV_PKT_FLAG_TRUSTED;

                        // Send flushed packet to mux (real data packet, not empty marker)
                        match send_to_mux(PacketBox {
                            packet,
                            packet_data: PacketData {
                                dts_est: 0,
                                codec_type: (*enc_ctx).codec_type,
                                // The spawn-time stream index, NOT a deref of the
                                // AVStream pointer: by the time this tail runs, a
                                // failed mux init may already have freed the
                                // output context (and with it every AVStream).
                                // Muxer::new_stream allocates indices in lockstep
                                // with avformat_new_stream, so they are equal.
                                output_stream_index: stream_index as i32,
                                is_copy: false,
                            },
                        }, &pkt_sender, &pre_pkt_sender, &mux_start_gate, &scheduler_status, &pause_epoch) {
                            Ok(()) => {}
                            // Mux receiver gone: the muxer finished. Graceful.
                            Err(SendToMuxError::Disconnected(_)) => {
                                debug!("send flushed packet failed, mux already finished");
                                break;
                            }
                            // Pre-mux queue full past the deadline: a hard failure
                            // on real flushed data, never a silent truncation.
                            Err(SendToMuxError::QueueFull(_)) => {
                                error!("flushed packet not delivered: too many packets buffered for output stream");
                                set_scheduler_error(
                                    &scheduler_status,
                                    &scheduler_result,
                                    Encoding(EncodingOperationError::MuxQueueFull),
                                );
                                break;
                            }
                        }
                    }
                }
            } else {
                debug!("Encoder detected abort, skipping flush for stream {}", stream_index);
            }
        }

        // Send empty packet marker to signal stream end to muxer
        //
        // IMPORTANT: This empty packet is REQUIRED in ALL scenarios:
        // - SCENARIO 1 (finished=true): After normal encoding completion
        // - SCENARIO 2 (finished=false, no abort): After flushing buffered frames
        //
        // Why needed after flush? Because flushed packets contain REAL DATA (B-frames, etc.),
        // not empty markers. Muxer uses `packet.is_empty()` to detect stream completion,
        // so we must send an explicit empty packet to signal "no more data from this encoder".
        {
            let enc_ctx = enc_ctx_box.as_mut_ptr();

            let mut packet = Packet::empty();
            (*packet.as_mut_ptr()).stream_index = stream_index as i32;
            match send_to_mux(PacketBox {
                packet,
                packet_data: PacketData {
                    dts_est: 0,
                    codec_type: (*enc_ctx).codec_type,
                    // Spawn-time index, not (*stream).index — see the flush
                    // block above.
                    output_stream_index: stream_index as i32,
                    is_copy: false,
                },
            }, &pkt_sender, &pre_pkt_sender, &mux_start_gate, &scheduler_status, &pause_epoch) {
                Ok(()) => {}
                Err(SendToMuxError::Disconnected(_)) => {
                    if is_stopping(scheduler_status.load(Ordering::Acquire)) {
                        // Normal shutdown ordering: muxer exits before the encoder's
                        // end-of-stream marker; not an error and not a task failure.
                        debug!("end packet not delivered, muxer already finished");
                    } else {
                        error!("Error sending end packet: muxer already finished");
                        set_scheduler_error(
                            &scheduler_status,
                            &scheduler_result,
                            Encoding(EncodingOperationError::MuxerFinished),
                        );
                    }
                }
                // Pre-mux queue full past the deadline: a hard failure, never a
                // silent truncation (fftools "Too many packets buffered").
                Err(SendToMuxError::QueueFull(_)) => {
                    error!("Error sending end packet: too many packets buffered for output stream");
                    set_scheduler_error(
                        &scheduler_status,
                        &scheduler_result,
                        Encoding(EncodingOperationError::MuxQueueFull),
                    );
                }
            }
        }

        debug!("Encoder finished.");
    });
    match result {
        Err(e) => {
            error!("Encoder thread exited with error: {e}");
            return Err(OpenEncoderOperationError::ThreadExited.into());
        }
        Ok(handle) => {
            // Hand the join handle to this stream's muxer: the muxer joins
            // its encoders before freeing the output AVFormatContext, so an
            // encoder can never outlive the streams it references.
            let _ = enc_handle_sender.send(handle);
        }
    }

    Ok(())
}

/// Outcome of pushing one frame through the encoder.
enum EncodeStatus {
    /// Frame consumed; more may follow.
    Continue,
    /// recording_time boundary hit before this frame: stop encoding. Frames
    /// already sent may still sit in the encoder and must be flushed.
    LimitReached,
    /// EOF fully processed: the encoder has been drained, nothing to flush.
    Eof,
}

enum SyncFrame {
    FrameBox(FrameBox),
    Continue,
    Break,
}

fn receive_from(
    receiver: &Receiver<FrameBox>,
    scheduler_status: &Arc<AtomicUsize>,
) -> Result<FrameBox, SyncFrame> {
    match receiver.recv_timeout(Duration::from_millis(100)) {
        Ok(frame_box) => {
            if is_stopping(wait_until_not_paused(scheduler_status)) {
                info!("Encoder receiver end command, finishing.");
                return Err(SyncFrame::Break);
            }
            Ok(frame_box)
        }
        Err(RecvTimeoutError::Disconnected) => {
            debug!("Source[decoder/filtergraph/pipeline] thread exit.");
            Err(SyncFrame::Break)
        }
        Err(_) => {
            // Timeout: also honor a terminal status. An encoder whose source
            // never disconnects (a mid-start() failure leaves un-spawned
            // upstream workers holding the frame senders inside the context)
            // must still exit so the failure path can join it.
            if is_stopping(wait_until_not_paused(scheduler_status)) {
                info!("Encoder receiver end command, finishing.");
                return Err(SyncFrame::Break);
            }
            Err(SyncFrame::Continue)
        }
    }
}

fn process_audio_queue(
    frame_samples: i32,
    samples_queued: &mut i32,
    audio_frame_queue: &mut VecDeque<FrameBox>,
    frame_pool: &ObjPool<Frame>,
    align_mask: usize,
    samples_sent: &mut i64,
    frames_sent: &mut i64,
    is_finished: &mut bool,
    scheduler_status: &Arc<AtomicUsize>,
    scheduler_result: &Arc<Mutex<Option<crate::error::Result<()>>>>,
) -> Result<Option<FrameBox>, ()> {
    if let Some(peek) = audio_frame_queue.front() {
        if frame_samples <= *samples_queued || *is_finished {
            let nb_samples = if *is_finished {
                std::cmp::min(frame_samples, *samples_queued)
            } else {
                frame_samples
            };
            *samples_sent += nb_samples as i64;
            *frames_sent = *samples_sent / frame_samples as i64;

            return if *is_finished && frame_is_null(&peek.frame) {
                Ok(audio_frame_queue.pop_front())
            } else {
                unsafe {
                    if nb_samples != (*peek.frame.as_ptr()).nb_samples
                        || !frame_is_aligned(align_mask, peek.frame.as_ptr())
                    {
                        match receive_samples(
                            samples_queued,
                            audio_frame_queue,
                            nb_samples,
                            frame_pool,
                            align_mask,
                        ) {
                            Err(ret) => {
                                error!("Error receive audio frame: {}", av_err2str(ret));
                                set_scheduler_error(
                                    scheduler_status,
                                    scheduler_result,
                                    Encoding(EncodingOperationError::ReceiveAudioError(
                                        crate::error::EncodingError::from(ret),
                                    )),
                                );
                                Err(())
                            }
                            Ok(frame) => Ok(Some(frame)),
                        }
                    } else {
                        *samples_queued -= (*peek.frame.as_ptr()).nb_samples;
                        Ok(audio_frame_queue.pop_front())
                    }
                }
            };
        }
    }
    Ok(None)
}

/// Whether the encoder loop should honor a sync-queue cascade-finish now. A
/// cascade-finish is ignored until the encoder has `opened`, because opening is
/// what publishes the ready signal the muxer waits on. Breaking out of the loop
/// before `enc_open` runs — e.g. a 0-frame cap that finished the stream at
/// sync-queue setup, or a heartbeat-then-cascade on a still-zero-frame stream,
/// set `sq_finished` before this encoder ever received a frame — would strand
/// the muxer waiting forever on a ready signal that is never sent.
#[cfg(not(docsrs))]
fn should_cascade_break(opened: bool, sq_finished: bool) -> bool {
    opened && sq_finished
}

fn receive_frame(
    opened: &mut bool,
    receiver: &Receiver<FrameBox>,
    frame_pool: &ObjPool<Frame>,
    enc_ctx: *mut AVCodecContext,
    stream: *mut AVStream,
    ready_sender: &Option<Sender<i32>>,
    bits_per_raw_sample: &Option<i32>,
    frame_samples: &mut i32,
    align_mask: &mut usize,
    samples_queued: &mut i32,
    audio_frame_queue: &mut VecDeque<FrameBox>,
    samples_sent: &mut i64,
    frames_sent: &mut i64,
    is_finished: &mut bool,
    scheduler_status: &Arc<AtomicUsize>,
    scheduler_result: &Arc<Mutex<Option<crate::error::Result<()>>>>,
) -> SyncFrame {
    let mut frame_box = if !*opened {
        let mut frame_box = match receive_from(receiver, scheduler_status) {
            Ok(frame) => frame,
            Err(SyncFrame::Break) => {
                // The source disconnected before delivering the first frame:
                // like the EOF-marker (null frame) case below, the encoder never
                // opened, so this output stream never becomes ready and the muxer
                // aborts on the ready-channel disconnect WITHOUT an error —
                // reporting a false success. Record the failure so wait() surfaces
                // it, unless we are shutting down (a clean stop is not a failure).
                if !is_stopping(scheduler_status.load(Ordering::Acquire)) {
                    let output_stream_index = unsafe { (*stream).index };
                    error!("Source disconnected before any frame for output stream {output_stream_index}; encoder never opened");
                    set_scheduler_error(
                        scheduler_status,
                        scheduler_result,
                        OpenEncoder(OpenEncoderOperationError::NoFramesReceived),
                    );
                }
                return SyncFrame::Break;
            }
            Err(sync) => return sync,
        };

        if frame_is_null(&frame_box.frame) {
            frame_pool.release(frame_box.frame);
            // EOF before the first frame: nothing was decoded for this stream,
            // the encoder never opened and the muxer can never become ready.
            // Record a real error so wait() does not report a false success.
            let output_stream_index = unsafe { (*stream).index };
            error!("No frames were received for output stream {output_stream_index}; encoder never opened");
            set_scheduler_error(
                scheduler_status,
                scheduler_result,
                OpenEncoder(OpenEncoderOperationError::NoFramesReceived),
            );
            return SyncFrame::Break;
        }

        if let Err(e) = enc_open(
            enc_ctx,
            stream,
            &mut frame_box,
            ready_sender.clone(),
            *bits_per_raw_sample,
        ) {
            frame_pool.release(frame_box.frame);
            error!("Open encoder error: {e}");
            set_scheduler_error(scheduler_status, scheduler_result, e);
            return SyncFrame::Break;
        }
        *opened = true;
        unsafe {
            if (*enc_ctx).codec_type == AVMEDIA_TYPE_AUDIO {
                *frame_samples = (*enc_ctx).frame_size;
                *align_mask = av_cpu_max_align() - 1;
            }
        }

        // A props-only frame (no buffers AND no data planes) is a dummy
        // carrying only encoder init parameters: the filtergraph sends one
        // when a stream produced no frames at all (close_output), so the
        // encoder can open and the muxer become ready. Mirror fftools
        // ffmpeg_sched.c send_to_enc(): open with it, then discard it — there
        // is nothing to encode. A NON-refcounted real frame (buf[0] null but
        // data[] set — a user FrameFilter on an output pipeline may legally
        // emit one) is NOT a dummy: it falls through and is encoded like any
        // other frame. That is safe without normalization: avcodec_send_frame
        // never assumes buf[0] — it av_frame_refs the input into its own
        // buffer_frame, and av_frame_ref allocates owned buffers and copies
        // when the source is not refcounted (libavcodec/encode.c
        // encode_send_frame_internal; libavutil/frame.c av_frame_ref). The
        // audio queue's receive_samples clones the same way. The frame pointer
        // itself is non-null here — the frame_is_null early return above
        // already handled the null (EOF marker) case.
        if crate::util::ffmpeg_utils::frame_is_eof_marker(&frame_box.frame) {
            frame_pool.release(frame_box.frame);
            return SyncFrame::Continue;
        }

        frame_box
    } else {
        if *frame_samples > 0 && !audio_frame_queue.is_empty() {
            match process_audio_queue(
                *frame_samples,
                samples_queued,
                audio_frame_queue,
                frame_pool,
                *align_mask,
                samples_sent,
                frames_sent,
                is_finished,
                scheduler_status,
                scheduler_result,
            ) {
                Ok(Some(frame)) => return SyncFrame::FrameBox(frame),
                Err(_) => return SyncFrame::Break,
                _ => {}
            }
        }

        match receive_from(receiver, scheduler_status) {
            Ok(frame) => frame,
            Err(sync) => return sync,
        }
    };

    if *frame_samples > 0 {
        *is_finished = frame_is_null(&frame_box.frame);
        if !*is_finished {
            unsafe {
                (*frame_box.frame.as_mut_ptr()).duration = av_rescale_q(
                    (*frame_box.frame.as_ptr()).nb_samples as i64,
                    AVRational {
                        num: 1,
                        den: (*frame_box.frame.as_ptr()).sample_rate,
                    },
                    (*frame_box.frame.as_ptr()).time_base,
                );
                *samples_queued += (*frame_box.frame.as_ptr()).nb_samples;
            }
        }
        audio_frame_queue.push_back(frame_box);

        if *samples_queued < *frame_samples && !*is_finished {
            return SyncFrame::Continue;
        }
        match process_audio_queue(
            *frame_samples,
            samples_queued,
            audio_frame_queue,
            frame_pool,
            *align_mask,
            samples_sent,
            frames_sent,
            is_finished,
            scheduler_status,
            scheduler_result,
        ) {
            Ok(Some(frame)) => SyncFrame::FrameBox(frame),
            Ok(None) => SyncFrame::Continue,
            Err(_) => SyncFrame::Break,
        }
    } else {
        *frames_sent += 1;
        SyncFrame::FrameBox(frame_box)
    }
}

/// `-shortest` (sq_enc): `(end_ts, time_base, nb_samples)` for a frame entering the
/// sync queue. For audio, `end_ts` is derived from the sample count
/// (`pts + nb_samples/sample_rate`) rather than the frame's `duration` field, which
/// some sources/filters leave at 0 even with `nb_samples > 0` — FFmpeg `frame_end` /
/// `sq_send` do the same (sync_queue.c:118-128, 352-360). Video keeps
/// `pts + duration`. `None` when pts is unset. `nb_samples` is the audio sample
/// count (0 for video) for the engine's `frames_max` accounting.
unsafe fn sq_frame_end_tb(fb: &FrameBox) -> (Option<i64>, AVRational, i32) {
    let f = fb.frame.as_ptr();
    let pts = (*f).pts;
    let tb = (*f).time_base;
    let nb_samples = (*f).nb_samples;
    let end_ts = if pts == AV_NOPTS_VALUE {
        None
    } else if nb_samples > 0 && (*f).sample_rate > 0 {
        Some(
            pts + av_rescale_q(
                nb_samples as i64,
                AVRational {
                    num: 1,
                    den: (*f).sample_rate,
                },
                tb,
            ),
        )
    } else {
        Some(pts + (*f).duration)
    };
    (end_ts, tb, nb_samples)
}

/// `-shortest` (sq_enc): after a `send`/`heartbeat` under the sync-queue lock,
/// mark every stream the engine just cascade-finished in `sq_finished` (so a
/// truncated encoder observes it and enters its drain phase) and wake any
/// drain-phase peers whose head just advanced. In-memory ops only.
///
/// The wake is skipped when `drain_waiters` reads zero. No wakeup can be lost:
/// waiters register under this same lock before blocking, so a zero read proves
/// no thread is parked on `cv`; a waiter that registers later re-checks the
/// queue state under the lock before blocking, so it cannot depend on the
/// skipped wake — and the 100ms drain tick backstops regardless.
fn sq_propagate_and_notify(
    q: &mut SyncQueue<FrameBox>,
    sq_finished: &[AtomicBool],
    cv: &Condvar,
    drain_waiters: &AtomicUsize,
) {
    let mut newly = Vec::new();
    q.newly_finished(&mut newly);
    for j in newly {
        sq_finished[j].store(true, Ordering::Release);
    }
    // Relaxed suffices: every access to the counter happens inside an
    // `sq_lock` critical section, so the mutex orders them.
    if drain_waiters.load(Ordering::Relaxed) != 0 {
        cv.notify_all();
    }
}

/// `-shortest` (sq_enc): encode one frame drained from the queue. The sync-queue
/// lock is already released, so `frame_encode` may park on the pre-mux queue with
/// no lock held (Architecture B). Mirrors the verbatim loop's encode + status
/// handling; returns `true` when the encoder should stop feeding (natural EOF,
/// recording_time limit, or a real error) so the caller proceeds to the shared
/// flush, and sets `finished` on a natural EOF.
#[cfg(not(docsrs))]
unsafe fn sq_encode_drained(
    enc_ctx: *mut AVCodecContext,
    mut fb: FrameBox,
    start_time_us: Option<i64>,
    recording_time_us: Option<i64>,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    stream: *mut AVStream,
    packet_pool: &ObjPool<Packet>,
    forced_kf: &mut ForcedKeyframes,
    frame_pool: &ObjPool<Frame>,
    scheduler_status: &Arc<AtomicUsize>,
    pause_epoch: &Arc<AtomicUsize>,
    scheduler_result: &Arc<Mutex<Option<crate::error::Result<()>>>>,
    finished: &mut bool,
) -> SqEncodeOutcome {
    let result = frame_encode(
        enc_ctx,
        fb.frame.as_mut_ptr(),
        start_time_us,
        recording_time_us,
        pkt_sender,
        pre_pkt_sender,
        mux_start_gate,
        scheduler_status,
        pause_epoch,
        stream,
        packet_pool,
        forced_kf,
    );
    frame_pool.release(fb.frame);
    match result {
        Err(e) => {
            if is_stopping(scheduler_status.load(Ordering::Acquire))
                && matches!(e, Encoding(EncodingOperationError::MuxerFinished))
            {
                debug!("Encoder stopping: muxer already finished");
            } else {
                error!("Error encoding a frame: {}", e);
                set_scheduler_error(scheduler_status, scheduler_result, e);
            }
            SqEncodeOutcome::Aborted
        }
        Ok(EncodeStatus::Eof) => {
            trace!("Encoder returned EOF, finishing");
            *finished = true;
            SqEncodeOutcome::Finished
        }
        // recording_time hit: `finished` stays false so the shared flush
        // still drains the in-limit frames buffered inside the encoder.
        Ok(EncodeStatus::LimitReached) => SqEncodeOutcome::Finished,
        Ok(EncodeStatus::Continue) => SqEncodeOutcome::Continue,
    }
}

/// Outcome of feeding one sync-queue-released frame to the encoder
/// (`-shortest` sq_enc path only).
enum SqEncodeOutcome {
    /// Frame consumed; keep draining.
    Continue,
    /// This encoder accepts no more frames — recording_time boundary or
    /// natural encoder EOF — but the job is HEALTHY. The sync queue must
    /// still learn the stream is finished (fftools close_output_stream ->
    /// sq_send(..., NULL)), or a sibling's packets stay gated behind this
    /// stream's frozen head forever and the muxer never completes. Feeding
    /// further released frames is forbidden: a flushed encoder turns them
    /// into a spurious SendFrameError.
    Finished,
    /// Hard error (already recorded via set_scheduler_error) or graceful
    /// MuxerFinished-while-stopping: the scheduler status is terminal and
    /// every peer exits via its is_stopping poll — skip the queue EOF and
    /// go straight to the shared flush.
    Aborted,
}

fn set_encoder_opts(
    enc_stream: &EncoderStream,
    video_codec_opts: &Option<HashMap<CString, CString>>,
    audio_codec_opts: &Option<HashMap<CString, CString>>,
    subtitle_codec_opts: &Option<HashMap<CString, CString>>,
    enc_ctx_box: &CodecContext,
) -> crate::error::Result<()> {
    let no_type_opts = None;
    let type_opts = match enc_stream.codec_type {
        AVMEDIA_TYPE_VIDEO => video_codec_opts,
        AVMEDIA_TYPE_AUDIO => audio_codec_opts,
        AVMEDIA_TYPE_SUBTITLE => subtitle_codec_opts,
        _ => &no_type_opts,
    };

    // Per-map options (StreamMap::codec_opt) merge over the per-type table
    // KEY BY KEY — FFmpeg matches every option's stream specifier
    // independently, so `-b:v 4M -preset:v:0 slow` leaves stream v:0 with
    // BOTH the bitrate and the preset. Replacing the whole table would drop
    // the per-type keys. Every consumer below (the AVOption application AND
    // the automatic-threading detection) must read this merged view; a
    // per-map `threads` read only here but not there would be applied and
    // then overwritten by `thread_count = 0`.
    let merged;
    let effective_opts: &Option<HashMap<CString, CString>> = match &enc_stream.per_map_codec_opts {
        None => type_opts,
        Some(per_map_opts) => {
            let mut map = type_opts.clone().unwrap_or_default();
            for (key, value) in per_map_opts {
                map.insert(key.clone(), value.clone());
            }
            merged = Some(map);
            &merged
        }
    };

    let mut encoder_opts = DictGuard::new(hashmap_to_avdictionary(effective_opts));
    if !encoder_opts.as_ptr().is_null() {
        let ret = unsafe {
            av_opt_set_dict2(
                enc_ctx_box.as_mut_ptr() as *mut libc::c_void,
                encoder_opts.as_double_ptr(),
                AV_OPT_SEARCH_CHILDREN,
            )
        };
        if ret < 0 {
            error!("Error applying encoder options: {}", av_err2str(ret));
            return Err(OpenEncoder(
                OpenEncoderOperationError::ContextAllocationError(OpenEncoderError::from(ret)),
            ));
        }
        // Entries no encoder option matched are user typos (fftools
        // check_avoptions errors out; we surface them as warnings). The
        // guard frees the leftovers, which previously leaked.
        for key in encoder_opts.leftover_keys() {
            #[cfg(feature = "cli")]
            if enc_stream.strict_avoptions {
                return Err(crate::error::Error::UnconsumedCliOption {
                    site: format!("the encoder for stream {}", enc_stream.stream_index),
                    option: key,
                });
            }
            warn!(
                "Option '{key}' was not recognized by encoder for stream {}",
                enc_stream.stream_index
            );
        }
    }

    // Default software encoders to auto (multi-)threading, matching the ffmpeg
    // CLI: fftools/ffmpeg_mux_init.c sets thread_count = 0 ("auto") on the
    // encoder context when the user did not pass a `threads` option. Without
    // this, libavcodec's default of thread_count = 1 pins the encode stage —
    // usually the most expensive stage of a software transcode — to a single
    // core. Hardware encoders ignore thread_count, so no codec gating beyond
    // media type is needed; subtitles are excluded. A user-supplied `threads`
    // (applied above via the opts dict) is preserved by only defaulting when
    // absent — detected on the MERGED per-stream view, so a per-map
    // `threads` survives exactly like a per-type one.
    if enc_stream.codec_type == AVMEDIA_TYPE_VIDEO || enc_stream.codec_type == AVMEDIA_TYPE_AUDIO {
        let user_set_threads = effective_opts
            .as_ref()
            .is_some_and(|m| m.keys().any(|k| k.as_bytes() == b"threads"));
        if !user_set_threads {
            unsafe {
                (*enc_ctx_box.as_mut_ptr()).thread_count = 0;
            }
        }
    }

    Ok(())
}

fn get_max_frames(
    codec_type: AVMediaType,
    max_video_frames: Option<i64>,
    max_audio_frames: Option<i64>,
    max_subtitle_frames: Option<i64>,
) -> Option<i64> {
    if codec_type == AVMEDIA_TYPE_VIDEO {
        max_video_frames
    } else if codec_type == AVMEDIA_TYPE_AUDIO {
        max_audio_frames
    } else if codec_type == AVMEDIA_TYPE_SUBTITLE {
        max_subtitle_frames
    } else {
        None
    }
}

#[cfg(docsrs)]
unsafe fn receive_samples(
    samples_queued: &mut i32,
    audio_frame_queue: &mut VecDeque<FrameBox>,
    nb_samples: i32,
    frame_pool: &ObjPool<Frame>,
    align_mask: usize,
) -> Result<FrameBox, i32> {
    Err(ffmpeg_sys_next::AVERROR_BUG)
}

#[cfg(not(docsrs))]
unsafe fn receive_samples(
    samples_queued: &mut i32,
    audio_frame_queue: &mut VecDeque<FrameBox>,
    nb_samples: i32,
    frame_pool: &ObjPool<Frame>,
    align_mask: usize,
) -> Result<FrameBox, i32> {
    assert!(*samples_queued >= nb_samples);

    let Ok(mut dst) = frame_pool.get() else {
        return Err(AVERROR(ffmpeg_sys_next::ENOMEM));
    };

    let mut src_box = audio_frame_queue.front_mut().unwrap();
    let src = &mut src_box.frame;

    if (*src.as_ptr()).nb_samples > nb_samples && frame_is_aligned(align_mask, src.as_ptr()) {
        let ret = av_frame_ref(dst.as_mut_ptr(), src.as_ptr());
        if ret < 0 {
            frame_pool.release(dst);
            return Err(ret);
        }

        (*dst.as_mut_ptr()).nb_samples = nb_samples;
        offset_audio(src.as_mut_ptr(), nb_samples);
        *samples_queued -= nb_samples;

        (*dst.as_mut_ptr()).duration = av_rescale_q(
            nb_samples as i64,
            AVRational {
                num: 1,
                den: (*dst.as_ptr()).sample_rate,
            },
            (*dst.as_ptr()).time_base,
        );

        let frame_data = src_box.frame_data.clone();
        return Ok(FrameBox {
            frame: dst,
            frame_data,
        });
    }

    // otherwise allocate a new frame and copy the data
    let mut ret = av_channel_layout_copy(
        &mut (*dst.as_mut_ptr()).ch_layout,
        &(*src.as_ptr()).ch_layout,
    );
    if ret < 0 {
        frame_pool.release(dst);
        return Err(ret);
    }
    (*dst.as_mut_ptr()).format = (*src.as_ptr()).format;
    (*dst.as_mut_ptr()).nb_samples = nb_samples;

    ret = av_frame_get_buffer(dst.as_mut_ptr(), 0);
    if ret < 0 {
        frame_pool.release(dst);
        return Err(ret);
    }

    ret = av_frame_copy_props(dst.as_mut_ptr(), src.as_ptr());
    if ret < 0 {
        frame_pool.release(dst);
        return Err(ret);
    }

    let frame_data = src_box.frame_data.clone();

    (*dst.as_mut_ptr()).nb_samples = 0;
    while (*dst.as_ptr()).nb_samples < nb_samples {
        src_box = audio_frame_queue.front_mut().unwrap();
        let src = &mut src_box.frame;

        let to_copy = std::cmp::min(
            nb_samples - (*dst.as_ptr()).nb_samples,
            (*src.as_ptr()).nb_samples,
        );

        let dst_sample_fmt =
            crate::util::format_convert::sample_fmt_from_raw((*dst.as_ptr()).format)
                .ok_or(AVERROR(ffmpeg_sys_next::EINVAL))?;
        av_samples_copy(
            (*dst.as_ptr()).extended_data,
            (*src.as_ptr()).extended_data,
            (*dst.as_ptr()).nb_samples,
            0,
            to_copy,
            (*dst.as_ptr()).ch_layout.nb_channels,
            dst_sample_fmt,
        );

        if to_copy < (*src.as_ptr()).nb_samples {
            offset_audio(src.as_mut_ptr(), to_copy);
        } else if let Some(fb) = audio_frame_queue.pop_front() {
            // Recycle the fully-consumed source shell instead of dropping it
            // (Frame::drop -> av_frame_free); the next frame_pool.get() would
            // otherwise av_frame_alloc a fresh one, defeating the pool. Matches
            // fftools sync_queue.c receive_samples and the release discipline at
            // the other pool sites in this file.
            frame_pool.release(fb.frame);
        }

        *samples_queued -= to_copy;
        (*dst.as_mut_ptr()).nb_samples += to_copy;
    }

    (*dst.as_mut_ptr()).duration = av_rescale_q(
        nb_samples as i64,
        AVRational {
            num: 1,
            den: (*dst.as_ptr()).sample_rate,
        },
        (*dst.as_ptr()).time_base,
    );

    Ok(FrameBox {
        frame: dst,
        frame_data,
    })
}

#[cfg(docsrs)]
fn enc_open(
    enc_ctx: *mut AVCodecContext,
    stream: *mut AVStream,
    frame_box: &mut FrameBox,
    ready_sender: Option<Sender<i32>>,
    bits_per_raw_sample: Option<i32>,
) -> crate::error::Result<()> {
    Ok(())
}

#[cfg(not(docsrs))]
fn enc_open(
    enc_ctx: *mut AVCodecContext,
    stream: *mut AVStream,
    frame_box: &mut FrameBox,
    ready_sender: Option<Sender<i32>>,
    bits_per_raw_sample: Option<i32>,
) -> crate::error::Result<()> {
    unsafe {
        let enc = (*enc_ctx).codec;

        let frame = frame_box.frame.as_mut_ptr();
        if (*enc_ctx).codec_type == AVMEDIA_TYPE_VIDEO
            || (*enc_ctx).codec_type == AVMEDIA_TYPE_AUDIO
        {
            // FFmpeg 7.x: global side data still rides on the frames coming
            // out of the filtergraph, so scan them (fftools n7.1 enc_open).
            #[cfg(not(ffmpeg_8_0))]
            for i in 0..(*frame).nb_side_data {
                let desc = av_frame_side_data_desc((**(*frame).side_data.offset(i as isize)).type_);

                if ((*desc).props & AV_SIDE_DATA_PROP_GLOBAL as u32) == 0 {
                    continue;
                }

                let ret = av_frame_side_data_clone(
                    &mut (*enc_ctx).decoded_side_data,
                    &mut (*enc_ctx).nb_decoded_side_data,
                    *(*frame).side_data.offset(i as isize),
                    AV_FRAME_SIDE_DATA_FLAG_UNIQUE as u32,
                );
                if ret < 0 {
                    return Err(OpenEncoder(
                        OpenEncoderOperationError::FrameSideDataCloneError(
                            OpenEncoderError::from(ret),
                        ),
                    ));
                }
            }

            // FFmpeg 8+: the filtergraph negotiates global side data itself
            // and it arrives on the FrameData sidecar instead of the frames
            // (fftools enc_open after 7b18beb477).
            #[cfg(ffmpeg_8_0)]
            if let Some(sd_list) = frame_box.frame_data.side_data.as_ref() {
                for sd in sd_list.iter() {
                    let ret = av_frame_side_data_clone(
                        &mut (*enc_ctx).decoded_side_data,
                        &mut (*enc_ctx).nb_decoded_side_data,
                        sd,
                        AV_FRAME_SIDE_DATA_FLAG_UNIQUE as u32,
                    );
                    if ret < 0 {
                        return Err(OpenEncoder(
                            OpenEncoderOperationError::FrameSideDataCloneError(
                                OpenEncoderError::from(ret),
                            ),
                        ));
                    }
                }
            }

            (*enc_ctx).time_base = (*frame).time_base;
            if let Some(framerate) = frame_box.frame_data.framerate {
                (*enc_ctx).framerate = framerate;
                (*stream).avg_frame_rate = framerate;
            }
        }

        match (*enc_ctx).codec_type {
            AVMEDIA_TYPE_AUDIO => {
                // A malformed init frame must fail the task with a clear
                // error, not abort the process (the old assert! shadowed the
                // graceful branch below it).
                if (*frame).format == AV_SAMPLE_FMT_NONE as i32
                    || (*frame).sample_rate <= 0
                    || (*frame).ch_layout.nb_channels <= 0
                {
                    return Err(OpenOutputError::UnknownFrameFormat.into());
                }
                (*enc_ctx).sample_fmt =
                    crate::util::format_convert::sample_fmt_from_raw((*frame).format)
                        .ok_or(OpenOutputError::UnknownFrameFormat)?;
                (*enc_ctx).sample_rate = (*frame).sample_rate;
                let ret = av_channel_layout_copy(&mut (*enc_ctx).ch_layout, &(*frame).ch_layout);
                if ret < 0 {
                    return Err(OpenEncoder(
                        OpenEncoderOperationError::ChannelLayoutCopyError(
                            OpenEncoderError::from(ret),
                        ),
                    ));
                }

                if let Some(bits_per_raw_sample) = bits_per_raw_sample {
                    (*enc_ctx).bits_per_raw_sample = bits_per_raw_sample;
                } else {
                    (*enc_ctx).bits_per_raw_sample = std::cmp::min(
                        frame_box.frame_data.bits_per_raw_sample,
                        av_get_bytes_per_sample((*enc_ctx).sample_fmt) << 3,
                    );
                }
            }
            AVMEDIA_TYPE_VIDEO => {
                if (*frame).format == AV_PIX_FMT_NONE as i32
                    || (*frame).width <= 0
                    || (*frame).height <= 0
                {
                    return Err(OpenOutputError::UnknownFrameFormat.into());
                }

                (*enc_ctx).width = (*frame).width;
                (*enc_ctx).height = (*frame).height;
                (*enc_ctx).sample_aspect_ratio = (*frame).sample_aspect_ratio;
                (*stream).sample_aspect_ratio = (*frame).sample_aspect_ratio;

                (*enc_ctx).pix_fmt = crate::util::format_convert::pix_fmt_from_raw((*frame).format)
                    .ok_or(OpenOutputError::UnknownFrameFormat)?;

                if let Some(bits_per_raw_sample) = bits_per_raw_sample {
                    (*enc_ctx).bits_per_raw_sample = bits_per_raw_sample;
                } else {
                    // Checked descriptor lookup: a null descriptor (invalid /
                    // unknown pix_fmt) must not be dereferenced.
                    let depth = crate::util::format_convert::pix_fmt_desc_from_raw((*frame).format)
                        .ok_or(OpenOutputError::UnknownFrameFormat)?
                        .comp[0]
                        .depth;
                    (*enc_ctx).bits_per_raw_sample =
                        std::cmp::min(frame_box.frame_data.bits_per_raw_sample, depth);
                }

                (*enc_ctx).color_range = (*frame).color_range;
                (*enc_ctx).color_primaries = (*frame).color_primaries;
                (*enc_ctx).color_trc = (*frame).color_trc;
                (*enc_ctx).colorspace = (*frame).colorspace;
                (*enc_ctx).chroma_sample_location = (*frame).chroma_location;

                if ((*enc_ctx).flags as u32
                    & (AV_CODEC_FLAG_INTERLACED_DCT | AV_CODEC_FLAG_INTERLACED_ME))
                    != 0
                    || ((*frame).flags & AV_FRAME_FLAG_INTERLACED) != 0
                {
                    let top_field_first = ((*frame).flags & AV_FRAME_FLAG_TOP_FIELD_FIRST) != 0;

                    if (*enc).id == AV_CODEC_ID_MJPEG {
                        (*enc_ctx).field_order = if top_field_first {
                            AV_FIELD_TT
                        } else {
                            AV_FIELD_BB
                        };
                    } else {
                        (*enc_ctx).field_order = if top_field_first {
                            AV_FIELD_TB
                        } else {
                            AV_FIELD_BT
                        };
                    }
                } else {
                    (*enc_ctx).field_order = AV_FIELD_PROGRESSIVE;
                }
            }
            AVMEDIA_TYPE_SUBTITLE => {
                (*enc_ctx).time_base = AV_TIME_BASE_Q;

                if (*enc_ctx).width == 0 {
                    (*enc_ctx).width = frame_box.frame_data.input_stream_width;
                    (*enc_ctx).height = frame_box.frame_data.input_stream_height;
                }

                if let Some(header) = frame_box.frame_data.subtitle_header.as_deref() {
                    /* ASS code assumes this buffer is null terminated so add extra byte. */
                    let subtitle_header = av_mallocz(header.len() + 1) as *mut u8;
                    if subtitle_header.is_null() {
                        return Err(OpenEncoder(
                            OpenEncoderOperationError::SettingSubtitleError(
                                OpenEncoderError::OutOfMemory,
                            ),
                        ));
                    }
                    std::ptr::copy_nonoverlapping(header.as_ptr(), subtitle_header, header.len());
                    (*enc_ctx).subtitle_header = subtitle_header;
                    (*enc_ctx).subtitle_header_size = header.len() as i32;
                }
            }
            // fftools av_assert0(0) (ffmpeg_enc.c:303): the mapping layer
            // never routes DATA/ATTACHMENT into an encoder, but a library
            // fails the task instead of aborting on the broken invariant.
            _ => return Err(OpenEncoder(OpenEncoderOperationError::UnsupportedMediaType)),
        }

        if (*enc).capabilities as u32 & AV_CODEC_CAP_ENCODER_REORDERED_OPAQUE != 0 {
            (*enc_ctx).flags |= AV_CODEC_FLAG_COPY_OPAQUE as i32;
        }
        (*enc_ctx).flags |= AV_CODEC_FLAG_FRAME_DURATION as i32;

        let frames_ref = if (*enc_ctx).codec_type == AVMEDIA_TYPE_VIDEO
            || (*enc_ctx).codec_type == AVMEDIA_TYPE_AUDIO
        {
            (*frame).hw_frames_ctx
        } else {
            null_mut()
        };
        let ret = hw_device_setup_for_encode(enc_ctx, frames_ref);
        if ret < 0 {
            error!("Encoding hardware device setup failed: {}", av_err2str(ret));
            return Err(OpenEncoder(OpenEncoderOperationError::HwSetupError(
                OpenEncoderError::from(ret),
            )));
        }

        let ret = avcodec_open2(enc_ctx, enc, null_mut());
        if ret < 0 {
            if ret != AVERROR_EXPERIMENTAL {
                error!("Error while opening encoder - maybe incorrect parameters such as bit_rate, rate, width or height.");
            }
            return Err(OpenEncoder(OpenEncoderOperationError::CodecOpenError(
                OpenEncoderError::from(ret),
            )));
        }

        if (*enc_ctx).bit_rate != 0
            && (*enc_ctx).bit_rate < 1000
            && (*enc_ctx).codec_id != AV_CODEC_ID_CODEC2
        /* don't complain about 700 bit/s modes */
        {
            warn!("The bitrate parameter is set too low. It takes bits/s as argument, not kbits/s");
        }

        let ret = avcodec_parameters_from_context((*stream).codecpar, enc_ctx);
        if ret < 0 {
            error!("Error initializing the output stream codec context.");
            return Err(OpenEncoder(
                OpenEncoderOperationError::CodecParametersError(OpenEncoderError::from(ret)),
            ));
        }

        // copy timebase while removing common factors
        if (*stream).time_base.num <= 0 || (*stream).time_base.den <= 0 {
            (*stream).time_base = av_add_q((*enc_ctx).time_base, AVRational { num: 0, den: 1 });
        }

        if let Some(ready_sender) = ready_sender {
            let _ = ready_sender.send((*stream).index);
        }
    }

    Ok(())
}

unsafe fn hw_device_setup_for_encode(
    enc_ctx: *mut AVCodecContext,
    mut frames_ref: *mut AVBufferRef,
) -> i32 {
    let mut dev = None;

    if !frames_ref.is_null()
        && (*((*frames_ref).data as *mut AVHWFramesContext)).format == (*enc_ctx).pix_fmt
    {
        // Matching format, will try to use hw_frames_ctx.
    } else {
        frames_ref = null_mut();
    }

    let mut i = 0;
    loop {
        let config = avcodec_get_hw_config((*enc_ctx).codec, i);
        if config.is_null() {
            break;
        }

        if !frames_ref.is_null()
            && (*config).methods & AV_CODEC_HW_CONFIG_METHOD_HW_FRAMES_CTX as i32 != 0
            && ((*config).pix_fmt == AV_PIX_FMT_NONE || (*config).pix_fmt == (*enc_ctx).pix_fmt)
        {
            trace!(
                "Using input frames context (format {}) with {} encoder.",
                CStr::from_ptr(av_get_pix_fmt_name((*enc_ctx).pix_fmt))
                    .to_str()
                    .unwrap_or("[unknow / Invalid UTF-8]"),
                CStr::from_ptr((*(*enc_ctx).codec).name)
                    .to_str()
                    .unwrap_or("[unknow codec / Invalid UTF-8]")
            );
            (*enc_ctx).hw_frames_ctx = av_buffer_ref(frames_ref);
            if (*enc_ctx).hw_frames_ctx.is_null() {
                return AVERROR(ffmpeg_sys_next::ENOMEM);
            }
            return 0;
        }

        if dev.is_none() && (*config).methods & AV_CODEC_HW_CONFIG_METHOD_HW_DEVICE_CTX as i32 != 0
        {
            dev = hw_device_get_by_type((*config).device_type);
        }

        i += 1;
    }

    if let Some(dev) = dev {
        trace!(
            "Using device %s (type {}) with {} encoder.",
            dev.name,
            CStr::from_ptr((*(*enc_ctx).codec).name)
                .to_str()
                .unwrap_or("[unknow codec / Invalid UTF-8]")
        );
        (*enc_ctx).hw_device_ctx = av_buffer_ref(dev.device_ref());
        if (*enc_ctx).hw_device_ctx.is_null() {
            return AVERROR(ffmpeg_sys_next::ENOMEM);
        }
    }

    0
}

#[cfg(not(docsrs))]
unsafe fn offset_audio(f: *mut AVFrame, nb_samples: i32) {
    // A decoded audio frame always carries a valid sample format; guard the
    // conversion anyway so an out-of-range value is a safe no-op (leave the
    // frame untouched) instead of transmuting into an invalid enum (UB) or
    // reaching the `bps > 0` assert below with bps == 0.
    let Some(sample_fmt) = crate::util::format_convert::sample_fmt_from_raw((*f).format) else {
        return;
    };
    let planar = av_sample_fmt_is_planar(sample_fmt);
    let planes = if planar != 0 {
        (*f).ch_layout.nb_channels
    } else {
        1
    };
    let bps = av_get_bytes_per_sample(sample_fmt);
    let offset = (nb_samples
        * bps
        * if planar != 0 {
            1
        } else {
            (*f).ch_layout.nb_channels
        }) as usize;

    assert!(bps > 0);
    assert!(nb_samples < (*f).nb_samples);

    for i in 0..planes as usize {
        std::ptr::write(
            (*f).extended_data.add(i),
            (*(*f).extended_data.add(i)).add(offset),
        );
        if i < (*f).data.len() {
            *(*f).data.get_unchecked_mut(i) = *(*f).extended_data.add(i);
        }
    }

    (*f).linesize[0] -= offset as i32;
    (*f).nb_samples -= nb_samples;

    (*f).duration = av_rescale_q(
        (*f).nb_samples as i64,
        AVRational {
            num: 1,
            den: (*f).sample_rate,
        },
        (*f).time_base,
    );

    (*f).pts += av_rescale_q(
        nb_samples as i64,
        AVRational {
            num: 1,
            den: (*f).sample_rate,
        },
        (*f).time_base,
    );
}

unsafe fn frame_is_aligned(align_mask: usize, frame: *const AVFrame) -> bool {
    assert!((*frame).nb_samples > 0);
    assert!(align_mask > 0);

    let data_ptr = (*frame).data[0] as usize;
    let linesize = (*frame).linesize[0] as usize;

    if (data_ptr & align_mask) == 0 && (linesize & align_mask) == 0 && linesize > align_mask {
        return true;
    }

    false
}

/// fftools `KeyframeForceCtx` (list subset) plus typed periodic IDR requests.
#[cfg(not(docsrs))]
enum ForcedKeyframes {
    Off,
    Times { pts: Vec<i64>, index: usize },
    Periodic(crate::core::context::output::PeriodicKeyframeState),
}

#[cfg(not(docsrs))]
impl ForcedKeyframes {
    fn from_plan(plan: crate::core::context::output::ForcedKeyframePlan) -> Self {
        match plan {
            crate::core::context::output::ForcedKeyframePlan::Off => Self::Off,
            crate::core::context::output::ForcedKeyframePlan::Times(pts) => {
                Self::Times { pts, index: 0 }
            }
            crate::core::context::output::ForcedKeyframePlan::Periodic { interval_us } => {
                Self::Periodic(crate::core::context::output::PeriodicKeyframeState::new(
                    interval_us,
                ))
            }
        }
    }
}

#[cfg(not(docsrs))]
fn frame_encode(
    enc_ctx: *mut AVCodecContext,
    frame: *mut AVFrame,
    start_time_us: Option<i64>,
    recording_time_us: Option<i64>,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    scheduler_status: &Arc<AtomicUsize>,
    pause_epoch: &Arc<AtomicUsize>,
    stream: *mut AVStream,
    packet_pool: &ObjPool<Packet>,
    forced_kf: &mut ForcedKeyframes,
) -> crate::error::Result<EncodeStatus> {
    unsafe {
        if (*enc_ctx).codec_type == AVMEDIA_TYPE_SUBTITLE {
            let subtitle = if !frame.is_null() && !(*frame).buf[0].is_null() {
                (*(*frame).buf[0]).data as *const AVSubtitle
            } else {
                null()
            };

            return if !subtitle.is_null() && (*subtitle).num_rects != 0 {
                do_subtitle_out(
                    enc_ctx,
                    subtitle,
                    start_time_us,
                    recording_time_us,
                    pkt_sender,
                    pre_pkt_sender,
                    mux_start_gate,
                    scheduler_status,
                    pause_epoch,
                    stream,
                )
            } else {
                Ok(EncodeStatus::Continue)
            };
        }

        if !frame.is_null() {
            if let Some(recording_time_us) = recording_time_us {
                if av_compare_ts(
                    (*frame).pts,
                    (*frame).time_base,
                    recording_time_us,
                    AV_TIME_BASE_Q,
                ) >= 0
                {
                    debug!("Reached the target time: {recording_time_us} us, frame time: {} us. Ending the recording.", (*frame).pts);
                    return Ok(EncodeStatus::LimitReached);
                }
            }

            if (*enc_ctx).codec_type == AVMEDIA_TYPE_VIDEO {
                (*frame).quality = (*enc_ctx).global_quality;
                (*frame).pict_type = AV_PICTURE_TYPE_NONE;

                // List form: fftools forced_kf_apply — request an IDR at the first
                // frame whose PTS reaches the next forced time. `if`, not `while` —
                // at most one advance per frame, matching the CLI.
                // Periodic form: origin is the first valid PTS; targets are
                // origin + k*interval; a dropped frame that crosses several
                // targets forces once and skips the missed ones.
                match forced_kf {
                    ForcedKeyframes::Off => {}
                    ForcedKeyframes::Times { pts, index } => {
                        if !pts.is_empty()
                            && (*frame).pts != AV_NOPTS_VALUE
                            && *index < pts.len()
                            && av_compare_ts(
                                (*frame).pts,
                                (*frame).time_base,
                                pts[*index],
                                AV_TIME_BASE_Q,
                            ) >= 0
                        {
                            (*frame).pict_type = AV_PICTURE_TYPE_I;
                            *index += 1;
                        }
                    }
                    ForcedKeyframes::Periodic(state) => {
                        let pts_us = if (*frame).pts == AV_NOPTS_VALUE {
                            None
                        } else {
                            Some(av_rescale_q(
                                (*frame).pts,
                                (*frame).time_base,
                                AV_TIME_BASE_Q,
                            ))
                        };
                        if crate::core::context::output::apply_periodic_keyframe(state, pts_us) {
                            (*frame).pict_type = AV_PICTURE_TYPE_I;
                        }
                    }
                }
            } else if (*(*enc_ctx).codec).capabilities & AV_CODEC_CAP_PARAM_CHANGE as i32 == 0
                && (*enc_ctx).ch_layout.nb_channels != (*frame).ch_layout.nb_channels
            {
                error!(
                    "Audio channel count changed and encoder does not support parameter changes"
                );
                return Ok(EncodeStatus::Continue);
            }
        }
        encode_frame(
            enc_ctx,
            frame,
            pkt_sender,
            pre_pkt_sender,
            mux_start_gate,
            scheduler_status,
            pause_epoch,
            stream,
            packet_pool,
        )
        .map(|eof| {
            if eof {
                EncodeStatus::Eof
            } else {
                EncodeStatus::Continue
            }
        })
    }
}

#[cfg(not(docsrs))]
unsafe fn do_subtitle_out(
    enc_ctx: *mut AVCodecContext,
    sub: *const AVSubtitle,
    start_time_us: Option<i64>,
    recording_time_us: Option<i64>,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    scheduler_status: &Arc<AtomicUsize>,
    pause_epoch: &Arc<AtomicUsize>,
    stream: *mut AVStream,
) -> crate::error::Result<EncodeStatus> {
    let subtitle_out_max_size = 1024 * 1024;
    if (*sub).pts == AV_NOPTS_VALUE {
        return Err(Encoding(EncodingOperationError::SubtitleNotPts));
    }
    if let Some(start_time_us) = start_time_us {
        if (*sub).pts < start_time_us {
            return Ok(EncodeStatus::Continue);
        }
    }

    let nb = if (*enc_ctx).codec_id == AV_CODEC_ID_DVB_SUBTITLE {
        2
    } else if (*enc_ctx).codec_id == AV_CODEC_ID_ASS {
        std::cmp::max((*sub).num_rects, 1)
    } else {
        1
    };

    let mut pts = (*sub).pts;
    if let Some(start_time_us) = start_time_us {
        pts -= start_time_us;
    }
    for i in 0..nb {
        let mut local_sub = *sub;
        if let Some(recording_time_us) = recording_time_us {
            if av_compare_ts(pts, AV_TIME_BASE_Q, recording_time_us, AV_TIME_BASE_Q) >= 0 {
                return Ok(EncodeStatus::LimitReached);
            }
        }

        let mut packet = Packet::new(subtitle_out_max_size);
        if packet_is_null(&packet) {
            return Err(Encoding(EncodingOperationError::AllocPacket(
                AllocPacketError::OutOfMemory,
            )));
        }
        let pkt = packet.as_mut_ptr();

        local_sub.pts = pts;
        // start_display_time is required to be 0
        local_sub.pts += av_rescale_q(
            (*sub).start_display_time as i64,
            AVRational { num: 1, den: 1000 },
            AV_TIME_BASE_Q,
        );
        local_sub.end_display_time -= (*sub).start_display_time;
        local_sub.start_display_time = 0;

        if (*enc_ctx).codec_id == AV_CODEC_ID_DVB_SUBTITLE && i == 1 {
            local_sub.num_rects = 0;
        } else if (*enc_ctx).codec_id == AV_CODEC_ID_ASS && (*sub).num_rects > 0 {
            local_sub.num_rects = 1;
            local_sub.rects = local_sub.rects.add(i as usize);
        }

        let subtitle_out_size =
            avcodec_encode_subtitle(enc_ctx, (*pkt).data, (*pkt).size, &local_sub);
        if subtitle_out_size < 0 {
            error!("Subtitle encoding failed");
            return Err(Encoding(EncodingOperationError::EncodeSubtitle(
                EncodeSubtitleError::from(subtitle_out_size),
            )));
        }

        av_shrink_packet(pkt, subtitle_out_size);

        (*pkt).time_base = AV_TIME_BASE_Q;
        (*pkt).pts = (*sub).pts;
        (*pkt).duration = av_rescale_q(
            (*sub).end_display_time as i64,
            AVRational { num: 1, den: 1000 },
            (*pkt).time_base,
        );
        if (*enc_ctx).codec_id == AV_CODEC_ID_DVB_SUBTITLE {
            /* XXX: the pts correction is handled here. Maybe handling
            it in the codec would be better */
            if i == 0 {
                (*pkt).pts += av_rescale_q(
                    (*sub).start_display_time as i64,
                    AVRational { num: 1, den: 1000 },
                    (*pkt).time_base,
                );
            } else {
                (*pkt).pts += av_rescale_q(
                    (*sub).end_display_time as i64,
                    AVRational { num: 1, den: 1000 },
                    (*pkt).time_base,
                );
            }
        }
        (*pkt).dts = (*pkt).pts;

        match send_to_mux(
            PacketBox {
                packet,
                packet_data: PacketData {
                    dts_est: 0,
                    codec_type: (*enc_ctx).codec_type,
                    output_stream_index: (*stream).index,
                    is_copy: false,
                },
            },
            pkt_sender,
            pre_pkt_sender,
            mux_start_gate,
            scheduler_status,
            pause_epoch,
        ) {
            Ok(()) => {}
            // Mux receiver gone: the muxer legitimately finished. Graceful stop
            // (only recorded as a failure if we were NOT asked to stop).
            Err(SendToMuxError::Disconnected(_)) => {
                debug!("send subtitle packet failed, mux already finished");
                return Err(Encoding(EncodingOperationError::MuxerFinished));
            }
            // Pre-mux queue stayed full past the deadline: a hard failure, never
            // a silent truncation (fftools "Too many packets buffered").
            Err(SendToMuxError::QueueFull(_)) => {
                return Err(Encoding(EncodingOperationError::MuxQueueFull));
            }
        }
    }

    Ok(EncodeStatus::Continue)
}

#[cfg(not(docsrs))]
unsafe fn encode_frame(
    enc_ctx: *mut AVCodecContext,
    frame: *mut AVFrame,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    scheduler_status: &Arc<AtomicUsize>,
    pause_epoch: &Arc<AtomicUsize>,
    stream: *mut AVStream,
    packet_pool: &ObjPool<Packet>,
) -> crate::error::Result<bool> {
    if !frame.is_null() && (*frame).sample_aspect_ratio.num != 0 {
        (*enc_ctx).sample_aspect_ratio = (*frame).sample_aspect_ratio;
    }

    let ret = avcodec_send_frame(enc_ctx, frame);
    if ret < 0 && !(ret == AVERROR_EOF && frame.is_null()) {
        if ret == AVERROR_EOF && frame.is_null() {
            trace!("EOF reached, no more frames to encode.");
        } else {
            error!(
                "Error submitting {:?} frame to the encoder",
                (*enc_ctx).codec_type
            );
            return Err(Encoding(EncodingOperationError::SendFrameError(
                EncodingError::from(ret),
            )));
        }
    }

    loop {
        let mut packet = packet_pool.get()?;
        let pkt = packet.as_mut_ptr();

        let ret = avcodec_receive_packet(enc_ctx, pkt);

        (*pkt).time_base = (*enc_ctx).time_base;

        // A drain iteration that yields no packet (EAGAIN/EOF) or errors out must
        // return the freshly-fetched shell to the pool; dropping it here frees the
        // AVPacket and starves the shared pool at one shell per encoded frame
        // (every encode ends on an EAGAIN probe). Mirrors the flush drain above.
        if ret == AVERROR(EAGAIN) {
            packet_pool.release(packet);
            return Ok(false);
        } else if ret < 0 {
            if ret == AVERROR_EOF {
                trace!("EOF reached. No more packets to receive.");
                packet_pool.release(packet);
                return Ok(true);
            }
            error!("{:?} encoding failed", (*enc_ctx).codec_type);
            packet_pool.release(packet);
            return Err(Encoding(EncodingOperationError::ReceivePacketError(
                EncodingError::from(ret),
            )));
        }

        (*pkt).flags |= AV_PKT_FLAG_TRUSTED;

        match send_to_mux(
            PacketBox {
                packet,
                packet_data: PacketData {
                    dts_est: 0,
                    codec_type: (*enc_ctx).codec_type,
                    output_stream_index: (*stream).index,
                    is_copy: false,
                },
            },
            pkt_sender,
            pre_pkt_sender,
            mux_start_gate,
            scheduler_status,
            pause_epoch,
        ) {
            Ok(()) => {}
            // Mux receiver gone: the muxer legitimately finished. Graceful stop.
            Err(SendToMuxError::Disconnected(_)) => {
                debug!("send packet failed, mux already finished");
                return Err(Encoding(EncodingOperationError::MuxerFinished));
            }
            // Pre-mux queue stayed full past the deadline: a hard failure, never
            // a silent truncation (fftools "Too many packets buffered").
            Err(SendToMuxError::QueueFull(_)) => {
                return Err(Encoding(EncodingOperationError::MuxQueueFull));
            }
        }
    }
}

/// Classified failure of [`send_to_mux`]. The two cases must be handled
/// differently: `Disconnected` is a benign graceful stop — either the mux
/// receiver is gone (the muxer legitimately finished) or the scheduler reached a
/// terminal stop/abort state while a packet was still parked pre-mux (teardown
/// will drop the receiver shortly, so we exit now rather than wait for it). Both
/// are handled as a graceful stop. `QueueFull` means the pre-mux queue stayed
/// full past the active backstop (FATAL — fftools `AVERROR_BUFFER_TOO_SMALL`,
/// "Too many packets buffered for output stream").
/// Collapsing both into one error silently swallowed a real queue-full as a
/// truncation, so callers must not treat `QueueFull` as `MuxerFinished`.
///
/// Each variant carries the undelivered `PacketBox` (the same contract as the
/// `crossbeam::SendError<PacketBox>` this replaces), so a caller can recover the
/// packet. Current callers classify by variant and drop it — the packet is then
/// freed on drop exactly as before — hence the field-level allow.
pub(crate) enum SendToMuxError {
    Disconnected(#[allow(dead_code)] PacketBox),
    QueueFull(#[allow(dead_code)] PacketBox),
}

/// Route one packet to the muxer, honoring the deferred-start gate: while the
/// gate is closed the packet parks in the per-stream pre-mux queue; once the
/// gate opens it goes to the shared live queue. Used by both encoders and, via
/// `demux_task`, streamcopy destinations — fftools sends both through the same
/// `sch_send` path (ffmpeg_sched.c:2038-2077).
pub(crate) fn send_to_mux(
    mut packet_box: PacketBox,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    scheduler_status: &Arc<AtomicUsize>,
    pause_epoch: &Arc<AtomicUsize>,
) -> Result<(), SendToMuxError> {
    // avcodec_receive_packet leaves stream_index at the packet shell's default
    // (normally 0). The mux worker uses that field for per-stream scheduling
    // before write_packet later stamps it, so packets from encoded stream 1+
    // would otherwise advance stream 0's DTS and could starve a finite input in
    // the balancing pass. PacketData is the canonical destination carried by
    // every encoder/copy path. Preserve a negative stream_index because it is
    // the demux-side per-stream EOF sentinel.
    // SAFETY: Packet owns a live AVPacket for the duration of this mutation.
    unsafe {
        let pkt = packet_box.packet.as_mut_ptr();
        if (*pkt).stream_index >= 0 {
            (*pkt).stream_index = packet_box.packet_data.output_stream_index;
        }
    }

    if mux_start_gate.is_started() {
        return pkt_sender
            .send(packet_box)
            .map_err(|SendError(pb)| SendToMuxError::Disconnected(pb));
    }

    park_pre_mux(
        packet_box,
        pkt_sender,
        pre_pkt_sender,
        mux_start_gate,
        scheduler_status,
        PRE_MUX_FULL_BACKSTOP,
        pause_epoch,
    )
}

/// Park a packet on the still-closed deferred-start gate until it opens, the
/// receiver disconnects, or `backstop` elapses of ACTIVE (non-paused) wait.
///
/// The gate serializes "started?" with pre-queue admission: without it a packet
/// parked between the muxer's drain and its gate flip would never be delivered.
///
/// A full pre-queue parks on the queue condvar (PERF-12; replaces the old 10ms
/// sleep ticks) and re-runs the gated send_pre — the authoritative admission /
/// gate-started / disconnected check — after every wake. Wakes come from the
/// mux-start drain and from the receiver dropping (mux-init failure promptly
/// resolves Disconnected, handled as MuxerFinished, not a job failure); the
/// bounded wait slice is only a lost-notify safety net. The backstop guards a
/// muxer that never starts and is never stopped — e.g. a single-input job where
/// this very backpressure keeps the demuxer from ever reaching a sparse stream's
/// first packet, so no drain can ever come. FFmpeg fails such jobs immediately
/// ("Too many packets buffered for output stream"); parking ~60s first keeps
/// multi-input slow starts (a second input taking seconds to open) succeeding,
/// then fails with the same remedy.
///
/// Two refinements keep the backstop honest:
///
/// * **Pause is off-the-clock.** The backstop counts only ACTIVE (non-paused)
///   wait: each queue-full slice is bracketed by the per-scheduler pause epoch
///   (a seqlock parity — even = running, odd = paused — that pause() and resume()
///   each bump) and charged only when that epoch is even and held steady across
///   the whole slice. A pause — even one arriving inside a slice — makes the
///   baseline odd or moves the epoch and excludes that slice, so paused time never
///   advances the backstop and no resume can retroactively trip a spurious
///   `QueueFull`.
/// * **Stop is a graceful exit, not a failure.** stop()/abort() publish a
///   terminal status before mux teardown drops the receiver, so a woken worker
///   could otherwise still see `Full` and, with the budget spent, mis-report
///   `QueueFull`. Instead a terminal status returns `Disconnected` directly
///   (handled as MuxerFinished), without waiting for the receiver to close.
///
/// Split out so tests inject a short backstop instead of the 60s production value.
fn park_pre_mux(
    packet_box: PacketBox,
    pkt_sender: &Sender<PacketBox>,
    pre_pkt_sender: &PreMuxQueueSender,
    mux_start_gate: &Arc<crate::core::context::MuxStartGate>,
    scheduler_status: &Arc<AtomicUsize>,
    backstop: Duration,
    pause_epoch: &Arc<AtomicUsize>,
) -> Result<(), SendToMuxError> {
    use crate::core::context::PreSendOutcome;

    let mut packet_box = packet_box;
    let mut active_wait = Duration::ZERO;
    loop {
        packet_box = match mux_start_gate.send_pre(pre_pkt_sender, packet_box) {
            PreSendOutcome::Sent => return Ok(()),
            PreSendOutcome::Started(pb) => {
                return pkt_sender
                    .send(pb)
                    .map_err(|SendError(pb)| SendToMuxError::Disconnected(pb));
            }
            PreSendOutcome::Full(pb) => pb,
            PreSendOutcome::Disconnected(pb) => return Err(SendToMuxError::Disconnected(pb)),
        };
        // Drain a pause off-the-clock. wait_until_not_paused returns the status
        // once it leaves STATUS_PAUSE — a resume, or a terminal state. Reading the
        // per-scheduler status keeps another scheduler's pauses out of this job.
        let status = wait_until_not_paused(scheduler_status);
        if is_stopping(status) {
            // stop()/abort(): the muxer is tearing down and will drop the
            // receiver. Exit gracefully now (handled as MuxerFinished) rather
            // than wait for that drop and risk a spurious QueueFull.
            return Err(SendToMuxError::Disconnected(packet_box));
        }
        if active_wait >= backstop {
            error!(
                "pre-mux queue stayed full for {}s before the muxer started; raise \
                 Output::set_max_muxing_queue_size / Output::set_muxing_queue_data_threshold, \
                 or check that every mapped output stream receives data",
                backstop.as_secs()
            );
            return Err(SendToMuxError::QueueFull(packet_box));
        }
        // Bracket the wait slice with the per-scheduler seqlock pause epoch (even =
        // running, odd = paused). pause() bumps it even->odd BEFORE flipping status
        // and resume() bumps it odd->even, so any pause overlapping this slice makes
        // the baseline odd or moves the epoch — there is no window in which status
        // reads PAUSE while the epoch still reads even. account_slice therefore
        // charges the slice only when the epoch is even and unchanged. Per-scheduler
        // and a single atomic: no other job's pauses, no cross-atomic race.
        let epoch_before = pause_epoch.load(Ordering::Acquire);
        let size = packet_payload_size(&packet_box);
        let slice_start = Instant::now();
        pre_pkt_sender.wait_for_space(size, PRE_MUX_FULL_WAIT_SLICE);
        // Snapshot elapsed the instant the wait returns, THEN read the epoch, so a
        // pause landing in between is caught by the epoch (slice excluded) instead
        // of silently inflating the charge.
        let slice_elapsed = slice_start.elapsed();
        let epoch_after = pause_epoch.load(Ordering::Acquire);
        active_wait = account_slice(active_wait, epoch_before, epoch_after, slice_elapsed);
    }
}

/// New running backstop total after one pre-mux wait slice. The per-scheduler pause
/// epoch is a seqlock parity: even = running, odd = paused; pause() bumps it
/// even->odd (before it flips status) and resume() bumps it odd->even. A slice is
/// charged only when the epoch is EVEN at the baseline and UNCHANGED across the
/// slice — i.e. the scheduler was running at the sample and no pause boundary fell
/// in the slice. Any pause overlapping the slice makes the baseline odd or moves the
/// epoch, so the slice is excluded (paused time never advances the backstop) while
/// the budget from earlier unpaused slices is kept (cumulative active time). A
/// charged slice is capped at one wait slice so a descheduled worker's long
/// `elapsed()` cannot over-count. Reading the one epoch atomic keeps the decision
/// free of any cross-atomic race.
fn account_slice(
    active_wait: Duration,
    epoch_before: usize,
    epoch_after: usize,
    slice_elapsed: Duration,
) -> Duration {
    if epoch_before == epoch_after && (epoch_before & 1) == 0 {
        active_wait + slice_elapsed.min(PRE_MUX_FULL_WAIT_SLICE)
    } else {
        active_wait
    }
}

/// How long an encoder parks on a full pre-mux queue waiting for the muxer to
/// open before giving up. Termination normally comes from the pre-queue
/// receiver disconnecting (stop / mux-init failure) long before this; the
/// deadline only guards a muxer that never starts and is never stopped.
const PRE_MUX_FULL_BACKSTOP: Duration = Duration::from_secs(60);

/// Upper bound on one condvar wait while parked on a full pre-mux queue.
/// Purely a lost-notify safety net (mirrors the conc-06 pause gate); real
/// wakes come from the drain and from receiver drop.
const PRE_MUX_FULL_WAIT_SLICE: Duration = Duration::from_millis(200);

#[cfg(all(test, not(docsrs)))]
mod tests {
    use super::should_cascade_break;
    use super::{
        account_slice, park_pre_mux, send_to_mux, set_encoder_opts, SendToMuxError,
        PRE_MUX_FULL_WAIT_SLICE,
    };
    use crate::core::context::encoder_stream::EncoderStream;
    use crate::core::context::pre_mux_queue::{channel, PreMuxQueueConfig, PreQueueTryPush};
    use crate::core::context::{CodecContext, MuxStartGate, PacketBox, PacketData};
    use crate::core::scheduler::ffmpeg_scheduler::{
        notify_pause_waiters, STATUS_END, STATUS_PAUSE, STATUS_RUN,
    };
    use ffmpeg_next::packet::{Mut, Ref};
    use ffmpeg_sys_next::AVMediaType::AVMEDIA_TYPE_VIDEO;
    use std::collections::HashMap;
    use std::ffi::CString;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn copts(pairs: &[(&str, &str)]) -> Option<HashMap<CString, CString>> {
        Some(
            pairs
                .iter()
                .map(|(k, v)| (CString::new(*k).unwrap(), CString::new(*v).unwrap()))
                .collect(),
        )
    }

    /// A real encoder context plus a minimal video `EncoderStream` around
    /// it. `set_encoder_opts` only reads the codec type, the stream index,
    /// and the per-map table; the channel endpoints are never touched.
    fn enc_opts_fixture(
        per_map_codec_opts: Option<HashMap<CString, CString>>,
    ) -> (EncoderStream, CodecContext) {
        let enc = unsafe {
            ffmpeg_sys_next::avcodec_find_encoder(ffmpeg_sys_next::AVCodecID::AV_CODEC_ID_MPEG4)
        };
        assert!(!enc.is_null(), "the native mpeg4 encoder must be present");
        let enc_ctx = unsafe { ffmpeg_sys_next::avcodec_alloc_context3(enc) };
        assert!(!enc_ctx.is_null());
        let enc_ctx_box = CodecContext::new(enc_ctx);

        let (_frame_tx, frame_rx) = crossbeam_channel::bounded(1);
        let (pkt_tx, _pkt_rx) = crossbeam_channel::bounded(1);
        let (pre_tx, _pre_rx) = channel(PreMuxQueueConfig {
            max_packets: 8,
            data_threshold: 1024,
        });
        let enc_stream = EncoderStream::new(
            0,
            std::ptr::null_mut(),
            AVMEDIA_TYPE_VIDEO,
            enc,
            None,
            None,
            crate::core::context::output::ForcedKeyframePlan::Off,
            frame_rx,
            pkt_tx,
            pre_tx,
            Arc::new(MuxStartGate::new()),
            false,
            per_map_codec_opts,
        );
        (enc_stream, enc_ctx_box)
    }

    fn thread_count(ctx: &CodecContext) -> i32 {
        unsafe { (*ctx.as_ptr()).thread_count }
    }

    fn max_b_frames(ctx: &CodecContext) -> i32 {
        unsafe { (*ctx.as_ptr()).max_b_frames }
    }

    /// The Miss-B regression: a per-map `threads=1` must be visible to the
    /// automatic-threading detection, or it is applied through the dict and
    /// then overwritten by `thread_count = 0` right below.
    #[test]
    fn per_map_threads_survive_the_auto_threading_default() {
        let (enc_stream, ctx) = enc_opts_fixture(copts(&[("threads", "1")]));
        set_encoder_opts(&enc_stream, &None, &None, &None, &ctx).unwrap();
        assert_eq!(thread_count(&ctx), 1);
    }

    #[test]
    fn auto_threading_still_defaults_to_zero_without_any_threads_option() {
        let (enc_stream, ctx) = enc_opts_fixture(None);
        set_encoder_opts(&enc_stream, &None, &None, &None, &ctx).unwrap();
        assert_eq!(thread_count(&ctx), 0);
    }

    /// Per-key merge, not whole-table replacement: the per-map `threads`
    /// overrides the per-type one, while the per-type-only `bf` still
    /// reaches the encoder context.
    #[test]
    fn per_map_options_merge_key_by_key_over_the_per_type_table() {
        let (enc_stream, ctx) = enc_opts_fixture(copts(&[("threads", "1")]));
        let video_opts = copts(&[("threads", "3"), ("bf", "2")]);
        set_encoder_opts(&enc_stream, &video_opts, &None, &None, &ctx).unwrap();
        assert_eq!(thread_count(&ctx), 1, "per-map key must win on conflicts");
        assert_eq!(
            max_b_frames(&ctx),
            2,
            "per-type-only key must survive the merge"
        );
    }

    /// The merged view flows the other way too: a per-type `threads` is
    /// still detected when the per-map table only carries unrelated keys.
    #[test]
    fn per_type_threads_are_detected_through_the_merged_view() {
        let (enc_stream, ctx) = enc_opts_fixture(copts(&[("bf", "2")]));
        let video_opts = copts(&[("threads", "3")]);
        set_encoder_opts(&enc_stream, &video_opts, &None, &None, &ctx).unwrap();
        assert_eq!(thread_count(&ctx), 3);
        assert_eq!(max_b_frames(&ctx), 2);
    }

    fn park_test_packet(payload: usize) -> PacketBox {
        let packet = if payload == 0 {
            ffmpeg_next::Packet::empty()
        } else {
            ffmpeg_next::Packet::new(payload)
        };
        PacketBox {
            packet,
            packet_data: PacketData {
                dts_est: 0,
                codec_type: AVMEDIA_TYPE_VIDEO,
                output_stream_index: 0,
                is_copy: false,
            },
        }
    }

    // cap 1 / threshold 0: one sized packet fills the queue, the next is rejected.
    fn park_test_cfg() -> PreMuxQueueConfig {
        PreMuxQueueConfig {
            max_packets: 1,
            data_threshold: 0,
        }
    }

    // A sync-queue cascade-finish must be ignored until the encoder has opened,
    // because opening is what publishes the ready signal the muxer waits on. If
    // the stream was finished before its first frame — e.g. a 0-frame cap
    // applied at sync-queue setup, or a heartbeat-then-cascade on a zero-frame
    // stream — breaking here would strand the muxer on a stream that never
    // becomes ready.
    #[test]
    fn cascade_break_waits_until_the_encoder_has_opened() {
        // Finished but not yet opened: must NOT break — the encoder has to open
        // (and signal ready) first.
        assert!(!should_cascade_break(false, true));
        // Opened and finished: honor the cascade-finish.
        assert!(should_cascade_break(true, true));
        // Not finished: never break for a cascade, regardless of opened.
        assert!(!should_cascade_break(false, false));
        assert!(!should_cascade_break(true, false));
    }

    // Real packets returned by avcodec_receive_packet keep the AVPacket shell's
    // default stream_index (0). The mux worker reads stream_index before its
    // write-time fixup, so the shared send boundary must stamp the canonical
    // PacketData destination. A negative value is the demux EOF sentinel and
    // must survive unchanged.
    #[test]
    fn send_to_mux_stamps_data_stream_index_and_preserves_eof() {
        let (pre_tx, _pre_rx) = channel(park_test_cfg());
        let gate = Arc::new(MuxStartGate::new());
        gate.start_with(|| {});
        let (pkt_tx, pkt_rx) = crossbeam_channel::bounded(2);
        let status = Arc::new(AtomicUsize::new(STATUS_RUN));
        let pause_epoch = Arc::new(AtomicUsize::new(0));

        let mut data = park_test_packet(8);
        data.packet_data.output_stream_index = 2;
        // SAFETY: `data` owns this live packet shell exclusively.
        unsafe {
            (*data.packet.as_mut_ptr()).stream_index = 0;
        }
        assert!(send_to_mux(data, &pkt_tx, &pre_tx, &gate, &status, &pause_epoch).is_ok());
        let data = pkt_rx.recv().unwrap();
        assert_eq!(unsafe { (*data.packet.as_ptr()).stream_index }, 2);

        let mut eof = park_test_packet(0);
        eof.packet_data.output_stream_index = 2;
        // SAFETY: `eof` owns this live packet shell exclusively.
        unsafe {
            (*eof.packet.as_mut_ptr()).stream_index = -1;
        }
        assert!(send_to_mux(eof, &pkt_tx, &pre_tx, &gate, &status, &pause_epoch).is_ok());
        let eof = pkt_rx.recv().unwrap();
        assert_eq!(unsafe { (*eof.packet.as_ptr()).stream_index }, -1);
    }

    // A full pre-mux queue whose deferred-start gate never opens and whose
    // scheduler never pauses must give up after the backstop with QueueFull.
    #[test]
    fn park_pre_mux_backstop_fires_when_the_gate_never_opens() {
        let (pre_tx, _pre_rx) = channel(park_test_cfg());
        // Fill the queue: with cap 1 / threshold 0 one sized packet parks and
        // the next is rejected, so the parked send below can never make space.
        assert!(matches!(
            pre_tx.try_push(park_test_packet(8)),
            PreQueueTryPush::Sent
        ));
        let gate = Arc::new(MuxStartGate::new());
        let (pkt_tx, _pkt_rx) = crossbeam_channel::unbounded();
        let status = Arc::new(AtomicUsize::new(STATUS_RUN));
        // Epoch never moves: every slice is charged, so the backstop fires.
        let pause_epoch = Arc::new(AtomicUsize::new(0));

        let started = Instant::now();
        let result = park_pre_mux(
            park_test_packet(8),
            &pkt_tx,
            &pre_tx,
            &gate,
            &status,
            Duration::from_millis(200),
            &pause_epoch,
        );
        assert!(
            matches!(result, Err(SendToMuxError::QueueFull(_))),
            "an un-draining gate must fail with QueueFull past the backstop"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "must have waited out the full backstop"
        );
    }

    // A terminal status (stop/abort) must exit gracefully as Disconnected —
    // WITHOUT waiting for the muxer to drop the receiver. stop() publishes the
    // terminal status before teardown closes the pre-mux queue, so here the
    // receiver stays connected across STATUS_END (production ordering). Buggy code
    // that lacks the terminal check would keep parking and mis-report QueueFull.
    #[test]
    fn park_pre_mux_stop_during_pause_exits_gracefully() {
        let (pre_tx, _pre_rx) = channel(park_test_cfg());
        assert!(matches!(
            pre_tx.try_push(park_test_packet(8)),
            PreQueueTryPush::Sent
        ));
        let gate = Arc::new(MuxStartGate::new());
        let (pkt_tx, _pkt_rx) = crossbeam_channel::unbounded();
        let status = Arc::new(AtomicUsize::new(STATUS_PAUSE));

        let status_bg = status.clone();
        let worker = std::thread::spawn(move || {
            // A terminal status exits before any slice is charged, so the epoch
            // is irrelevant here.
            let pause_epoch = Arc::new(AtomicUsize::new(0));
            park_pre_mux(
                park_test_packet(8),
                &pkt_tx,
                &pre_tx,
                &gate,
                &status_bg,
                Duration::from_millis(200),
                &pause_epoch,
            )
        });

        // Let the worker park in the pause, then publish a terminal status with
        // the receiver STILL open (status first, teardown later).
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            !worker.is_finished(),
            "the worker must be parked in the pause, not finished"
        );
        status.store(STATUS_END, Ordering::Release);
        notify_pause_waiters();

        let result = worker.join().expect("worker thread panicked");
        assert!(
            matches!(result, Err(SendToMuxError::Disconnected(_))),
            "a terminal status must resolve gracefully as Disconnected, not QueueFull, \
             even while the receiver is still connected"
        );
    }

    // Deterministic truth table for the per-slice accounting. The epoch is a seqlock
    // parity (even = running, odd = paused): a slice is charged only when the epoch is
    // even at the baseline AND unchanged across it. A moved epoch (a pause boundary in
    // the slice) OR an odd baseline (already paused when sampled — the window where the
    // baseline is read after a pause's bump) excludes it; a charged slice is capped at
    // one wait slice so a stalled `elapsed()` cannot over-charge.
    #[test]
    fn account_slice_charges_only_even_unchanged_slices() {
        let acc = Duration::from_millis(59_800);
        let slice = Duration::from_millis(150);
        // Even and unchanged (running throughout, no pause boundary): charged in full.
        assert_eq!(account_slice(acc, 2, 2, slice), acc + slice);
        // Even -> odd (a pause began in the slice): excluded, accrued budget kept.
        // This is the reviewed false-positive case — 59.8s plus a pause-touched 150ms
        // slice does NOT reach the 60s backstop.
        assert_eq!(account_slice(acc, 2, 3, slice), acc);
        // Odd baseline (a pause was already active when the slice began — the window
        // where the baseline is read after the pause's bump): excluded even though the
        // epoch did not move.
        assert_eq!(account_slice(acc, 3, 3, slice), acc);
        // Odd -> even (a resume fell in the slice): excluded.
        assert_eq!(account_slice(acc, 3, 4, slice), acc);
        // Even but a full pause+resume cycle happened in the slice (epoch +2): moved,
        // so excluded.
        assert_eq!(account_slice(acc, 2, 4, slice), acc);
        // Even and unchanged but `elapsed()` ran long (worker descheduled across the
        // wait): capped at one slice.
        assert_eq!(
            account_slice(Duration::ZERO, 2, 2, Duration::from_secs(600)),
            PRE_MUX_FULL_WAIT_SLICE
        );
    }

    // Integration: exclusion is driven by the seqlock epoch parity, verified end to end
    // through park_pre_mux (the pure account_slice test pins the logic; this pins the
    // wiring). Phase A charges an EVEN epoch to a QueueFull — which also proves a worker
    // thread is scheduled and loops promptly in this environment. Phase B runs an
    // identical worker with the epoch held ODD (paused): it must NOT fire even after
    // several times the backstop Phase A needed, because every slice has an odd
    // baseline; closing the queue then exits it as Disconnected (never QueueFull). The
    // identical spawn/backstop makes the odd epoch the only difference, so a vacuous
    // "Phase B's worker never ran" is implausible (Phase A shows these workers are
    // scheduled promptly) — though the deterministic guarantee is the pure account_slice
    // test, not this timing check. recv_timeout bounds every wait so a regression fails
    // the test instead of hanging it.
    #[test]
    fn park_pre_mux_charges_even_but_excludes_odd_epoch() {
        // Phase A: EVEN epoch -> every slice charged -> QueueFull (also proves the
        // worker runs and loops here).
        {
            let (pre_tx, _pre_rx) = channel(park_test_cfg());
            assert!(matches!(
                pre_tx.try_push(park_test_packet(8)),
                PreQueueTryPush::Sent
            ));
            let gate = Arc::new(MuxStartGate::new());
            let (pkt_tx, _pkt_rx) = crossbeam_channel::unbounded();
            let status = Arc::new(AtomicUsize::new(STATUS_RUN));
            let pause_epoch = Arc::new(AtomicUsize::new(0)); // even = running
            let (done_tx, done_rx) = crossbeam_channel::bounded(1);
            std::thread::spawn(move || {
                let r = park_pre_mux(
                    park_test_packet(8),
                    &pkt_tx,
                    &pre_tx,
                    &gate,
                    &status,
                    Duration::from_millis(100),
                    &pause_epoch,
                );
                let _ = done_tx.send(r);
            });
            let result = done_rx
                .recv_timeout(Duration::from_secs(3))
                .expect("an even epoch must let the backstop advance and fire");
            assert!(
                matches!(result, Err(SendToMuxError::QueueFull(_))),
                "an even, unchanging epoch charges every slice -> QueueFull"
            );
        }

        // Phase B: an identical worker with the epoch held ODD -> every slice excluded
        // -> no QueueFull; closing the queue exits it gracefully.
        {
            let (pre_tx, pre_rx) = channel(park_test_cfg());
            assert!(matches!(
                pre_tx.try_push(park_test_packet(8)),
                PreQueueTryPush::Sent
            ));
            let gate = Arc::new(MuxStartGate::new());
            let (pkt_tx, _pkt_rx) = crossbeam_channel::unbounded();
            let status = Arc::new(AtomicUsize::new(STATUS_RUN));
            let pause_epoch = Arc::new(AtomicUsize::new(1)); // odd = paused
            let (done_tx, done_rx) = crossbeam_channel::bounded(1);
            std::thread::spawn(move || {
                let r = park_pre_mux(
                    park_test_packet(8),
                    &pkt_tx,
                    &pre_tx,
                    &gate,
                    &status,
                    Duration::from_millis(100),
                    &pause_epoch,
                );
                let _ = done_tx.send(r);
            });
            // 500ms is 5x the 100ms backstop and well past the ~one slice Phase A took
            // to fire: an odd baseline must exclude every slice, so nothing arrives.
            assert!(
                done_rx.recv_timeout(Duration::from_millis(500)).is_err(),
                "an odd (paused) epoch must exclude every slice — no QueueFull"
            );
            // Close the queue: the parked worker wakes and exits gracefully as
            // Disconnected — a worker that had (wrongly) fired would have returned
            // QueueFull already.
            drop(pre_rx);
            let result = done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("closing the queue must let the parked worker exit");
            assert!(
                matches!(result, Err(SendToMuxError::Disconnected(_))),
                "a closed pre-mux queue exits the worker as Disconnected, not QueueFull"
            );
        }
    }
}
