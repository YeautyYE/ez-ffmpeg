//! Integration regressions for `Input::set_reinit_filter(bool)`,
//! `Input::set_video_reinit_filter(bool)`, and `Input::set_audio_reinit_filter(bool)`
//! (`-reinit_filter[:v|:a] 0/1`).

mod common;
use common::{tmp_path_in, wait_with_watchdog};

use ez_ffmpeg::error::{Error, FilterGraphError, FilterGraphOperationError};
use ez_ffmpeg::stream_info::{find_audio_stream_info, find_video_stream_info, StreamInfo};
use ez_ffmpeg::{FfmpegContext, FramePushError, FramePushSource, Input, Output};
use ffmpeg_sys_next::{
    av_frame_alloc, av_frame_free, av_frame_unref, av_packet_alloc, av_packet_free,
    av_packet_unref, av_read_frame, avcodec_alloc_context3, avcodec_find_decoder,
    avcodec_free_context, avcodec_open2, avcodec_parameters_to_context, avcodec_receive_frame,
    avcodec_send_packet, avformat_close_input, avformat_find_stream_info, avformat_open_input,
    AVColorSpace, AVFormatContext, AVMediaType, AVERROR, AVERROR_EOF, EAGAIN,
};
use std::ffi::CString;
use std::ptr;

const FPS: u32 = 25;
const SEG_SECS: u32 = 3;

fn tmp_path(name: &str) -> String {
    tmp_path_in("ez_ffmpeg_reinit_filter", name)
}

fn run(context: FfmpegContext, scenario: &str) {
    wait_with_watchdog(context.start().expect("start"), 60, scenario).expect("job failed");
}

fn count_video_frames(path: &str) -> i64 {
    match find_video_stream_info(path)
        .expect("probe output")
        .expect("output has no video stream")
    {
        StreamInfo::Video { nb_frames, .. } => nb_frames,
        other => panic!("expected video stream info, got {other:?}"),
    }
}

fn decode_video_colorspaces(path: &str) -> Vec<AVColorSpace> {
    // SAFETY: All FFmpeg contexts, packets, and frames are null-checked after
    // allocation, used exclusively on this thread, and freed before return.
    unsafe {
        let c_path = CString::new(path).unwrap();
        let mut fmt: *mut AVFormatContext = ptr::null_mut();
        let ret = avformat_open_input(&mut fmt, c_path.as_ptr(), ptr::null_mut(), ptr::null_mut());
        assert!(ret >= 0, "avformat_open_input({path}) failed: {ret}");
        assert!(avformat_find_stream_info(fmt, ptr::null_mut()) >= 0);

        let video_idx = (0..(*fmt).nb_streams as usize)
            .find(|&i| {
                let st = *(*fmt).streams.add(i);
                (*(*st).codecpar).codec_type == AVMediaType::AVMEDIA_TYPE_VIDEO
            })
            .expect("fixture has no video stream");

        let st = *(*fmt).streams.add(video_idx);
        let par = (*st).codecpar;
        let dec = avcodec_find_decoder((*par).codec_id);
        assert!(!dec.is_null(), "decoder not found");

        let mut dec_ctx = avcodec_alloc_context3(dec);
        assert!(!dec_ctx.is_null());
        assert!(avcodec_parameters_to_context(dec_ctx, par) >= 0);
        assert!(avcodec_open2(dec_ctx, dec, ptr::null_mut()) >= 0);

        let mut pkt = av_packet_alloc();
        let mut frame = av_frame_alloc();
        let mut spaces = Vec::new();

        while av_read_frame(fmt, pkt) >= 0 {
            if (*pkt).stream_index as usize == video_idx && avcodec_send_packet(dec_ctx, pkt) >= 0 {
                loop {
                    let r = avcodec_receive_frame(dec_ctx, frame);
                    if r == AVERROR(EAGAIN) || r == AVERROR_EOF {
                        break;
                    }
                    assert!(r >= 0, "avcodec_receive_frame failed: {r}");
                    spaces.push((*frame).colorspace);
                    av_frame_unref(frame);
                }
            }
            av_packet_unref(pkt);
        }

        avcodec_send_packet(dec_ctx, ptr::null());
        loop {
            let r = avcodec_receive_frame(dec_ctx, frame);
            if r == AVERROR(EAGAIN) || r == AVERROR_EOF || r < 0 {
                break;
            }
            spaces.push((*frame).colorspace);
            av_frame_unref(frame);
        }

        av_frame_free(&mut frame);
        av_packet_free(&mut pkt);
        avcodec_free_context(&mut dec_ctx);
        avformat_close_input(&mut fmt);
        spaces
    }
}

fn decode_audio_sample_rates(path: &str) -> Vec<i32> {
    // SAFETY: All FFmpeg contexts, packets, and frames are null-checked after
    // allocation, used exclusively on this thread, and freed before return.
    unsafe {
        let c_path = CString::new(path).unwrap();
        let mut fmt: *mut AVFormatContext = ptr::null_mut();
        let ret = avformat_open_input(&mut fmt, c_path.as_ptr(), ptr::null_mut(), ptr::null_mut());
        assert!(ret >= 0, "avformat_open_input({path}) failed: {ret}");
        assert!(avformat_find_stream_info(fmt, ptr::null_mut()) >= 0);

        let audio_idx = (0..(*fmt).nb_streams as usize)
            .find(|&i| {
                let st = *(*fmt).streams.add(i);
                (*(*st).codecpar).codec_type == AVMediaType::AVMEDIA_TYPE_AUDIO
            })
            .expect("fixture has no audio stream");

        let st = *(*fmt).streams.add(audio_idx);
        let par = (*st).codecpar;
        let dec = avcodec_find_decoder((*par).codec_id);
        assert!(!dec.is_null(), "audio decoder not found");

        let mut dec_ctx = avcodec_alloc_context3(dec);
        assert!(!dec_ctx.is_null());
        assert!(avcodec_parameters_to_context(dec_ctx, par) >= 0);
        assert!(avcodec_open2(dec_ctx, dec, ptr::null_mut()) >= 0);

        let mut pkt = av_packet_alloc();
        let mut frame = av_frame_alloc();
        let mut rates = Vec::new();

        while av_read_frame(fmt, pkt) >= 0 {
            if (*pkt).stream_index as usize == audio_idx && avcodec_send_packet(dec_ctx, pkt) >= 0 {
                loop {
                    let r = avcodec_receive_frame(dec_ctx, frame);
                    if r == AVERROR(EAGAIN) || r == AVERROR_EOF {
                        break;
                    }
                    assert!(r >= 0, "avcodec_receive_frame failed: {r}");
                    rates.push((*frame).sample_rate);
                    av_frame_unref(frame);
                }
            }
            av_packet_unref(pkt);
        }

        avcodec_send_packet(dec_ctx, ptr::null());
        loop {
            let r = avcodec_receive_frame(dec_ctx, frame);
            if r == AVERROR(EAGAIN) || r == AVERROR_EOF || r < 0 {
                break;
            }
            rates.push((*frame).sample_rate);
            av_frame_unref(frame);
        }

        av_frame_free(&mut frame);
        av_packet_free(&mut pkt);
        avcodec_free_context(&mut dec_ctx);
        avformat_close_input(&mut fmt);
        rates
    }
}

fn av_segment_with_audio_rate(
    path: &str,
    colorspace: &str,
    sample_rate: u32,
    duration_secs: u32,
    offset_secs: u32,
) {
    let filter = format!(
        "[0:v]setparams=colorspace={colorspace}:color_primaries=bt709:color_trc=bt709[vout]"
    );
    run(
        FfmpegContext::builder()
            .input(
                Input::from(format!(
                    "testsrc=size=160x120:rate={FPS}:duration={duration_secs}"
                ))
                .set_format("lavfi"),
            )
            .input(
                Input::from(format!(
                    "sine=frequency=440:sample_rate={sample_rate}:duration={duration_secs}"
                ))
                .set_format("lavfi"),
            )
            .filter_desc(filter)
            .output(
                Output::from(path)
                    .set_format("mpegts")
                    .add_stream_map("vout")
                    .add_stream_map("1:a")
                    .set_video_codec("mpeg2video")
                    .set_video_codec_opt("colorspace", colorspace)
                    .set_video_codec_opt("color_primaries", "bt709")
                    .set_video_codec_opt("color_trc", "bt709")
                    .set_audio_codec("mp2")
                    .set_format_opt("output_ts_offset", offset_secs.to_string()),
            )
            .build()
            .expect("segment build"),
        "build av segment",
    );
}

fn av_segment(path: &str, colorspace: &str, offset_secs: u32) {
    av_segment_with_audio_rate(path, colorspace, 48000, SEG_SECS, offset_secs);
}

fn colorspace_and_audio_rate_transition_fixture(name: &str) -> String {
    let specs = [
        ("bt709", 48000, 6, 0),
        ("unknown", 44100, SEG_SECS, 6),
        ("bt709", 48000, SEG_SECS, 6 + SEG_SECS),
    ];
    let mut joined_bytes = Vec::new();
    for (idx, (cs, rate, dur, offset)) in specs.into_iter().enumerate() {
        let seg = tmp_path(&format!("{name}.{idx}.ts"));
        av_segment_with_audio_rate(&seg, cs, rate, dur, offset);
        joined_bytes.extend_from_slice(&std::fs::read(&seg).expect("read segment"));
    }

    let joined = tmp_path(&format!("{name}.ts"));
    std::fs::write(&joined, joined_bytes).expect("write joined ts");

    let spaces = decode_video_colorspaces(&joined);
    let mut cs_transitions = Vec::new();
    for cs in &spaces {
        if cs_transitions.last() != Some(cs) {
            cs_transitions.push(*cs);
        }
    }
    assert!(
        spaces.len() >= 280,
        "expected ~300 frames in 12s fixture, got {}",
        spaces.len()
    );
    assert_eq!(
        cs_transitions,
        vec![
            AVColorSpace::AVCOL_SPC_BT709,
            AVColorSpace::AVCOL_SPC_UNSPECIFIED,
            AVColorSpace::AVCOL_SPC_BT709,
        ],
        "fixture must transition bt709 -> unspecified -> bt709; got {cs_transitions:?}"
    );

    let rates = decode_audio_sample_rates(&joined);
    let mut rate_transitions = Vec::new();
    for rate in &rates {
        if rate_transitions.last() != Some(rate) {
            rate_transitions.push(*rate);
        }
    }
    assert_eq!(
        rate_transitions,
        vec![48000, 44100, 48000],
        "fixture must transition audio sample rate 48000 -> 44100 -> 48000; got {rate_transitions:?}"
    );
    joined
}

fn colorspace_transition_fixture(name: &str) -> String {
    let specs = [("bt709", 0), ("unknown", SEG_SECS), ("bt709", SEG_SECS * 2)];
    let mut joined_bytes = Vec::new();
    for (idx, (cs, offset)) in specs.into_iter().enumerate() {
        let seg = tmp_path(&format!("{name}.{idx}.ts"));
        av_segment(&seg, cs, offset);
        joined_bytes.extend_from_slice(&std::fs::read(&seg).expect("read segment"));
    }

    let joined = tmp_path(&format!("{name}.ts"));
    std::fs::write(&joined, joined_bytes).expect("write joined ts");

    let spaces = decode_video_colorspaces(&joined);
    let mut transitions = Vec::new();
    for cs in &spaces {
        if transitions.last() != Some(cs) {
            transitions.push(*cs);
        }
    }
    assert!(
        spaces.len() >= 200,
        "expected ~225 frames in 9s fixture, got {}",
        spaces.len()
    );
    assert_eq!(
        transitions,
        vec![
            AVColorSpace::AVCOL_SPC_BT709,
            AVColorSpace::AVCOL_SPC_UNSPECIFIED,
            AVColorSpace::AVCOL_SPC_BT709,
        ],
        "fixture must transition bt709 -> unspecified -> bt709; got {transitions:?}"
    );
    joined
}

fn run_split_trim_concat_with(
    input_path: &str,
    out_path: &str,
    configure: impl FnOnce(Input) -> Input,
) -> i64 {
    let input = configure(Input::from(input_path));

    let filter = concat!(
        "[0:v]split=2[v0][v1];",
        "[v0]trim=start=1.0:end=4.0,setpts=PTS-STARTPTS[v0t];",
        "[v1]trim=start=5.0:end=8.0,setpts=PTS-STARTPTS[v1t];",
        "[0:a]asplit=2[a0][a1];",
        "[a0]atrim=start=1.0:end=4.0,asetpts=PTS-STARTPTS[a0t];",
        "[a1]atrim=start=5.0:end=8.0,asetpts=PTS-STARTPTS[a1t];",
        "[v0t][a0t][v1t][a1t]concat=n=2:v=1:a=1[vout][aout]",
    );

    run(
        FfmpegContext::builder()
            .input(input)
            .filter_desc(filter)
            .output(
                Output::from(out_path)
                    .add_stream_map("vout")
                    .add_stream_map("aout")
                    .set_video_codec("mpeg4")
                    .set_framerate(FPS as i32, 1)
                    .set_audio_codec("aac"),
            )
            .build()
            .expect("build split/trim/concat"),
        "split/trim/concat",
    );

    count_video_frames(out_path)
}

fn run_split_trim_concat(input_path: &str, out_path: &str, reinit_filter: Option<bool>) -> i64 {
    run_split_trim_concat_with(input_path, out_path, |input| match reinit_filter {
        Some(enabled) => input.set_reinit_filter(enabled),
        None => input,
    })
}

#[test]
fn set_reinit_filter_false_avoids_stateful_graph_truncation_on_colorspace_transition() {
    let fixture = colorspace_transition_fixture("colorspace_jump");

    let default_out = tmp_path("split_concat_default.mp4");
    let default_frames = run_split_trim_concat(&fixture, &default_out, None);

    let reinit_true_out = tmp_path("split_concat_reinit_true.mp4");
    let reinit_true_frames = run_split_trim_concat(&fixture, &reinit_true_out, Some(true));

    let reinit_false_out = tmp_path("split_concat_reinit_false.mp4");
    let reinit_false_frames = run_split_trim_concat(&fixture, &reinit_false_out, Some(false));

    assert!(
        (140..=160).contains(&reinit_false_frames),
        "reinit_filter=false must keep full ~6s (150 frames), got {reinit_false_frames}"
    );
    assert!(
        default_frames < reinit_false_frames - 30,
        "default reinit_filter=true must reproduce graph-reinit truncation (default={default_frames}, false={reinit_false_frames})"
    );
    assert_eq!(
        default_frames, reinit_true_frames,
        "default behavior must match explicit set_reinit_filter(true)"
    );
}

#[test]
fn set_reinit_filter_false_still_initializes_fresh_graph() {
    let out = tmp_path("fresh_init_no_reinit.mp4");
    run(
        FfmpegContext::builder()
            .input(
                Input::from("testsrc=size=160x120:rate=25:duration=2")
                    .set_format("lavfi")
                    .set_reinit_filter(false),
            )
            .filter_desc("hflip")
            .output(Output::from(out.as_str()).set_video_codec("mpeg4"))
            .build()
            .expect("build"),
        "fresh init with reinit_filter=false",
    );

    let frames = count_video_frames(&out);
    assert_eq!(
        frames, 50,
        "fresh graph with reinit_filter=false must emit all 50 frames"
    );
}

#[test]
fn set_reinit_filter_false_mid_stream_resolution_change_does_not_silently_truncate() {
    let mut joined_bytes = Vec::new();
    for (idx, (size, offset_secs)) in [("320x240", 0u32), ("640x480", 1u32)]
        .into_iter()
        .enumerate()
    {
        let seg = tmp_path(&format!("res_{idx}.ts"));
        run(
            FfmpegContext::builder()
                .input(Input::from(format!("color=c=blue:s={size}:r=30")).set_format("lavfi"))
                .output(
                    Output::from(seg.as_str())
                        .set_format("mpegts")
                        .set_video_codec("mpeg2video")
                        .set_max_video_frames(30)
                        .set_format_opt("output_ts_offset", offset_secs.to_string()),
                )
                .build()
                .expect("build res segment"),
            "build res segment",
        );
        joined_bytes.extend_from_slice(&std::fs::read(&seg).expect("read res segment"));
    }
    let joined = tmp_path("res_change_input.ts");
    std::fs::write(&joined, joined_bytes).expect("write joined res ts");

    let out = tmp_path("res_change_no_reinit.mp4");
    run(
        FfmpegContext::builder()
            .input(Input::from(joined.as_str()).set_reinit_filter(false))
            .filter_desc("scale=320:240")
            .output(Output::from(out.as_str()).set_video_codec("mpeg4"))
            .build()
            .expect("build res change"),
        "mid-stream res change with reinit_filter=false",
    );

    let frames = count_video_frames(&out);
    assert!(
        (55..=65).contains(&frames),
        "mid-stream resolution change with reinit_filter=false must not silently truncate (got {frames})"
    );
    let extracted = ez_ffmpeg::frame_export::FrameExtractor::new(Input::from(out.as_str()))
        .pixel(ez_ffmpeg::frame_export::PixelLayout::Gray8)
        .collect_frames()
        .expect("extract output frames");
    assert_eq!(extracted.len() as i64, frames);
    assert!(
        extracted
            .iter()
            .all(|f| f.width() == 320 && f.height() == 240),
        "all output frames must match 320x240"
    );
}

#[test]
fn cross_graph_consumer_retains_reinit_on_mid_stream_resolution_change() {
    let mut joined_bytes = Vec::new();
    for (idx, (size, offset_secs)) in [("640x480", 0u32), ("320x240", 1u32)]
        .into_iter()
        .enumerate()
    {
        let seg = tmp_path(&format!("xgraph_res_{idx}.ts"));
        run(
            FfmpegContext::builder()
                .input(Input::from(format!("color=c=blue:s={size}:r=30")).set_format("lavfi"))
                .output(
                    Output::from(seg.as_str())
                        .set_format("mpegts")
                        .set_video_codec("mpeg2video")
                        .set_max_video_frames(30)
                        .set_format_opt("output_ts_offset", offset_secs.to_string()),
                )
                .build()
                .expect("build xgraph segment"),
            "build xgraph segment",
        );
        joined_bytes.extend_from_slice(&std::fs::read(&seg).expect("read xgraph segment"));
    }
    let joined = tmp_path("xgraph_res_input.ts");
    std::fs::write(&joined, joined_bytes).expect("write joined xgraph ts");

    let out = tmp_path("xgraph_res_out.mp4");
    run(
        FfmpegContext::builder()
            .input(Input::from(joined.as_str()))
            .filter_desc("[0:v]null[mid]")
            .filter_desc("[mid]hflip[vout]")
            .output(
                Output::from(out.as_str())
                    .add_stream_map("vout")
                    .set_video_codec("mpeg4"),
            )
            .build()
            .expect("build cross-graph res change"),
        "cross-graph resolution change",
    );

    let frames = count_video_frames(&out);
    assert!(
        (55..=65).contains(&frames),
        "cross-graph downstream pad must keep reinit enabled and preserve ~60 frames (got {frames})"
    );
    let extracted = ez_ffmpeg::frame_export::FrameExtractor::new(Input::from(out.as_str()))
        .pixel(ez_ffmpeg::frame_export::PixelLayout::Gray8)
        .collect_frames()
        .expect("extract cross-graph frames");
    assert_eq!(extracted.len() as i64, frames);
    assert!(
        extracted
            .iter()
            .all(|f| f.width() == 640 && f.height() == 480),
        "autoscale via cross-graph reinit must keep all frames at 640x480"
    );
}

#[test]
fn frame_push_rejects_set_reinit_filter() {
    for value in [false, true] {
        let cases: [(&str, Box<dyn FnOnce(Input) -> Input>); 4] = [
            (
                "set_reinit_filter",
                Box::new(move |i| i.set_reinit_filter(value)),
            ),
            (
                "set_video_reinit_filter",
                Box::new(move |i| i.set_video_reinit_filter(value)),
            ),
            (
                "set_audio_reinit_filter",
                Box::new(move |i| i.set_audio_reinit_filter(value)),
            ),
            (
                "set_normalize_unspecified_color",
                Box::new(move |i| i.set_normalize_unspecified_color(value)),
            ),
        ];

        for (expected_option, configure) in cases {
            let (source, _handle) = FramePushSource::builder(64, 48)
                .build()
                .expect("build source");
            let result = FfmpegContext::builder()
                .input(configure(Input::from(source)))
                .filter_desc("[0:v]null")
                .output(Output::from(tmp_path("push_reinit.mov")).set_video_codec("rawvideo"))
                .build();
            match result {
                Err(Error::FramePush(FramePushError::UnsupportedInputOption { option }))
                    if option == expected_option => {}
                Err(other) => panic!(
                    "expected UnsupportedInputOption({expected_option}) for value={value}, got Err({other:?})"
                ),
                Ok(_) => panic!(
                    "expected UnsupportedInputOption({expected_option}) for value={value}, got Ok"
                ),
            }
        }
    }
}

#[test]
fn per_media_reinit_filter_controls_video_and_audio_independently() {
    let mixed = colorspace_and_audio_rate_transition_fixture("mixed_cs_and_audio_rate");

    let run_stateless_av = |out_name: &str, configure: Box<dyn FnOnce(Input) -> Input>| {
        let out = tmp_path(out_name);
        let ctx = FfmpegContext::builder()
            .input(configure(Input::from(mixed.as_str())))
            .filter_desc("[0:v]null[vout];[0:a]anull[aout]")
            .output(
                Output::from(out.as_str())
                    .add_stream_map("vout")
                    .add_stream_map("aout")
                    .set_video_codec("mpeg4")
                    .set_audio_codec("aac"),
            )
            .build()
            .expect("build stateless av");
        let res = wait_with_watchdog(ctx.start().expect("start"), 60, out_name);
        (res, out)
    };

    let audio_disabled_cases: [(&str, Box<dyn FnOnce(Input) -> Input>); 3] = [
        (
            "audio_rate_generic_false.mp4",
            Box::new(|i| i.set_reinit_filter(false)),
        ),
        (
            "audio_rate_audio_false.mp4",
            Box::new(|i| i.set_audio_reinit_filter(false)),
        ),
        (
            "audio_rate_generic_true_audio_false.mp4",
            Box::new(|i| i.set_reinit_filter(true).set_audio_reinit_filter(false)),
        ),
    ];

    for (out_name, configure) in audio_disabled_cases {
        let (res, _) = run_stateless_av(out_name, configure);
        match res {
            Err(Error::FilterGraph(FilterGraphOperationError::BufferSourceAddFrameError(
                FilterGraphError::InvalidArgument,
            ))) => {}
            other => panic!(
                "{out_name}: expected BufferSourceAddFrameError(InvalidArgument) on mid-stream audio rate change, got {other:?}"
            ),
        }
    }

    let video_only_disabled_cases: [(&str, Box<dyn FnOnce(Input) -> Input>); 2] = [
        (
            "mixed_video_false_stateless.mp4",
            Box::new(|i| i.set_video_reinit_filter(false)),
        ),
        (
            "mixed_generic_false_audio_true_stateless.mp4",
            Box::new(|i| i.set_reinit_filter(false).set_audio_reinit_filter(true)),
        ),
    ];

    for (out_name, configure) in video_only_disabled_cases {
        let (res, out) = run_stateless_av(out_name, configure);
        res.unwrap_or_else(|e| panic!("{out_name}: expected audio reinit to succeed, got {e:?}"));
        assert!(
            count_video_frames(&out) >= 280,
            "{out_name}: expected ~300 output video frames"
        );
        assert!(
            find_audio_stream_info(&out).expect("probe audio").is_some(),
            "{out_name}: output must contain audio stream"
        );
    }

    let video_filter = concat!(
        "[0:v]split=2[v0][v1];",
        "[v0]trim=start=4.0:end=7.0,setpts=PTS-STARTPTS[v0t];",
        "[v1]trim=start=8.0:end=11.0,setpts=PTS-STARTPTS[v1t];",
        "[v0t][v1t]concat=n=2:v=1:a=0[vout]",
    );
    let run_dual_graph =
        |out_name: &str, configure: Box<dyn FnOnce(Input) -> Input>| -> (i64, String) {
            let out = tmp_path(out_name);
            run(
                FfmpegContext::builder()
                    .input(configure(Input::from(mixed.as_str())))
                    .filter_desc(video_filter)
                    .filter_desc("[0:a]anull[aout]")
                    .output(
                        Output::from(out.as_str())
                            .add_stream_map("vout")
                            .add_stream_map("aout")
                            .set_video_codec("mpeg4")
                            .set_framerate(FPS as i32, 1)
                            .set_audio_codec("aac"),
                    )
                    .build()
                    .expect("build dual-graph"),
                out_name,
            );
            (count_video_frames(&out), out)
        };

    let (dual_default_frames, _) =
        run_dual_graph("mixed_default_split_graphs.mp4", Box::new(|i| i));
    let (dual_video_false_frames, dual_video_false_out) = run_dual_graph(
        "mixed_video_false_split_graphs.mp4",
        Box::new(|i| i.set_video_reinit_filter(false)),
    );
    assert!(
        (140..=160).contains(&dual_video_false_frames),
        "video_reinit_filter=false must keep full ~150 video frames while audio graph reinits, got {dual_video_false_frames}"
    );
    assert!(
        dual_default_frames < dual_video_false_frames - 30,
        "default video reinit must still truncate stateful video graph on mixed stream (default={dual_default_frames}, video_false={dual_video_false_frames})"
    );
    assert!(
        find_audio_stream_info(&dual_video_false_out)
            .expect("probe audio")
            .is_some(),
        "dual-graph output must contain audio stream"
    );

    let cs_only = colorspace_transition_fixture("per_media_cs_only");
    let video_false_frames =
        run_split_trim_concat_with(&cs_only, &tmp_path("per_media_video_false.mp4"), |i| {
            i.set_video_reinit_filter(false)
        });
    let audio_false_frames =
        run_split_trim_concat_with(&cs_only, &tmp_path("per_media_audio_false.mp4"), |i| {
            i.set_audio_reinit_filter(false)
        });
    assert!(
        (140..=160).contains(&video_false_frames),
        "set_video_reinit_filter(false) must keep full ~150 frames on colorspace jump, got {video_false_frames}"
    );
    assert!(
        audio_false_frames < video_false_frames - 30,
        "set_audio_reinit_filter(false) must leave video reinit enabled and reproduce truncation (audio_false={audio_false_frames}, video_false={video_false_frames})"
    );
}

#[test]
fn per_media_reinit_filter_overrides_generic_setting() {
    let fixture = colorspace_transition_fixture("reinit_priority_override");

    let video_true_over_generic_false = run_split_trim_concat_with(
        &fixture,
        &tmp_path("override_generic_false_video_true.mp4"),
        |i| i.set_reinit_filter(false).set_video_reinit_filter(true),
    );
    let video_false_over_generic_true = run_split_trim_concat_with(
        &fixture,
        &tmp_path("override_generic_true_video_false.mp4"),
        |i| i.set_reinit_filter(true).set_video_reinit_filter(false),
    );

    assert!(
        (140..=160).contains(&video_false_over_generic_true),
        "set_reinit_filter(true).set_video_reinit_filter(false) must keep full ~150 frames, got {video_false_over_generic_true}"
    );
    assert!(
        video_true_over_generic_false < video_false_over_generic_true - 30,
        "set_reinit_filter(false).set_video_reinit_filter(true) must override generic false and truncate (true_over_false={video_true_over_generic_false}, false_over_true={video_false_over_generic_true})"
    );
}

fn hd_av_segment(path: &str, size: &str, colorspace: &str, duration_secs: u32, offset_secs: u32) {
    let filter = format!(
        "[0:v]setparams=colorspace={colorspace}:color_primaries=bt709:color_trc=bt709[vout]"
    );
    run(
        FfmpegContext::builder()
            .input(
                Input::from(format!(
                    "testsrc=size={size}:rate={FPS}:duration={duration_secs}"
                ))
                .set_format("lavfi"),
            )
            .input(
                Input::from(format!(
                    "sine=frequency=440:sample_rate=48000:duration={duration_secs}"
                ))
                .set_format("lavfi"),
            )
            .filter_desc(filter)
            .output(
                Output::from(path)
                    .set_format("mpegts")
                    .add_stream_map("vout")
                    .add_stream_map("1:a")
                    .set_video_codec("mpeg2video")
                    .set_video_codec_opt("colorspace", colorspace)
                    .set_video_codec_opt("color_primaries", "bt709")
                    .set_video_codec_opt("color_trc", "bt709")
                    .set_audio_codec("mp2")
                    .set_format_opt("output_ts_offset", offset_secs.to_string()),
            )
            .build()
            .expect("hd segment build"),
        "build hd segment",
    );
}

#[test]
fn normalize_unspecified_color_avoids_truncation_even_from_unspecified_head() {
    let specs = [
        ("unknown", SEG_SECS, 0),
        ("bt709", SEG_SECS, SEG_SECS),
        ("unknown", SEG_SECS, SEG_SECS * 2),
    ];
    let mut bytes = Vec::new();
    for (idx, (cs, dur, off)) in specs.into_iter().enumerate() {
        let seg = tmp_path(&format!("unk_head.{idx}.ts"));
        hd_av_segment(&seg, "160x720", cs, dur, off);
        bytes.extend_from_slice(&std::fs::read(&seg).expect("read segment"));
    }
    let fixture = tmp_path("unk_head.ts");
    std::fs::write(&fixture, bytes).expect("write unk_head fixture");

    let spaces = decode_video_colorspaces(&fixture);
    let mut transitions = Vec::new();
    for cs in &spaces {
        if transitions.last() != Some(cs) {
            transitions.push(*cs);
        }
    }
    assert_eq!(
        transitions,
        vec![
            AVColorSpace::AVCOL_SPC_UNSPECIFIED,
            AVColorSpace::AVCOL_SPC_BT709,
            AVColorSpace::AVCOL_SPC_UNSPECIFIED,
        ],
        "fixture must transition unspecified -> bt709 -> unspecified; got {transitions:?}"
    );

    let default_frames =
        run_split_trim_concat_with(&fixture, &tmp_path("unk_head_default.mp4"), |i| i);
    let normalized_frames =
        run_split_trim_concat_with(&fixture, &tmp_path("unk_head_normalized.mp4"), |i| {
            i.set_normalize_unspecified_color(true)
        });

    assert!(
        (140..=160).contains(&normalized_frames),
        "normalize_unspecified_color=true must avoid reinit truncation even when head is unspecified, got {normalized_frames}"
    );
    assert!(
        default_frames < normalized_frames - 30,
        "default must reproduce truncation on unspecified->bt709 transition (default={default_frames}, normalized={normalized_frames})"
    );
}

#[test]
fn normalize_unspecified_color_preserves_mid_stream_resolution_autoscale() {
    let specs = [
        ("320x720", "bt709", 2, 0),
        ("320x720", "unknown", 2, 2),
        ("160x360", "bt709", 2, 4),
    ];
    let mut bytes = Vec::new();
    for (idx, (size, cs, dur, off)) in specs.into_iter().enumerate() {
        let seg = tmp_path(&format!("norm_autoscale.{idx}.ts"));
        hd_av_segment(&seg, size, cs, dur, off);
        bytes.extend_from_slice(&std::fs::read(&seg).expect("read segment"));
    }
    let fixture = tmp_path("norm_autoscale.ts");
    std::fs::write(&fixture, bytes).expect("write norm_autoscale fixture");

    let out = tmp_path("norm_autoscale_out.mp4");
    run(
        FfmpegContext::builder()
            .input(Input::from(fixture.as_str()).set_normalize_unspecified_color(true))
            .filter_desc("hflip")
            .output(
                Output::from(out.as_str())
                    .set_video_codec("mpeg4")
                    .set_audio_codec("aac"),
            )
            .build()
            .expect("build norm_autoscale"),
        "normalize_unspecified_color + autoscale",
    );

    let extracted = ez_ffmpeg::frame_export::FrameExtractor::new(Input::from(out.as_str()))
        .pixel(ez_ffmpeg::frame_export::PixelLayout::Gray8)
        .collect_frames()
        .expect("extract output frames");
    assert!(
        extracted.len() >= 135,
        "expected ~150 frames across 6s stream, got {}",
        extracted.len()
    );
    assert!(
        extracted
            .iter()
            .all(|f| f.width() == 320 && f.height() == 720),
        "autoscale must keep all frames at 320x720 when resolution drops mid-stream"
    );
}
