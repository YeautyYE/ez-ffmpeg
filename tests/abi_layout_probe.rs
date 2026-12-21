//! C/Rust ABI layout probe comparing linked FFmpeg headers against
//! `ffmpeg-sys-next` (and platform structs on macOS) via a sanitized C binary.

use std::collections::BTreeMap;
use std::mem::{align_of, offset_of, size_of};
use std::path::PathBuf;
use std::process::Command;

fn pkg_config_args(flag: &str) -> Vec<String> {
    let out = Command::new("pkg-config")
        .arg(flag)
        .args(["libavformat", "libavcodec", "libavutil"])
        .output()
        .expect("pkg-config must be available");
    assert!(
        out.status.success(),
        "pkg-config {flag} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .expect("utf-8 pkg-config output")
        .split_whitespace()
        .map(ToOwned::to_owned)
        .collect()
}

fn run_c_abi_probe() -> BTreeMap<String, String> {
    let probe_src = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("verification")
        .join("tools")
        .join("abi_probe.c");
    let out_bin = std::env::temp_dir().join(format!(
        "ez_ffmpeg_abi_probe_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));

    let cflags = pkg_config_args("--cflags");
    let libs = pkg_config_args("--libs");
    let compile = Command::new("clang")
        .args([
            "-std=c11",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-fsanitize=address,undefined",
        ])
        .args(&cflags)
        .arg(&probe_src)
        .args(&libs)
        .arg("-o")
        .arg(&out_bin)
        .output()
        .expect("clang must be available");
    assert!(
        compile.status.success(),
        "clang abi_probe compile failed:\n{}",
        String::from_utf8_lossy(&compile.stderr)
    );

    let run = Command::new(&out_bin).output().expect("run abi_probe");
    let _ = std::fs::remove_file(&out_bin);
    assert!(
        run.status.success(),
        "abi_probe failed (status={:?}):\n{}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );

    let stdout = String::from_utf8(run.stdout).expect("utf-8 abi_probe output");
    let mut map = BTreeMap::new();
    for line in stdout.lines() {
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    map
}

fn get_usize(map: &BTreeMap<String, String>, key: &str) -> usize {
    map.get(key)
        .unwrap_or_else(|| panic!("missing ABI probe key: {key}"))
        .parse::<usize>()
        .unwrap_or_else(|e| panic!("invalid integer for {key}: {e}"))
}

fn assert_type(map: &BTreeMap<String, String>, name: &str, size: usize, align: usize) {
    assert_eq!(
        get_usize(map, &format!("TYPE.{name}.size")),
        size,
        "sizeof({name}) mismatch"
    );
    assert_eq!(
        get_usize(map, &format!("TYPE.{name}.align")),
        align,
        "alignof({name}) mismatch"
    );
}

fn assert_field(
    map: &BTreeMap<String, String>,
    ty_name: &str,
    field: &str,
    offset: usize,
    field_size: usize,
) {
    assert_eq!(
        get_usize(map, &format!("FIELD.{ty_name}.{field}.offset")),
        offset,
        "offsetof({ty_name}, {field}) mismatch"
    );
    assert_eq!(
        get_usize(map, &format!("FIELD.{ty_name}.{field}.size")),
        field_size,
        "sizeof({ty_name}.{field}) mismatch"
    );
}

#[test]
fn ffmpeg_and_platform_abi_layouts_match_headers() {
    use ffmpeg_sys_next as ff;

    let map = run_c_abi_probe();
    for lib in ["libavformat", "libavcodec", "libavutil"] {
        let hdr = map
            .get(&format!("VERSION.{lib}.header"))
            .expect("header version");
        let rt = map
            .get(&format!("VERSION.{lib}.runtime"))
            .expect("runtime version");
        println!("{lib}: header={hdr} runtime={rt}");
        assert_eq!(
            hdr.split('.').take(2).collect::<Vec<_>>(),
            rt.split('.').take(2).collect::<Vec<_>>(),
            "{lib} header/runtime ABI mismatch"
        );
    }

    assert_type(&map, "AVFrame", size_of::<ff::AVFrame>(), align_of::<ff::AVFrame>());
    assert_field(&map, "AVFrame", "data", offset_of!(ff::AVFrame, data), size_of::<[*mut u8; 8]>());
    assert_field(&map, "AVFrame", "linesize", offset_of!(ff::AVFrame, linesize), size_of::<[libc::c_int; 8]>());
    assert_field(&map, "AVFrame", "width", offset_of!(ff::AVFrame, width), size_of::<libc::c_int>());
    assert_field(&map, "AVFrame", "height", offset_of!(ff::AVFrame, height), size_of::<libc::c_int>());
    assert_field(&map, "AVFrame", "format", offset_of!(ff::AVFrame, format), size_of::<libc::c_int>());
    assert_field(&map, "AVFrame", "crop_top", offset_of!(ff::AVFrame, crop_top), size_of::<usize>());
    assert_field(&map, "AVFrame", "crop_bottom", offset_of!(ff::AVFrame, crop_bottom), size_of::<usize>());
    assert_field(&map, "AVFrame", "crop_left", offset_of!(ff::AVFrame, crop_left), size_of::<usize>());
    assert_field(&map, "AVFrame", "crop_right", offset_of!(ff::AVFrame, crop_right), size_of::<usize>());
    assert_field(&map, "AVFrame", "color_range", offset_of!(ff::AVFrame, color_range), size_of::<ff::AVColorRange>());

    assert_type(&map, "AVIOContext", size_of::<ff::AVIOContext>(), align_of::<ff::AVIOContext>());
    assert_field(&map, "AVIOContext", "buffer", offset_of!(ff::AVIOContext, buffer), size_of::<*mut u8>());
    assert_field(&map, "AVIOContext", "opaque", offset_of!(ff::AVIOContext, opaque), size_of::<*mut libc::c_void>());
    assert_field(&map, "AVIOContext", "seekable", offset_of!(ff::AVIOContext, seekable), size_of::<libc::c_int>());
    assert_field(&map, "AVIOContext", "read_packet", offset_of!(ff::AVIOContext, read_packet), size_of::<usize>());
    assert_field(&map, "AVIOContext", "write_packet", offset_of!(ff::AVIOContext, write_packet), size_of::<usize>());
    assert_field(&map, "AVIOContext", "seek", offset_of!(ff::AVIOContext, seek), size_of::<usize>());

    assert_type(&map, "AVFormatContext", size_of::<ff::AVFormatContext>(), align_of::<ff::AVFormatContext>());
    assert_field(&map, "AVFormatContext", "pb", offset_of!(ff::AVFormatContext, pb), size_of::<*mut ff::AVIOContext>());
    assert_field(&map, "AVFormatContext", "flags", offset_of!(ff::AVFormatContext, flags), size_of::<libc::c_int>());
    assert_field(&map, "AVFormatContext", "oformat", offset_of!(ff::AVFormatContext, oformat), size_of::<*const ff::AVOutputFormat>());
    assert_field(&map, "AVFormatContext", "io_open", offset_of!(ff::AVFormatContext, io_open), size_of::<usize>());
    assert_field(&map, "AVFormatContext", "interrupt_callback", offset_of!(ff::AVFormatContext, interrupt_callback), size_of::<ff::AVIOInterruptCB>());

    assert_type(&map, "AVOutputFormat", size_of::<ff::AVOutputFormat>(), align_of::<ff::AVOutputFormat>());
    assert_field(&map, "AVOutputFormat", "flags", offset_of!(ff::AVOutputFormat, flags), size_of::<libc::c_int>());

    assert_type(&map, "AVCodecContext", size_of::<ff::AVCodecContext>(), align_of::<ff::AVCodecContext>());
    assert_field(&map, "AVCodecContext", "opaque", offset_of!(ff::AVCodecContext, opaque), size_of::<*mut libc::c_void>());
    assert_field(&map, "AVCodecContext", "get_format", offset_of!(ff::AVCodecContext, get_format), size_of::<usize>());
    assert_field(&map, "AVCodecContext", "pkt_timebase", offset_of!(ff::AVCodecContext, pkt_timebase), size_of::<ff::AVRational>());

    assert_type(&map, "AVPixFmtDescriptor", size_of::<ff::AVPixFmtDescriptor>(), align_of::<ff::AVPixFmtDescriptor>());
    assert_field(&map, "AVPixFmtDescriptor", "flags", offset_of!(ff::AVPixFmtDescriptor, flags), size_of::<u64>());
    assert_field(&map, "AVPixFmtDescriptor", "log2_chroma_w", offset_of!(ff::AVPixFmtDescriptor, log2_chroma_w), size_of::<u8>());
    assert_field(&map, "AVPixFmtDescriptor", "log2_chroma_h", offset_of!(ff::AVPixFmtDescriptor, log2_chroma_h), size_of::<u8>());

    assert_type(&map, "AVIOInterruptCB", size_of::<ff::AVIOInterruptCB>(), align_of::<ff::AVIOInterruptCB>());
    assert_field(&map, "AVIOInterruptCB", "callback", offset_of!(ff::AVIOInterruptCB, callback), size_of::<usize>());
    assert_field(&map, "AVIOInterruptCB", "opaque", offset_of!(ff::AVIOInterruptCB, opaque), size_of::<*mut libc::c_void>());

    #[cfg(ffmpeg_9_0)]
    {
        assert_type(&map, "AVBSFContext", size_of::<ff::AVBSFContext>(), align_of::<ff::AVBSFContext>());
        assert_field(&map, "AVBSFContext", "av_class", offset_of!(ff::AVBSFContext, av_class), size_of::<usize>());
        assert_field(&map, "AVBSFContext", "filter", offset_of!(ff::AVBSFContext, filter), size_of::<usize>());
        assert_field(&map, "AVBSFContext", "priv_data", offset_of!(ff::AVBSFContext, priv_data), size_of::<usize>());
        assert_field(&map, "AVBSFContext", "par_in", offset_of!(ff::AVBSFContext, par_in), size_of::<usize>());
        assert_field(&map, "AVBSFContext", "par_out", offset_of!(ff::AVBSFContext, par_out), size_of::<usize>());
        assert_field(&map, "AVBSFContext", "time_base_in", offset_of!(ff::AVBSFContext, time_base_in), size_of::<ff::AVRational>());
        assert_field(&map, "AVBSFContext", "time_base_out", offset_of!(ff::AVBSFContext, time_base_out), size_of::<ff::AVRational>());
    }

    #[cfg(target_os = "macos")]
    {
        assert_type(&map, "timespec", size_of::<libc::timespec>(), align_of::<libc::timespec>());
        assert_field(&map, "timespec", "tv_sec", offset_of!(libc::timespec, tv_sec), size_of::<libc::time_t>());
        assert_field(&map, "timespec", "tv_nsec", offset_of!(libc::timespec, tv_nsec), size_of::<libc::c_long>());

        assert_type(&map, "kevent", size_of::<libc::kevent>(), align_of::<libc::kevent>());
        assert_field(&map, "kevent", "ident", offset_of!(libc::kevent, ident), size_of::<usize>());
        assert_field(&map, "kevent", "filter", offset_of!(libc::kevent, filter), size_of::<i16>());
        assert_field(&map, "kevent", "flags", offset_of!(libc::kevent, flags), size_of::<u16>());
        assert_field(&map, "kevent", "fflags", offset_of!(libc::kevent, fflags), size_of::<u32>());
        assert_field(&map, "kevent", "data", offset_of!(libc::kevent, data), size_of::<isize>());
        assert_field(&map, "kevent", "udata", offset_of!(libc::kevent, udata), size_of::<*mut libc::c_void>());
        println!(
            "macos kevent: C align={} libc::kevent align={} size={}",
            get_usize(&map, "TYPE.kevent.align"),
            align_of::<libc::kevent>(),
            size_of::<libc::kevent>()
        );
    }
}
