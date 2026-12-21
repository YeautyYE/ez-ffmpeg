//! The **core** module provides the foundational building blocks for configuring and running FFmpeg
//! pipelines. It encompasses:
//!
//! - **Input & Output Handling** (in [`context`]): Structures and logic (`Input`, `Output`) for
//!   specifying where media data originates and where it should be written.
//! - **Filter Descriptions**: Define filter graphs with `FilterComplex` or attach custom [`FrameFilter`](filter::frame_filter::FrameFilter)
//!   implementations at the input/output stage.
//! - **Stream and Device Queries** (in [`stream_info`] and [`device`]): Utilities for retrieving
//!   information about media streams and available input devices.
//! - **Hardware Acceleration** (in [`hwaccel`]): Enumerate/configure GPU-accelerated codecs (CUDA, VAAPI, etc.).
//! - **Codec Discovery** (in [`codec`]): List encoders/decoders supported by FFmpeg.
//! - **Custom Filters** (in [`filter`]): Implement user-defined [`FrameFilter`](filter::frame_filter::FrameFilter) logic for frames.
//! - **Lifecycle Orchestration** (in [`scheduler`]): [`FfmpegScheduler`](scheduler::ffmpeg_scheduler::FfmpegScheduler) that runs the configured pipeline
//!   (synchronously or asynchronously if the `async` feature is enabled).
//!
//! # Submodules
//!
//! - [`context`]: Houses [`FfmpegContext`](context::ffmpeg_context::FfmpegContext)—the central struct for assembling inputs, outputs, and filters.
//! - [`scheduler`]: Defines [`FfmpegScheduler`](scheduler::ffmpeg_scheduler::FfmpegScheduler), managing the execution of an `FfmpegContext` pipeline.
//! - [`container_info`]: Utilities to extract information about the container, such as duration and format details.
//! - [`stream_info`]: Inspect media streams (e.g., find video/audio streams in a file).
//! - [`device`]: Query audio/video input devices (cameras, microphones, etc.) on various platforms.
//! - [`hwaccel`]: Helpers for hardware-accelerated encoding/decoding setup.
//! - [`codec`]: Tools to discover which encoders/decoders your FFmpeg build supports.
//! - [`filter`]: Query FFmpeg's built-in filters and infrastructure for building custom frame-processing filters.
//!
//! # Example Workflow
//!
//! 1. **Build a context** using [`FfmpegContext::builder()`](crate::core::context::ffmpeg_context::FfmpegContext::builder)
//!    specifying your input, any filters, and your output.
//! 2. **Create a scheduler** with [`FfmpegScheduler::new`](crate::core::scheduler::ffmpeg_scheduler::FfmpegScheduler::new),
//!    then call `.start()` to begin processing.
//! 3. **Wait** (or `.await` if `async` feature is enabled) for the job to complete. Use the returned
//!    `Result` to detect success or failure.
//!
//! # Example
//! ```rust,ignore
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // 1. Build an FfmpegContext with an input, a simple filter, and an output
//!     let context = FfmpegContext::builder()
//!         .input("test.mp4")
//!         .filter_desc("hue=s=0") // Example: desaturate video
//!         .output("output.mp4")
//!         .build()?;
//!
//!     // 2. Create a scheduler and start the job
//!     let scheduler = FfmpegScheduler::new(context).start()?;
//!
//!     // 3. Block until it's finished
//!     scheduler.wait()?;
//!     Ok(())
//! }
//! ```

/// The **context** module provides tools for assembling an entire FFmpeg pipeline,
/// culminating in the [`FfmpegContext`](context::ffmpeg_context::FfmpegContext). This includes:
///
/// - **Inputs**: [`Input`](context::input::Input) objects representing files, URLs, or custom I/O callbacks.
/// - **Outputs**: [`Output`](context::output::Output) objects representing target files, streams, or custom sinks.
/// - **Filter Descriptions**: Simple inline filters via `filter_desc` or more complex
///   [`FilterComplex`](context::filter_complex::FilterComplex) graphs.
/// - **Builders**: e.g., [`FfmpegContextBuilder`](context::ffmpeg_context_builder::FfmpegContextBuilder) for constructing a complete context
///   with multiple inputs, outputs, and filter settings.
///
/// Once you’ve built an [`FfmpegContext`](context::ffmpeg_context::FfmpegContext), you can execute it via the [`FfmpegScheduler`](scheduler::ffmpeg_scheduler::FfmpegScheduler).
///
/// # Example
///
/// ```rust,ignore
/// // Build an FFmpeg context with one input, some filter settings, and one output.
/// let context = FfmpegContext::builder()
///     .input("test.mp4")
///     .filter_desc("hue=s=0")
///     .output("output.mp4")
///     .build()
///     .unwrap();
/// // The context now holds all info needed for an FFmpeg job.
/// ```
pub mod context;

/// Push raw video frames from Rust code into a full FFmpeg pipeline
/// ([`VideoWriter`](writer::VideoWriter)).
pub mod writer;

/// Frame-push inputs with per-frame timestamps
/// ([`FramePushSource`](frame_push::FramePushSource)): the context-level
/// sibling of [`VideoWriter`](writer::VideoWriter).
pub mod frame_push;

/// Display matrix helpers shared by stream probing and filter graph setup.
pub(crate) mod display;

/// The **scheduler** module orchestrates the execution of a configured [`FfmpegContext`](context::ffmpeg_context::FfmpegContext).
/// It provides the [`FfmpegScheduler`](scheduler::ffmpeg_scheduler::FfmpegScheduler) struct, which:
///
/// - **Starts** the FFmpeg pipeline via [`FfmpegScheduler::start()`](scheduler::ffmpeg_scheduler::FfmpegScheduler<crate::core::scheduler::ffmpeg_scheduler::Initialization>::start()).
/// - **Manages** thread or subprocess creation, ensuring all streams and filters run.
/// - **Waits** for completion (blocking or asynchronous, depending on whether the `async` feature is enabled).
/// - **Returns** the final result, indicating success or failure.
///
/// # Synchronous Example
///
/// ```rust,ignore
/// let context = FfmpegContext::builder()
///     .input("test.mp4")
///     .filter_desc("hue=s=0")
///     .output("output.mp4")
///     .build()
///     .unwrap();
///
/// let result = FfmpegScheduler::new(context)
///     .start()
///     .unwrap()
///     .wait();
///
/// assert!(result.is_ok(), "FFmpeg job failed unexpectedly");
/// ```
///
/// # Asynchronous Example (requires `async` feature)
///
/// ```rust,ignore
/// #[tokio::main]
/// async fn main() {
///     let context = FfmpegContext::builder()
///         .input("test.mp4")
///         .output("output.mp4")
///         .build()
///         .unwrap();
///
///     let mut scheduler = FfmpegScheduler::new(context)
///         .start()
///         .expect("Failed to start FFmpeg job");
///
///     // Asynchronous wait
///     scheduler.await.expect("FFmpeg job failed unexpectedly");
/// }
/// ```
pub mod scheduler;

/// The **container_info** module provides utilities for retrieving metadata related to the media container,
/// such as duration, format, and other general properties of the media file.
///
/// This module helps to query the overall properties of a media container file (e.g., `.mp4`, `.avi`, `.mkv`)
/// without diving into individual streams (audio, video, etc.). It is useful when you need information
/// about the file as a whole, such as total duration, format type, and container-specific properties.
///
/// # Examples
///
/// ```rust,ignore
/// // Retrieve the duration in microseconds for the media file "test.mp4"
/// let duration = get_duration_us("test.mp4").unwrap();
/// println!("Duration: {} us", duration);
///
/// // Retrieve the format name for "test.mp4"
/// let format = get_format("test.mp4").unwrap();
/// println!("Format: {}", format);
///
/// // Retrieve the metadata for "test.mp4"
/// let metadata = get_metadata("test.mp4").unwrap();
/// for (key, value) in metadata {
///     println!("{}: {}", key, value);
/// }
/// ```
///
/// These helper functions return the container-level metadata, and they handle any errors that may arise
/// (e.g., if the file can't be opened or if there is an issue reading the data).
pub mod container_info;

/// The **stream_info** module provides utilities to retrieve detailed information
/// about media streams (video, audio, and more) from an input source (e.g., a local file
/// path, an RTMP URL, etc.). It queries FFmpeg for metadata regarding stream types, codec
/// parameters, duration, and other relevant details.
///
/// # Examples
///
/// ```rust,ignore
/// // Retrieve information about the first video stream in "test.mp4"
/// let maybe_video_info = find_video_stream_info("test.mp4").unwrap();
/// if let Some(video_info) = maybe_video_info {
///     println!("Found video stream: {:?}", video_info);
/// } else {
///     println!("No video stream found.");
/// }
///
/// // Retrieve information about the first audio stream in "test.mp4"
/// let maybe_audio_info = find_audio_stream_info("test.mp4").unwrap();
/// if let Some(audio_info) = maybe_audio_info {
///     println!("Found audio stream: {:?}", audio_info);
/// } else {
///     println!("No audio stream found.");
/// }
///
/// // Retrieve information about all streams (video, audio, etc.) in "test.mp4"
/// let all_infos = find_all_stream_infos("test.mp4").unwrap();
/// println!("Total streams found: {}", all_infos.len());
/// for info in all_infos {
///     println!("{:?}", info);
/// }
/// ```
///
/// These helper functions return `Result<Option<StreamInfo>, Error>` or `Result<Vec<StreamInfo>, Error>`
/// depending on the call, allowing you to differentiate between "no stream found" (returns `Ok(None)`)
/// and encountering an actual error (returns `Err(...)`).
pub mod stream_info;

/// The **packet_scanner** module provides a lightweight packet-level scanner for media files.
///
/// Unlike the full demuxing pipeline, `PacketScanner` iterates over raw demuxed packets
/// without any decoding. This is useful for inspecting packet metadata such as timestamps,
/// keyframe flags, sizes, and stream indices.
///
/// # Examples
///
/// ```rust,ignore
/// use ez_ffmpeg::packet_scanner::PacketScanner;
///
/// let mut scanner = PacketScanner::open("test.mp4")?;
/// for packet in scanner.packets() {
///     let packet = packet?;
///     println!(
///         "stream={} pts={:?} size={} keyframe={}",
///         packet.stream_index(),
///         packet.pts(),
///         packet.size(),
///         packet.is_keyframe(),
///     );
/// }
/// ```
pub mod packet_scanner;

/// The **packet_sink** module delivers **encoded packets** to user callbacks
/// instead of muxing them into container bytes — the packet-domain
/// counterpart of the byte-domain `write_callback` output.
///
/// Build a [`PacketSink`](packet_sink::PacketSink) (or a
/// [`PacketSink::channel`](packet_sink::PacketSink::channel) adapter) and hand
/// it to [`Output::new_by_packet_sink`](crate::Output::new_by_packet_sink).
/// The v1 strict tier is WebCodecs-aligned: avcC H.264 access units
/// (libx264, h264_nvenc, h264_videotoolbox with `bf=0`, libopenh264) and raw AAC frames with their AudioSpecificConfig. See the
/// module documentation for the callback order and the blocking-backpressure
/// contract.
pub mod packet_sink;

/// The **device** module provides cross-platform methods to query available audio and video
/// input devices on the system. Depending on the target operating system, it internally
/// delegates to different platform APIs or FFmpeg’s device capabilities:
///
/// - **macOS**: Leverages AVFoundation for enumerating devices such as cameras ("vide")
///   and microphones ("soun").
/// - **Other OSes**: Uses FFmpeg’s `avdevice` to list input devices for video and audio.
///
/// These functions can be used to programmatically discover devices before choosing one
/// for capture or recording in an FFmpeg-based pipeline.
///
/// # Examples
///
/// ```rust,ignore
/// // Query video input devices (e.g., cameras)
/// let video_devices = get_input_video_devices().unwrap();
/// for device in &video_devices {
///     println!("Available video device: {}", device);
/// }
///
/// // Query audio input devices (e.g., microphones)
/// let audio_devices = get_input_audio_devices().unwrap();
/// for device in &audio_devices {
///     println!("Available audio device: {}", device);
/// }
/// ```
///
/// # Notes
///
/// - If the query process fails (e.g., missing permissions or no devices available),
///   the functions return an appropriate error from `crate::error`.
/// - On macOS, the `AVFoundation` framework is used directly. On other platforms, FFmpeg’s
///   `avdevice` functionality is used. Implementation details differ, but the returned
///   results have a uniform format: a list of human-readable device names.
/// - For more advanced device details (e.g., supported formats or resolutions), you may need
///   to perform additional FFmpeg queries or platform-specific calls.
pub mod device;
/// The **hwaccel** module provides functionality for working with hardware-accelerated
/// codecs in FFmpeg. It allows you to detect and configure various hardware devices
/// (like NVENC, VAAPI, DXVA2, or VideoToolbox) so that FFmpeg can offload encoding or
/// decoding tasks to GPU or specialized hardware.
///
/// # Public API
///
/// - [`get_hwaccels()`](hwaccel::get_hwaccels): Enumerates the hardware acceleration backends available on the
///   current system, returning a list of [`HWAccelInfo`](hwaccel::HWAccelInfo) items. Each item contains a
///   readable name (e.g., `"cuda"`, `"vaapi"`) and the corresponding `AVHWDeviceType`.
///
/// # Example
///
/// ```rust,ignore
/// // Query hardware acceleration backends
/// let hwaccels = get_hwaccels();
/// for accel in hwaccels {
///     println!("Found HW Accel: {} (type: {:?})", accel.name, accel.hw_device_type);
/// }
/// ```
///
/// # Notes
///
/// - While only [`get_hwaccels()`](hwaccel::get_hwaccels) is directly exposed, internally the module contains
///   various helpers to initialize and manage hardware devices (e.g., `hw_device_init_from_string`).
///   These are used behind the scenes or in more advanced scenarios where explicit control
///   over device creation is required.
/// - Hardware acceleration support depends on both FFmpeg’s compilation configuration
///   and the underlying system drivers/frameworks. Not all listed accelerations may be
///   fully functional on every platform.
///
/// # Device lifetime and caching
///
/// Hardware device contexts are expensive to create — initialization loads
/// vendor drivers and libraries, with CUDA context creation the classic
/// costly case — so ez-ffmpeg manages them with a process-global cache:
///
/// - A device context is created on first use of a given configuration
///   (accel type plus device spec) and cached; later jobs requesting the
///   same configuration reuse the cached context instead of creating a
///   new one.
/// - The cache is bounded at 32 entries; adding a further distinct
///   configuration evicts the least-recently-requested one. Eviction
///   releases only the cache's own handle: the underlying FFmpeg device
///   context is reference-counted and stays alive until no codec, filter
///   graph, or frame still uses it, so eviction never affects a running
///   job.
/// - All cache-owned handles are released at process exit.
///
/// There is deliberately no idle-timeout release: recreation is the
/// expensive direction, so a cached context is kept until the 32-entry
/// bound evicts it or the process exits (the ffmpeg CLI likewise keeps
/// its devices until final cleanup).
pub mod hwaccel;

/// The **codec** module provides helpers for enumerating and querying FFmpeg’s
/// available audio/video **encoders** and **decoders**. This can be useful for
/// discovering which codecs are supported in your current FFmpeg build, along
/// with their core attributes.
///
/// # Public API
///
/// - [`get_encoders()`](codec::get_encoders): Returns a list of [`CodecInfo`](codec::CodecInfo) representing all
///   encoders (e.g., H.264, AAC) recognized by FFmpeg.
/// - [`get_decoders()`](codec::get_decoders): Returns a list of [`CodecInfo`](codec::CodecInfo) representing all
///   decoders (e.g., H.264, AAC) recognized by FFmpeg.
///
/// # Example
///
/// ```rust,ignore
/// // List all available encoders
/// let encoders = get_encoders();
/// for enc in &encoders {
///     println!("Encoder: {} - {}", enc.codec_name, enc.codec_long_name);
/// }
///
/// // List all available decoders
/// let decoders = get_decoders();
/// for dec in &decoders {
///     println!("Decoder: {} - {}", dec.codec_name, dec.codec_long_name);
/// }
/// ```
///
/// # Data Structures
///
/// - [`CodecInfo`](codec::CodecInfo): Contains user-friendly fields such as:
///   - `codec_name` / `codec_long_name`
///   - `desc_name`: The descriptor name from FFmpeg.
///   - `media_type` (audio/video/subtitle, etc.)
///   - `codec_id` (internal FFmpeg ID)
///   - `codec_capabilities` (bitmask indicating codec features)
///
/// # Notes
///
/// - The underlying `Codec` struct is for internal usage only (`pub(crate)`,
///   not part of the documented API), bridging to the raw FFmpeg APIs. In most
///   cases, you only need the higher-level [`CodecInfo`](codec::CodecInfo)
///   data from the public functions above.
/// - The available encoders/decoders can vary depending on your FFmpeg build
///   and any external libraries installed on the system.
pub mod codec;

/// The **capabilities** module provides lightweight probes for what the
/// linked FFmpeg build contains — muxers, codecs, filters, and I/O
/// protocols. Use these before configuring outputs that depend on optional
/// components (e.g. `whip`, `srt`, `libx264`) to fail fast with an
/// actionable error instead of a mid-pipeline failure.
///
/// # Public API
///
/// - [`is_muxer_available()`](capabilities::is_muxer_available): Checks for a
///   muxer by short name (e.g. `"matroska"`, `"mpegts"`, `"whip"`).
/// - [`is_output_protocol_available()`](capabilities::is_output_protocol_available):
///   Checks for an I/O protocol that supports writing (e.g. `"file"`, `"srt"`).
/// - [`is_input_protocol_available()`](capabilities::is_input_protocol_available):
///   Checks for an I/O protocol that supports reading (e.g. `"file"`, `"https"`).
/// - [`is_encoder_available()`](capabilities::is_encoder_available): Exact-name
///   encoder probe (registered ≠ runtime-ready for hardware wrappers).
/// - [`is_decoder_available()`](capabilities::is_decoder_available): Exact-name
///   decoder probe.
/// - [`is_filter_available()`](capabilities::is_filter_available): Filter probe
///   (same answer as [`hwaccel::is_filter_available`]).
/// - [`is_filter_option_available()`](capabilities::is_filter_option_available):
///   Filter-option probe (name + option, including child classes such as
///   SwsContext `intent`). Compiled-in ≠ the option performs a color transform.
///
/// # Example
///
/// ```rust,ignore
/// if !ez_ffmpeg::capabilities::is_muxer_available("whip") {
///     eprintln!("this FFmpeg build lacks the whip muxer");
/// }
/// ```
///
/// # Notes
///
/// - A `true` result only means the component is registered in the linked
///   FFmpeg build; device/driver readiness, TLS backends, endpoint
///   compatibility, and network reachability are separate concerns.
/// - Muxer names and protocol names are separate namespaces (the `srt`
///   muxer is the SubRip subtitle format, not the SRT streaming protocol).
pub mod capabilities;

/// The **filter** module provides a flexible framework for custom frame processing
/// within the FFmpeg pipeline, along with the ability to query FFmpeg's built-in filters.
/// It introduces the [`FrameFilter`](filter::frame_filter::FrameFilter) trait, which defines how to apply transformations
/// (e.g., scaling, color adjustments, GPU-accelerated effects) to decoded frames.
/// You can attach these filters to either the input or the output side
/// (depending on your desired pipeline design) so that frames are automatically
/// processed in your FFmpeg workflow.
///
/// # FFmpeg Built-in Filters
///
/// ```rust,ignore
/// use ez_ffmpeg::core::filter::get_filters;
///
/// // Query available FFmpeg filters
/// let filters = get_filters();
/// for filter in filters {
///     println!("Filter: {} - {}", filter.name, filter.description);
/// }
/// ```
///
/// # Defining and Using a Custom Filter
///
/// Below is a minimal example showing how to implement a custom filter and attach it to
/// an `Output` so that every frame is processed before encoding. You could likewise
/// attach it to an `Input` if you want the frames processed immediately after decoding.
///
/// ```rust,ignore
///
/// // 1. Define your custom filter by implementing the FrameFilter trait.
/// struct FlipFilter;
///
/// impl FrameFilter for FlipFilter {
///     fn media_type(&self) -> AVMediaType {
///         // This filter operates on video frames.
///         AVMediaType::AVMEDIA_TYPE_VIDEO
///     }
///
///     fn filter_frame(
///         &mut self,
///         mut frame: Frame,
///         _ctx: &mut FrameFilterContext,
///     ) -> Result<Option<Frame>, Box<dyn std::error::Error + Send + Sync>> {
///         // Forward an end-of-stream flush marker straight through.
///         if ez_ffmpeg::util::ffmpeg_utils::frame_is_eof_marker(&frame) {
///             return Ok(Some(frame));
///         }
///
///         // Here you would implement the logic to transform the frame.
///         // As a trivial example, we just return the original frame.
///         // (Replace this with your actual transformation code.)
///
///         Ok(Some(frame))
///     }
/// }
///
/// fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // 2. Create a pipeline builder for video frames.
///     let mut pipeline_builder: FramePipelineBuilder = AVMediaType::AVMEDIA_TYPE_VIDEO.into();
///
///     // 3. Add your custom filter to the pipeline, giving it a unique name.
///     pipeline_builder = pipeline_builder.filter("flip-filter", Box::new(FlipFilter));
///
///     // 4. Attach the pipeline to an Output (could also attach to an Input).
///     let mut output: Output = "output.mp4".into();
///     output.add_frame_pipeline(pipeline_builder);
///
///     // 5. Build the FFmpeg context with both input and output.
///     let context = FfmpegContext::builder()
///         .input("input.mp4")
///         .output(output)
///         .build()?;
///
///     // 6. Run the FFmpeg job via the scheduler.
///     FfmpegScheduler::new(context)
///         .start()?
///         .wait()?;
///
///     Ok(())
/// }
/// ```
///
/// In this example:
/// 1. We define a **`FlipFilter`** that implements the [`FrameFilter`](filter::frame_filter::FrameFilter) trait and specifies
///    `AVMediaType::AVMEDIA_TYPE_VIDEO`.
/// 2. We create a **`FramePipelineBuilder`** for `VIDEO` frames and add our filter to it.
/// 3. We attach that pipeline to the **`Output`** configuration, so frames will be processed
///    (in this case, “flipped”) before encoding.
/// 4. Finally, we build the FFmpeg context and run it with the **`FfmpegScheduler`**.
///
/// # More Advanced Filters
///
/// For a more complex, GPU-accelerated example, see the wgpu-based filters in the
/// `wgpu_filter` module (feature `"wgpu"`). There, you can use custom WGSL fragment
/// shaders to apply sophisticated transformations or visual effects on video frames.
/// (The former `opengl` module remains available but is deprecated.)
///
/// # Trait Overview
///
/// The [`FrameFilter`](filter::frame_filter::FrameFilter) trait exposes several methods you can override:
/// - [`FrameFilter::media_type()`](filter::frame_filter::FrameFilter::media_type): Indicates which media type (video, audio, etc.) this filter handles.
/// - [`FrameFilter::init()`](filter::frame_filter::FrameFilter::init): Called once when the filter is first created (e.g., allocate resources).
/// - [`FrameFilter::filter_frame()`](filter::frame_filter::FrameFilter::filter_frame): The primary method for transforming an incoming frame.
/// - [`FrameFilter::request_frame()`](filter::frame_filter::FrameFilter::request_frame): If your filter generates frames on its own, you can override this.
/// - [`FrameFilter::uninit()`](filter::frame_filter::FrameFilter::uninit): Called during cleanup when the filter is removed or the pipeline ends.
///
/// By chaining multiple filters in a pipeline, you can create sophisticated processing
/// chains for your media data.
pub mod filter;

/// The **metadata** module provides internal metadata handling for FFmpeg operations.
///
/// **Internal Use Only**: This module contains unsafe FFmpeg C API wrappers.
/// Users should use the safe public API on `Output` instead:
/// - `Output::add_metadata()` for global metadata
/// - `Output::add_stream_metadata()` for stream metadata
/// - `Output::map_metadata_from_input()` for metadata mapping
/// - `Output::disable_auto_copy_metadata()` for controlling auto-copy
///
/// # Example
/// ```rust,ignore
/// let output = Output::from("output.mp4")
///     .add_metadata("title", "My Video")
///     .add_metadata("author", "John Doe")
///     .add_stream_metadata("v:0", "language", "eng")?;
/// ```
pub(crate) mod metadata;

/// Pure-Rust video plane geometry validation aligned with FFmpeg's
/// `libavutil/frame.h` (`data[]` / `linesize[]`) and `libavutil/imgutils.h`
/// (`bytewidth`, `height`, `AV_CEIL_RSHIFT`).
pub(crate) mod blend_math;
pub(crate) mod ffi_slice;
pub(crate) mod plane_layout;

/// The **analysis** module surfaces typed detection results: native Rust crop /
/// letterbox detection plus FFmpeg metadata from `blackdetect`,
/// `silencedetect`, `scdet`, and `ebur128`.
pub mod analysis;

/// The **recipes** module provides one-shot helpers for common workflows
/// (thumbnails/sprite sheets, animated GIF export, HLS ABR ladders) built on
/// top of the ez-ffmpeg builder. The raw `filter_desc` escape hatch remains
/// available for anything these do not cover.
pub mod recipes;

pub mod frame_export;

#[cfg(feature = "cli")]
pub mod cli;

static INIT_FFMPEG: std::sync::Once = std::sync::Once::new();

extern "C" fn cleanup() {
    if let Err(payload) = std::panic::catch_unwind(|| {
        hwaccel::hw_device_free_all();
        // SAFETY: process-exit cleanup after schedulers stop; see TCB-FFI-010.
        unsafe {
            ffmpeg_sys_next::avformat_network_deinit();
        }
    }) {
        crate::core::packet_sink::dispose_panic_payload(payload);
    }
}

// C adjusts an array-typed `va_list` parameter to a pointer. Bindgen preserves
// that adjustment in FFmpeg's function signatures, while its public `va_list`
// alias remains the original one-element array. Extract the generated element
// type so the callback follows the same ABI without naming bindgen internals.
#[cfg(any(
    all(target_arch = "powerpc", not(target_os = "uefi"), not(windows)),
    target_arch = "s390x",
    all(target_arch = "x86_64", not(target_os = "uefi"), not(windows)),
))]
trait VaListArray {
    type Element;
}

#[cfg(any(
    all(target_arch = "powerpc", not(target_os = "uefi"), not(windows)),
    target_arch = "s390x",
    all(target_arch = "x86_64", not(target_os = "uefi"), not(windows)),
))]
impl<T, const N: usize> VaListArray for [T; N] {
    type Element = T;
}

#[cfg(any(
    all(target_arch = "powerpc", not(target_os = "uefi"), not(windows)),
    target_arch = "s390x",
    all(target_arch = "x86_64", not(target_os = "uefi"), not(windows)),
))]
type VaListType = *mut <ffmpeg_sys_next::va_list as VaListArray>::Element;

#[cfg(not(any(
    all(target_arch = "powerpc", not(target_os = "uefi"), not(windows)),
    target_arch = "s390x",
    all(target_arch = "x86_64", not(target_os = "uefi"), not(windows)),
)))]
type VaListType = ffmpeg_sys_next::va_list;

/// Log target used for every message forwarded from FFmpeg, so applications
/// can tune FFmpeg's verbosity independently of ez-ffmpeg's own logs,
/// e.g. `RUST_LOG=ez_ffmpeg=info,ez_ffmpeg::ffmpeg=warn`.
pub const FFMPEG_LOG_TARGET: &str = "ez_ffmpeg::ffmpeg";

/// Highest FFmpeg log level forwarded to the Rust `log` facade.
/// Defaults to [`FfmpegLogLevel::Info`], matching the historical behavior.
static FFMPEG_LOG_MAX_LEVEL: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(ffmpeg_sys_next::AV_LOG_INFO);

/// Verbosity levels of the FFmpeg logging system (mirrors `AV_LOG_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FfmpegLogLevel {
    Quiet,
    Panic,
    Fatal,
    Error,
    Warning,
    Info,
    Verbose,
    Debug,
    Trace,
}

impl FfmpegLogLevel {
    fn to_av_level(self) -> libc::c_int {
        match self {
            FfmpegLogLevel::Quiet => ffmpeg_sys_next::AV_LOG_QUIET,
            FfmpegLogLevel::Panic => ffmpeg_sys_next::AV_LOG_PANIC,
            FfmpegLogLevel::Fatal => ffmpeg_sys_next::AV_LOG_FATAL,
            FfmpegLogLevel::Error => ffmpeg_sys_next::AV_LOG_ERROR,
            FfmpegLogLevel::Warning => ffmpeg_sys_next::AV_LOG_WARNING,
            FfmpegLogLevel::Info => ffmpeg_sys_next::AV_LOG_INFO,
            FfmpegLogLevel::Verbose => ffmpeg_sys_next::AV_LOG_VERBOSE,
            FfmpegLogLevel::Debug => ffmpeg_sys_next::AV_LOG_DEBUG,
            FfmpegLogLevel::Trace => ffmpeg_sys_next::AV_LOG_TRACE,
        }
    }
}

/// Sets the highest FFmpeg log level forwarded to the `log` facade
/// (under the [`FFMPEG_LOG_TARGET`] target).
///
/// Messages above this level are dropped before any formatting work.
/// Defaults to [`FfmpegLogLevel::Info`]; raise to [`FfmpegLogLevel::Trace`]
/// to receive FFmpeg's debug/trace diagnostics (they map to `log::trace!`),
/// or lower to [`FfmpegLogLevel::Error`] to keep only errors.
pub fn set_ffmpeg_log_level(level: FfmpegLogLevel) {
    FFMPEG_LOG_MAX_LEVEL.store(level.to_av_level(), std::sync::atomic::Ordering::Relaxed);
}

fn av_level_to_rust(level: libc::c_int) -> log::Level {
    if level <= ffmpeg_sys_next::AV_LOG_ERROR {
        log::Level::Error
    } else if level <= ffmpeg_sys_next::AV_LOG_WARNING {
        log::Level::Warn
    } else if level <= ffmpeg_sys_next::AV_LOG_INFO {
        log::Level::Info
    } else if level <= ffmpeg_sys_next::AV_LOG_VERBOSE {
        log::Level::Debug
    } else {
        log::Level::Trace
    }
}

/// Shared formatting state for [`ffmpeg_log_callback`].
///
/// `print_prefix` must survive across invocations: FFmpeg emits partial log
/// lines (not ending in '\n') and uses this flag to decide whether the next
/// chunk starts a new prefixed line; a per-call flag broke multi-part
/// messages. The same lock serializes `av_log_format_line` across threads
/// and carries the duplicate-folding state (`AV_LOG_SKIP_REPEATED`
/// semantics), mirroring FFmpeg's own default callback (libavutil/log.c).
struct FfmpegLogState {
    print_prefix: libc::c_int,
    last_level: libc::c_int,
    repeated: u64,
    last_msg: String,
}

static FFMPEG_LOG_STATE: std::sync::Mutex<FfmpegLogState> = std::sync::Mutex::new(FfmpegLogState {
    print_prefix: 1,
    last_level: ffmpeg_sys_next::AV_LOG_INFO,
    repeated: 0,
    last_msg: String::new(),
});

struct DeferredFfmpegLog {
    level: log::Level,
    message: String,
}

thread_local! {
    static DEFERRED_FFMPEG_LOGS: std::cell::RefCell<Vec<Vec<DeferredFfmpegLog>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Defers FFmpeg callback records on this thread until [`flush`](Self::flush).
/// Hardware-device creation uses this while holding its process-wide init
/// lock because FFmpeg may log synchronously from inside the create call.
pub(crate) struct FfmpegLogScope {
    active: bool,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

pub(crate) fn defer_ffmpeg_logs() -> FfmpegLogScope {
    DEFERRED_FFMPEG_LOGS.with(|stacks| stacks.borrow_mut().push(Vec::new()));
    FfmpegLogScope {
        active: true,
        _thread_bound: std::marker::PhantomData,
    }
}

impl FfmpegLogScope {
    /// Releases the deferral scope and emits its records in callback order.
    /// Nested scopes append to their parent; only the outermost scope reaches
    /// the user logger.
    pub(crate) fn flush(mut self) {
        let records = DEFERRED_FFMPEG_LOGS.with(|stacks| {
            let mut stacks = stacks.borrow_mut();
            let records = stacks.pop().expect("FFmpeg log deferral scope is active");
            if let Some(parent) = stacks.last_mut() {
                parent.extend(records);
                Vec::new()
            } else {
                records
            }
        });
        self.active = false;

        for record in records {
            log::log!(target: FFMPEG_LOG_TARGET, record.level, "{}", record.message);
        }
    }
}

impl Drop for FfmpegLogScope {
    fn drop(&mut self) {
        if self.active {
            // Unwinding a protected operation must first release its lock;
            // dispatching arbitrary logger code from this Drop could mask the
            // original panic or abort on a second panic.
            DEFERRED_FFMPEG_LOGS.with(|stacks| {
                stacks.borrow_mut().pop();
            });
        }
    }
}

fn defer_ffmpeg_log(level: log::Level, args: std::fmt::Arguments<'_>) -> bool {
    DEFERRED_FFMPEG_LOGS
        .try_with(|stacks| {
            let mut stacks = stacks.borrow_mut();
            let Some(records) = stacks.last_mut() else {
                return false;
            };
            records.push(DeferredFfmpegLog {
                level,
                message: args.to_string(),
            });
            true
        })
        .unwrap_or(false) // fallback-ok: thread-local storage may be torn down during exit
}

unsafe extern "C" fn ffmpeg_log_callback(
    ptr: *mut libc::c_void,
    level: libc::c_int,
    fmt: *const libc::c_char,
    args: VaListType,
) {
    // Cheap early exits before any formatting: av_vlog does not filter by
    // level for custom callbacks, so verbose/debug/trace chatter would
    // otherwise be vsnprintf-formatted only to be thrown away.
    if level > FFMPEG_LOG_MAX_LEVEL.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let rust_level = av_level_to_rust(level);
    if rust_level > log::max_level() {
        return;
    }

    // A panicked holder cannot exist (no panicking code below), but never
    // propagate poisoning out of an extern "C" callback.
    let mut state = FFMPEG_LOG_STATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    let mut buffer = [0u8; 1024];
    ffmpeg_sys_next::av_log_format_line(
        ptr,
        level,
        fmt,
        args,
        buffer.as_mut_ptr() as *mut libc::c_char,
        buffer.len() as libc::c_int,
        &mut state.print_prefix,
    );

    buffer[buffer.len() - 1] = 0;
    let Ok(msg) = std::ffi::CStr::from_bytes_until_nul(&buffer) else {
        return;
    };
    let Ok(msg) = msg.to_str() else {
        return;
    };
    let trimmed_msg = msg.trim_end_matches(['\n', '\r']);

    // Fold consecutive duplicates, like ffmpeg CLI's AV_LOG_SKIP_REPEATED
    // (e.g. per-frame h264 decode errors after a mid-GOP seek).
    if level == state.last_level && trimmed_msg == state.last_msg {
        state.repeated = state.repeated.saturating_add(1);
        return;
    }
    let flush_repeated = if state.repeated > 0 {
        Some((av_level_to_rust(state.last_level), state.repeated))
    } else {
        None
    };
    state.repeated = 0;
    state.last_level = level;
    state.last_msg.clear();
    state.last_msg.push_str(trimmed_msg);

    // Emit outside the lock: a logger backend may itself call into FFmpeg
    // (re-entering this callback and self-deadlocking the Mutex) or panic
    // (which must not unwind while the state lock is held).
    drop(state);

    let emitted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if let Some((repeated_level, repeated)) = flush_repeated {
            if !defer_ffmpeg_log(
                repeated_level,
                format_args!("FFmpeg: last message repeated {} times", repeated),
            ) {
                log::log!(
                    target: FFMPEG_LOG_TARGET,
                    repeated_level,
                    "FFmpeg: last message repeated {} times",
                    repeated
                );
            }
        }
        if !defer_ffmpeg_log(rust_level, format_args!("FFmpeg: {}", trimmed_msg)) {
            log::log!(target: FFMPEG_LOG_TARGET, rust_level, "FFmpeg: {}", trimmed_msg);
        }
    }));
    if let Err(payload) = emitted {
        // A logger backend is user code. Keep its unwind inside this C
        // callback, and publish the failure when FFmpeg called us from a
        // scheduler-owned worker.
        let reported = std::panic::catch_unwind(|| {
            crate::util::thread_synchronizer::report_worker_callback_panic();
        });
        if let Err(report_payload) = reported {
            crate::core::packet_sink::dispose_panic_payload(report_payload);
        }
        crate::core::packet_sink::dispose_panic_payload(payload);
    }
}

fn initialize_ffmpeg() {
    let mut first_init = false;
    INIT_FFMPEG.call_once(|| {
        unsafe {
            libc::atexit(cleanup as extern "C" fn());
            ffmpeg_sys_next::avdevice_register_all();
            ffmpeg_sys_next::avformat_network_init();
            ffmpeg_sys_next::av_log_set_callback(Some(ffmpeg_log_callback));
        }
        first_init = true;
    });
    // Log AFTER call_once: a panicking logger backend must not poison the
    // Once (which would permanently fail every later FFmpeg entry point),
    // and a logger that re-enters this crate must not deadlock the
    // initializer. Same emit-outside-the-lock policy as ffmpeg_log_callback.
    if first_init {
        log::info!("FFmpeg initialized.");
    }
}
