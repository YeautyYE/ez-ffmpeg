use crate::filter::frame_pipeline::FramePipeline;
use std::collections::HashMap;

// Note: Input is Send if all callback fields are Send.
// We require `+ Send` on callback types to ensure this.
// Input is !Sync because FnMut callbacks require exclusive access.

/// One media source of an FFmpeg job: a URL/path (local file, `rtmp://`,
/// `http://`, capture device, ...) or a custom read callback, plus per-input
/// options — input format, start/stop offsets, hardware acceleration,
/// stream looping, and an optional post-decode [`FramePipeline`].
///
/// Anything convertible into an `Input` (a `&str`/`String` URL, a boxed read
/// callback) can be passed to the [`FfmpegContext`](crate::FfmpegContext)
/// builder directly; start from [`Input::new`] or the `From` conversions
/// when you need the `set_*` options.
pub struct Input {
    /// The URL of the input source.
    ///
    /// This specifies the source from which the input stream is obtained. It can be:
    /// - A local file path (e.g., `file:///path/to/video.mp4`).
    /// - A network stream (e.g., `rtmp://example.com/live/stream`).
    /// - Any other URL supported by FFmpeg (e.g., `http://example.com/video.mp4`, `udp://...`).
    ///
    /// The URL must be valid. If the URL is invalid or unsupported,
    /// the library will return an error when attempting to open the input stream.
    pub(crate) url: Option<String>,

    /// A callback function for custom data reading.
    ///
    /// The `read_callback` function allows you to provide custom logic for feeding data into
    /// the input stream. This is useful for scenarios where the input does not come directly
    /// from a standard source (like a file or URL), but instead from a custom data source,
    /// such as an in-memory buffer or a custom network stream.
    ///
    /// ### Parameters:
    /// - `buf: &mut [u8]`: A mutable buffer into which the data should be written.
    ///   The callback should fill this buffer with as much data as possible, up to its length.
    ///
    /// ### Return Value:
    /// - **Positive Value**: The number of bytes successfully read into `buf`.
    /// - **`ffmpeg_sys_next::AVERROR_EOF`**: Indicates the end of the input stream. No more data will be read.
    /// - **Negative Value**: Indicates an error occurred, such as:
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO)`: General I/O error.
    ///   - Custom-defined error codes depending on your implementation.
    ///
    /// ### Example:
    /// ```rust,ignore
    /// fn custom_read_callback(buf: &mut [u8]) -> i32 {
    ///     let data = b"example data stream";
    ///     let len = data.len().min(buf.len());
    ///     buf[..len].copy_from_slice(&data[..len]);
    ///     len as i32 // Return the number of bytes written into the buffer
    /// }
    /// ```
    pub(crate) read_callback: Option<Box<dyn FnMut(&mut [u8]) -> i32 + Send>>,

    /// Size of the AVIO buffer backing a custom `read_callback`, in bytes.
    /// Only used when the input is a callback (no URL). Larger values reduce
    /// Rust↔FFmpeg round-trips for sequential/network sources; the default is
    /// [`DEFAULT_CUSTOM_IO_BUFFER_SIZE`](crate::core::context::DEFAULT_CUSTOM_IO_BUFFER_SIZE)
    /// (64 KiB). Set via [`Input::set_io_buffer_size`].
    pub(crate) io_buffer_size: usize,

    /// A callback function for custom seeking within the input stream.
    ///
    /// The `seek_callback` function allows defining custom seeking behavior.
    /// This is useful for data sources that support seeking, such as files or memory-mapped data.
    /// For non-seekable streams (e.g., live network streams), this function may return an error.
    ///
    /// **FFmpeg may invoke `seek_callback` from multiple threads, so thread safety is required.**
    /// When using a `File` as an input source, **use `Arc<Mutex<File>>` to ensure safe access.**
    ///
    /// ### Parameters:
    /// - `offset: i64`: The target position in the stream for seeking.
    /// - `whence: i32`: The seek mode defining how the `offset` should be interpreted:
    ///   - `ffmpeg_sys_next::SEEK_SET` (0): Seek to an absolute position.
    ///   - `ffmpeg_sys_next::SEEK_CUR` (1): Seek relative to the current position.
    ///   - `ffmpeg_sys_next::SEEK_END` (2): Seek relative to the end of the stream.
    ///   - `ffmpeg_sys_next::AVSEEK_SIZE` (65536): Query the **total size** of the stream
    ///     instead of seeking.
    ///
    ///   `avio_seek` strips `ffmpeg_sys_next::AVSEEK_FORCE` (131072) from `whence` before
    ///   invoking a custom callback; the example masks it anyway as cheap defense. No
    ///   other `whence` values reach a custom seek callback.
    ///
    /// ### Return Value:
    /// - **Positive Value**: The new offset position after seeking.
    /// - **Negative Value**: An error occurred. Common errors include:
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::ESPIPE)`: Seek is not supported.
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO)`: General I/O error.
    ///
    /// ### Example (Handling multi-threaded access safely with `Arc<Mutex<File>>`):
    /// Since FFmpeg may call `read_callback` and `seek_callback` from different threads,
    /// **`Arc<Mutex<File>>` is used to ensure safe access across threads.**
    ///
    /// ```rust,ignore
    /// use std::fs::File;
    /// use std::io::{Seek, SeekFrom};
    /// use std::sync::{Arc, Mutex};
    ///
    /// let file = Arc::new(Mutex::new(File::open("test.mp4").expect("Failed to open file")));
    ///
    /// let seek_callback = {
    ///     let file = Arc::clone(&file);
    ///     Box::new(move |offset: i64, whence: i32| -> i64 {
    ///         let mut file = file.lock().unwrap(); // Acquire lock
    ///
    ///         // ✅ Handle AVSEEK_SIZE: FFmpeg asks for the total stream size instead of seeking
    ///         if whence == ffmpeg_sys_next::AVSEEK_SIZE {
    ///             if let Ok(size) = file.metadata().map(|m| m.len() as i64) {
    ///                 return size;
    ///             }
    ///             return ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO) as i64;
    ///         }
    ///
    ///         // ✅ Defensive: mask AVSEEK_FORCE (avio_seek strips it before a custom callback)
    ///         let seek_result = match whence & !ffmpeg_sys_next::AVSEEK_FORCE {
    ///             ffmpeg_sys_next::SEEK_SET => file.seek(SeekFrom::Start(offset as u64)),
    ///             ffmpeg_sys_next::SEEK_CUR => file.seek(SeekFrom::Current(offset)),
    ///             ffmpeg_sys_next::SEEK_END => file.seek(SeekFrom::End(offset)),
    ///             // The AVIO layer sends no other whence values (lseek extensions
    ///             // like SEEK_HOLE/SEEK_DATA never reach a custom callback)
    ///             _ => {
    ///                 println!("Unsupported seek mode: {}", whence);
    ///                 return ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::ESPIPE) as i64;
    ///             }
    ///         };
    ///
    ///         match seek_result {
    ///             Ok(new_pos) => {
    ///                 println!("Seek successful, new position: {}", new_pos);
    ///                 new_pos as i64
    ///             }
    ///             Err(e) => {
    ///                 println!("Seek failed: {}", e);
    ///                 ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO) as i64
    ///             }
    ///         }
    ///     })
    /// };
    /// ```
    pub(crate) seek_callback: Option<Box<dyn FnMut(i64, i32) -> i64 + Send>>,

    /// The pipeline that provides custom processing for decoded frames.
    ///
    /// After the input data is decoded into `Frame` objects, these frames
    /// are passed through the `frame_pipeline`. Each frame goes through
    /// a series of `FrameFilter` objects in the pipeline, allowing for
    /// customized processing (e.g., filtering, transformation, etc.).
    ///
    /// If `None`, no processing pipeline is applied to the decoded frames.
    pub(crate) frame_pipelines: Option<Vec<FramePipeline>>,

    /// The input format for the source.
    ///
    /// This field specifies which container or device format FFmpeg should use to read the input.
    /// If `None`, FFmpeg will attempt to automatically detect the format based on the source URL,
    /// file extension, or stream data.
    ///
    /// You might need to specify a format explicitly in cases where automatic detection fails or
    /// when you must force a particular format. For example:
    /// - When capturing from a specific device on macOS (using `avfoundation`).
    /// - When capturing on Windows devices (using `dshow`).
    /// - When dealing with raw streams or unusual data sources.
    pub(crate) format: Option<String>,

    /// The codec to be used for **video** decoding.
    ///
    /// If set, this forces FFmpeg to use the specified video codec for decoding.
    /// Otherwise, FFmpeg will attempt to auto-detect the best available codec.
    pub(crate) video_codec: Option<String>,

    /// The codec to be used for **audio** decoding.
    ///
    /// If set, this forces FFmpeg to use the specified audio codec for decoding.
    /// Otherwise, FFmpeg will attempt to auto-detect the best available codec.
    pub(crate) audio_codec: Option<String>,

    /// The codec to be used for **subtitle** decoding.
    ///
    /// If set, this forces FFmpeg to use the specified subtitle codec for decoding.
    /// Otherwise, FFmpeg will attempt to auto-detect the best available codec.
    pub(crate) subtitle_codec: Option<String>,

    /// Video decoder-specific options.
    ///
    /// This field stores key-value pairs for configuring the **video decoder**.
    /// These options are applied to the video decoder before decoding begins.
    ///
    /// **Common Examples:**
    /// - `skip_frame=nokey` (decode only keyframes)
    /// - `thread_type=slice` (slice-based multithreading)
    /// - `low_delay=1` (reduce decoder latency)
    pub(crate) video_codec_opts: Option<HashMap<String, String>>,

    /// Audio decoder-specific options.
    ///
    /// This field stores key-value pairs for configuring the **audio decoder**.
    /// These options are applied to the audio decoder before decoding begins.
    ///
    /// **Common Examples:**
    /// - `threads=1` (single-threaded decoding)
    /// - `drc_scale=0` (disable dynamic range compression in AC-3)
    pub(crate) audio_codec_opts: Option<HashMap<String, String>>,

    /// Subtitle decoder-specific options.
    ///
    /// This field stores key-value pairs for configuring the **subtitle decoder**.
    /// These options are applied to the subtitle decoder before decoding begins.
    ///
    /// **Common Examples:**
    /// - `sub_charenc=CP1252` (source subtitle character encoding)
    pub(crate) subtitle_codec_opts: Option<HashMap<String, String>>,

    pub(crate) exit_on_error: Option<bool>,

    /// read input at specified rate.
    /// when set 1. read input at native frame rate.
    pub(crate) readrate: Option<f32>,
    /// CLI-compat strict mode (crate-internal): leftover AVOptions error
    /// instead of warning on every component this input feeds (demuxer open,
    /// stream probe, decoder open). Set only by the `cli` feature's entry
    /// points; the default builder path keeps today's warn behavior.
    pub(crate) strict_avoptions: bool,

    pub(crate) start_time_us: Option<i64>,
    pub(crate) recording_time_us: Option<i64>,
    pub(crate) stop_time_us: Option<i64>,

    /// set number of times input stream shall be looped
    pub(crate) stream_loop: Option<i32>,

    /// Hardware Acceleration name
    /// use Hardware accelerated decoding
    pub(crate) hwaccel: Option<String>,
    /// select a device for HW acceleration
    pub(crate) hwaccel_device: Option<String>,
    /// select output format used with HW accelerated decoding
    pub(crate) hwaccel_output_format: Option<String>,

    /// Log-level offset applied to this input's decoders
    /// (`AVCodecContext.log_level_offset`).
    pub(crate) log_level_offset: Option<i32>,

    /// Input options for avformat_open_input.
    ///
    /// This field stores options that are passed to FFmpeg's `avformat_open_input()` function.
    /// These options can affect different layers of the input processing pipeline:
    ///
    /// **Format/Demuxer options:**
    /// - `probesize` - Maximum data to probe for format detection
    /// - `analyzeduration` - Duration to analyze for stream info
    /// - `fflags` - Format flags (e.g., "+genpts")
    ///
    /// **Protocol options:**
    /// - `user_agent` - HTTP User-Agent header
    /// - `timeout` - Network timeout in microseconds
    /// - `headers` - Custom HTTP headers
    ///
    /// **Device options:**
    /// - `framerate` - Input framerate (for avfoundation, dshow, etc.)
    /// - `video_size` - Input video resolution
    /// - `pixel_format` - Input pixel format
    ///
    /// **General input options:**
    /// - `re` - Read input at native frame rate
    ///
    /// These options allow fine-tuning of input behavior across different components
    /// of the FFmpeg input pipeline.
    ///
    /// Note: FFmpeg CLI's `thread_queue_size` is NOT an `avformat_open_input`
    /// demuxer/protocol option, so setting it here has no effect. ez-ffmpeg's
    /// internal scheduler queues are fixed-size today and not yet configurable.
    pub(crate) input_opts: Option<HashMap<String, String>>,

    /// Whether to probe stream information with `avformat_find_stream_info`
    /// after opening the input (default: `true`).
    ///
    /// Probing reads ahead to fill in stream parameters the container header
    /// does not carry (frame rate, pixel format, extradata, ...). Disabling it
    /// (`false`) skips that read-ahead — useful for low-latency or
    /// known-format inputs — but may leave `codecpar` incomplete downstream.
    pub(crate) find_stream_info: bool,

    /// Per-stream codec options used only while probing stream information
    /// inside `avformat_find_stream_info`, keyed by stream index.
    ///
    /// These configure the temporary probing codec contexts (e.g.
    /// `skip_frame`, `lowres`); they are separate from the decoder options
    /// applied at decode time (`set_video_codec_opt` and friends).
    pub(crate) find_stream_info_codec_opts: Option<HashMap<usize, HashMap<String, String>>>,

    /// Automatically rotate video based on display matrix metadata.
    ///
    /// When enabled (default), videos with rotation metadata (common in smartphone
    /// recordings) will be automatically rotated to the correct orientation using
    /// transpose/hflip/vflip filters.
    ///
    /// Set to `false` to disable automatic rotation and preserve the original
    /// video orientation.
    ///
    /// ## FFmpeg CLI equivalent
    /// ```bash
    /// # Disable autorotate
    /// ffmpeg -autorotate 0 -i input.mp4 output.mp4
    ///
    /// # Enable autorotate (default)
    /// ffmpeg -autorotate 1 -i input.mp4 output.mp4
    /// ```
    ///
    /// ## FFmpeg source reference (FFmpeg 7.x)
    /// - Default value: `ffmpeg_demux.c:1270` (`ds->autorotate = 1`)
    /// - Flag setting: `ffmpeg_demux.c:1088` (`IFILTER_FLAG_AUTOROTATE`)
    /// - Filter insertion: `ffmpeg_filter.c:1744-1778`
    pub(crate) autorotate: Option<bool>,

    /// Whether to reinitialize filtergraphs when input frame parameters change.
    ///
    /// Input-level default (`true`, matching FFmpeg CLI `-reinit_filter 1`);
    /// may be overridden per media type by `video_reinit_filter` and
    /// `audio_reinit_filter`. Hardware context changes (`HWACCEL_CHANGED`)
    /// always reconfigure regardless of these settings, matching
    /// `fftools/ffmpeg_filter.c`.
    pub(crate) reinit_filter: Option<bool>,

    /// Video-specific override for `reinit_filter` (`-reinit_filter:v 0/1`).
    pub(crate) video_reinit_filter: Option<bool>,

    /// Audio-specific override for `reinit_filter` (`-reinit_filter:a 0/1`).
    pub(crate) audio_reinit_filter: Option<bool>,

    /// Whether to fill `AVCOL_SPC_UNSPECIFIED` / `AVCOL_RANGE_UNSPECIFIED` on
    /// regular YUV video frames before filtergraph parameter checks (default `false`).
    pub(crate) normalize_unspecified_color: Option<bool>,

    /// Timestamp scale factor for pts/dts values.
    ///
    /// This multiplier is applied to packet timestamps after ts_offset addition.
    /// Default is 1.0 (no scaling). Values must be positive.
    ///
    /// This is useful for fixing videos with incorrect timestamps or for
    /// special timestamp manipulation scenarios.
    ///
    /// ## FFmpeg CLI equivalent
    /// ```bash
    /// # Scale timestamps by 2x
    /// ffmpeg -itsscale 2.0 -i input.mp4 output.mp4
    ///
    /// # Scale timestamps by 0.5x (half speed effect on timestamps)
    /// ffmpeg -itsscale 0.5 -i input.mp4 output.mp4
    /// ```
    ///
    /// ## FFmpeg source reference (FFmpeg 7.x)
    /// - Default value: `ffmpeg_demux.c:1267` (`ds->ts_scale = 1.0`)
    /// - Application: `ffmpeg_demux.c:404-406` (applied after ts_offset)
    pub(crate) ts_scale: Option<f64>,

    /// Forced framerate for the input video stream.
    ///
    /// When set, this overrides the DTS estimation logic to use the specified
    /// framerate for computing `next_dts` in the video stream. By default (None),
    /// the actual packet duration is used for DTS estimation, matching FFmpeg CLI
    /// behavior when `-r` is not specified.
    ///
    /// This affects all video DTS estimation, including recording_time cutoff
    /// decisions during stream copy and the output stream time_base when set via
    /// `streamcopy_init`.
    ///
    /// ## FFmpeg CLI equivalent
    /// ```bash
    /// # Force input framerate to 30fps
    /// ffmpeg -r 30 -i input.mp4 output.mp4
    /// ```
    ///
    /// ## FFmpeg source reference (FFmpeg 7.x)
    /// - Field: `ffmpeg.h:452` (`ist->framerate`, only set with `-r`)
    /// - Application: `ffmpeg_demux.c:329-333` (used in `ist_dts_update`)
    pub(crate) framerate: Option<(i32, i32)>,

    /// Explicit rustls HTTP input. Never set by `Input::from(url)`.
    #[cfg(feature = "http-input")]
    pub(crate) http_input: Option<crate::http_input::HttpInput>,

    /// Filled at open time after the HTTP request starts.
    #[cfg(feature = "http-input")]
    pub(crate) http_avio: Option<crate::http_input::HttpAvioAttach>,

    /// Frame-push backing ([`FramePushSource`](crate::FramePushSource)): the
    /// input is fed by frames pushed from Rust code instead of a demuxed
    /// byte stream. Mutually exclusive with `url`/`read_callback` by
    /// construction (`Input::from(FramePushSource)` is the only way to set
    /// it), and every other input option is rejected at context build — a
    /// push input has no demuxer or decoder for options to act on.
    pub(crate) frame_push: Option<crate::core::frame_push::FramePushSource>,
}

impl Input {
    pub fn new(url: impl Into<String>) -> Self {
        url.into().into()
    }

    /// Creates a new `Input` instance with a custom read callback.
    ///
    /// This method initializes an `Input` object that uses a provided `read_callback` function
    /// to supply data to the input stream. This is particularly useful for custom data sources
    /// such as in-memory buffers, network streams, or other non-standard input mechanisms.
    ///
    /// ### Parameters:
    /// - `read_callback: fn(buf: &mut [u8]) -> i32`: A function pointer that fills the provided
    ///   mutable buffer with data and returns the number of bytes read.
    ///
    /// ### Return Value:
    /// - Returns a new `Input` instance configured with the specified `read_callback`.
    ///
    /// ### Behavior of `read_callback`:
    /// - **Positive Value**: Indicates the number of bytes successfully read.
    /// - **`ffmpeg_sys_next::AVERROR_EOF`**: Indicates the end of the stream. The library will stop requesting data.
    /// - **Negative Value**: Indicates an error occurred. For example:
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO)`: Represents an input/output error.
    ///   - Other custom-defined error codes can also be returned to signal specific issues.
    ///
    /// ### Example:
    /// ```rust,ignore
    /// let input = Input::new_by_read_callback(move |buf| {
    ///     let data = b"example custom data source";
    ///     let len = data.len().min(buf.len());
    ///     buf[..len].copy_from_slice(&data[..len]);
    ///     len as i32 // Return the number of bytes written
    /// });
    /// ```
    pub fn new_by_read_callback<F>(read_callback: F) -> Self
    where
        F: FnMut(&mut [u8]) -> i32 + Send + 'static,
    {
        (Box::new(read_callback) as Box<dyn FnMut(&mut [u8]) -> i32 + Send>).into()
    }

    /// Sets the AVIO buffer size, in bytes, for a custom `read_callback` input.
    ///
    /// FFmpeg fills one buffer-sized chunk per callback, so a larger buffer means
    /// fewer Rust↔FFmpeg round-trips for sequential or network sources. Only
    /// applies when the input is a callback (no URL); ignored otherwise. The
    /// default is 64 KiB, which keeps first-packet latency low for live use.
    ///
    /// # Errors
    /// The value is validated when the context is built:
    /// `FfmpegContext::builder().build()` fails with
    /// [`OpenInputError::InvalidOption`](crate::error::OpenInputError::InvalidOption)
    /// if `size` is 0 or exceeds `i32::MAX` (FFmpeg's `avio_alloc_context`
    /// takes an `int` buffer size).
    pub fn set_io_buffer_size(mut self, size: usize) -> Self {
        self.io_buffer_size = size;
        self
    }

    /// Sets a custom seek callback for the input stream.
    ///
    /// This function assigns a user-defined function that handles seeking within the input stream.
    /// It is required when using custom data sources that support random access, such as files,
    /// memory-mapped buffers, or seekable network streams.
    ///
    /// **FFmpeg may invoke `seek_callback` from different threads.**
    /// If using a `File` as the data source, **wrap it in `Arc<Mutex<File>>`** to ensure
    /// thread-safe access across multiple threads.
    ///
    /// ### Parameters:
    /// - `seek_callback: FnMut(i64, i32) -> i64`: A function that handles seek operations.
    ///   - `offset: i64`: The target seek position in the stream.
    ///   - `whence: i32`: The seek mode, which determines how `offset` should be interpreted:
    ///     - `ffmpeg_sys_next::SEEK_SET` (0) - Seek to an absolute position.
    ///     - `ffmpeg_sys_next::SEEK_CUR` (1) - Seek relative to the current position.
    ///     - `ffmpeg_sys_next::SEEK_END` (2) - Seek relative to the end of the stream.
    ///     - `ffmpeg_sys_next::AVSEEK_SIZE` (65536) - Query the total size of the stream
    ///       instead of seeking.
    ///
    ///     `avio_seek` strips `ffmpeg_sys_next::AVSEEK_FORCE` (131072) from `whence` before
    ///     invoking a custom callback; the example masks it anyway as cheap defense. No
    ///     other `whence` values reach a custom seek callback.
    ///
    /// ### Return Value:
    /// - Returns `Self`, allowing for method chaining.
    ///
    /// ### Behavior of `seek_callback`:
    /// - **Positive Value**: The new offset position after seeking.
    /// - **Negative Value**: An error occurred, such as:
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::ESPIPE)`: Seek is not supported.
    ///   - `ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO)`: General I/O error.
    ///
    /// ### Example (Thread-safe seek callback using `Arc<Mutex<File>>`):
    /// Since `FFmpeg` may call `read_callback` and `seek_callback` from different threads,
    /// **use `Arc<Mutex<File>>` to ensure safe concurrent access.**
    ///
    /// ```rust,no_run
    /// use ez_ffmpeg::Input;
    /// use std::fs::File;
    /// use std::io::{Read, Seek, SeekFrom};
    /// use std::sync::{Arc, Mutex};
    ///
    /// // ✅ Wrap the file in Arc<Mutex<>> for safe shared access
    /// let file = Arc::new(Mutex::new(File::open("test.mp4").expect("Failed to open file")));
    ///
    /// // ✅ Thread-safe read callback
    /// let read_callback = {
    ///     let file = Arc::clone(&file);
    ///     move |buf: &mut [u8]| -> i32 {
    ///         let mut file = file.lock().unwrap();
    ///         match file.read(buf) {
    ///             Ok(0) => {
    ///                 println!("Read EOF");
    ///                 ffmpeg_sys_next::AVERROR_EOF
    ///             }
    ///             Ok(bytes_read) => bytes_read as i32,
    ///             Err(e) => {
    ///                 println!("Read error: {}", e);
    ///                 ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO)
    ///             }
    ///         }
    ///     }
    /// };
    ///
    /// // ✅ Thread-safe seek callback
    /// let seek_callback = {
    ///     let file = Arc::clone(&file);
    ///     Box::new(move |offset: i64, whence: i32| -> i64 {
    ///         let mut file = file.lock().unwrap();
    ///
    ///         // ✅ Handle AVSEEK_SIZE: FFmpeg asks for the total stream size instead of seeking
    ///         if whence == ffmpeg_sys_next::AVSEEK_SIZE {
    ///             if let Ok(size) = file.metadata().map(|m| m.len() as i64) {
    ///                 return size;
    ///             }
    ///             return ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO) as i64;
    ///         }
    ///
    ///         // ✅ Defensive: mask AVSEEK_FORCE (avio_seek strips it before a custom callback)
    ///         let seek_result = match whence & !ffmpeg_sys_next::AVSEEK_FORCE {
    ///             ffmpeg_sys_next::SEEK_SET => file.seek(SeekFrom::Start(offset as u64)),
    ///             ffmpeg_sys_next::SEEK_CUR => file.seek(SeekFrom::Current(offset)),
    ///             ffmpeg_sys_next::SEEK_END => file.seek(SeekFrom::End(offset)),
    ///             // The AVIO layer sends no other whence values (lseek extensions
    ///             // like SEEK_HOLE/SEEK_DATA never reach a custom callback)
    ///             _ => {
    ///                 println!("Unsupported seek mode: {}", whence);
    ///                 return ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::ESPIPE) as i64;
    ///             }
    ///         };
    ///
    ///         match seek_result {
    ///             Ok(new_pos) => {
    ///                 println!("Seek successful, new position: {}", new_pos);
    ///                 new_pos as i64
    ///             }
    ///             Err(e) => {
    ///                 println!("Seek failed: {}", e);
    ///                 ffmpeg_sys_next::AVERROR(ffmpeg_sys_next::EIO) as i64
    ///             }
    ///         }
    ///     })
    /// };
    ///
    /// let input = Input::new_by_read_callback(read_callback).set_seek_callback(seek_callback);
    /// ```
    pub fn set_seek_callback<F>(mut self, seek_callback: F) -> Self
    where
        F: FnMut(i64, i32) -> i64 + Send + 'static,
    {
        self.seek_callback =
            Some(Box::new(seek_callback) as Box<dyn FnMut(i64, i32) -> i64 + Send>);
        self
    }

    /// Replaces the entire frame-processing pipeline with a new sequence
    /// of transformations for **post-decoding** frames on this `Input`.
    ///
    /// This method clears any previously set pipelines and replaces them with the provided list.
    ///
    /// # Parameters
    /// * `frame_pipelines` - A list of [`FramePipeline`] instances defining the
    ///   transformations to apply to decoded frames.
    ///
    /// # Returns
    /// * `Self` - Returns the modified `Input`, enabling method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("my_video.mp4")
    ///     .set_frame_pipelines(vec![
    ///         FramePipelineBuilder::new(AVMediaType::AVMEDIA_TYPE_VIDEO).filter("opengl", Box::new(my_filter)),
    ///         // Additional pipelines...
    ///     ]);
    /// ```
    pub fn set_frame_pipelines(mut self, frame_pipelines: Vec<impl Into<FramePipeline>>) -> Self {
        self.frame_pipelines = Some(
            frame_pipelines
                .into_iter()
                .map(|frame_pipeline| frame_pipeline.into())
                .collect(),
        );
        self
    }

    /// Adds a single [`FramePipeline`] to the existing pipeline list.
    ///
    /// If no pipelines are currently defined, this method creates a new pipeline list.
    /// Otherwise, it appends the provided pipeline to the existing transformations.
    ///
    /// # Parameters
    /// * `frame_pipeline` - A [`FramePipeline`] defining a transformation.
    ///
    /// # Returns
    /// * `Self` - Returns the modified `Input`, enabling method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("my_video.mp4")
    ///     .add_frame_pipeline(FramePipelineBuilder::new(AVMediaType::AVMEDIA_TYPE_VIDEO).filter("opengl", Box::new(my_filter)).build())
    ///     .add_frame_pipeline(FramePipelineBuilder::new(AVMediaType::AVMEDIA_TYPE_AUDIO).filter("my_custom_filter1", Box::new(...)).filter("my_custom_filter2", Box::new(...)).build());
    /// ```
    pub fn add_frame_pipeline(mut self, frame_pipeline: impl Into<FramePipeline>) -> Self {
        if self.frame_pipelines.is_none() {
            self.frame_pipelines = Some(vec![frame_pipeline.into()]);
        } else {
            self.frame_pipelines
                .as_mut()
                .unwrap()
                .push(frame_pipeline.into());
        }
        self
    }

    /// Sets the input format for the container or device.
    ///
    /// By default, if no format is specified,
    /// FFmpeg will attempt to detect the format automatically. However, certain
    /// use cases require specifying the format explicitly:
    /// - Using device-specific inputs (e.g., `avfoundation` on macOS, `dshow` on Windows).
    /// - Handling raw streams or formats that FFmpeg may not detect automatically.
    ///
    /// ### Parameters:
    /// - `format`: A string specifying the desired input format (e.g., `mp4`, `flv`, `avfoundation`).
    ///
    /// ### Return Value:
    /// - Returns the `Input` instance with the newly set format.
    pub fn set_format(mut self, format: impl Into<String>) -> Self {
        self.format = Some(format.into());
        self
    }

    /// Sets the **video codec** to be used for decoding.
    ///
    /// By default, FFmpeg will automatically select an appropriate video codec
    /// based on the input format and available decoders. However, this method
    /// allows you to override that selection and force a specific codec.
    ///
    /// # Common Video Codecs:
    /// | Codec | Description |
    /// |-------|-------------|
    /// | `h264` | H.264 (AVC), widely supported and efficient |
    /// | `hevc` | H.265 (HEVC), better compression at higher complexity |
    /// | `vp9` | VP9, open-source alternative to H.265 |
    /// | `av1` | AV1, newer open-source codec with improved compression |
    /// | `mpeg4` | MPEG-4 Part 2, older but still used in some cases |
    ///
    /// # Arguments
    /// * `video_codec` - A string representing the desired video codec (e.g., `"h264"`, `"hevc"`).
    ///
    /// # Returns
    /// * `Self` - Returns the modified `Input` struct, allowing for method chaining.
    ///
    /// # Example:
    /// ```rust,ignore
    /// let input = Input::from("video.mp4").set_video_codec("h264");
    /// ```
    pub fn set_video_codec(mut self, video_codec: impl Into<String>) -> Self {
        self.video_codec = Some(video_codec.into());
        self
    }

    /// Sets the **audio codec** to be used for decoding.
    ///
    /// By default, FFmpeg will automatically select an appropriate audio codec
    /// based on the input format and available decoders. However, this method
    /// allows you to specify a preferred codec.
    ///
    /// # Common Audio Codecs:
    /// | Codec | Description |
    /// |-------|-------------|
    /// | `aac` | AAC, commonly used for MP4 and streaming |
    /// | `mp3` | MP3, widely supported but lower efficiency |
    /// | `opus` | Opus, high-quality open-source codec |
    /// | `vorbis` | Vorbis, used in Ogg containers |
    /// | `flac` | FLAC, lossless audio format |
    ///
    /// # Arguments
    /// * `audio_codec` - A string representing the desired audio codec (e.g., `"aac"`, `"mp3"`).
    ///
    /// # Returns
    /// * `Self` - Returns the modified `Input` struct, allowing for method chaining.
    ///
    /// # Example:
    /// ```rust,ignore
    /// let input = Input::from("audio.mp3").set_audio_codec("aac");
    /// ```
    pub fn set_audio_codec(mut self, audio_codec: impl Into<String>) -> Self {
        self.audio_codec = Some(audio_codec.into());
        self
    }

    /// Sets the **subtitle codec** to be used for decoding.
    ///
    /// By default, FFmpeg will automatically select an appropriate subtitle codec
    /// based on the input format and available decoders. This method lets you specify
    /// a particular subtitle codec.
    ///
    /// # Common Subtitle Codecs:
    /// | Codec | Description |
    /// |-------|-------------|
    /// | `ass` | Advanced SubStation Alpha (ASS) subtitles |
    /// | `srt` | SubRip Subtitle format (SRT) |
    /// | `mov_text` | Subtitles in MP4 containers |
    /// | `subrip` | Plain-text subtitle format |
    ///
    /// # Arguments
    /// * `subtitle_codec` - A string representing the desired subtitle codec (e.g., `"mov_text"`, `"ass"`, `"srt"`).
    ///
    /// # Returns
    /// * `Self` - Returns the modified `Input` struct, allowing for method chaining.
    ///
    /// # Example:
    /// ```rust,ignore
    /// let input = Input::from("movie.mkv").set_subtitle_codec("ass");
    /// ```
    pub fn set_subtitle_codec(mut self, subtitle_codec: impl Into<String>) -> Self {
        self.subtitle_codec = Some(subtitle_codec.into());
        self
    }

    /// Sets a **video codec-specific option** for decoding.
    ///
    /// These options control **video decoding parameters** such as frame skipping,
    /// threading, and latency. They are applied to the video decoder before it opens.
    ///
    /// Note: by default ez-ffmpeg opens decoders with `threads=auto`. Providing your
    /// own `threads` value here overrides that default instead of being overwritten.
    ///
    /// **Supported Parameters:**
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `skip_frame=nokey` | Decode only keyframes (fast thumbnail/scrub paths) |
    /// | `thread_type=frame, slice` | Multithreading strategy |
    /// | `threads=1` | Number of decoder threads (overrides the `auto` default) |
    /// | `low_delay=1` | Reduce decoder latency for real-time streams |
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_video_codec_opt("skip_frame", "nokey")
    ///     .set_video_codec_opt("threads", "1");
    /// ```
    pub fn set_video_codec_opt(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        if let Some(ref mut opts) = self.video_codec_opts {
            opts.insert(key.into(), value.into());
        } else {
            let mut opts = HashMap::new();
            opts.insert(key.into(), value.into());
            self.video_codec_opts = Some(opts);
        }
        self
    }

    /// **Sets multiple video codec options at once** for decoding.
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_video_codec_opts(vec![
    ///         ("skip_frame", "nokey"),
    ///         ("thread_type", "slice")
    ///     ]);
    /// ```
    pub fn set_video_codec_opts(
        mut self,
        opts: Vec<(impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let video_opts = self.video_codec_opts.get_or_insert_with(HashMap::new);
        for (key, value) in opts {
            video_opts.insert(key.into(), value.into());
        }
        self
    }

    /// Sets an **audio codec-specific option** for decoding.
    ///
    /// These options control **audio decoding parameters** such as threading and
    /// codec-specific post-processing. They are applied to the audio decoder before it opens.
    ///
    /// Note: by default ez-ffmpeg opens decoders with `threads=auto`. Providing your
    /// own `threads` value here overrides that default instead of being overwritten.
    ///
    /// **Supported Parameters:**
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `threads=1` | Number of decoder threads (overrides the `auto` default) |
    /// | `drc_scale=0` | Disable dynamic range compression (AC-3 family) |
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_audio_codec_opt("drc_scale", "0");
    /// ```
    pub fn set_audio_codec_opt(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        if let Some(ref mut opts) = self.audio_codec_opts {
            opts.insert(key.into(), value.into());
        } else {
            let mut opts = HashMap::new();
            opts.insert(key.into(), value.into());
            self.audio_codec_opts = Some(opts);
        }
        self
    }

    /// **Sets multiple audio codec options at once** for decoding.
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_audio_codec_opts(vec![
    ///         ("threads", "1"),
    ///         ("drc_scale", "0")
    ///     ]);
    /// ```
    pub fn set_audio_codec_opts(
        mut self,
        opts: Vec<(impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let audio_opts = self.audio_codec_opts.get_or_insert_with(HashMap::new);
        for (key, value) in opts {
            audio_opts.insert(key.into(), value.into());
        }
        self
    }

    /// Sets a **subtitle codec-specific option** for decoding.
    ///
    /// These options control **subtitle decoding parameters** such as character
    /// encoding. They are applied to the subtitle decoder before it opens.
    ///
    /// **Supported Parameters:**
    /// | Parameter | Description |
    /// |-----------|-------------|
    /// | `sub_charenc=CP1252` | Character encoding of the source subtitles |
    /// | `sub_charenc_mode=automatic` | Character-encoding detection mode |
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_subtitle_codec_opt("sub_charenc", "CP1252");
    /// ```
    pub fn set_subtitle_codec_opt(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        if let Some(ref mut opts) = self.subtitle_codec_opts {
            opts.insert(key.into(), value.into());
        } else {
            let mut opts = HashMap::new();
            opts.insert(key.into(), value.into());
            self.subtitle_codec_opts = Some(opts);
        }
        self
    }

    /// **Sets multiple subtitle codec options at once** for decoding.
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::from("some_url")
    ///     .set_subtitle_codec_opts(vec![
    ///         ("sub_charenc", "CP1252"),
    ///         ("sub_charenc_mode", "automatic")
    ///     ]);
    /// ```
    pub fn set_subtitle_codec_opts(
        mut self,
        opts: Vec<(impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let subtitle_opts = self.subtitle_codec_opts.get_or_insert_with(HashMap::new);
        for (key, value) in opts {
            subtitle_opts.insert(key.into(), value.into());
        }
        self
    }

    /// Enables or disables **exit on error** behavior for the input.
    ///
    /// If set to `true`, FFmpeg will exit (stop processing) if it encounters any
    /// decoding or demuxing error on this input. If set to `false` (the default),
    /// FFmpeg may attempt to continue despite errors, skipping damaged portions.
    ///
    /// # Parameters
    /// - `exit_on_error`: `true` to stop on errors, `false` to keep going.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("test.mp4")
    ///     .set_exit_on_error(true);
    /// ```
    pub fn set_exit_on_error(mut self, exit_on_error: bool) -> Self {
        self.exit_on_error = Some(exit_on_error);
        self
    }

    /// Sets a **read rate** for this input, controlling how quickly frames are read.
    ///
    /// - If set to `1.0`, frames are read at their native frame rate.
    /// - If set to another value (e.g., `0.5` or `2.0`), FFmpeg may attempt to read
    ///   slower or faster, simulating changes in real-time playback speed.
    ///
    /// # Parameters
    /// - `rate`: A floating-point value indicating the read rate multiplier.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("video.mp4")
    ///     .set_readrate(0.5); // read at half speed
    /// ```
    pub fn set_readrate(mut self, rate: f32) -> Self {
        self.readrate = Some(rate);
        self
    }

    /// Sets a **log-level offset** for this input's decoders
    /// (`AVCodecContext.log_level_offset`).
    ///
    /// FFmpeg shifts the effective level of every message a decoder emits by
    /// this offset. Expected decoder noise — e.g. h264 `Missing reference
    /// picture` / `decode_slice_header error` bursts right after seeking to a
    /// non-keyframe (open GOP) — is logged at ERROR level; an offset of `8`
    /// (one AV_LOG step) demotes those to WARNING for this input only,
    /// without hiding errors from other inputs.
    ///
    /// # Arguments
    /// * `offset` - Added to each message's log level; positive values make
    ///   this input's decoders quieter, negative values make them louder.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// // Screenshot after seek: demote expected h264 reference errors.
    /// let input = Input::from("video.mp4")
    ///     .set_log_level_offset(8);
    /// ```
    pub fn set_log_level_offset(mut self, offset: i32) -> Self {
        self.log_level_offset = Some(offset);
        self
    }

    /// Sets the **start time** (in microseconds) from which to begin reading.
    ///
    /// FFmpeg will skip all data before this timestamp. This can be used to
    /// implement “input seeking” or to only process a portion of the input.
    ///
    /// # Parameters
    /// - `start_time_us`: The timestamp (in microseconds) at which to start reading.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("long_clip.mp4")
    ///     .set_start_time_us(2_000_000); // Start at 2 seconds
    /// ```
    pub fn set_start_time_us(mut self, start_time_us: i64) -> Self {
        self.start_time_us = Some(start_time_us);
        self
    }

    /// Sets the **recording time** (in microseconds) for this input.
    ///
    /// FFmpeg will only read for the specified duration, ignoring data past this
    /// limit. This can be used to trim or limit how much of the input is processed.
    ///
    /// # Parameters
    /// - `recording_time_us`: The number of microseconds to read from the input.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("long_clip.mp4")
    ///     .set_recording_time_us(5_000_000); // Only read 5 seconds
    /// ```
    pub fn set_recording_time_us(mut self, recording_time_us: i64) -> Self {
        self.recording_time_us = Some(recording_time_us);
        self
    }

    /// Sets a **stop time** (in microseconds) beyond which input data will be ignored.
    ///
    /// This is similar to [`set_recording_time_us`](Self::set_recording_time_us) but
    /// specifically references an absolute timestamp in the stream. Once this timestamp
    /// is reached, FFmpeg stops reading.
    ///
    /// # Parameters
    /// - `stop_time_us`: The absolute timestamp (in microseconds) at which to stop reading.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("long_clip.mp4")
    ///     .set_stop_time_us(10_000_000); // Stop reading at 10 seconds
    /// ```
    pub fn set_stop_time_us(mut self, stop_time_us: i64) -> Self {
        self.stop_time_us = Some(stop_time_us);
        self
    }

    /// Sets the number of **loops** to perform on this input stream.
    ///
    /// If FFmpeg reaches the end of the input, it can loop back and start from the
    /// beginning, effectively repeating the content `stream_loop` times.
    /// A negative value may indicate infinite looping (depending on FFmpeg’s actual behavior).
    ///
    /// # Parameters
    /// - `count`: How many times to loop (e.g. `1` means one loop, `-1` might mean infinite).
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("music.mp3")
    ///     .set_stream_loop(2); // play the input 2 extra times
    /// ```
    pub fn set_stream_loop(mut self, count: i32) -> Self {
        self.stream_loop = Some(count);
        self
    }

    /// Specifies a **hardware acceleration** name for decoding this input.
    ///
    /// Common values might include `"cuda"`, `"vaapi"`, `"dxva2"`, `"videotoolbox"`, etc.
    /// Whether it works depends on your FFmpeg build and the hardware you have available.
    ///
    /// The underlying device context is created on first use of a given
    /// accel/device configuration and cached process-wide, so repeated jobs
    /// in a long-running service reuse the context instead of
    /// re-initializing the driver per job (the cache is bounded; see the
    /// [`hwaccel`](crate::hwaccel) module docs for the eviction policy).
    ///
    /// # Parameters
    /// - `hwaccel_name`: A string naming the hardware accel to use.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("video.mp4")
    ///     .set_hwaccel("cuda");
    /// ```
    pub fn set_hwaccel(mut self, hwaccel_name: impl Into<String>) -> Self {
        self.hwaccel = Some(hwaccel_name.into());
        self
    }

    /// Selects a **hardware acceleration device** for decoding.
    ///
    /// For example, if you have multiple GPUs or want to specify a device node (like
    /// `"/dev/dri/renderD128"` on Linux for VAAPI), you can pass it here. This option
    /// must match the hardware accel you set via [`set_hwaccel`](Self::set_hwaccel) if
    /// you expect decoding to succeed.
    ///
    /// # Parameters
    /// - `device`: A string indicating the device path or identifier.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("video.mp4")
    ///     .set_hwaccel("vaapi")
    ///     .set_hwaccel_device("/dev/dri/renderD128");
    /// ```
    pub fn set_hwaccel_device(mut self, device: impl Into<String>) -> Self {
        self.hwaccel_device = Some(device.into());
        self
    }

    /// Sets the **output pixel format** to be used with hardware-accelerated decoding.
    ///
    /// Certain hardware decoders can produce various output pixel formats. This option
    /// lets you specify which format (e.g., `"nv12"`, `"vaapi"`, etc.) is used during
    /// the decode process.
    /// Must be compatible with the chosen hardware accel and device.
    ///
    /// # Performance: avoid a double copy on hardware transcode
    ///
    /// Modern `set_hwaccel("cuda"/"vaapi")` without this option keeps the decoder
    /// output at `AV_PIX_FMT_NONE`, matching the FFmpeg CLI. That is **not**
    /// zero-copy: every decoded frame is downloaded from the GPU to system memory,
    /// and a hardware encoder then uploads it right back. For a pure hardware
    /// pipeline (hardware decode straight into a hardware encoder such as
    /// `h264_nvenc`/`hevc_vaapi`, with no software filter), pair the accel with the
    /// device output format — `.set_hwaccel_output_format("cuda")` /
    /// `("vaapi")` — so frames stay device-resident and skip the download/upload
    /// round trip. Leave it unset when a **software** filter or encoder consumes
    /// the frames, or they would receive undownloaded GPU frames.
    ///
    /// # Parameters
    /// - `format`: A string naming the desired output pixel format (e.g. `"nv12"`).
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// // Pure GPU transcode: keep frames on the device (no double copy).
    /// let input = Input::from("video.mp4")
    ///     .set_hwaccel("cuda")
    ///     .set_hwaccel_output_format("cuda");
    /// ```
    pub fn set_hwaccel_output_format(mut self, format: impl Into<String>) -> Self {
        self.hwaccel_output_format = Some(format.into());
        self
    }

    /// Sets a single format option for avformat_open_input — the input-side
    /// mirror of [`Output::set_format_opt`](crate::core::context::output::Output::set_format_opt).
    ///
    /// This method configures options that will be passed to FFmpeg's `avformat_open_input()`
    /// function. The options can control behavior at different levels including format detection,
    /// protocol handling, device configuration, and general input processing.
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::new("avfoundation:0")
    ///     .set_format_opt("framerate", "30")
    ///     .set_format_opt("probesize", "5000000");
    /// ```
    ///
    /// ### Parameters:
    /// - `key`: The option name (e.g., `"framerate"`, `"probesize"`, `"timeout"`).
    /// - `value`: The option value (e.g., `"30"`, `"5000000"`, `"10000000"`).
    ///
    /// ### Return Value:
    /// - Returns the modified `Input` instance for method chaining.
    pub fn set_format_opt(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        if let Some(ref mut opts) = self.input_opts {
            opts.insert(key.into(), value.into());
        } else {
            let mut opts = HashMap::new();
            opts.insert(key.into(), value.into());
            self.input_opts = Some(opts);
        }
        self
    }

    /// Deprecated spelling of [`set_format_opt`](Self::set_format_opt): the
    /// input and output sides used different names for the same
    /// AVFormatContext option map.
    #[deprecated(since = "0.13.0", note = "renamed to `set_format_opt`")]
    pub fn set_input_opt(self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.set_format_opt(key, value)
    }

    /// Sets multiple format options at once for avformat_open_input — the
    /// input-side mirror of
    /// [`Output::set_format_opts`](crate::core::context::output::Output::set_format_opts).
    ///
    /// This method allows setting multiple options in a single call, which will all be
    /// passed to FFmpeg's `avformat_open_input()` function. Each key-value pair will be
    /// inserted into the options map, overwriting any existing keys with the same name.
    ///
    /// **Example Usage:**
    /// ```rust,ignore
    /// let input = Input::new("http://example.com/stream.m3u8")
    ///     .set_format_opts(vec![
    ///         ("user_agent", "MyApp/1.0"),
    ///         ("timeout", "10000000"),
    ///         ("probesize", "5000000"),
    ///     ]);
    /// ```
    ///
    /// ### Parameters:
    /// - `opts`: A vector of key-value pairs representing input options.
    ///
    /// ### Return Value:
    /// - Returns the modified `Input` instance for method chaining.
    pub fn set_format_opts(mut self, opts: Vec<(impl Into<String>, impl Into<String>)>) -> Self {
        if let Some(ref mut input_opts) = self.input_opts {
            for (key, value) in opts {
                input_opts.insert(key.into(), value.into());
            }
        } else {
            let mut input_opts = HashMap::new();
            for (key, value) in opts {
                input_opts.insert(key.into(), value.into());
            }
            self.input_opts = Some(input_opts);
        }
        self
    }

    /// Deprecated spelling of [`set_format_opts`](Self::set_format_opts).
    #[deprecated(since = "0.13.0", note = "renamed to `set_format_opts`")]
    pub fn set_input_opts(self, opts: Vec<(impl Into<String>, impl Into<String>)>) -> Self {
        self.set_format_opts(opts)
    }

    /// Enables or disables stream-information probing (`avformat_find_stream_info`)
    /// after the input is opened. Enabled by default.
    ///
    /// Probing reads ahead in the input to fill stream parameters the
    /// container header does not carry. Disabling it cuts startup latency and
    /// read-ahead, which suits **low-latency or known-format inputs** (e.g. a
    /// live stream whose container already exposes complete stream headers).
    ///
    /// **Warning:** with probing disabled, FFmpeg only knows what the
    /// container header declares. Formats that reveal streams or codec
    /// parameters progressively (raw streams, some MPEG-TS variants) may
    /// yield **incomplete `codecpar`** — decoders, filters, or stream copy
    /// further down the pipeline can then fail or misbehave. If no stream at
    /// all is visible at open time, the input is rejected with
    /// `FindStreamError::NoStreamFound`.
    ///
    /// To shrink probing instead of skipping it, prefer
    /// `set_format_opt("probesize", ...)` / `set_format_opt("analyzeduration", ...)`.
    ///
    /// # Parameters
    /// - `enabled`: `true` to probe (default), `false` to trust the container header.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// // Known-format low-latency ingest: skip the probing read-ahead.
    /// let input = Input::from("rtmp://example.com/live/stream")
    ///     .set_find_stream_info(false);
    /// ```
    pub fn set_find_stream_info(mut self, enabled: bool) -> Self {
        self.find_stream_info = enabled;
        self
    }

    /// Sets a codec option applied to one stream's **probing** codec context
    /// inside `avformat_find_stream_info`.
    ///
    /// The options only affect the temporary decoders FFmpeg opens while
    /// probing (they can speed probing up or work around quirky streams);
    /// they are **not** the decode-time options — use
    /// [`set_video_codec_opt`](Self::set_video_codec_opt) and friends for
    /// those. They are ignored when probing is disabled via
    /// [`set_find_stream_info(false)`](Self::set_find_stream_info).
    ///
    /// # Parameters
    /// - `stream_index`: Index of the stream the option applies to. Must be a
    ///   valid index of the opened input (`< nb_streams`), otherwise opening
    ///   the input fails with `FindStreamError::InvalidArgument`.
    /// - `key`: The codec option name (e.g., `"skip_frame"`).
    /// - `value`: The option value (e.g., `"nokey"`).
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("video.mp4")
    ///     .set_find_stream_info_codec_opt(0, "skip_frame", "nokey");
    /// ```
    pub fn set_find_stream_info_codec_opt(
        mut self,
        stream_index: usize,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.find_stream_info_codec_opts
            .get_or_insert_with(HashMap::new)
            .entry(stream_index)
            .or_default()
            .insert(key.into(), value.into());
        self
    }

    /// **Sets multiple probing codec options at once** for one stream of
    /// `avformat_find_stream_info` (see
    /// [`set_find_stream_info_codec_opt`](Self::set_find_stream_info_codec_opt)).
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("video.mp4")
    ///     .set_find_stream_info_codec_opts(0, vec![
    ///         ("skip_frame", "nokey"),
    ///         ("lowres", "1")
    ///     ]);
    /// ```
    pub fn set_find_stream_info_codec_opts(
        mut self,
        stream_index: usize,
        opts: Vec<(impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let stream_opts = self
            .find_stream_info_codec_opts
            .get_or_insert_with(HashMap::new)
            .entry(stream_index)
            .or_default();
        for (key, value) in opts {
            stream_opts.insert(key.into(), value.into());
        }
        self
    }

    /// Sets whether to automatically rotate video based on display matrix metadata.
    ///
    /// When enabled (default is `true`), videos with rotation metadata (common in
    /// smartphone recordings) will be automatically rotated to the correct orientation
    /// using transpose/hflip/vflip filters.
    ///
    /// # Parameters
    /// - `autorotate`: `true` to enable automatic rotation (default), `false` to disable.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// ffmpeg -autorotate 0 -i input.mp4 output.mp4
    /// ```
    ///
    /// # Example
    /// ```rust,ignore
    /// // Disable automatic rotation to preserve original video orientation
    /// let input = Input::from("smartphone_video.mp4")
    ///     .set_autorotate(false);
    /// ```
    pub fn set_autorotate(mut self, autorotate: bool) -> Self {
        self.autorotate = Some(autorotate);
        self
    }

    /// Sets whether to reinitialize filtergraphs when input frame parameters change.
    ///
    /// This sets the input-level default (default is `true`), which can be overridden per media
    /// type via [`set_video_reinit_filter`](Self::set_video_reinit_filter) and
    /// [`set_audio_reinit_filter`](Self::set_audio_reinit_filter).
    ///
    /// When enabled, a mid-stream change in input frame parameters
    /// (resolution, pixel format, colorspace/color range, audio sample rate/channel layout,
    /// display matrix, or downmix info) tears down and reconfigures the filtergraph.
    ///
    /// Setting this to `false` prevents mid-stream filtergraph reinitialization on those
    /// parameter changes, which is useful when streams have harmless metadata transitions
    /// (for example colorspace toggling between `bt709` and `unknown`) that would otherwise
    /// reset stateful filters such as `trim` or `concat`.
    ///
    /// Note that initial graph creation still occurs normally, and hardware context changes
    /// (`HWACCEL_CHANGED`) still trigger reinitialization even when set to `false`, matching
    /// FFmpeg's `fftools/ffmpeg_filter.c`.
    ///
    /// # Parameters
    /// - `reinit_filter`: `true` to allow filtergraph reinitialization (default), `false` to disable it.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// # Disable filtergraph reinitialization on parameter changes
    /// ffmpeg -reinit_filter 0 -i input.ts output.mp4
    ///
    /// # Enable filtergraph reinitialization (default)
    /// ffmpeg -reinit_filter 1 -i input.ts output.mp4
    /// ```
    ///
    /// # Example
    /// ```rust,ignore
    /// let input = Input::from("broadcast.ts")
    ///     .set_reinit_filter(false);
    /// ```
    pub fn set_reinit_filter(mut self, reinit_filter: bool) -> Self {
        self.reinit_filter = Some(reinit_filter);
        self
    }

    /// Sets whether to reinitialize filtergraphs when **video** input frame parameters change.
    ///
    /// Aligns with FFmpeg CLI `-reinit_filter:v 0/1`. Overrides the input-level
    /// [`set_reinit_filter`](Self::set_reinit_filter) setting for video streams; when unset,
    /// falls back to `set_reinit_filter` or `true`.
    ///
    /// Initial graph creation still occurs normally, and hardware context changes
    /// (`HWACCEL_CHANGED`) still force reinitialization even when set to `false`, matching
    /// FFmpeg's `fftools/ffmpeg_filter.c`.
    ///
    /// # Parameters
    /// - `reinit_filter`: `true` to allow video-triggered reinitialization, `false` to suppress it.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// ffmpeg -reinit_filter:v 0 -i input.ts output.mp4
    /// ```
    pub fn set_video_reinit_filter(mut self, reinit_filter: bool) -> Self {
        self.video_reinit_filter = Some(reinit_filter);
        self
    }

    /// Sets whether to reinitialize filtergraphs when **audio** input frame parameters change.
    ///
    /// Aligns with FFmpeg CLI `-reinit_filter:a 0/1`. Overrides the input-level
    /// [`set_reinit_filter`](Self::set_reinit_filter) setting for audio streams; when unset,
    /// falls back to `set_reinit_filter` or `true`.
    ///
    /// # Parameters
    /// - `reinit_filter`: `true` to allow audio-triggered reinitialization, `false` to suppress it.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// ffmpeg -reinit_filter:a 0 -i input.ts output.mp4
    /// ```
    pub fn set_audio_reinit_filter(mut self, reinit_filter: bool) -> Self {
        self.audio_reinit_filter = Some(reinit_filter);
        self
    }

    /// Sets whether to normalize unspecified video color metadata (`AVCOL_SPC_UNSPECIFIED` /
    /// `AVCOL_RANGE_UNSPECIFIED`) on regular YUV frames before filtergraph parameter checks.
    ///
    /// Default is `false`, preserving exact FFmpeg CLI behavior.
    ///
    /// When set to `true`, any regular YUV video frame whose `colorspace` or `color_range`
    /// is unspecified is stamped in-place (zero-copy, no extra pipeline thread) before
    /// filtergraph reinit checks:
    /// - `colorspace`: stream-level tag if present, else the previously seen explicit
    ///   colorspace, else a resolution heuristic (`height >= 720` -> `bt709`, `< 720` -> `smpte170m`).
    /// - `color_range`: `jpeg` for forced full-range `YUVJ*` formats; otherwise stream-level
    ///   tag if present, else the previously seen explicit range, else `mpeg` (limited/TV).
    ///
    /// Explicit frame tags are never overwritten, RGB/grayscale/float formats are untouched,
    /// and mid-stream resolution or explicit colorspace changes still reconfigure the
    /// filtergraph normally (preserving `autoscale`).
    pub fn set_normalize_unspecified_color(mut self, enabled: bool) -> Self {
        self.normalize_unspecified_color = Some(enabled);
        self
    }

    /// Sets a timestamp scale factor for pts/dts values.
    ///
    /// This multiplier is applied to packet timestamps after ts_offset addition.
    /// Default is `1.0` (no scaling). Values must be positive.
    ///
    /// This is useful for fixing videos with incorrect timestamps or for
    /// special timestamp manipulation scenarios.
    ///
    /// # Parameters
    /// - `scale`: A positive floating-point value for timestamp scaling.
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// ffmpeg -itsscale 2.0 -i input.mp4 output.mp4
    /// ```
    ///
    /// # Example
    /// ```rust,ignore
    /// // Scale timestamps by 2x (double the playback speed effect on timestamps)
    /// let input = Input::from("video.mp4")
    ///     .set_ts_scale(2.0);
    /// ```
    ///
    /// # Errors
    /// The value is stored as given and validated when the context is built:
    /// `FfmpegContext::builder().build()` fails with
    /// [`OpenInputError::InvalidOption`](crate::error::OpenInputError::InvalidOption)
    /// if `scale` is not a positive finite number.
    pub fn set_ts_scale(mut self, scale: f64) -> Self {
        self.ts_scale = Some(scale);
        self
    }

    /// Sets a forced framerate for the input video stream.
    ///
    /// When set, this overrides the default DTS estimation behavior. By default,
    /// ez-ffmpeg uses the actual packet duration for DTS estimation (matching FFmpeg
    /// CLI behavior without `-r`). Setting a framerate forces DTS estimation to use
    /// the specified rate instead, which snaps timestamps to a fixed frame grid.
    ///
    /// # Parameters
    /// - `num`: Framerate numerator (e.g., 30 for 30fps, 24000 for 23.976fps)
    /// - `den`: Framerate denominator (e.g., 1 for 30fps, 1001 for 23.976fps)
    ///
    /// # Returns
    /// * `Self` - allowing method chaining.
    ///
    /// # FFmpeg CLI equivalent
    /// ```bash
    /// ffmpeg -r 30 -i input.mp4 output.mp4
    /// ffmpeg -r 24000/1001 -i input.mp4 output.mp4
    /// ```
    ///
    /// # Example
    /// ```rust,ignore
    /// // Force 30fps framerate for DTS estimation
    /// let input = Input::from("video.mp4")
    ///     .set_framerate(30, 1);
    ///
    /// // Force 23.976fps framerate
    /// let input = Input::from("video.mp4")
    ///     .set_framerate(24000, 1001);
    /// ```
    ///
    /// # Errors
    /// The value is stored as given and validated when the context is built
    /// (like every other deferred option): `FfmpegContext::builder().build()`
    /// fails with [`OpenInputError::InvalidOption`](crate::error::OpenInputError::InvalidOption)
    /// if `num` or `den` is not positive.
    pub fn set_framerate(mut self, num: i32, den: i32) -> Self {
        self.framerate = Some((num, den));
        self
    }
}

impl From<Box<dyn FnMut(&mut [u8]) -> i32 + Send>> for Input {
    fn from(read_callback: Box<dyn FnMut(&mut [u8]) -> i32 + Send>) -> Self {
        Self {
            url: None,
            read_callback: Some(read_callback),
            io_buffer_size: crate::core::context::DEFAULT_CUSTOM_IO_BUFFER_SIZE,
            seek_callback: None,
            frame_pipelines: None,
            format: None,
            video_codec: None,
            audio_codec: None,
            subtitle_codec: None,
            video_codec_opts: None,
            audio_codec_opts: None,
            subtitle_codec_opts: None,
            exit_on_error: None,
            readrate: None,
            strict_avoptions: false,
            start_time_us: None,
            recording_time_us: None,
            stop_time_us: None,
            stream_loop: None,
            hwaccel: None,
            hwaccel_device: None,
            hwaccel_output_format: None,
            log_level_offset: None,
            input_opts: None,
            find_stream_info: true,
            find_stream_info_codec_opts: None,
            autorotate: None,
            reinit_filter: None,
            video_reinit_filter: None,
            audio_reinit_filter: None,
            normalize_unspecified_color: None,
            ts_scale: None,
            framerate: None,
            #[cfg(feature = "http-input")]
            http_input: None,
            #[cfg(feature = "http-input")]
            http_avio: None,
            frame_push: None,
        }
    }
}

impl From<String> for Input {
    fn from(url: String) -> Self {
        Self {
            url: Some(url),
            read_callback: None,
            io_buffer_size: crate::core::context::DEFAULT_CUSTOM_IO_BUFFER_SIZE,
            seek_callback: None,
            frame_pipelines: None,
            format: None,
            video_codec: None,
            audio_codec: None,
            subtitle_codec: None,
            video_codec_opts: None,
            audio_codec_opts: None,
            subtitle_codec_opts: None,
            exit_on_error: None,
            readrate: None,
            strict_avoptions: false,
            start_time_us: None,
            recording_time_us: None,
            stop_time_us: None,
            stream_loop: None,
            hwaccel: None,
            hwaccel_device: None,
            hwaccel_output_format: None,
            log_level_offset: None,
            input_opts: None,
            find_stream_info: true,
            find_stream_info_codec_opts: None,
            autorotate: None,
            reinit_filter: None,
            video_reinit_filter: None,
            audio_reinit_filter: None,
            normalize_unspecified_color: None,
            ts_scale: None,
            framerate: None,
            #[cfg(feature = "http-input")]
            http_input: None,
            #[cfg(feature = "http-input")]
            http_avio: None,
            frame_push: None,
        }
    }
}

impl From<&str> for Input {
    fn from(url: &str) -> Self {
        Self::from(String::from(url))
    }
}

/// A frame-push input: takes an ordinary input position, fed by the paired
/// [`FramePushHandle`](crate::FramePushHandle) instead of a demuxer. Every
/// other [`Input`] option is rejected when the context is built.
impl From<crate::core::frame_push::FramePushSource> for Input {
    fn from(source: crate::core::frame_push::FramePushSource) -> Self {
        let mut input = Self::from(String::new());
        input.url = None;
        input.frame_push = Some(source);
        input
    }
}

#[cfg(test)]
mod tests {
    use crate::core::context::input::Input;

    #[test]
    fn set_framerate_valid() {
        let input = Input::from("test.mp4").set_framerate(24000, 1001);
        assert_eq!(input.framerate, Some((24000, 1001)));
    }

    #[test]
    fn set_framerate_simple() {
        let input = Input::from("test.mp4").set_framerate(30, 1);
        assert_eq!(input.framerate, Some((30, 1)));
    }

    // Setters are infallible and store values as given; validation is
    // deferred to open time (OpenInputError::InvalidOption), where the
    // whole option set is checked uniformly.
    #[test]
    fn set_framerate_stores_invalid_values_for_deferred_validation() {
        for (num, den) in [(0, 1), (24, 0), (-1, 1), (24, -1)] {
            let input = Input::from("test.mp4").set_framerate(num, den);
            assert_eq!(input.framerate, Some((num, den)));
        }
    }

    #[test]
    fn set_ts_scale_valid() {
        let input = Input::from("test.mp4").set_ts_scale(2.0);
        assert_eq!(input.ts_scale, Some(2.0));
    }

    #[test]
    fn set_ts_scale_fractional() {
        let input = Input::from("test.mp4").set_ts_scale(0.5);
        assert_eq!(input.ts_scale, Some(0.5));
    }

    #[test]
    fn set_ts_scale_stores_invalid_values_for_deferred_validation() {
        for scale in [f64::INFINITY, f64::NEG_INFINITY, 0.0, -1.0] {
            let input = Input::from("test.mp4").set_ts_scale(scale);
            assert_eq!(input.ts_scale, Some(scale));
        }
    }

    #[test]
    fn set_video_codec_opt_inserts_and_overwrites() {
        let input = Input::from("test.mp4")
            .set_video_codec_opt("skip_frame", "default")
            .set_video_codec_opt("skip_frame", "nokey")
            .set_video_codec_opt("threads", "1");
        let opts = input.video_codec_opts.as_ref().unwrap();
        assert_eq!(opts.get("skip_frame").map(String::as_str), Some("nokey"));
        assert_eq!(opts.get("threads").map(String::as_str), Some("1"));
        assert!(input.audio_codec_opts.is_none());
        assert!(input.subtitle_codec_opts.is_none());
    }

    #[test]
    fn set_codec_opts_bulk_merges_per_media() {
        let input = Input::from("test.mp4")
            .set_audio_codec_opt("threads", "2")
            .set_audio_codec_opts(vec![("drc_scale", "0"), ("threads", "1")])
            .set_subtitle_codec_opts(vec![("sub_charenc", "CP1252")]);
        let audio = input.audio_codec_opts.as_ref().unwrap();
        assert_eq!(audio.get("threads").map(String::as_str), Some("1"));
        assert_eq!(audio.get("drc_scale").map(String::as_str), Some("0"));
        let subtitle = input.subtitle_codec_opts.as_ref().unwrap();
        assert_eq!(
            subtitle.get("sub_charenc").map(String::as_str),
            Some("CP1252")
        );
        assert!(input.video_codec_opts.is_none());
    }

    #[test]
    fn find_stream_info_defaults_to_enabled() {
        let input = Input::from("test.mp4");
        assert!(input.find_stream_info);
        assert!(input.find_stream_info_codec_opts.is_none());

        let input = Input::new_by_read_callback(|_buf| 0);
        assert!(input.find_stream_info);
        assert!(input.find_stream_info_codec_opts.is_none());
    }

    #[test]
    fn set_find_stream_info_toggles() {
        let input = Input::from("test.mp4").set_find_stream_info(false);
        assert!(!input.find_stream_info);
        let input = input.set_find_stream_info(true);
        assert!(input.find_stream_info);
    }

    #[test]
    fn set_find_stream_info_codec_opts_merges_per_stream() {
        let input = Input::from("test.mp4")
            .set_find_stream_info_codec_opt(0, "skip_frame", "default")
            .set_find_stream_info_codec_opts(0, vec![("skip_frame", "nokey"), ("lowres", "1")])
            .set_find_stream_info_codec_opt(2, "skip_frame", "all");
        let opts = input.find_stream_info_codec_opts.as_ref().unwrap();
        assert_eq!(opts.len(), 2, "sparse stream indices stay separate entries");
        let stream0 = opts.get(&0).unwrap();
        assert_eq!(stream0.get("skip_frame").map(String::as_str), Some("nokey"));
        assert_eq!(stream0.get("lowres").map(String::as_str), Some("1"));
        assert_eq!(
            opts.get(&2).unwrap().get("skip_frame").map(String::as_str),
            Some("all")
        );
        assert!(opts.get(&1).is_none());
    }

    #[test]
    fn test_new_by_read_callback() {
        let data_source = b"example custom data source".to_vec();
        let _input = Input::new_by_read_callback(move |buf| {
            let len = data_source.len().min(buf.len());
            buf[..len].copy_from_slice(&data_source[..len]);
            len as i32 // Return the number of bytes written
        });

        let data_source2 = b"example custom data source2".to_vec();
        let _input = Input::new_by_read_callback(move |buf2| {
            let len = data_source2.len().min(buf2.len());
            buf2[..len].copy_from_slice(&data_source2[..len]);
            len as i32 // Return the number of bytes written
        });
    }

    #[test]
    fn io_buffer_size_defaults_to_64k() {
        use crate::core::context::DEFAULT_CUSTOM_IO_BUFFER_SIZE;
        assert_eq!(DEFAULT_CUSTOM_IO_BUFFER_SIZE, 64 * 1024);
        assert_eq!(
            Input::from("test.mp4").io_buffer_size,
            DEFAULT_CUSTOM_IO_BUFFER_SIZE
        );
    }

    #[test]
    fn set_io_buffer_size_valid() {
        assert_eq!(
            Input::from("test.mp4")
                .set_io_buffer_size(1 << 20)
                .io_buffer_size,
            1 << 20
        );
    }

    #[test]
    fn set_io_buffer_size_stores_invalid_values_for_deferred_validation() {
        let input = Input::new_by_read_callback(|_| 0).set_io_buffer_size(0);
        assert_eq!(input.io_buffer_size, 0);
    }

    #[test]
    fn reinit_filter_defaults_to_none_and_toggles() {
        let from_url = Input::from("test.mp4");
        assert_eq!(from_url.reinit_filter, None);
        assert_eq!(from_url.video_reinit_filter, None);
        assert_eq!(from_url.audio_reinit_filter, None);

        let from_cb = Input::new_by_read_callback(|_| 0);
        assert_eq!(from_cb.reinit_filter, None);
        assert_eq!(from_cb.video_reinit_filter, None);
        assert_eq!(from_cb.audio_reinit_filter, None);

        let disabled = Input::from("test.mp4").set_reinit_filter(false);
        assert_eq!(disabled.reinit_filter, Some(false));
        assert_eq!(disabled.video_reinit_filter, None);
        assert_eq!(disabled.audio_reinit_filter, None);

        let enabled = disabled.set_reinit_filter(true);
        assert_eq!(enabled.reinit_filter, Some(true));
        assert_eq!(enabled.video_reinit_filter, None);
        assert_eq!(enabled.audio_reinit_filter, None);
    }

    #[test]
    fn per_media_reinit_filter_sets_and_toggles_independently() {
        let video_only = Input::from("test.mp4").set_video_reinit_filter(false);
        assert_eq!(video_only.reinit_filter, None);
        assert_eq!(video_only.video_reinit_filter, Some(false));
        assert_eq!(video_only.audio_reinit_filter, None);

        let toggled_video = video_only.set_video_reinit_filter(true);
        assert_eq!(toggled_video.video_reinit_filter, Some(true));
        assert_eq!(toggled_video.audio_reinit_filter, None);

        let audio_only = Input::from("test.mp4").set_audio_reinit_filter(false);
        assert_eq!(audio_only.reinit_filter, None);
        assert_eq!(audio_only.video_reinit_filter, None);
        assert_eq!(audio_only.audio_reinit_filter, Some(false));

        let both = Input::from("test.mp4")
            .set_reinit_filter(false)
            .set_video_reinit_filter(true)
            .set_audio_reinit_filter(false);
        assert_eq!(both.reinit_filter, Some(false));
        assert_eq!(both.video_reinit_filter, Some(true));
        assert_eq!(both.audio_reinit_filter, Some(false));
    }

    #[test]
    fn normalize_unspecified_color_defaults_to_none_and_toggles() {
        assert_eq!(Input::from("test.mp4").normalize_unspecified_color, None);
        assert_eq!(
            Input::new_by_read_callback(|_| 0).normalize_unspecified_color,
            None
        );

        let enabled = Input::from("test.mp4").set_normalize_unspecified_color(true);
        assert_eq!(enabled.normalize_unspecified_color, Some(true));

        let disabled = enabled.set_normalize_unspecified_color(false);
        assert_eq!(disabled.normalize_unspecified_color, Some(false));
    }
}
