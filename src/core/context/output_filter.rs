//! Port of fftools `OutputFilter`/`OutputFilterOptions` (FFmpeg 7.x
//! fftools/ffmpeg_filter.c): one output pad of a filtergraph plus the
//! encoder-facing constraints (`OFILTER_FLAG_*`, allowed format lists)
//! gathered by `ofilter_bind_ost`.

use crate::core::context::output::VSyncMethod;
use crate::core::context::FrameBox;
use crossbeam_channel::Sender;
#[cfg(not(docsrs))]
use ffmpeg_sys_next::{
    av_channel_layout_copy, av_channel_layout_default, av_channel_layout_uninit, AVChannelLayout,
    AVChannelLayout__bindgen_ty_1, AVChannelOrder,
};
use ffmpeg_sys_next::{
    AVCodec, AVColorRange, AVColorSpace, AVMediaType, AVPixelFormat, AVRational, AVSampleFormat,
};
use std::ptr::{null, null_mut};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// Owning wrapper around `AVChannelLayout` that deep-copies via
/// `av_channel_layout_copy` and frees custom heap maps on `Drop`.
#[cfg(not(docsrs))]
pub(crate) struct OwnedChannelLayout(AVChannelLayout);

#[cfg(not(docsrs))]
impl OwnedChannelLayout {
    pub(crate) fn new_unspec() -> Self {
        Self(AVChannelLayout {
            order: AVChannelOrder::AV_CHANNEL_ORDER_UNSPEC,
            nb_channels: 0,
            u: AVChannelLayout__bindgen_ty_1 { mask: 0 },
            opaque: null_mut(),
        })
    }

    pub(crate) fn as_ref(&self) -> &AVChannelLayout {
        &self.0
    }

    pub(crate) fn as_mut(&mut self) -> &mut AVChannelLayout {
        &mut self.0
    }

    pub(crate) fn copy_from(&mut self, src: &AVChannelLayout) -> Result<(), i32> {
        // SAFETY: `self.0` is initialized (unspec or owned layout) and `src` is a valid layout.
        let ret = unsafe { av_channel_layout_copy(&mut self.0, src) };
        if ret < 0 {
            Err(ret)
        } else {
            Ok(())
        }
    }

    pub(crate) fn set_default(&mut self, nb_channels: i32) {
        self.reset_uninit();
        // SAFETY: `self.0` is zeroed/unspec and `nb_channels` is forwarded to FFmpeg.
        unsafe { av_channel_layout_default(&mut self.0, nb_channels) };
    }

    pub(crate) fn reset_uninit(&mut self) {
        // SAFETY: `self.0` is owned exclusively by `self`; `av_channel_layout_uninit` resets it to unspec.
        unsafe { av_channel_layout_uninit(&mut self.0) };
    }

    #[cfg(test)]
    pub(crate) fn try_clone(&self) -> Result<Self, i32> {
        let mut out = Self::new_unspec();
        out.copy_from(&self.0)?;
        Ok(out)
    }
}

#[cfg(not(docsrs))]
impl Drop for OwnedChannelLayout {
    fn drop(&mut self) {
        self.reset_uninit();
    }
}

// SAFETY: `OwnedChannelLayout` uniquely owns any custom `u.map` allocation and is not `Sync`.
#[cfg(not(docsrs))]
unsafe impl Send for OwnedChannelLayout {}

pub(crate) struct OutputFilter {
    pub(crate) linklabel: String,
    pub(crate) media_type: AVMediaType,
    pub(crate) name: String,
    pub(crate) opts: OutputFilterOptions,
    pub(crate) fg_input_index: usize,
    pub(crate) finished_flag_list: Arc<[AtomicBool]>,
    dst: Option<Sender<FrameBox>>,
}

impl OutputFilter {
    pub(crate) fn new(linklabel: String, media_type: AVMediaType, name: String) -> Self {
        Self {
            linklabel,
            media_type,
            name,
            opts: OutputFilterOptions::new(),
            fg_input_index: 0,
            finished_flag_list: Arc::new([]),
            dst: None,
        }
    }

    pub(crate) fn set_dst(&mut self, sender: Sender<FrameBox>) {
        self.dst = Some(sender);
    }

    pub(crate) fn has_dst(&self) -> bool {
        self.dst.is_some()
    }

    pub(crate) fn take_dst(&mut self) -> Option<Sender<FrameBox>> {
        self.dst.take()
    }
}

pub(crate) const OFILTER_FLAG_DISABLE_CONVERT: u32 = 1 << 0;
pub(crate) const OFILTER_FLAG_AUDIO_24BIT: u32 = 1 << 1;
pub(crate) const OFILTER_FLAG_AUTOSCALE: u32 = 1 << 2;

pub(crate) struct OutputFilterOptions {
    pub(crate) name: String,
    pub(crate) enc: *const AVCodec,
    #[allow(dead_code)]
    pub(crate) format: AVPixelFormat,
    pub(crate) formats: Option<Vec<AVPixelFormat>>,
    pub(crate) audio_format: AVSampleFormat,
    pub(crate) audio_formats: Option<Vec<AVSampleFormat>>,
    pub(crate) framerate: AVRational,
    pub(crate) framerate_max: AVRational,
    pub(crate) framerates: Option<Vec<AVRational>>,
    #[allow(dead_code)]
    pub(crate) color_space: AVColorSpace,
    pub(crate) color_spaces: Option<Vec<AVColorSpace>>,
    #[allow(dead_code)]
    pub(crate) color_range: AVColorRange,
    pub(crate) color_ranges: Option<Vec<AVColorRange>>,
    pub(crate) vsync_method: Option<VSyncMethod>,
    pub(crate) sample_rate: i32,
    pub(crate) sample_rates: Option<Vec<i32>>,
    #[cfg(not(docsrs))]
    pub(crate) ch_layout: OwnedChannelLayout,
    /// Borrowed read-only snapshots from `avcodec_get_supported_config`; never pass to `av_channel_layout_uninit`.
    #[cfg(not(docsrs))]
    pub(crate) ch_layouts: Option<Vec<AVChannelLayout>>,
    pub(crate) trim_start_us: Option<i64>,
    pub(crate) trim_duration_us: Option<i64>,
    pub(crate) ts_offset: Option<i64>,
    pub(crate) flags: u32,

    /// Per-output request for the graph-level sws options of the auto-inserted
    /// `scale` filters. Copied from `Output::set_sws_opts` via the muxer. Used
    /// only when the graph itself (an explicit `FilterComplex`) did not set one;
    /// see `filter_task::configure_filtergraph`. Default `None`.
    pub(crate) sws_opts: Option<String>,

    /// Per-output request for the graph-level swr options of the auto-inserted
    /// `aresample` filters. See [`sws_opts`](Self::sws_opts). Default `None`.
    pub(crate) swr_opts: Option<String>,
}
// SAFETY: enc points at FFmpeg's static codec registry (read-only,
// process lifetime); `ch_layout` is owned via `OwnedChannelLayout` (Send);
// `ch_layouts` holds borrowed static codec-config snapshots. Sync is not implemented.
unsafe impl Send for OutputFilterOptions {}

impl OutputFilterOptions {
    pub(crate) fn new() -> Self {
        Self {
            name: "".to_string(),
            enc: null(),
            format: AVPixelFormat::AV_PIX_FMT_NONE,
            formats: None,
            audio_format: AVSampleFormat::AV_SAMPLE_FMT_NONE,
            audio_formats: None,
            framerate: AVRational { num: 0, den: 0 },
            framerate_max: AVRational { num: 0, den: 0 },
            framerates: None,
            color_space: AVColorSpace::AVCOL_SPC_UNSPECIFIED,
            color_spaces: None,
            color_range: AVColorRange::AVCOL_RANGE_UNSPECIFIED,
            color_ranges: None,
            vsync_method: None,
            sample_rate: 0,
            sample_rates: None,
            #[cfg(not(docsrs))]
            ch_layout: OwnedChannelLayout::new_unspec(),
            #[cfg(not(docsrs))]
            ch_layouts: None,
            trim_start_us: None,
            trim_duration_us: None,
            ts_offset: None,
            flags: 0,
            sws_opts: None,
            swr_opts: None,
        }
    }
}

#[cfg(all(test, not(docsrs)))]
mod tests {
    use super::*;
    use ffmpeg_sys_next::{av_channel_layout_custom_init, AVChannel};

    #[test]
    fn owned_channel_layout_deep_copies_custom_map_and_drops_cleanly() {
        let mut owned = OwnedChannelLayout::new_unspec();
        // SAFETY: allocates a 2-channel custom layout map owned by `owned`.
        let ret = unsafe { av_channel_layout_custom_init(owned.as_mut(), 2) };
        assert_eq!(ret, 0);
        // SAFETY: `custom_init` succeeded with 2 entries in `u.map`.
        unsafe {
            (*owned.as_mut().u.map).id = AVChannel::AV_CHAN_FRONT_LEFT;
            (*owned.as_mut().u.map.add(1)).id = AVChannel::AV_CHAN_FRONT_RIGHT;
        }
        let cloned = owned.try_clone().expect("deep copy custom layout");
        assert_eq!(cloned.as_ref().order, AVChannelOrder::AV_CHANNEL_ORDER_CUSTOM);
        assert_eq!(cloned.as_ref().nb_channels, 2);
        // SAFETY: both own independent `u.map` heap allocations.
        unsafe {
            assert_ne!(owned.as_ref().u.map, cloned.as_ref().u.map);
            assert_eq!((*cloned.as_ref().u.map.add(1)).id, AVChannel::AV_CHAN_FRONT_RIGHT);
        }
        drop(owned);
        // SAFETY: `cloned` must remain valid after `owned` drops.
        unsafe {
            assert_eq!((*cloned.as_ref().u.map).id, AVChannel::AV_CHAN_FRONT_LEFT);
        }
    }
}
