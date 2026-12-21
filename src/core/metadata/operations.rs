// Metadata operations - writing and copying
// Based on FFmpeg ffmpeg_mux_init.c

use super::metadata_type::MetadataType;
use super::stream_specifier::StreamSpecifier;
use ffmpeg_sys_next::{
    av_dict_copy, av_dict_set, AVDictionary, AVFormatContext, AVStream, AV_DICT_DONT_OVERWRITE,
};
use std::ffi::CString;

/// Add metadata to output file
///
/// FFmpeg reference: ffmpeg_mux_init.c:2726 of_add_metadata
///
/// # Safety
/// This function is unsafe because it dereferences raw FFmpeg pointers.
/// The caller must ensure that:
/// - `oc` is a valid pointer to an initialized AVFormatContext
/// - The AVFormatContext remains valid for the duration of this call
/// - All streams, chapters, and programs in the context are properly initialized
pub unsafe fn of_add_metadata(
    oc: *mut AVFormatContext,
    global_metadata: &Option<std::collections::HashMap<String, String>>,
    stream_metadata: &[(String, String, String)], // (spec, key, value) tuples
    chapter_metadata: &std::collections::HashMap<usize, std::collections::HashMap<String, String>>,
    program_metadata: &std::collections::HashMap<usize, std::collections::HashMap<String, String>>,
) -> Result<(), String> {
    if oc.is_null() {
        return Err("AVFormatContext is null".to_string());
    }

    // 1. Add global metadata
    if let Some(metadata) = global_metadata {
        for (key, value) in metadata {
            let c_key =
                CString::new(key.as_str()).map_err(|e| format!("Invalid key '{}': {}", key, e))?;

            let result = if value.is_empty() {
                // Empty value means delete the key (FFmpeg behavior)
                av_dict_set(&mut (*oc).metadata, c_key.as_ptr(), std::ptr::null(), 0)
            } else {
                let c_value = CString::new(value.as_str())
                    .map_err(|e| format!("Invalid value for key '{}': {}", key, e))?;
                av_dict_set(&mut (*oc).metadata, c_key.as_ptr(), c_value.as_ptr(), 0)
            };

            if result < 0 {
                log::warn!(
                    "Failed to set global metadata key '{}': error code {}",
                    key,
                    result
                );
            }
        }
    }

    // 2. Add stream metadata
    // For each (spec, key, value) tuple, match against all streams and apply
    for (spec_str, key, value) in stream_metadata {
        let specifier = StreamSpecifier::parse(spec_str)
            .map_err(|e| format!("Invalid stream specifier '{}': {}", spec_str, e))?;

        let stream_ptrs: Vec<*mut AVStream> = crate::core::ffi_slice::slice_from_raw_parts(
            (*oc).streams,
            (*oc).nb_streams as usize,
        )
        .map(|s| s.to_vec())
        .unwrap_or_default(); // fallback-ok: missing/inconsistent stream table has no matchable streams

        for stream_ptr in stream_ptrs {
            if stream_ptr.is_null() {
                continue;
            }

            if specifier.matches(oc, stream_ptr) {
                let stream_ref = &mut *stream_ptr;

                let c_key = CString::new(key.as_str())
                    .map_err(|e| format!("Invalid key '{}': {}", key, e))?;

                let result = if value.is_empty() {
                    // Empty value means delete the key
                    av_dict_set(
                        &mut stream_ref.metadata,
                        c_key.as_ptr(),
                        std::ptr::null(),
                        0,
                    )
                } else {
                    let c_value = CString::new(value.as_str())
                        .map_err(|e| format!("Invalid value for key '{}': {}", key, e))?;
                    av_dict_set(
                        &mut stream_ref.metadata,
                        c_key.as_ptr(),
                        c_value.as_ptr(),
                        0,
                    )
                };

                if result < 0 {
                    log::warn!(
                        "Failed to set stream metadata key '{}': error code {}",
                        key,
                        result
                    );
                }
            }
        }
    }

    // 3. Add chapter metadata
    for (chapter_idx, metadata) in chapter_metadata {
        let chapter_idx = *chapter_idx;

        if chapter_idx >= (*oc).nb_chapters as usize {
            log::warn!(
                "Invalid chapter index {}: only {} chapters exist",
                chapter_idx,
                (*oc).nb_chapters
            );
            continue;
        }

        let Some(chapters) = crate::core::ffi_slice::slice_from_raw_parts(
            (*oc).chapters,
            (*oc).nb_chapters as usize,
        ) else {
            log::warn!("Chapter table is null or invalid");
            continue;
        };
        let chapter_ptr = chapters[chapter_idx];

        if chapter_ptr.is_null() {
            log::warn!("Chapter {} pointer is null", chapter_idx);
            continue;
        }

        let chapter_ref = &mut *chapter_ptr;

        for (key, value) in metadata {
            let c_key =
                CString::new(key.as_str()).map_err(|e| format!("Invalid key '{}': {}", key, e))?;

            let result = if value.is_empty() {
                av_dict_set(
                    &mut chapter_ref.metadata,
                    c_key.as_ptr(),
                    std::ptr::null(),
                    0,
                )
            } else {
                let c_value = CString::new(value.as_str())
                    .map_err(|e| format!("Invalid value for key '{}': {}", key, e))?;
                av_dict_set(
                    &mut chapter_ref.metadata,
                    c_key.as_ptr(),
                    c_value.as_ptr(),
                    0,
                )
            };

            if result < 0 {
                log::warn!(
                    "Failed to set chapter {} metadata key '{}': error code {}",
                    chapter_idx,
                    key,
                    result
                );
            }
        }
    }

    // 4. Add program metadata
    for (program_idx, metadata) in program_metadata {
        let program_idx = *program_idx;

        if program_idx >= (*oc).nb_programs as usize {
            log::warn!(
                "Invalid program index {}: only {} programs exist",
                program_idx,
                (*oc).nb_programs
            );
            continue;
        }

        let Some(programs) = crate::core::ffi_slice::slice_from_raw_parts(
            (*oc).programs,
            (*oc).nb_programs as usize,
        ) else {
            log::warn!("Program table is null or invalid");
            continue;
        };
        let program_ptr = programs[program_idx];

        if program_ptr.is_null() {
            log::warn!("Program {} pointer is null", program_idx);
            continue;
        }

        let program_ref = &mut *program_ptr;

        for (key, value) in metadata {
            let c_key =
                CString::new(key.as_str()).map_err(|e| format!("Invalid key '{}': {}", key, e))?;

            let result = if value.is_empty() {
                av_dict_set(
                    &mut program_ref.metadata,
                    c_key.as_ptr(),
                    std::ptr::null(),
                    0,
                )
            } else {
                let c_value = CString::new(value.as_str())
                    .map_err(|e| format!("Invalid value for key '{}': {}", key, e))?;
                av_dict_set(
                    &mut program_ref.metadata,
                    c_key.as_ptr(),
                    c_value.as_ptr(),
                    0,
                )
            };

            if result < 0 {
                log::warn!(
                    "Failed to set program {} metadata key '{}': error code {}",
                    program_idx,
                    key,
                    result
                );
            }
        }
    }

    Ok(())
}

/// Copy metadata from input to output based on metadata mapping
///
/// FFmpeg reference: ffmpeg_mux_init.c:2826 copy_metadata
///
/// # Safety
/// This function is unsafe because it dereferences raw FFmpeg pointers.
/// The caller must ensure that:
/// - `input_ctx` and `output_ctx` are valid pointers to initialized AVFormatContext structures
/// - Both contexts remain valid for the duration of this call
/// - All streams, chapters, and programs are properly initialized
pub unsafe fn copy_metadata(
    input_ctx: *const AVFormatContext,
    output_ctx: *mut AVFormatContext,
    src_type: &MetadataType,
    dst_type: &MetadataType,
) -> Result<(), String> {
    if input_ctx.is_null() {
        return Err("Input AVFormatContext is null".to_string());
    }
    if output_ctx.is_null() {
        return Err("Output AVFormatContext is null".to_string());
    }

    let src_dict = match src_type {
        MetadataType::Global => (*input_ctx).metadata,

        MetadataType::Stream(specifier) => {
            let Some(streams) = crate::core::ffi_slice::slice_from_raw_parts(
                (*input_ctx).streams,
                (*input_ctx).nb_streams as usize,
            ) else {
                log::warn!("Input stream table is null or invalid");
                return Ok(());
            };
            let mut found_dict: Option<*mut AVDictionary> = None;

            for &stream_ptr in streams {
                if !stream_ptr.is_null() && specifier.matches(input_ctx, stream_ptr) {
                    found_dict = Some((*stream_ptr).metadata);
                    break;
                }
            }

            match found_dict {
                Some(dict) => dict,
                None => {
                    log::warn!("No matching input stream found for specifier");
                    return Ok(());
                }
            }
        }

        MetadataType::Chapter(idx) => {
            let idx = *idx;
            let nb_chapters = (*input_ctx).nb_chapters as usize;
            if idx >= nb_chapters {
                return Err(format!(
                    "Invalid source chapter index {}: only {} chapters exist",
                    idx, nb_chapters
                ));
            }
            let Some(chapters) =
                crate::core::ffi_slice::slice_from_raw_parts((*input_ctx).chapters, nb_chapters)
            else {
                return Err("Source chapter table is null or invalid".to_string());
            };
            let chapter_ptr = chapters[idx];
            if chapter_ptr.is_null() {
                return Err(format!("Source chapter {} pointer is null", idx));
            }
            (*chapter_ptr).metadata
        }

        MetadataType::Program(idx) => {
            let idx = *idx;
            let nb_programs = (*input_ctx).nb_programs as usize;
            if idx >= nb_programs {
                return Err(format!(
                    "Invalid source program index {}: only {} programs exist",
                    idx, nb_programs
                ));
            }
            let Some(programs) =
                crate::core::ffi_slice::slice_from_raw_parts((*input_ctx).programs, nb_programs)
            else {
                return Err("Source program table is null or invalid".to_string());
            };
            let program_ptr = programs[idx];
            if program_ptr.is_null() {
                return Err(format!("Source program {} pointer is null", idx));
            }
            (*program_ptr).metadata
        }
    };

    match dst_type {
        MetadataType::Global => {
            av_dict_copy(&mut (*output_ctx).metadata, src_dict, AV_DICT_DONT_OVERWRITE);
        }

        MetadataType::Stream(specifier) => {
            let stream_ptrs: Vec<*mut AVStream> = crate::core::ffi_slice::slice_from_raw_parts(
                (*output_ctx).streams,
                (*output_ctx).nb_streams as usize,
            )
            .map(|s| s.to_vec())
            .unwrap_or_default(); // fallback-ok: missing/inconsistent stream table has no matchable streams

            for stream_ptr in stream_ptrs {
                if !stream_ptr.is_null() && specifier.matches(output_ctx, stream_ptr) {
                    let stream_ref = &mut *stream_ptr;
                    av_dict_copy(&mut stream_ref.metadata, src_dict, AV_DICT_DONT_OVERWRITE);
                }
            }
        }

        MetadataType::Chapter(idx) => {
            let idx = *idx;
            let nb_chapters = (*output_ctx).nb_chapters as usize;
            if idx >= nb_chapters {
                return Err(format!(
                    "Invalid destination chapter index {}: only {} chapters exist",
                    idx, nb_chapters
                ));
            }
            let Some(chapters) =
                crate::core::ffi_slice::slice_from_raw_parts((*output_ctx).chapters, nb_chapters)
            else {
                return Err("Destination chapter table is null or invalid".to_string());
            };
            let chapter_ptr = chapters[idx];
            if chapter_ptr.is_null() {
                return Err(format!("Destination chapter {} pointer is null", idx));
            }
            let chapter_ref = &mut *chapter_ptr;
            av_dict_copy(&mut chapter_ref.metadata, src_dict, AV_DICT_DONT_OVERWRITE);
        }

        MetadataType::Program(idx) => {
            let idx = *idx;
            let nb_programs = (*output_ctx).nb_programs as usize;
            if idx >= nb_programs {
                return Err(format!(
                    "Invalid destination program index {}: only {} programs exist",
                    idx, nb_programs
                ));
            }
            let Some(programs) =
                crate::core::ffi_slice::slice_from_raw_parts((*output_ctx).programs, nb_programs)
            else {
                return Err("Destination program table is null or invalid".to_string());
            };
            let program_ptr = programs[idx];
            if program_ptr.is_null() {
                return Err(format!("Destination program {} pointer is null", idx));
            }
            let program_ref = &mut *program_ptr;
            av_dict_copy(&mut program_ref.metadata, src_dict, AV_DICT_DONT_OVERWRITE);
        }
    }

    Ok(())
}
