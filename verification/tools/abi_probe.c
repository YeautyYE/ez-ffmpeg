#include <stdalign.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include <libavcodec/avcodec.h>
#include <libavcodec/bsf.h>
#include <libavformat/avformat.h>
#include <libavformat/avio.h>
#include <libavutil/avutil.h>
#include <libavutil/frame.h>
#include <libavutil/pixdesc.h>

#ifdef __APPLE__
#include <sys/event.h>
#include <time.h>
#endif

#define PRINT_TYPE(name, ty)                                                                       \
    do {                                                                                           \
        printf("TYPE.%s.size=%zu\n", name, sizeof(ty));                                            \
        printf("TYPE.%s.align=%zu\n", name, alignof(ty));                                          \
    } while (0)

#define PRINT_FIELD(name, ty, field)                                                               \
    do {                                                                                           \
        printf("FIELD.%s.%s.offset=%zu\n", name, #field, offsetof(ty, field));                     \
        printf("FIELD.%s.%s.size=%zu\n", name, #field, sizeof(((ty *)0)->field));                  \
    } while (0)

int main(void) {
    unsigned hdr_fmt_major = AV_VERSION_MAJOR(LIBAVFORMAT_VERSION_INT);
    unsigned hdr_fmt_minor = AV_VERSION_MINOR(LIBAVFORMAT_VERSION_INT);
    unsigned hdr_cod_major = AV_VERSION_MAJOR(LIBAVCODEC_VERSION_INT);
    unsigned hdr_cod_minor = AV_VERSION_MINOR(LIBAVCODEC_VERSION_INT);
    unsigned hdr_utl_major = AV_VERSION_MAJOR(LIBAVUTIL_VERSION_INT);
    unsigned hdr_utl_minor = AV_VERSION_MINOR(LIBAVUTIL_VERSION_INT);

    unsigned run_fmt = avformat_version();
    unsigned run_cod = avcodec_version();
    unsigned run_utl = avutil_version();

    printf("VERSION.libavformat.header=%u.%u.%u\n",
           hdr_fmt_major, hdr_fmt_minor, AV_VERSION_MICRO(LIBAVFORMAT_VERSION_INT));
    printf("VERSION.libavformat.runtime=%u.%u.%u\n",
           AV_VERSION_MAJOR(run_fmt), AV_VERSION_MINOR(run_fmt), AV_VERSION_MICRO(run_fmt));
    printf("VERSION.libavcodec.header=%u.%u.%u\n",
           hdr_cod_major, hdr_cod_minor, AV_VERSION_MICRO(LIBAVCODEC_VERSION_INT));
    printf("VERSION.libavcodec.runtime=%u.%u.%u\n",
           AV_VERSION_MAJOR(run_cod), AV_VERSION_MINOR(run_cod), AV_VERSION_MICRO(run_cod));
    printf("VERSION.libavutil.header=%u.%u.%u\n",
           hdr_utl_major, hdr_utl_minor, AV_VERSION_MICRO(LIBAVUTIL_VERSION_INT));
    printf("VERSION.libavutil.runtime=%u.%u.%u\n",
           AV_VERSION_MAJOR(run_utl), AV_VERSION_MINOR(run_utl), AV_VERSION_MICRO(run_utl));

    if (hdr_fmt_major != AV_VERSION_MAJOR(run_fmt) || hdr_fmt_minor != AV_VERSION_MINOR(run_fmt) ||
        hdr_cod_major != AV_VERSION_MAJOR(run_cod) || hdr_cod_minor != AV_VERSION_MINOR(run_cod) ||
        hdr_utl_major != AV_VERSION_MAJOR(run_utl) || hdr_utl_minor != AV_VERSION_MINOR(run_utl)) {
        fprintf(stderr, "ABI probe error: header version does not match runtime library version\n");
        return 2;
    }

    PRINT_TYPE("AVFrame", AVFrame);
    PRINT_FIELD("AVFrame", AVFrame, data);
    PRINT_FIELD("AVFrame", AVFrame, linesize);
    PRINT_FIELD("AVFrame", AVFrame, width);
    PRINT_FIELD("AVFrame", AVFrame, height);
    PRINT_FIELD("AVFrame", AVFrame, format);
    PRINT_FIELD("AVFrame", AVFrame, crop_top);
    PRINT_FIELD("AVFrame", AVFrame, crop_bottom);
    PRINT_FIELD("AVFrame", AVFrame, crop_left);
    PRINT_FIELD("AVFrame", AVFrame, crop_right);
    PRINT_FIELD("AVFrame", AVFrame, color_range);

    PRINT_TYPE("AVIOContext", AVIOContext);
    PRINT_FIELD("AVIOContext", AVIOContext, buffer);
    PRINT_FIELD("AVIOContext", AVIOContext, opaque);
    PRINT_FIELD("AVIOContext", AVIOContext, seekable);
    PRINT_FIELD("AVIOContext", AVIOContext, read_packet);
    PRINT_FIELD("AVIOContext", AVIOContext, write_packet);
    PRINT_FIELD("AVIOContext", AVIOContext, seek);

    PRINT_TYPE("AVFormatContext", AVFormatContext);
    PRINT_FIELD("AVFormatContext", AVFormatContext, pb);
    PRINT_FIELD("AVFormatContext", AVFormatContext, flags);
    PRINT_FIELD("AVFormatContext", AVFormatContext, oformat);
    PRINT_FIELD("AVFormatContext", AVFormatContext, io_open);
    PRINT_FIELD("AVFormatContext", AVFormatContext, interrupt_callback);

    PRINT_TYPE("AVOutputFormat", AVOutputFormat);
    PRINT_FIELD("AVOutputFormat", AVOutputFormat, flags);

    PRINT_TYPE("AVCodecContext", AVCodecContext);
    PRINT_FIELD("AVCodecContext", AVCodecContext, opaque);
    PRINT_FIELD("AVCodecContext", AVCodecContext, get_format);
    PRINT_FIELD("AVCodecContext", AVCodecContext, pkt_timebase);

    PRINT_TYPE("AVPixFmtDescriptor", AVPixFmtDescriptor);
    PRINT_FIELD("AVPixFmtDescriptor", AVPixFmtDescriptor, flags);
    PRINT_FIELD("AVPixFmtDescriptor", AVPixFmtDescriptor, log2_chroma_w);
    PRINT_FIELD("AVPixFmtDescriptor", AVPixFmtDescriptor, log2_chroma_h);

    PRINT_TYPE("AVIOInterruptCB", AVIOInterruptCB);
    PRINT_FIELD("AVIOInterruptCB", AVIOInterruptCB, callback);
    PRINT_FIELD("AVIOInterruptCB", AVIOInterruptCB, opaque);

    PRINT_TYPE("AVBSFContext", AVBSFContext);
    PRINT_FIELD("AVBSFContext", AVBSFContext, av_class);
    PRINT_FIELD("AVBSFContext", AVBSFContext, filter);
    PRINT_FIELD("AVBSFContext", AVBSFContext, priv_data);
    PRINT_FIELD("AVBSFContext", AVBSFContext, par_in);
    PRINT_FIELD("AVBSFContext", AVBSFContext, par_out);
    PRINT_FIELD("AVBSFContext", AVBSFContext, time_base_in);
    PRINT_FIELD("AVBSFContext", AVBSFContext, time_base_out);

#ifdef __APPLE__
    PRINT_TYPE("kevent", struct kevent);
    PRINT_FIELD("kevent", struct kevent, ident);
    PRINT_FIELD("kevent", struct kevent, filter);
    PRINT_FIELD("kevent", struct kevent, flags);
    PRINT_FIELD("kevent", struct kevent, fflags);
    PRINT_FIELD("kevent", struct kevent, data);
    PRINT_FIELD("kevent", struct kevent, udata);

    PRINT_TYPE("timespec", struct timespec);
    PRINT_FIELD("timespec", struct timespec, tv_sec);
    PRINT_FIELD("timespec", struct timespec, tv_nsec);
#endif

    return 0;
}
