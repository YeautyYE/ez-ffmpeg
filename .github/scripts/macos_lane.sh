#!/usr/bin/env bash
# Executes one macOS ARM64 FFmpeg verification lane inside an isolated detached
# git worktree and dedicated CARGO_TARGET_DIR under $RUNNER_TEMP.
#
# Usage:
#   bash .github/scripts/macos_lane.sh 9.1
#   bash .github/scripts/macos_lane.sh 7.1
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <9.1|7.1>" >&2
  exit 1
fi

lane="$1"
case "$lane" in
  9.1|7.1) ;;
  *)
    echo "Unsupported macOS lane '$lane' (expected 9.1 or 7.1)" >&2
    exit 1
    ;;
esac

if [ -z "${RUNNER_TEMP:-}" ]; then
  echo "RUNNER_TEMP must be set" >&2
  exit 1
fi

repo_root="$(pwd -P)"
examples=(
  --example packet_sink_avc
  --example packet_sink_aac_channel
  --example packet_sink_av_transport
  --example hdr_to_sdr
  --example http_input
)
macos_skips=(
  --
  --skip core::scheduler::ffmpeg_scheduler::tests::test_hwaccel
  --skip core::scheduler::ffmpeg_scheduler::tests::test_to_stdout
)

log_disk() {
  local label="$1"
  echo "=== Disk usage [$label] ==="
  df -h "$RUNNER_TEMP"
  if [ -n "${CARGO_TARGET_DIR:-}" ] && [ -d "$CARGO_TARGET_DIR" ]; then
    du -sh "$CARGO_TARGET_DIR"
  fi
}

prepare_worktree() {
  local wt="$1"
  if [ -e "$wt" ]; then
    git -C "$repo_root" worktree remove --force "$wt" || rm -rf "$wt"
  fi
  git -C "$repo_root" worktree prune
  git -C "$repo_root" worktree add --detach "$wt" HEAD
}

if [ "$lane" = "9.1" ]; then
  worktree="$RUNNER_TEMP/ez-work-91"
  export CARGO_TARGET_DIR="$RUNNER_TEMP/ez-target-91"
  rm -rf "$CARGO_TARGET_DIR"
  prepare_worktree "$worktree"
  cd "$worktree"

  log_disk "9.1 start"

  if ! resolved="$(cargo tree -i ffmpeg-sys-next --format '{p}' \
                     --color never --depth 0 \
                     | head -1 | sed 's/.* v\([0-9][0-9.]*\).*/\1/')"; then
    echo "cargo tree failed to resolve ffmpeg-sys-next (see the error above)" >&2
    exit 1
  fi
  if [ -z "$resolved" ]; then
    echo "ffmpeg-sys-next is not in the resolved graph" >&2
    exit 1
  fi
  case "$resolved" in
    9.1.*) echo "ffmpeg-sys-next $resolved selects release/9.1" ;;
    *)
      echo "lane labels FFmpeg 9.1 but ffmpeg-sys-next $resolved would clone release/${resolved%.*} — fix the label or pin the crate" >&2
      exit 1
      ;;
  esac

  build_features="ffmpeg-sys-next/build-videotoolbox,async,opengl,wgpu,rtmp,flv,subtitle,cli,http-input"
  test_features="ffmpeg-sys-next/build-videotoolbox,async,rtmp,flv,subtitle,wgpu,cli,http-input"

  cargo build --features "$build_features" --verbose
  cargo test --lib --tests --features "$build_features" --no-run
  cargo build --features ffmpeg-sys-next/build-videotoolbox --verbose

  log_disk "9.1 after test-tree build"

  bash "$worktree/.github/scripts/run_cpu_tests.sh" --features "$test_features" "${macos_skips[@]}"
  cargo check "${examples[@]}" --features "$test_features"

  log_disk "9.1 complete"
else
  worktree="$RUNNER_TEMP/ez-work-71"
  export CARGO_TARGET_DIR="$RUNNER_TEMP/ez-target-71"
  rm -rf "$CARGO_TARGET_DIR"

  # ffmpeg@7 is keg-only and uses absolute Homebrew install names, so its
  # shared libraries remain discoverable without DYLD_LIBRARY_PATH.
  HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_INSTALL_CLEANUP=1 brew untap aws/tap >/dev/null 2>&1 || true
  HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_INSTALL_CLEANUP=1 brew install ffmpeg@7

  prefix="$(brew --prefix ffmpeg@7)"
  canonical_prefix="$(cd "$prefix" && pwd -P)"
  export PKG_CONFIG_PATH="$canonical_prefix/lib/pkgconfig"
  export PATH="$canonical_prefix/bin:$PATH"

  version="$("$canonical_prefix/bin/ffmpeg" -version | sed -n 's/^ffmpeg version \([^ ]*\).*/\1/p')"
  case "$version" in
    7.1*) ;;
    *)
      echo "Expected FFmpeg 7.1.x, found $version" >&2
      exit 1
      ;;
  esac

  pc_prefix="$(pkg-config --variable=prefix libavcodec)"
  canonical_pc_prefix="$(cd "$pc_prefix" && pwd -P)"
  if [ "$canonical_pc_prefix" != "$canonical_prefix" ]; then
    echo "pkg-config libavcodec prefix '$canonical_pc_prefix' does not match Homebrew ffmpeg@7 keg '$canonical_prefix'" >&2
    exit 1
  fi
  echo "Verified libavcodec $(pkg-config --modversion libavcodec) at $canonical_pc_prefix"

  log_disk "7.1 after brew install"

  prepare_worktree "$worktree"
  cd "$worktree"

  build_features="async,opengl,wgpu,rtmp,flv,subtitle,cli,http-input"
  test_features="async,rtmp,flv,subtitle,wgpu,cli,http-input"

  cargo build --features "$build_features" --verbose
  cargo test --lib --tests --features "$build_features" --no-run
  cargo build --verbose

  bash "$worktree/.github/scripts/run_cpu_tests.sh" --features "$test_features" "${macos_skips[@]}"

  # Homebrew ffmpeg links libzimg, so this is the one hosted lane where the
  # zscale tone-map E2E is guaranteed runnable.
  EZ_FFMPEG_ZSCALE_MUST_RUN=1 cargo test --test hdr_to_sdr_detection --features "$test_features" zscale

  cargo check "${examples[@]}" --features "$test_features"

  log_disk "7.1 before debug target cleanup"
  rm -rf "$CARGO_TARGET_DIR"
  if [ -e "$CARGO_TARGET_DIR" ]; then
    echo "Failed to remove $CARGO_TARGET_DIR before release bench" >&2
    exit 1
  fi
  log_disk "7.1 after debug target cleanup"

  # Homebrew ffmpeg@7 is GPL and typically ships cropdetect; run the ignored
  # 1080p smoke in release mode after clearing the debug target tree so both
  # artifact trees never coexist on the 14 GB runner disk.
  cargo test --release --test crop_parity_bench --features "$test_features" -- --ignored --exact rust_on_off_letterbox_1080_smoke

  log_disk "7.1 after release bench"
fi
