#!/usr/bin/env bash
# Runs the library unit tests together with every integration test target listed
# in cpu-test-targets.txt, forwarding any caller flags (--features, -- ..., etc.)
# verbatim to `cargo test`. Compatible with macOS Bash 3.2 and Windows Git Bash.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
targets_file="$script_dir/cpu-test-targets.txt"

if [ ! -f "$targets_file" ]; then
  echo "Missing CPU test target list: $targets_file" >&2
  exit 1
fi

test_args=()
while IFS= read -r line || [ -n "$line" ]; do
  line="${line%$'\r'}"
  case "$line" in
    ""|\#*) continue ;;
  esac
  test_args+=(--test "$line")
done < "$targets_file"

if [ "${#test_args[@]}" -eq 0 ]; then
  echo "CPU test target list is empty: $targets_file" >&2
  exit 1
fi

exec cargo test --lib "${test_args[@]}" "$@"
