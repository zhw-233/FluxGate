#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

run_format_check() {
  if ! command -v clang-format >/dev/null 2>&1; then
    echo "error: clang-format is not installed" >&2
    exit 1
  fi

  local file_list=""
  file_list="$(find include src tests -type f \( -name '*.hpp' -o -name '*.cpp' \) | LC_ALL=C sort)"

  local files=()
  while IFS= read -r file; do
    if [[ -n "$file" ]]; then
      files+=("$file")
    fi
  done <<< "$file_list"

  if [[ ${#files[@]} -eq 0 ]]; then
    echo "error: no C++ source files found under include/, src/, or tests/" >&2
    exit 1
  fi

  echo "[format] checking ${#files[@]} C++ files with $(clang-format --version)"
  clang-format --dry-run --Werror "${files[@]}"
}

run_preset() {
  local preset="$1"
  echo "[cmake] configure: ${preset}"
  cmake --preset "$preset"
  echo "[cmake] build: ${preset}"
  cmake --build --preset "$preset"
  echo "[ctest] test: ${preset}"

  if [[ "$preset" == "asan" ]]; then
    local asan_opts="halt_on_error=1:strict_string_checks=1"
    if [[ "$(uname -s)" == "Linux" ]]; then
      asan_opts="${asan_opts}:detect_leaks=1"
    fi
    ASAN_OPTIONS="$asan_opts" \
    UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=1" \
      ctest --preset "$preset" --output-on-failure --no-tests=error
  else
    ctest --preset "$preset" --output-on-failure --no-tests=error
  fi
}

mode="${1:-all}"
case "$mode" in
  all)
    run_format_check
    run_preset debug
    run_preset asan
    ;;
  format)
    run_format_check
    ;;
  debug|asan|release)
    run_preset "$mode"
    ;;
  *)
    echo "Usage: $0 [all|format|debug|asan|release]" >&2
    exit 2
    ;;
esac

echo "[check] OK (${mode})"
