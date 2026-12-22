#!/bin/sh
# A heredoc lets this work both as ./install.sh and as curl ... | sh.
bash -s -- "$0" "$@" <<'STEWARD_INSTALL'
set -euo pipefail

script=$1; shift
prefix=${STEWARD_PREFIX:-$HOME/.local}
skill=none
doctor=1
usage='Usage: install.sh [--prefix DIR] [--skill antigravity|claude|codex|dsh|all|none] [--no-doctor]'
fail() { echo "steward installer: $*" >&2; exit 1; }
while (($#)); do
  case "$1" in
    --prefix) [[ $# -ge 2 && -n $2 ]] || fail "$usage"; prefix=$2; shift 2 ;;
    --skill) [[ $# -ge 2 ]] || fail "$usage"; skill=$2; shift 2 ;;
    --no-doctor) doctor=0; shift ;;
    -h|--help) echo "$usage"; exit 0 ;;
    *) fail "$usage" ;;
  esac
done
case "$skill" in
  antigravity|claude|codex|dsh|all|none) ;;
  *) fail "$usage" ;;
esac
python3 -c 'import sys; sys.exit(sys.version_info < (3, 12))' || fail 'Python 3.12 or newer (python3) is required'

root=$(cd -- "$(dirname -- "$script")" && pwd -P)
if [[ ! -f $script || ! -x $root/libexec/steward/steward-kernel-bridge ]]; then
  case "$(uname -s):$(uname -m)" in
    Linux:x86_64) target=linux-x86_64 ;;
    Linux:aarch64|Linux:arm64) target=linux-aarch64 ;;
    Darwin:arm64) target=macos-arm64 ;;
    Darwin:x86_64) target=macos-x86_64 ;;
    *) fail 'unsupported platform (use Linux, macOS, or WSL2)' ;;
  esac
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  repo=${STEWARD_REPO:-herenfor/steward}
  base=${STEWARD_RELEASE_BASE:-https://github.com/$repo/releases/${STEWARD_VERSION:+download/$STEWARD_VERSION}${STEWARD_VERSION:-latest/download}}
  curl -fsSL "$base/SHA256SUMS" -o "$tmp/SHA256SUMS"
  archive=$(awk -v suffix="-$target.tar.gz" 'substr($2, length($2)-length(suffix)+1) == suffix {print $2; exit}' "$tmp/SHA256SUMS")
  [[ $archive =~ ^steward-[0-9][a-zA-Z0-9.+_-]*-$target\.tar\.gz$ ]] || fail "release archive missing for $target"
  awk -v file="$archive" '$2 == file {print $1 "  " file; exit}' "$tmp/SHA256SUMS" > "$tmp/archive.sum"
  curl -fsSL "$base/$archive" -o "$tmp/$archive"
  (
    cd "$tmp"
    if command -v sha256sum >/dev/null; then
      sha256sum -c archive.sum
    elif command -v shasum >/dev/null; then
      shasum -a 256 -c archive.sum
    else
      fail 'sha256sum or shasum is required to verify the release'
    fi
    tar -xzf "$archive"
  )
  root="$tmp/${archive%.tar.gz}"
fi

mkdir -p -- "$prefix/libexec" "$prefix/share" "$prefix/bin"
prefix=$(cd -- "$prefix" && pwd -P)
if [[ $root != "$prefix" ]]; then
  rm -rf -- "$prefix/libexec/steward" "$prefix/share/steward"
  cp -pR -- "$root/libexec/steward" "$prefix/libexec/steward"
  cp -pR -- "$root/share/steward" "$prefix/share/steward"
fi
# The launcher resolves its own symlinks and expects libexec/steward at the prefix.
if [[ ! "$root/bin/steward" -ef "$prefix/libexec/steward-launcher" ]]; then
  install -m 755 "$root/bin/steward" "$prefix/libexec/steward-launcher"
fi
ln -sfn ../libexec/steward-launcher "$prefix/bin/steward"

install_skill() {
  mkdir -p -- "$1/steward"
  install -m 644 "$prefix/share/steward/skills/steward/SKILL.md" "$1/steward/SKILL.md"
}
case "$skill" in antigravity|all) install_skill "$HOME/.gemini/config/skills" ;; esac
case "$skill" in claude|all) install_skill "$HOME/.claude/skills" ;; esac
case "$skill" in codex|all) install_skill "${CODEX_HOME:-$HOME/.codex}/skills" ;; esac
case "$skill" in dsh|all) install_skill "${DSH_HOME:-$HOME/.dsh}/skills" ;; esac
printf 'Installed Steward: %s/bin/steward\n' "$prefix"
if ((doctor)); then "$prefix/bin/steward" doctor; fi
STEWARD_INSTALL
