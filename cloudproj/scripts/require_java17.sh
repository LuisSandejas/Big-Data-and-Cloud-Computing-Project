#!/usr/bin/env bash
# Find a Java 17+ runtime for PySpark and fail with install instructions if none.
#
#   source scripts/require_java17.sh   # exports JAVA_HOME/PATH for the calling script
#   scripts/require_java17.sh          # check only (used by `make check-java`)
#
# Search order: $JAVA_HOME, macOS /usr/libexec/java_home -v 17, Homebrew
# openjdk@17 (keg-only, so not on PATH by default), then `java` on PATH.

_java_major() {
  # Prints the major version of the given java binary, e.g. 17.
  "$1" -version 2>&1 | awk -F'"' '/version/ {split($2, v, "."); print (v[1] == "1" ? v[2] : v[1]); exit}'
}

_find_java17() {
  local cand
  local -a homes=()
  [[ -n "${JAVA_HOME:-}" ]] && homes+=("$JAVA_HOME")
  if [[ -x /usr/libexec/java_home ]]; then
    cand="$(/usr/libexec/java_home -v 17 2>/dev/null || true)"
    [[ -n "$cand" ]] && homes+=("$cand")
  fi
  for cand in /opt/homebrew/opt/openjdk@17 /usr/local/opt/openjdk@17; do
    [[ -d "$cand" ]] && homes+=("$cand/libexec/openjdk.jdk/Contents/Home" "$cand")
  done
  for cand in ${homes[@]+"${homes[@]}"}; do
    if [[ -x "$cand/bin/java" ]] && [[ "$(_java_major "$cand/bin/java")" -ge 17 ]] 2>/dev/null; then
      echo "$cand"
      return 0
    fi
  done
  if command -v java >/dev/null 2>&1; then
    local java_bin major
    java_bin="$(command -v java)"
    major="$(_java_major "$java_bin")"
    if [[ -n "$major" ]] && [[ "$major" -ge 17 ]] 2>/dev/null; then
      # Resolve symlinks to the real JDK home (…/bin/java → …).
      java_bin="$(cd "$(dirname "$java_bin")" && pwd -P)/java"
      echo "$(dirname "$(dirname "$java_bin")")"
      return 0
    fi
  fi
  return 1
}

_require_java17_main() {
  local home
  if ! home="$(_find_java17)"; then
    cat >&2 <<'MSG'
ERROR: Java 17 was not found. PySpark (Bellman-Ford, hub matrix, surge_stream) needs it.

Install it:
  macOS:          brew install openjdk@17
  Ubuntu/Debian:  sudo apt-get install openjdk-17-jdk

Then re-run this command. On macOS no extra setup is needed: this check finds the
Homebrew install. Elsewhere, set JAVA_HOME to the JDK 17 directory.
MSG
    return 1
  fi
  export JAVA_HOME="$home"
  export PATH="$JAVA_HOME/bin:$PATH"
  echo "Java OK: $("$JAVA_HOME/bin/java" -version 2>&1 | head -1) (JAVA_HOME=$JAVA_HOME)"
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  _require_java17_main || exit 1
else
  _require_java17_main || return 1
fi
