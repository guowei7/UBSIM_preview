#!/usr/bin/env bash
# Standalone NS-3-UB v2.1.0. Never reset the contestant's source tree.
set -euo pipefail
adapter=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$adapter/../.." && pwd)
src=${NS3UB_DIR:-"$root/sims/ns-3-ub"}
mode=${1:---host-only}
case "$mode" in
    --host-only) static=OFF ;;
    --static)
        [[ $(uname -s) == Linux ]] || { echo "Static build requires Linux" >&2; exit 1; }
        static=ON ;;
    --legacy)
        : "${NS3UB_DIR:?Use a separate v1.0.0 checkout for legacy co-simulation}"
        exec bash "$adapter/build_legacy.sh" ;;
    *) echo "Usage: $0 [--host-only|--static|--legacy]" >&2; exit 2 ;;
esac
[[ -f "$src/src/unified-bus/examples/ub-case-runner.cc" ]] || {
    echo "Initialize sims/ns-3-ub at v2.1.0 first" >&2; exit 1;
}
# Keep dynamic libraries alongside the executable. Build from a clean snapshot
# including local edits, without old generated headers or simulator binaries.
base="$root/build/ns3ub-v2.1"
mkdir -p "$base"
work=$(mktemp -d "$base/build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
tar -C "$src" --exclude=.git --exclude='./build' --exclude='./build-*local' \
    --exclude='./cmake-cache*' --exclude='./scratch/ns-3-ub-tools' -cf - . | tar -C "$work" -xf -
cd "$work"
export GIT_CEILING_DIRECTORIES="$base"
git apply "$adapter/ns3ub-v2.1.patch"
cmake -S . -B cmake-cache -DCMAKE_BUILD_TYPE=Release -DNS3_WARNINGS_AS_ERRORS=OFF \
    -DNS3_ENABLED_MODULES=unified-bus -DNS3_STATIC="$static" -DNS3_MTP=ON \
    -DNS3_GSL=OFF -DNS3_SQLITE=OFF -DNS3_GTK3=OFF
cmake --build cmake-cache --target scratch_ub-quick-example --parallel "${JOBS:-4}"
host=(build/scratch/*-ub-quick-example)
[[ -x "${host[0]}" ]]
if [[ $static == ON ]]; then
    headers=$(LC_ALL=C readelf -l -d "${host[0]}")
    if grep -Eq 'INTERP|NEEDED' <<< "$headers"; then
        echo "Unexpected dynamic dependency" >&2
        exit 1
    fi
    mkdir -p "$root/bin"
    install -m755 "${host[0]}" "$root/bin/ub-ubsim-host"
    echo "$root/bin/ub-ubsim-host"
else
    # CMake embeds absolute library paths, so keep this build directory.
    trap - EXIT
    ln -sfn "$work/${host[0]}" "$base/ub-ubsim-host"
    echo "$base/ub-ubsim-host"
fi
