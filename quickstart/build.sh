#!/bin/bash
#builds the release libblaze_ftc_quickstart.so for the control hub and copies it into the robot project.
#usage: ./build.sh [path to the robot project, default ../../SparktechBiobuzz]
#needs: rustup target add aarch64-linux-android armv7-linux-androideabi, cargo install cargo-ndk,
#       and an android ndk r25+ (set ANDROID_NDK_HOME, or have it in $ANDROID_HOME/ndk)
#it also writes TeamCode/BLAZE_NATIVE_LIB.md in the robot project, recording which blaze_ftc commit built the
#library, so the robot code always says exactly which rust source it runs. commit that file together with the .so
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
#a path given on the command line is relative to where you ran the script from
ROBOT_PROJECT="${1:-$SCRIPT_DIR/../../SparktechBiobuzz}"
if [ ! -d "$ROBOT_PROJECT/TeamCode" ]; then
    echo "robot project not found at $ROBOT_PROJECT" >&2
    exit 1
fi
ROBOT_PROJECT="$(cd "$ROBOT_PROJECT" && pwd)"
OUT="$ROBOT_PROJECT/TeamCode/src/main/jniLibs"
cd "$SCRIPT_DIR"

#the library must come from committed code, otherwise nobody can tell (or rebuild) what runs on the robot
if [ -n "$(git status --porcelain -- ..)" ] && [ "${ALLOW_DIRTY:-0}" != "1" ]; then
    echo "blaze_ftc has uncommitted changes. commit them first (or ALLOW_DIRTY=1 for a local test build)." >&2
    git status --short -- .. >&2
    exit 1
fi

#--release is the important part: debug builds are ~20x bigger, much slower, and panic on integer overflow
cargo ndk -t arm64-v8a -t armeabi-v7a --platform 24 -o "$OUT" build --release

COMMIT="$(git rev-parse HEAD)"
BRANCH="$(git rev-parse --abbrev-ref HEAD)"
REMOTE="$(git remote get-url origin 2>/dev/null || echo unknown)"
DIRTY=""
[ -n "$(git status --porcelain -- ..)" ] && DIRTY=" (WITH UNCOMMITTED CHANGES - local test build, do not push)"
sha() { shasum -a 256 "$1" | cut -d' ' -f1; }
cat > "$ROBOT_PROJECT/TeamCode/BLAZE_NATIVE_LIB.md" <<EOF
# Blaze native library

\`TeamCode/src/main/jniLibs/*/libblaze_ftc_quickstart.so\` is built from:

- repo: $REMOTE
- branch: $BRANCH
- commit: $COMMIT$DIRTY

Rebuild it with \`quickstart/build.sh\` in that repo (it rewrites this file). The build is reproducible: the
same commit gives byte-identical files, so you can check them against these SHA-256 hashes:

| file | sha256 |
|---|---|
| arm64-v8a/libblaze_ftc_quickstart.so | $(sha "$OUT/arm64-v8a/libblaze_ftc_quickstart.so") |
| armeabi-v7a/libblaze_ftc_quickstart.so | $(sha "$OUT/armeabi-v7a/libblaze_ftc_quickstart.so") |
EOF
ls -la "$OUT"/*/libblaze_ftc_quickstart.so
echo "built from $COMMIT$DIRTY, wrote TeamCode/BLAZE_NATIVE_LIB.md"
