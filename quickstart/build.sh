#!/bin/bash
#builds the release libblaze_ftc_quickstart.so for the control hub and copies it into the robot project.
#usage: ./build.sh [path to the robot project, default ../../SparktechBiobuzz]
#needs: rustup target add aarch64-linux-android armv7-linux-androideabi, cargo install cargo-ndk,
#       and an android ndk r25+ (set ANDROID_NDK_HOME, or have it in $ANDROID_HOME/ndk)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
#a path given on the command line is relative to where you ran the script from
ROBOT_PROJECT="${1:-$SCRIPT_DIR/../../SparktechBiobuzz}"
if [ ! -d "$ROBOT_PROJECT/TeamCode" ]; then
    echo "robot project not found at $ROBOT_PROJECT" >&2
    exit 1
fi
OUT="$(cd "$ROBOT_PROJECT" && pwd)/TeamCode/src/main/jniLibs"
cd "$SCRIPT_DIR"
#--release is the important part: debug builds are ~20x bigger, much slower, and panic on integer overflow
cargo ndk -t arm64-v8a -t armeabi-v7a --platform 24 -o "$OUT" build --release
ls -la "$OUT"/*/libblaze_ftc_quickstart.so
