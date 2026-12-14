#!/bin/bash
#builds the release libblaze_ftc_quickstart.so for the control hub and copies it into the robot project.
#usage: ./build.sh [path to the robot project, default ../../SparktechBiobuzz]
#needs: rustup target add aarch64-linux-android armv7-linux-androideabi, cargo install cargo-ndk,
#       and an android ndk r25+ (set ANDROID_NDK_HOME, or have it in $ANDROID_HOME/ndk)
set -euo pipefail
cd "$(dirname "$0")"
ROBOT_PROJECT="${1:-../../SparktechBiobuzz}"
OUT="$ROBOT_PROJECT/TeamCode/src/main/jniLibs"
if [ ! -d "$ROBOT_PROJECT/TeamCode" ]; then
    echo "robot project not found at $ROBOT_PROJECT" >&2
    exit 1
fi
#--release is the important part: debug builds are ~20x bigger, much slower, and panic on integer overflow
cargo ndk -t arm64-v8a -t armeabi-v7a --platform 24 -o "$OUT" build --release
ls -la "$OUT"/*/libblaze_ftc_quickstart.so
