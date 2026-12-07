#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
APP_NAME="${1:?App name required}"
ARCH="${2:?native or x86_64 required}"
case "$APP_NAME" in
  s3Organizer) LAUNCHER=s3_copy_desktop_app_launcher.py ;;
  PowerS3Browser) LAUNCHER=power_s3_browser_launcher.py ;;
  *) exit 2 ;;
esac
bash build_macos_app.sh "$APP_NAME" "$LAUNCHER" "$ARCH"
TAG="$(python3 packaging/release_metadata.py "$APP_NAME" tag)"
if [[ "$ARCH" == native && "$(uname -m)" == arm64 ]]; then
  PLATFORM=macOS-arm64
  VERIFY_ARCH=arm64
else
  PLATFORM=macOS-intel
  VERIFY_ARCH=x64
fi
OUTPUT="${S3_RELEASE_DIR:-$PWD/release-dist}"
mkdir -p "$OUTPUT"
APP_PATH="$OUTPUT/${APP_NAME}_${TAG}.app"
if [[ "$VERIFY_ARCH" == x64 ]]; then APP_PATH="$OUTPUT/${APP_NAME}_${TAG}-macOS-intel.app"; fi
ARCHIVE="$OUTPUT/${APP_NAME}_${TAG}-${PLATFORM}.zip"
if [[ -e "$APP_PATH" || -e "$ARCHIVE" ]]; then
  echo "Refusing to replace an existing versioned release: $ARCHIVE" >&2
  exit 1
fi
ditto "dist/$APP_NAME.app" "$APP_PATH"
ditto -c -k --sequesterRsrc --keepParent "$APP_PATH" "$ARCHIVE"
python3 packaging/verify_release.py verify "$APP_NAME" macos "$VERIFY_ARCH" "$ARCHIVE"
shasum -a 256 "$ARCHIVE"
