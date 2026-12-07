# Sweet Suite Release Integration

App ID: `s3-organizer`

Public manifest: <https://michaelbrandonfalk.github.io/S3-Organizer/sweet-suite-release.json>

## Installed Identities

| Edition / manifest variant | Stable name and executable | macOS CFBundleIdentifier |
| --- | --- | --- |
| `standard` | `s3Organizer` / `s3Organizer.exe` | `s3Organizer` |
| `power` | `PowerS3Browser` / `PowerS3Browser.exe` | `PowerS3Browser` |

Keep the two installations separate even though their Sweet Suite `appId` is
the same. Compare a detected installation only against its matching `variant`.
The standard edition's historical display/bundle name `S3 Copy Tool` is a
legacy alias, observed in the original crash report. Existing Finder names
also include `s3Organizer_v<major>_<minor>.app`,
`s3Organizer_v<major>_<minor>-macOS-intel.app`, and equivalent
`PowerS3Browser` names. Match the stable bundle identifier before filenames.
No new reverse-DNS ID is introduced, to preserve update identity.

## Version Sources and Detection

`packaging/release-versions.json` is the only canonical release version source:
standard `2.41.0`, power `1.33.0` for the first Sweet Suite-compatible releases.
Tags retain `v2_41` / `v1_33`; a nonzero patch adds a third underscore component.

| Platform | Package and installed version metadata | Portable marker layout |
| --- | --- | --- |
| macOS arm64 / Intel x64 | ZIP containing `.app`; real `CFBundleShortVersionString` and `CFBundleVersion`, signed after stamping | `<app>.app/Contents/MacOS/app-version.json`, beside the executable |
| Windows x64 | Portable ZIP; executable `ProductVersion`, `FileVersion` and numeric version resources | ZIP root `app-version.json` beside `<name>.exe` and `_internal/` |
| Linux x64 | Portable `tar.gz`; no DEB package or dpkg identity | `<name>/app-version.json` beside the ELF executable; `install.sh` copies it to `~/.local/opt/<name>/` |

Windows distributions have never used an installer in this repository. There
is no installer GUID, uninstall registry identity, `DisplayName`, or
`DisplayVersion` entry to retain. Do not infer that Windows portable packages
can be found by enumerating uninstall entries; inspect PE metadata and the
adjacent version marker. Linux has no DEB `Package`/`Version` entry. Its stable
desktop launcher IDs are `s3Organizer.desktop` and `PowerS3Browser.desktop`.

The marker contains `appId`, `version`, `variant`, and the stable `name`.
The old public Mac packages reported `0.0.0`; older portable builds lack the
marker. Sweet Suite should treat these as an unknown installed version, not
as an edition's current release. New builds are separately versioned files;
old published archives are preserved byte-for-byte.

## Release Process

1. Increment the appropriate edition in `release-versions.json`.
2. Build Macs with `bash package_macos_release.sh <name> native` or `x86_64`.
   Use `S3_RELEASE_DIR` to choose the versioned artifact directory. Existing
   versioned output files are never replaced. Verify signing, packaged imports,
   and Tk startup; Intel startup is exercised under Rosetta on the build Mac.
3. Dispatch **Build Windows Standard** and **Build Linux Mint** with
   `publish=true` for native builds, startup checks and installed metadata checks.
   Neither workflow adds an updater, installer, or user credentials.
4. Publish the verified Mac ZIPs to their usual release tags without replacing
   any previously published file. Update the public download page links.
   If a Windows publish step fails after the build and native checks pass,
   **Publish verified Windows artifacts** can publish the exact ZIPs from that
   build's run ID. It rechecks their metadata and architecture without rebuilding.
5. Dispatch **Verify Sweet Suite manifest**. It discovers the latest public
   edition/platform/format releases independently, downloads each final URL,
   verifies installed version/identity/variant and binary architecture, and
   computes the actual SHA-256. It compares GitHub's asset digest where present.
   Any missing or invalid package leaves the previous manifest untouched and
   fails the workflow with a blocker list.
6. The workflow commits `docs/sweet-suite-release.json` and explicitly requests
   the GitHub Pages rebuild. Confirm the live JSON matches the committed file.

All eight currently supported tuples must verify before publication: two
editions times macOS arm64, macOS x64, Windows x64, and Linux x64. The manifest
has one record per tuple, always including `standard` or `power`. Per-record
versions come from the actual release tag and matching installed metadata;
other platforms can retain an earlier verified version when one platform
releases later. Only direct public HTTPS release assets are included.

No changes to the Sweet Suite reader or its installation are needed here.
