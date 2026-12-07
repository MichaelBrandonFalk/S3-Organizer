# Verified Sweet Suite Releases

App ID: `s3-organizer`. Manifest variants: `standard` and `power`.

Live manifest: <https://michaelbrandonfalk.github.io/S3-Organizer/sweet-suite-release.json>

| Public package | Standard version | Power version | Checks performed |
| --- | --- | --- | --- |
| macOS arm64 ZIP | 2.41.0 | 1.33.0 | Native Apple Silicon packaged import and Tk startup, code signature, plist identity and versions, adjacent version marker, Mach-O architecture, final archive |
| macOS x64 ZIP | 2.41.0 | 1.33.0 | Packaged import and Tk startup under Rosetta, code signature, plist identity and versions, adjacent version marker, Mach-O architecture, final archive |
| Windows x64 ZIP | 2.41.0 | 1.33.0 | Native Windows packaged import and GUI startup, PE string/numeric ProductVersion and FileVersion, PE product name and architecture, adjacent marker, final archive |
| Linux x64 tar.gz | 2.41.0 | 1.33.0 | Ubuntu 22.04 packaged import and GUI startup under Xvfb, ELF architecture, adjacent marker, final archive |

All 23 automated tests passed locally and on the Linux builders, including
canonical versions, preserved bundle IDs, edition separation, archive metadata,
architecture checks, and manifest validation. No physical Intel Mac, actual
Mint desktop, live S3 transfers, Windows installer or DEB installation was
tested in this packaging release. Windows and Linux remain portable archives.

## Build and Publication Evidence

- [Native Linux build and publication](https://github.com/MichaelBrandonFalk/S3-Organizer/actions/runs/47925698133): both editions passed.
- [Native Windows source build](https://github.com/MichaelBrandonFalk/S3-Organizer/actions/runs/47925704696): both package builds, startup checks, and metadata checks passed. Its final release-publishing step was denied by GitHub.
- [Windows artifact publication recovery](https://github.com/MichaelBrandonFalk/S3-Organizer/actions/runs/47927147822): downloaded those exact native ZIP artifacts, reverified their PE resources and markers, and published without rebuilding.
- [Final public artifact and manifest verification](https://github.com/MichaelBrandonFalk/S3-Organizer/actions/runs/47927327009): all eight final URLs anonymously downloaded; identities, versions, architectures and actual SHA-256 values verified. Manifest committed and Pages rebuild requested successfully.

The live manifest returned HTTP 200 and matched the committed JSON exactly.
It contains eight records. Each includes a direct public HTTPS release URL,
the downloaded file's SHA-256, its verified version, and its explicit edition.
Checksums are recorded in the manifest rather than duplicated here.

Earlier release artifacts were not replaced. Legacy Mac packages with
`0.0.0` and portable packages without markers remain legacy/unknown versions.
Stable installed identities and legacy aliases are documented in
[sweet_suite.md](sweet_suite.md). There are no remaining publication blockers.
