"""Verify final archives and publish a manifest only from live, checked downloads."""

import argparse
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import plistlib
import re
import struct
import tarfile
import urllib.request
import zipfile

from release_metadata import APP_ID, edition


REPOSITORY = "https://github.com/MichaelBrandonFalk/S3-Organizer"
API = "https://api.github.com/repos/MichaelBrandonFalk/S3-Organizer/releases"
PLATFORMS = {
    "macOS-arm64": ("macos", "arm64", "zip"),
    "macOS-intel": ("macos", "x64", "zip"),
    "windows": ("windows", "x64", "zip"),
    "linux-x86_64": ("linux", "x64", "tar.gz"),
}


def get(url):
    headers = {"User-Agent": "S3-Organizer-release-verification"}
    # Authenticate only API discovery to avoid shared runner rate limits.
    # Artifact GETs remain anonymous, proving that downloads are public.
    if url.startswith(API) and os.getenv("GH_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["GH_TOKEN"]
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=180) as response:
        if response.status != 200 or not response.url.startswith("https://"):
            raise ValueError(f"Not a public HTTPS download: {url}")
        return response.read()


def binary_arch(data, os_name):
    if os_name == "windows":
        import pefile
        return {0x8664: "x64", 0xAA64: "arm64"}[pefile.PE(data=data).FILE_HEADER.Machine]
    if os_name == "linux":
        if data[:4] != b"\x7fELF" or data[4] != 2:
            raise ValueError("Expected a 64-bit ELF executable")
        machine = struct.unpack_from("<H" if data[5] == 1 else ">H", data, 18)[0]
        return {62: "x64", 183: "arm64"}[machine]
    magic = data[:4]
    architectures = {0x01000007: "x64", 0x0100000C: "arm64"}
    if magic in (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf"):
        cpu = struct.unpack_from("<I" if magic[0] == 0xCF else ">I", data, 4)[0]
        return architectures[cpu]
    if magic in (b"\xca\xfe\xba\xbe", b"\xca\xfe\xba\xbf"):
        count = struct.unpack_from(">I", data, 4)[0]
        stride = 32 if magic[-1] == 0xBF else 20
        cpus = {architectures[struct.unpack_from(">I", data, 8 + index * stride)[0]] for index in range(count)}
        if cpus == {"arm64", "x64"}:
            return "universal"
    raise ValueError("Unrecognized executable architecture")


def verify_archive(data, app, os_name, arch, version):
    info = edition(app)
    if not re.fullmatch(r"(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)", version) or version == "0.0.0":
        raise ValueError("A real MAJOR.MINOR.PATCH version is required")
    if os_name == "linux":
        archive = tarfile.open(fileobj=io.BytesIO(data), mode="r:gz")
        names = [member.name for member in archive.getmembers() if member.isfile()]
        def read(name):
            return archive.extractfile(name).read()
    else:
        archive = zipfile.ZipFile(io.BytesIO(data))
        names = [name for name in archive.namelist() if not name.startswith("__MACOSX/") and not name.endswith("/")]
        read = archive.read
    try:
        def unique(suffix):
            matches = [name for name in names if name == suffix or name.endswith("/" + suffix)]
            if len(matches) != 1:
                raise ValueError(f"Expected one {suffix}, found {len(matches)}")
            return matches[0]

        executable = info["name"] + (".exe" if os_name == "windows" else "")
        if os_name == "macos":
            plist_path = unique("Contents/Info.plist")
            plist = plistlib.loads(read(plist_path))
            for key, expected in (("CFBundleIdentifier", info["bundleId"]), ("CFBundleShortVersionString", version), ("CFBundleVersion", version), ("CFBundleExecutable", executable)):
                if plist.get(key) != expected:
                    raise ValueError(f"Wrong {key}: {plist.get(key)!r}, expected {expected!r}")
            executable_path = plist_path.removesuffix("Info.plist") + "MacOS/" + executable
        else:
            executable_path = unique(executable)
        marker_path = str(PurePosixPath(executable_path).parent / "app-version.json")
        marker = json.loads(read(marker_path))
        for key, expected in (("appId", APP_ID), ("variant", info["variant"]), ("version", version), ("name", info["name"])):
            if marker.get(key) != expected:
                raise ValueError(f"Wrong portable marker {key}: {marker.get(key)!r}")
        binary = read(executable_path)
        if binary_arch(binary, os_name) != arch:
            raise ValueError("Archive architecture does not match its manifest record")
        if os_name == "windows":
            import pefile
            pe = pefile.PE(data=binary)
            strings = {}
            for group in pe.FileInfo:
                for item in group:
                    for table in getattr(item, "StringTable", []):
                        strings.update({key.decode(): value.decode() for key, value in table.entries.items()})
            for key, expected in (("ProductVersion", version), ("FileVersion", version), ("ProductName", info["name"]), ("OriginalFilename", executable)):
                if strings.get(key) != expected:
                    raise ValueError(f"Wrong Windows {key}: {strings.get(key)!r}")
            fixed = pe.VS_FIXEDFILEINFO[0]
            expected_fixed = tuple(map(int, version.split("."))) + (0,)
            for ms, ls in ((fixed.ProductVersionMS, fixed.ProductVersionLS), (fixed.FileVersionMS, fixed.FileVersionLS)):
                if (ms >> 16, ms & 0xFFFF, ls >> 16, ls & 0xFFFF) != expected_fixed:
                    raise ValueError("Windows numeric version resource is incorrect")
    finally:
        archive.close()
    return marker


def validate_manifest(manifest):
    if manifest.get("schemaVersion") != 1 or manifest.get("appId") != APP_ID or manifest.get("name") != "S3 Organizer":
        raise ValueError("Wrong manifest identity or schema")
    seen = set()
    for record in manifest["downloads"]:
        key = tuple(record[field] for field in ("os", "arch", "format", "variant"))
        if key in seen or record["variant"] not in {"standard", "power"}:
            raise ValueError("Duplicate or invalid edition/platform record")
        seen.add(key)
        if (record["os"], record["arch"], record["format"]) not in PLATFORMS.values():
            raise ValueError("Unsupported platform/architecture/format")
        if not re.fullmatch(r"\d+\.\d+\.\d+", record["version"]) or record["version"] == "0.0.0":
            raise ValueError("Invalid release version")
        if not re.fullmatch(r"[0-9a-f]{64}", record["sha256"]):
            raise ValueError("Invalid SHA-256")
        if not record["url"].startswith(REPOSITORY + "/releases/download/") or not record["url"].endswith("." + record["format"]):
            raise ValueError("Expected a direct public installer HTTPS URL")


def generate(destination):
    # Discover latest public tags independently for each edition and platform.
    candidates = {}
    page = 1
    while True:
        releases = json.loads(get(f"{API}?per_page=100&page={page}"))
        for release in releases:
            if release["draft"] or release["prerelease"]:
                continue
            match = re.fullmatch(r"(s3Organizer|PowerS3Browser)_v(\d+)_(\d+)(?:_(\d+))?-(macOS-arm64|macOS-intel|windows|linux-x86_64)", release["tag_name"])
            if not match:
                continue
            app, major, minor, patch, platform = match.groups()
            version_tuple = (int(major), int(minor), int(patch or 0))
            key = (app, platform)
            suffix = "." + PLATFORMS[platform][2]
            assets = [asset for asset in release["assets"] if asset["name"] == release["tag_name"] + suffix]
            if len(assets) != 1:
                continue
            if key not in candidates or version_tuple > candidates[key][0]:
                candidates[key] = (version_tuple, assets[0])
        if len(releases) < 100:
            break
        page += 1
    records, blockers = [], []
    for app in ("s3Organizer", "PowerS3Browser"):
        for platform, (os_name, arch, file_format) in PLATFORMS.items():
            try:
                version_tuple, asset = candidates[(app, platform)]
                version = ".".join(map(str, version_tuple))
                url = asset["browser_download_url"]
                if not url.startswith(REPOSITORY + "/releases/download/"):
                    raise ValueError("Asset is outside the public release repository")
                data = get(url)
                verify_archive(data, app, os_name, arch, version)
                digest = hashlib.sha256(data).hexdigest()
                if asset.get("digest") and asset["digest"] != "sha256:" + digest:
                    raise ValueError("Downloaded checksum differs from GitHub's asset digest")
                records.append(dict(version=version, os=os_name, arch=arch, format=file_format, variant=edition(app)["variant"], url=url, sha256=digest))
                print(f"Verified {app} {version} {platform} {digest}", flush=True)
            except Exception as error:
                blockers.append(f"{app}/{platform}: {error}")
    manifest = {"schemaVersion": 1, "appId": APP_ID, "name": "S3 Organizer", "downloads": records}
    validate_manifest(manifest)
    if blockers:
        # Keep the previous public manifest intact until all advertised packages verify.
        raise RuntimeError("Manifest was not changed. Verification blockers:\n" + "\n".join(blockers))
    path = Path(destination)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    verify = sub.add_parser("verify")
    for argument in ("app", "os", "arch", "archive"):
        verify.add_argument(argument)
    publish = sub.add_parser("manifest")
    publish.add_argument("output")
    args = parser.parse_args()
    if args.command == "manifest":
        generate(args.output)
    else:
        verify_archive(Path(args.archive).read_bytes(), args.app, args.os, args.arch, edition(args.app)["version"])
        print(f"Verified installed metadata and architecture: {args.archive}")


if __name__ == "__main__":
    main()
