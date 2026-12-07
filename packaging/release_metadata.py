"""Canonical edition versions and installed package metadata (no user settings)."""

import argparse
import json
from pathlib import Path
import plistlib
import re


APP_ID = "s3-organizer"
VERSION_SOURCE = Path(__file__).with_name("release-versions.json")


def edition(app):
    editions = json.loads(VERSION_SOURCE.read_text(encoding="utf-8"))
    for variant, entry in editions.items():
        if app in (variant, entry["name"]):
            result = dict(entry, variant=variant)
            version = result["version"]
            if not re.fullmatch(r"(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)", version) or version == "0.0.0":
                raise ValueError(f"Invalid canonical release version: {version}")
            # Retain the established v2_41 / v1_33 tags; include patch when nonzero.
            major, minor, patch = version.split(".")
            result["tag"] = f"v{major}_{minor}" + (f"_{patch}" if patch != "0" else "")
            return result
    raise ValueError(f"Unknown edition: {app}")


def portable_metadata(info):
    return {"appId": APP_ID, "version": info["version"], "variant": info["variant"], "name": info["name"]}


def write_portable(info, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "app-version.json").write_text(json.dumps(portable_metadata(info), indent=2) + "\n", encoding="utf-8")


def stamp_macos(info, bundle):
    bundle = Path(bundle)
    path = bundle / "Contents" / "Info.plist"
    plist = plistlib.loads(path.read_bytes())
    if plist["CFBundleIdentifier"] != info["bundleId"]:
        raise ValueError("Refusing to change an existing bundle identity")
    plist["CFBundleShortVersionString"] = info["version"]
    plist["CFBundleVersion"] = info["version"]
    path.write_bytes(plistlib.dumps(plist))
    write_portable(info, bundle / "Contents" / "MacOS")


def windows_resource(info, path):
    number = tuple(int(part) for part in info["version"].split(".")) + (0,)
    strings = {
        "CompanyName": "Michael Brandon Falk",
        "FileDescription": info["name"],
        "FileVersion": info["version"],
        "InternalName": info["name"],
        "OriginalFilename": info["name"] + ".exe",
        "ProductName": info["name"],
        "ProductVersion": info["version"],
    }
    entries = ",\n".join(f"StringStruct({key!r}, {value!r})" for key, value in strings.items())
    text = f"""VSVersionInfo(
  ffi=FixedFileInfo(filevers={number!r}, prodvers={number!r}, mask=0x3f,
      flags=0, OS=0x40004, fileType=1, subtype=0, date=(0, 0)),
  kids=[StringFileInfo([StringTable('040904B0', [{entries}])]),
        VarFileInfo([VarStruct('Translation', [1033, 1200])])])
"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("app")
    parser.add_argument("command", choices=("version", "tag", "variant", "bundleId", "portable", "macos", "windows"))
    parser.add_argument("path", nargs="?")
    args = parser.parse_args()
    info = edition(args.app)
    if args.command in {"version", "tag", "variant", "bundleId"}:
        print(info[args.command])
    else:
        if not args.path:
            parser.error("This command requires an output path")
        {"portable": write_portable, "macos": stamp_macos, "windows": windows_resource}[args.command](info, args.path)


if __name__ == "__main__":
    main()
