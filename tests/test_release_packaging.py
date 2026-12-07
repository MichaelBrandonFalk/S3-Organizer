import io
import json
from pathlib import Path
import plistlib
import struct
import sys
import tarfile
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "packaging"))
from release_metadata import edition, portable_metadata, stamp_macos
from verify_release import binary_arch, validate_manifest, verify_archive


class ReleasePackagingTests(unittest.TestCase):
    def test_distinct_stable_identities_and_canonical_versions(self):
        standard, power = edition("standard"), edition("power")
        self.assertEqual(standard["bundleId"], "s3Organizer")
        self.assertEqual(power["bundleId"], "PowerS3Browser")
        for info in (standard, power):
            self.assertNotEqual(info["version"], "0.0.0")
            self.assertRegex(info["version"], r"^\d+\.\d+\.\d+$")
            self.assertEqual(portable_metadata(info)["appId"], "s3-organizer")

    def test_macos_stamp_preserves_identity_and_versions_both_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            (bundle / "Contents").mkdir()
            path = bundle / "Contents/Info.plist"
            path.write_bytes(plistlib.dumps({"CFBundleIdentifier": "s3Organizer", "CFBundleShortVersionString": "0.0.0"}))
            info = edition("standard")
            stamp_macos(info, bundle)
            stamped = plistlib.loads(path.read_bytes())
            self.assertEqual(stamped["CFBundleIdentifier"], "s3Organizer")
            self.assertEqual(stamped["CFBundleVersion"], info["version"])
            self.assertEqual(stamped["CFBundleShortVersionString"], info["version"])
            self.assertEqual(json.loads((bundle / "Contents/MacOS/app-version.json").read_text()), portable_metadata(info))
            with self.assertRaisesRegex(ValueError, "identity"):
                stamp_macos(edition("power"), bundle)

    def test_final_linux_archive_checks_variant_and_architecture(self):
        info = edition("standard")
        elf = bytearray(64)
        elf[:6] = b"\x7fELF\x02\x01"
        struct.pack_into("<H", elf, 18, 62)
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz") as archive:
            for name, data in (("s3Organizer/s3Organizer", bytes(elf)), ("s3Organizer/app-version.json", json.dumps(portable_metadata(info)).encode())):
                member = tarfile.TarInfo(name)
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
        data = stream.getvalue()
        verify_archive(data, "standard", "linux", "x64", info["version"])
        with self.assertRaisesRegex(ValueError, "architecture"):
            verify_archive(data, "standard", "linux", "arm64", info["version"])
        with self.assertRaises(ValueError):
            verify_archive(data, "power", "linux", "x64", info["version"])
        with self.assertRaisesRegex(ValueError, "version"):
            verify_archive(data, "standard", "linux", "x64", "0.0.0")

    def test_macho_architecture_is_read_from_the_binary(self):
        for cpu, arch in ((0x01000007, "x64"), (0x0100000C, "arm64")):
            data = b"\xcf\xfa\xed\xfe" + struct.pack("<I", cpu)
            self.assertEqual(binary_arch(data, "macos"), arch)

    def test_manifest_requires_variants_and_unique_platform_records(self):
        record = dict(version="2.41.0", os="macos", arch="arm64", format="zip", variant="standard", url="https://github.com/MichaelBrandonFalk/S3-Organizer/releases/download/tag/app.zip", sha256="a" * 64)
        manifest = dict(schemaVersion=1, appId="s3-organizer", name="S3 Organizer", downloads=[record])
        validate_manifest(manifest)
        manifest["downloads"].append(record.copy())
        with self.assertRaises(ValueError):
            validate_manifest(manifest)
        manifest["downloads"] = [dict(record, variant="PowerS3Browser")]
        with self.assertRaises(ValueError):
            validate_manifest(manifest)


if __name__ == "__main__":
    unittest.main()
