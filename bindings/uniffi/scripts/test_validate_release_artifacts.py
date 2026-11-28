from __future__ import annotations

import contextlib
import io
import runpy
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from validate_release_artifacts import validate_release


class NativeWheelValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.dist = self.root / "dist"
        self.dist.mkdir()
        self.project = self.root / "pyproject.toml"
        self.project.write_text('[project]\nversion = "4.5.6"\n')
        self.make_release()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def make_wheel(
        self,
        version: str = "4.5.6",
        platform: str = "manylinux_2_28_x86_64",
        filename: str | None = None,
        name: str = "helix-db-embedded",
        metadata_entries: int = 1,
    ) -> Path:
        filename = filename or f"helix_db_embedded-{version}-py3-none-{platform}.whl"
        path = self.dist / filename
        with zipfile.ZipFile(path, "w") as archive:
            for index in range(metadata_entries):
                archive.writestr(
                    f"helix_db_embedded-{version}-{index}.dist-info/METADATA",
                    f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n",
                )
        return path

    def make_release(self) -> None:
        for platform in (
            "manylinux_2_28_x86_64",
            "manylinux_2_28_aarch64",
            "macosx_11_0_universal2",
            "win_amd64",
        ):
            self.make_wheel(platform=platform)

    def validate(self, embedded_version: str = "4.5.6") -> None:
        validate_release(self.dist, embedded_version, self.project)

    def test_accepts_all_four_native_platform_wheels(self) -> None:
        self.validate()

    def test_cli_validates_native_release(self) -> None:
        script = Path(__file__).with_name("validate_release_artifacts.py")
        argv = [
            str(script),
            "--dist-dir",
            str(self.dist),
            "--embedded-version",
            "4.5.6",
            "--embedded-project",
            str(self.project),
        ]
        output = io.StringIO()
        with patch("sys.argv", argv), contextlib.redirect_stdout(output):
            runpy.run_path(str(script), run_name="__main__")
        self.assertIn("Validated exactly four embedded platform wheels.", output.getvalue())

    def test_rejects_directory_in_artifact_set(self) -> None:
        (self.dist / "unexpected-directory").mkdir()
        with self.assertRaisesRegex(ValueError, "only wheel files"):
            self.validate()

    def test_rejects_non_wheel_artifact(self) -> None:
        (self.dist / "unexpected.txt").write_text("not a wheel")
        with self.assertRaisesRegex(ValueError, "only wheel files"):
            self.validate()

    def test_rejects_missing_platform_wheel(self) -> None:
        next(self.dist.glob("*manylinux_2_28_aarch64.whl")).unlink()
        with self.assertRaisesRegex(ValueError, "manylinux_2_28_aarch64"):
            self.validate()

    def test_rejects_duplicate_platform_wheel(self) -> None:
        self.make_wheel(filename="helix_db_embedded-4.5.6-extra-manylinux_2_28_x86_64.whl")
        with self.assertRaisesRegex(ValueError, "exactly one embedded wheel"):
            self.validate()

    def test_rejects_extra_platform_wheel(self) -> None:
        self.make_wheel(platform="linux_custom")
        with self.assertRaisesRegex(ValueError, "exactly four"):
            self.validate()

    def test_rejects_missing_wheel_metadata(self) -> None:
        wheel = next(self.dist.glob("*manylinux_2_28_x86_64.whl"))
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("helixdb_uniffi/not-metadata.txt", "invalid")
        with self.assertRaisesRegex(ValueError, "one wheel METADATA"):
            self.validate()

    def test_rejects_duplicate_wheel_metadata(self) -> None:
        wheel = next(self.dist.glob("*manylinux_2_28_x86_64.whl"))
        self.make_wheel(
            filename=wheel.name,
            metadata_entries=2,
        )
        with self.assertRaisesRegex(ValueError, "one wheel METADATA"):
            self.validate()

    def test_rejects_wrong_wheel_distribution_name(self) -> None:
        wheel = next(self.dist.glob("*manylinux_2_28_x86_64.whl"))
        self.make_wheel(filename=wheel.name, name="helix-db")
        with self.assertRaisesRegex(ValueError, "unexpected package/version helix-db 4.5.6"):
            self.validate()

    def test_rejects_wrong_wheel_version(self) -> None:
        wheel = next(self.dist.glob("*manylinux_2_28_x86_64.whl"))
        self.make_wheel(filename=wheel.name, version="9.9.9")
        with self.assertRaisesRegex(ValueError, "unexpected package/version"):
            self.validate()

    def test_rejects_source_version_mismatch(self) -> None:
        with self.assertRaisesRegex(ValueError, "expected 4.5.7, source declares 4.5.6"):
            self.validate(embedded_version="4.5.7")

    def test_rejects_missing_expected_version(self) -> None:
        with self.assertRaisesRegex(ValueError, "Expected embedded version is required"):
            self.validate(embedded_version="")


if __name__ == "__main__":
    unittest.main()
