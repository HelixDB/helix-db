#!/usr/bin/env python3
"""Validate the native wheels before publishing helix-db-embedded."""

from __future__ import annotations

import argparse
import email
import zipfile
from pathlib import Path

import tomllib

EMBEDDED_NAME = "helix-db-embedded"
PLATFORMS = (
    "manylinux_2_28_x86_64",
    "manylinux_2_28_aarch64",
    "universal2",
    "win_amd64",
)


def project_version(path: Path) -> str:
    with path.open("rb") as project_file:
        return tomllib.load(project_file)["project"]["version"]


def wheel_metadata(path: Path) -> email.message.Message:
    with zipfile.ZipFile(path) as archive:
        metadata_paths = [
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        ]
        if len(metadata_paths) != 1:
            raise ValueError(f"Expected one wheel METADATA file in {path.name}.")
        return email.message_from_bytes(archive.read(metadata_paths[0]))


def validate_release(dist_dir: Path, embedded_version: str, embedded_project: Path) -> None:
    if not embedded_version:
        raise ValueError("Expected embedded version is required.")

    actual_version = project_version(embedded_project)
    if actual_version != embedded_version:
        raise ValueError(
            f"{EMBEDDED_NAME}: expected {embedded_version}, source declares {actual_version}."
        )

    entries = list(dist_dir.iterdir())
    wheels = sorted(path for path in entries if path.is_file() and path.name.endswith(".whl"))
    if len(wheels) != len(entries):
        raise ValueError("The release directory may contain only wheel files.")

    for platform in PLATFORMS:
        if sum(platform in path.name for path in wheels) != 1:
            raise ValueError(f"Expected exactly one embedded wheel for {platform}.")
    if len(wheels) != len(PLATFORMS):
        raise ValueError("Expected exactly four embedded platform wheels.")

    for path in wheels:
        metadata = wheel_metadata(path)
        if metadata["Name"] != EMBEDDED_NAME or metadata["Version"] != embedded_version:
            raise ValueError(
                f"{path.name}: unexpected package/version {metadata['Name']} {metadata['Version']}."
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist-dir", type=Path, required=True)
    parser.add_argument("--embedded-version", required=True)
    parser.add_argument(
        "--embedded-project", type=Path, default=Path("bindings/uniffi/pyproject.toml")
    )
    args = parser.parse_args()

    validate_release(args.dist_dir, args.embedded_version, args.embedded_project)
    print("Validated exactly four embedded platform wheels.")


if __name__ == "__main__":
    main()
