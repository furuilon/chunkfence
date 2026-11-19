"""Verify built ChunkFence archives and smoke-test an installed wheel."""

from __future__ import annotations

import email.parser
import email.policy
import importlib.metadata
import importlib.util
import json
import shutil
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "dist"


def _metadata(raw: bytes):
    return email.parser.BytesParser(policy=email.policy.default).parsebytes(raw)


def _check_common_metadata(metadata, expected: dict[str, object], artifact: str) -> None:
    checks = {
        "Name": expected["name"],
        "Version": expected["version"],
        "Requires-Python": expected["requires-python"],
    }
    license_value = metadata.get("License-Expression") or metadata.get("License")
    if license_value != expected["license"]:
        raise SystemExit(
            f"{artifact}: expected license {expected['license']!r}, got {license_value!r}"
        )
    for key, wanted in checks.items():
        actual = metadata.get(key)
        if actual != wanted:
            raise SystemExit(f"{artifact}: expected {key} {wanted!r}, got {actual!r}")


def _check_wheel(wheel: Path, expected: dict[str, object], license_bytes: bytes) -> None:
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        metadata_paths = [name for name in names if name.endswith(".dist-info/METADATA")]
        license_paths = [name for name in names if name.endswith(".dist-info/licenses/LICENSE")]
        if len(metadata_paths) != 1:
            raise SystemExit(f"{wheel.name}: expected one wheel METADATA file")
        if len(license_paths) != 1:
            raise SystemExit(f"{wheel.name}: expected one packaged MIT LICENSE")
        _check_common_metadata(_metadata(archive.read(metadata_paths[0])), expected, wheel.name)
        if archive.read(license_paths[0]) != license_bytes:
            raise SystemExit(f"{wheel.name}: packaged LICENSE differs from repository LICENSE")
        if not any(name.startswith("chunkfence/") and name.endswith(".py") for name in names):
            raise SystemExit(f"{wheel.name}: package modules are missing")


def _check_sdist(sdist: Path, expected: dict[str, object], license_bytes: bytes) -> None:
    with tarfile.open(sdist, "r:gz") as archive:
        members = archive.getmembers()
        package_infos = [
            member
            for member in members
            if member.name.count("/") == 1 and member.name.endswith("/PKG-INFO") and member.isfile()
        ]
        license_files = [
            member for member in members if member.name.endswith("/LICENSE") and member.isfile()
        ]
        if len(package_infos) != 1:
            raise SystemExit(f"{sdist.name}: expected one PKG-INFO file")
        if len(license_files) != 1:
            raise SystemExit(f"{sdist.name}: expected one source LICENSE")
        package_info = archive.extractfile(package_infos[0])
        license_file = archive.extractfile(license_files[0])
        if package_info is None or license_file is None:
            raise SystemExit(f"{sdist.name}: could not read metadata or license")
        _check_common_metadata(_metadata(package_info.read()), expected, sdist.name)
        if license_file.read() != license_bytes:
            raise SystemExit(f"{sdist.name}: packaged LICENSE differs from repository LICENSE")
        if not any(
            member.name.endswith("/src/chunkfence/cli.py") and member.isfile() for member in members
        ):
            raise SystemExit(f"{sdist.name}: CLI source is missing")


def _install_wheel(wheel: Path) -> None:
    if importlib.util.find_spec("pip") is not None:
        command = [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-deps",
            "--force-reinstall",
            str(wheel),
        ]
    else:
        uv = shutil.which("uv")
        if uv is None:
            raise SystemExit("pip is unavailable and uv was not found to install the wheel")
        command = [
            uv,
            "pip",
            "install",
            "--no-deps",
            "--reinstall",
            "--python",
            sys.executable,
            str(wheel),
        ]
    subprocess.run(command, check=True, cwd=ROOT)


def main() -> int:
    import tomllib

    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    expected = {
        "name": project["name"],
        "version": project["version"],
        "license": project["license"],
        "requires-python": project["requires-python"],
    }
    wheels = sorted(DIST.glob("*.whl"))
    sdists = sorted(DIST.glob("*.tar.gz"))
    if len(wheels) != 1 or len(sdists) != 1:
        raise SystemExit(
            f"expected one wheel and one sdist in {DIST}, found {len(wheels)} and {len(sdists)}"
        )

    license_bytes = (ROOT / "LICENSE").read_bytes()
    _check_wheel(wheels[0], expected, license_bytes)
    _check_sdist(sdists[0], expected, license_bytes)

    _install_wheel(wheels[0])

    installed = importlib.metadata.distribution(str(expected["name"]))
    _check_common_metadata(installed.metadata, expected, "installed wheel")
    installed_license = installed.locate_file(
        f"{expected['name']}-{expected['version']}.dist-info/licenses/LICENSE"
    )
    if not installed_license.is_file() or installed_license.read_bytes() != license_bytes:
        raise SystemExit("installed wheel: MIT LICENSE is missing or differs")

    direct_url_path = installed.locate_file(
        f"{expected['name']}-{expected['version']}.dist-info/direct_url.json"
    )
    if direct_url_path.is_file():
        direct_url = json.loads(direct_url_path.read_text(encoding="utf-8"))
        if "dir_info" in direct_url and direct_url["dir_info"].get("editable"):
            raise SystemExit("installed distribution is still editable, not the built wheel")

    import chunkfence

    if Path(chunkfence.__file__).resolve().is_relative_to(ROOT):
        raise SystemExit("ChunkFence imported from the checkout instead of the installed wheel")

    print(
        f"PASS: wheel={wheels[0].name}; sdist={sdists[0].name}; "
        f"name={expected['name']}; version={expected['version']}; license={expected['license']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
