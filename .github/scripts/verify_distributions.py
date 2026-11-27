"""Check exact package contents, license metadata, and an installed wheel."""

from __future__ import annotations

import email.parser
import email.policy
import importlib.metadata
import importlib.util
import json
import shutil
import stat
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "dist"
SUBMISSION_TRACKED_FILES = {
    ".github/scripts/verify_distributions.py",
    ".github/workflows/tests.yml",
    "ARCHITECTURE.en.md",
    "ARCHITECTURE.md",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "LICENSE",
    "MANIFEST.in",
    "PROJECT_SPEC.en.md",
    "PROJECT_SPEC.md",
    "README.en.md",
    "README.zh-CN.md",
    "README.md",
    "assets/README.md",
    "assets/chunkfence-icon.svg",
    "docs/REFERENCES.md",
    "docs/i18n/README.de.md",
    "docs/i18n/README.es.md",
    "docs/i18n/README.fr.md",
    "docs/i18n/README.ja.md",
    "docs/i18n/README.ko.md",
    "docs/i18n/README.pt-BR.md",
    "docs/i18n/README.ru.md",
    "docs/i18n/README.zh-TW.md",
    "pyproject.toml",
    "src/chunkfence/__init__.py",
    "src/chunkfence/__main__.py",
    "src/chunkfence/_worker.py",
    "src/chunkfence/checks.py",
    "src/chunkfence/cli.py",
    "tests/test_checks.py",
    "tests/test_distribution_guard.py",
    "tests/test_cli.py",
}
SDIST_OMITTED_TRACKED_FILES = {".gitattributes", ".gitignore"}
SDIST_GENERATED_FILES = {
    "PKG-INFO",
    "setup.cfg",
    "src/chunkfence.egg-info/PKG-INFO",
    "src/chunkfence.egg-info/SOURCES.txt",
    "src/chunkfence.egg-info/dependency_links.txt",
    "src/chunkfence.egg-info/entry_points.txt",
    "src/chunkfence.egg-info/requires.txt",
    "src/chunkfence.egg-info/top_level.txt",
}
WHEEL_MODULE_FILES = {
    "src/chunkfence/__init__.py",
    "src/chunkfence/__main__.py",
    "src/chunkfence/_worker.py",
    "src/chunkfence/checks.py",
    "src/chunkfence/cli.py",
}
FORBIDDEN_PATH_PARTS = {
    ".git",
    ".local-only",
    ".ruff_cache",
    ".venv",
    "__pycache__",
    "build",
    "dist",
    "owner-records",
    "reviews",
}
FORBIDDEN_FILENAMES = {
    "agents.md",
    "comprehensive_review_plan.md",
    "readme_for_owner.md",
    "self_review.md",
    "user_acceptance.md",
    "user_directives_and_work_log.md",
    "work_manual.md",
}


def _metadata(raw: bytes):
    return email.parser.BytesParser(policy=email.policy.default).parsebytes(raw)


def _tracked_files() -> set[str]:
    result = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True, cwd=ROOT)
    return {item.decode("utf-8") for item in result.stdout.split(b"\0") if item}


def _check_tracked_file_set(tracked_files: set[str]) -> None:
    expected = SUBMISSION_TRACKED_FILES | SDIST_OMITTED_TRACKED_FILES
    if tracked_files != expected:
        missing = sorted(expected - tracked_files)
        extra = sorted(tracked_files - expected)
        raise SystemExit(
            f"Git tracked file set mismatch; missing={missing}, extra={extra}; "
            "review the explicit public submission allowlist before packaging"
        )


def _check_unique_archive_paths(paths: list[str], artifact: str) -> None:
    if len(set(paths)) != len(paths):
        raise SystemExit(f"{artifact}: duplicate archive member paths are not allowed")


def _check_safe_archive_paths(paths: set[str], artifact: str) -> None:
    for name in paths:
        path = PurePosixPath(name)
        if path.is_absolute() or ".." in path.parts or "\\" in name:
            raise SystemExit(f"{artifact}: unsafe archive path {name!r}")
        if any(part.casefold() in FORBIDDEN_PATH_PARTS for part in path.parts):
            raise SystemExit(f"{artifact}: forbidden private/build path {name!r}")
        if any(part.casefold() in FORBIDDEN_FILENAMES for part in path.parts):
            raise SystemExit(f"{artifact}: owner-only file in archive {name!r}")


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


def _check_wheel(
    wheel: Path,
    expected: dict[str, object],
    license_bytes: bytes,
) -> None:
    with zipfile.ZipFile(wheel) as archive:
        infos = archive.infolist()
        member_names = [info.filename for info in infos]
        _check_unique_archive_paths(member_names, wheel.name)
        names = set(member_names)
        _check_safe_archive_paths(names, wheel.name)
        if any(stat.S_ISLNK(info.external_attr >> 16) for info in infos):
            raise SystemExit(f"{wheel.name}: symlink entries are not allowed")

        metadata_paths = [name for name in names if name.endswith(".dist-info/METADATA")]
        license_paths = [name for name in names if name.endswith(".dist-info/licenses/LICENSE")]
        if len(metadata_paths) != 1 or len(license_paths) != 1:
            raise SystemExit(f"{wheel.name}: expected one METADATA and one MIT LICENSE")

        dist_info = metadata_paths[0].rsplit("/", 1)[0]
        module_paths = WHEEL_MODULE_FILES
        expected_names = {path.removeprefix("src/") for path in module_paths}
        expected_names.update(
            {
                metadata_paths[0],
                license_paths[0],
                f"{dist_info}/WHEEL",
                f"{dist_info}/entry_points.txt",
                f"{dist_info}/top_level.txt",
                f"{dist_info}/RECORD",
            }
        )
        if names != expected_names:
            missing = sorted(expected_names - names)
            extra = sorted(names - expected_names)
            raise SystemExit(
                f"{wheel.name}: wheel file set mismatch; missing={missing}, extra={extra}"
            )

        _check_common_metadata(_metadata(archive.read(metadata_paths[0])), expected, wheel.name)
        if archive.read(license_paths[0]) != license_bytes:
            raise SystemExit(f"{wheel.name}: packaged LICENSE differs from repository LICENSE")
        for path in module_paths:
            wheel_path = path.removeprefix("src/")
            if archive.read(wheel_path) != (ROOT / path).read_bytes():
                raise SystemExit(f"{wheel.name}: module differs from tracked source {path}")
        entry_point = archive.read(f"{dist_info}/entry_points.txt").decode("utf-8")
        if entry_point.strip() != "[console_scripts]\nchunkfence = chunkfence.cli:main":
            raise SystemExit(f"{wheel.name}: unexpected console entry point")


def _check_sdist(
    sdist: Path,
    expected: dict[str, object],
    license_bytes: bytes,
) -> None:
    with tarfile.open(sdist, "r:gz") as archive:
        members = archive.getmembers()
        member_names = [member.name for member in members]
        _check_unique_archive_paths(member_names, sdist.name)
        member_paths = set(member_names)
        _check_safe_archive_paths(member_paths, sdist.name)
        if any(not (member.isfile() or member.isdir()) for member in members):
            raise SystemExit(f"{sdist.name}: links and special files are not allowed")

        top_level = f"{expected['name']}-{expected['version']}"
        prefix = f"{top_level}/"
        if top_level not in member_paths:
            raise SystemExit(f"{sdist.name}: expected top-level directory {top_level!r}")
        source_files = {member.name.removeprefix(prefix) for member in members if member.isfile()}
        expected_files = SUBMISSION_TRACKED_FILES | SDIST_GENERATED_FILES
        if source_files != expected_files:
            missing = sorted(expected_files - source_files)
            extra = sorted(source_files - expected_files)
            raise SystemExit(
                f"{sdist.name}: source file set mismatch; missing={missing}, extra={extra}"
            )

        package_info = archive.extractfile(f"{top_level}/PKG-INFO")
        license_file = archive.extractfile(f"{top_level}/LICENSE")
        if package_info is None or license_file is None:
            raise SystemExit(f"{sdist.name}: could not read metadata or license")
        _check_common_metadata(_metadata(package_info.read()), expected, sdist.name)
        if license_file.read() != license_bytes:
            raise SystemExit(f"{sdist.name}: packaged LICENSE differs from repository LICENSE")
        for path in SUBMISSION_TRACKED_FILES:
            member_file = archive.extractfile(f"{top_level}/{path}")
            if member_file is None or member_file.read() != (ROOT / path).read_bytes():
                raise SystemExit(f"{sdist.name}: tracked file differs from Git: {path}")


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
    tracked_files = _tracked_files()
    _check_tracked_file_set(tracked_files)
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
