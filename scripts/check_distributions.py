"""Check the built workspace distributions without extracting any archive.

Usage: python scripts/check_distributions.py [DIST_DIR] [LICENSE_FILE]
"""

from __future__ import annotations

import re
import sys
import tarfile
import zipfile
from email.message import Message
from email.parser import BytesParser
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# normalized distribution name -> mandatory dependency names it must not have
FORBIDDEN_MANDATORY_DEPENDENCIES: dict[str, frozenset[str]] = {
    "workflow_ipc": frozenset({"dagster", "temporalio", "dbos"}),
    "datafusion_workflows": frozenset({"dagster", "temporalio", "dbos"}),
    "dagster_workflow_engines": frozenset({"temporalio", "dbos"}),
}

MAX_MEMBER_BYTES = 1_000_000

OPTIONAL_EXTRA_MARKER = re.compile(r"\s*extra\s*==\s*(['\"])[A-Za-z0-9][A-Za-z0-9._-]*\1\s*")


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "_", name).lower()


def requirement_name(requirement: str) -> str:
    match = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", requirement)
    return normalize(match.group(1)) if match else ""


def is_mandatory(requirement: str) -> bool:
    """A requirement is optional only if its whole marker is `extra == 'name'`.

    Any other marker (compound, negated, or unrecognized) is treated as mandatory.
    """
    _, _, marker = requirement.partition(";")
    return OPTIONAL_EXTRA_MARKER.fullmatch(marker) is None


def find_one(dist_dir: Path, package: str, suffix: str) -> tuple[Path | None, str | None]:
    pattern = f"{package}-*{suffix}"
    matches = sorted(dist_dir.glob(pattern))
    if len(matches) == 1:
        return matches[0], None
    kind = "missing" if not matches else f"ambiguous ({len(matches)} matches)"
    return None, f"{package}: {kind} {suffix} in {dist_dir} (pattern {pattern})"


def read_wheel(path: Path) -> tuple[list[str], dict[str, bytes], str | None]:
    """Return (member names, selected small members by suffix, error)."""
    try:
        with zipfile.ZipFile(path) as archive:
            names = archive.namelist()
            wanted = {}
            for info in archive.infolist():
                if info.filename.endswith((".dist-info/METADATA", ".dist-info/licenses/LICENSE")):
                    if info.file_size > MAX_MEMBER_BYTES:
                        return names, {}, f"{path.name}: {info.filename} is too large"
                    wanted[info.filename] = archive.read(info)
            return names, wanted, None
    except (zipfile.BadZipFile, OSError) as error:
        return [], {}, f"{path.name}: malformed wheel: {error}"


def check_metadata(package: str, wheel: Path, metadata: bytes) -> list[str]:
    errors = []
    message: Message = BytesParser().parsebytes(metadata)
    if normalize(message.get("Name", "")) != package:
        errors.append(f"{wheel.name}: metadata Name is {message.get('Name')!r}")
    if message.get("License-Expression") != "Apache-2.0":
        errors.append(
            f"{wheel.name}: License-Expression is {message.get('License-Expression')!r}, "
            "expected 'Apache-2.0'"
        )
    forbidden = FORBIDDEN_MANDATORY_DEPENDENCIES[package]
    for requirement in message.get_all("Requires-Dist") or []:
        if is_mandatory(requirement) and requirement_name(requirement) in forbidden:
            errors.append(f"{wheel.name}: forbidden mandatory dependency {requirement!r}")
    return errors


def check_wheel(package: str, wheel: Path, license_bytes: bytes) -> list[str]:
    names, members, error = read_wheel(wheel)
    if error:
        return [error]
    errors = []
    if f"{package}/py.typed" not in names:
        errors.append(f"{wheel.name}: missing {package}/py.typed")
    metadata = [data for name, data in members.items() if name.endswith("/METADATA")]
    if len(metadata) != 1:
        errors.append(f"{wheel.name}: expected one dist-info/METADATA, found {len(metadata)}")
    else:
        errors.extend(check_metadata(package, wheel, metadata[0]))
    licenses = [data for name, data in members.items() if name.endswith("/licenses/LICENSE")]
    if len(licenses) != 1:
        errors.append(
            f"{wheel.name}: expected one dist-info/licenses/LICENSE, found {len(licenses)}"
        )
    elif licenses[0] != license_bytes:
        errors.append(f"{wheel.name}: LICENSE differs from the root LICENSE")
    return errors


def check_sdist(sdist: Path, license_bytes: bytes) -> list[str]:
    try:
        with tarfile.open(sdist, "r:gz") as archive:
            roots = {name.split("/", 1)[0] for name in archive.getnames()}
            if len(roots) != 1:
                return [f"{sdist.name}: expected one top-level directory, found {sorted(roots)}"]
            member_name = f"{roots.pop()}/LICENSE"
            try:
                member = archive.getmember(member_name)
            except KeyError:
                return [f"{sdist.name}: missing {member_name}"]
            handle = archive.extractfile(member) if member.isfile() else None
            if handle is None or member.size > MAX_MEMBER_BYTES:
                return [f"{sdist.name}: {member_name} is not a regular file of acceptable size"]
            if handle.read() != license_bytes:
                return [f"{sdist.name}: LICENSE differs from the root LICENSE"]
    except (tarfile.TarError, OSError, EOFError) as error:
        return [f"{sdist.name}: malformed sdist: {error}"]
    return []


def check_distributions(dist_dir: Path, license_file: Path) -> list[str]:
    try:
        license_bytes = license_file.read_bytes()
    except OSError as error:
        return [f"cannot read root license {license_file}: {error}"]
    if not license_bytes:
        return [f"root license {license_file} is empty"]
    if not dist_dir.is_dir():
        return [f"distribution directory {dist_dir} does not exist"]
    errors = []
    for package in FORBIDDEN_MANDATORY_DEPENDENCIES:
        wheel, wheel_error = find_one(dist_dir, package, ".whl")
        sdist, sdist_error = find_one(dist_dir, package, ".tar.gz")
        errors.extend(error for error in (wheel_error, sdist_error) if error)
        if wheel:
            errors.extend(check_wheel(package, wheel, license_bytes))
        if sdist:
            errors.extend(check_sdist(sdist, license_bytes))
    return errors


def main(argv: list[str]) -> int:
    dist_dir = Path(argv[1]) if len(argv) > 1 else ROOT / "dist"
    license_file = Path(argv[2]) if len(argv) > 2 else ROOT / "LICENSE"
    errors = check_distributions(dist_dir, license_file)
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    if errors:
        return 1
    print(f"OK: {len(FORBIDDEN_MANDATORY_DEPENDENCIES)} distributions checked in {dist_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
