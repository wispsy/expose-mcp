"""Verify wheel and source release metadata and record artifact hashes."""

import argparse
import hashlib
import tarfile
import tomllib
from email.parser import BytesParser
from pathlib import Path
from zipfile import ZipFile


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dist", type=Path)
    parser.add_argument("--tag")
    args = parser.parse_args()

    source = Path(__file__).resolve().parents[1]
    project = tomllib.loads((source / "pyproject.toml").read_bytes().decode("utf-8"))["project"]
    version = project["version"]
    if args.tag is not None and args.tag != f"v{version}":
        raise ValueError("Release tag must match the distribution version.")

    stem = f"expose_mcp-{version}"
    wheel_path = args.dist / f"{stem}-py3-none-any.whl"
    source_path = args.dist / f"{stem}.tar.gz"
    if {path.name for path in args.dist.iterdir() if path.name != ".gitignore"} != {
        wheel_path.name, source_path.name,
    }:
        raise ValueError("Release requires exactly one wheel and one source distribution.")

    with ZipFile(wheel_path) as wheel:
        metadata = wheel.read(f"{stem}.dist-info/METADATA")
        if "expose_mcp/py.typed" not in wheel.namelist():
            raise ValueError("Installed wheel must advertise inline types.")
        license_file = wheel.read(f"{stem}.dist-info/licenses/LICENSE")
        if license_file != (source / "LICENSE").read_bytes():
            raise ValueError("Wheel license does not match the repository notice.")
    with tarfile.open(source_path, "r:gz") as archive:
        package = archive.extractfile(f"{stem}/PKG-INFO")
        if package is None:
            raise ValueError("Missing source distribution metadata.")
        with package:
            source_metadata = package.read()

    for raw in (metadata, source_metadata):
        headers = BytesParser().parsebytes(raw)
        if (
            headers["Name"] != "expose-mcp" or headers["Version"] != version
            or headers["Requires-Python"] != ">=3.11"
            or headers["License-Expression"] != "MIT"
            or headers.get_all("Requires-Dist")
            or headers["Description-Content-Type"] != "text/markdown"
            or headers.get_payload(decode=True).decode("utf-8").strip() != (source / project["readme"]).read_text(encoding="utf-8").strip()
        ):
            raise ValueError("Release metadata differs from the dependency-free package contract.")

    if metadata != source_metadata:
        raise ValueError("Wheel and source metadata differ.")

    for artifact in (wheel_path, source_path):
        print(f"{hashlib.sha256(artifact.read_bytes()).hexdigest()}  {artifact.name}")


if __name__ == "__main__":
    main()
