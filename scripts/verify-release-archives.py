"""Verify plugin release ZIPs against a clean checkout of the release tag."""

import argparse
import json
from pathlib import Path
import struct
import sys
from zipfile import BadZipFile, ZipFile
import zlib


# Expected executable format and CPU identifier for each published platform.
TARGETS = {
    "linux-x64": ("ELF", 62),
    "linux-arm64": ("ELF", 183),
    "darwin-x64": ("Mach-O", 0x01000007),
    "darwin-arm64": ("Mach-O", 0x0100000C),
    "win-x64": ("PE", 0x8664),
}


def is_executable(data, file_format, cpu):
    if file_format == "ELF":
        if len(data) < 64 or not data.startswith(b"\x7fELF\x02\x01\x01"):
            return False
        kind, machine = struct.unpack_from("<HH", data, 16)
        # ELF executables can be ET_EXEC or ET_DYN (position-independent).
        return kind in (2, 3) and machine == cpu

    if file_format == "Mach-O":
        if len(data) < 32 or not data.startswith(b"\xcf\xfa\xed\xfe"):
            return False
        machine, _, kind = struct.unpack_from("<III", data, 4)
        return kind == 2 and machine == cpu  # MH_EXECUTE

    if len(data) < 64 or not data.startswith(b"MZ"):
        return False
    offset = struct.unpack_from("<I", data, 60)[0]
    if offset < 64 or offset + 26 > len(data) or data[offset : offset + 4] != b"PE\0\0":
        return False
    machine = struct.unpack_from("<H", data, offset + 4)[0]
    optional_size, flags, magic = struct.unpack_from("<HHH", data, offset + 20)
    return (
        machine == cpu
        and flags & 0x0002 != 0  # IMAGE_FILE_EXECUTABLE_IMAGE
        and flags & 0x2000 == 0  # not IMAGE_FILE_DLL
        and magic == 0x020B  # PE32+
        and optional_size >= 2
        and offset + 24 + optional_size <= len(data)
    )


def verify_archives(source, artifacts):
    manifest = json.loads((source / ".tabularium").read_bytes())
    if not isinstance(manifest, dict) or manifest.get("executable") != "trino-plugin":
        raise ValueError("tagged .tabularium must identify trino-plugin as the executable")
    parsed_manifest = json.dumps(manifest, sort_keys=True)
    assets = {
        path.relative_to(source).as_posix(): path.read_bytes()
        for path in (source / "assets").rglob("*")
        if path.is_file()
    }
    expected = {f"trino-plugin-{target}.zip": target for target in TARGETS}
    actual = {path.name for path in artifacts.glob("*.zip")}
    if actual != expected.keys():
        raise ValueError(f"ZIP set mismatch; missing={sorted(expected.keys() - actual)}, "
                         f"unexpected={sorted(actual - expected.keys())}")

    for name, target in expected.items():
        binary = "trino-plugin.exe" if target == "win-x64" else "trino-plugin"
        file_format, cpu = TARGETS[target]
        try:
            with ZipFile(artifacts / name) as archive:
                files = archive.namelist()
                if len(files) != len(set(files)):
                    raise ValueError("duplicate ZIP entries")
                bad_entry = archive.testzip()
                if bad_entry is not None:
                    raise ValueError(f"corrupt ZIP entry: {bad_entry}")
                if json.dumps(json.loads(archive.read(".tabularium")), sort_keys=True) != parsed_manifest:
                    raise ValueError("packaged .tabularium differs from the tagged manifest")
                data = archive.read(binary)
                if not data:
                    raise ValueError(f"{binary} is empty")
                if not is_executable(data, file_format, cpu):
                    raise ValueError(f"{binary} is not a {file_format} executable for {target}")
                for path, content in assets.items():
                    if archive.read(path) != content:
                        raise ValueError(f"packaged asset differs from the tagged checkout: {path}")
        except (BadZipFile, KeyError, OSError, RuntimeError, ValueError, zlib.error) as error:
            raise ValueError(f"{name}: {error}") from error
        print(f"Verified {name}: {binary} ({len(data):,} bytes), manifest, and assets")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="clean checkout of the tagged source")
    parser.add_argument("artifacts", type=Path, help="directory containing downloaded ZIPs")
    args = parser.parse_args()
    try:
        verify_archives(args.source, args.artifacts)
    except (OSError, ValueError) as error:
        sys.exit(f"Release verification failed: {error}")


if __name__ == "__main__":
    main()
