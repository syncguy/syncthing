#!/usr/bin/env python3
"""Test the production TAR writer on the actual checkout, without packaging a release."""
import argparse
import importlib.util
import json
from pathlib import Path
import tarfile

spec = importlib.util.spec_from_file_location(
    "source_package", Path(__file__).with_name("source-package.py"))
pkg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pkg)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--reports", type=Path, required=True)
    args = p.parse_args()
    root, reports = args.root.resolve(), args.reports.resolve()
    reports.mkdir(parents=True, exist_ok=True)
    entries = pkg.tracked(root)
    algorithm = pkg.git(root, "rev-parse", "--show-object-format").decode().strip()
    expected = pkg.git(root, "rev-parse", "HEAD^{tree}").decode().strip()
    prefix = "syncthing"
    extra = set(pkg.generated(root))
    original = reports / "test-source.tar.gz"
    pkg.archive(root, original, prefix, entries, algorithm, False)
    result = pkg.verify(original, prefix, entries, algorithm, expected, extra)
    assert "build.sh" in result["executables"]
    assert "lib/versioner/_external_test/external.bat" not in result["executables"]
    # Build an otherwise identical TAR with the exact historical mode errors.
    corrupt = reports / "corrupt-mode.tar.gz"
    with tarfile.open(original, "r:gz") as src, tarfile.open(corrupt, "x:gz") as dst:
        for info in src:
            if info.name == prefix + "/build.sh":
                info.mode = 0o644
            if info.name == prefix + "/lib/versioner/_external_test/external.bat":
                info.mode = 0o755
            dst.addfile(info, src.extractfile(info) if info.isfile() else None)
    try:
        pkg.verify(corrupt, prefix, entries, algorithm, expected, extra)
    except ValueError as err:
        assert "mode/type/blob mismatch" in str(err), str(err)
        result["negativeModeControl"] = str(err)
    else:
        raise AssertionError("altered executable bits were accepted")
    original.unlink()
    corrupt.unlink()
    (reports / "tree.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))
    print("FINAL: Audit053 source TAR tree identity and negative mode control PASS")


if __name__ == "__main__":
    main()
