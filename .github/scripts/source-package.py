#!/usr/bin/env python3
"""Build a source TAR with Git modes and verify the tracked tree from TAR bytes.

Generated files are not part of the Git tree. Only explicitly supported
generated paths are included; a changed tracked blob fails packaging.
No extraction, git index changes, or release publication.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import stat
import subprocess
import tarfile

GENERATED = ("RELEASE", "lib/api/auto/gui.files.go",
             "cmd/infra/strelaypoolsrv/auto/gui.files.go")


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args])


def digest(kind, data, algorithm):
    h = hashlib.new(algorithm)
    h.update(kind + b" " + str(len(data)).encode("ascii") + b"\0")
    h.update(data)
    return h.hexdigest()


def tracked(root):
    entries = {}
    for record in git(root, "ls-tree", "-rz", "--full-tree", "HEAD").split(b"\0"):
        if not record:
            continue
        meta, name = record.split(b"\t", 1)
        mode, kind, oid = meta.decode("ascii").split()
        path = name.decode("utf-8")
        if kind != "blob" or mode not in ("100644", "100755", "120000"):
            raise ValueError(f"unsupported tracked entry: {path}: {meta!r}")
        safe_path(path)
        if path in entries:
            raise ValueError(f"duplicate tracked path: {path}")
        entries[path] = (mode, oid)
    return entries


def safe_path(path):
    p = PurePosixPath(path)
    if (not path or p.is_absolute() or "\\" in path or
            any(part in ("", ".", "..") or part.casefold() == ".git"
                for part in path.split("/"))):
        raise ValueError(f"unsafe archive path: {path!r}")


def generated(root):
    for path in GENERATED:
        p = root / path
        if p.is_file():
            yield path
    vendor = root / "vendor"
    if vendor.is_dir():
        for p in sorted(vendor.rglob("*")):
            if p.is_symlink():
                raise ValueError(f"generated symlink: {p}")
            if p.is_file():
                yield p.relative_to(root).as_posix()


def archive(root, output, prefix, entries, algorithm, require_generated):
    safe_path(prefix)
    if "/" in prefix:
        raise ValueError("archive root must be one directory")
    extra = set(generated(root))
    if require_generated and not set((*GENERATED, "vendor/modules.txt")) <= extra:
        raise ValueError("required generated files missing")
    if extra & entries.keys():
        raise ValueError("generated path overlaps tracked tree")
    if output.exists():
        raise FileExistsError(output)
    try:
        with tarfile.open(output, "x:gz", format=tarfile.PAX_FORMAT) as tar:
            for path in sorted(entries.keys() | extra):
                safe_path(path)
                file = root / path
                mode, expected = entries.get(path, ("100644", None))
                info = tarfile.TarInfo(prefix + "/" + path)
                info.mtime = int(file.lstat().st_mtime)
                info.mode = 0o755 if mode == "100755" else 0o644
                if mode == "120000":
                    # Git for Windows may check out symlinks as text files.
                    data = (os.readlink(file).encode("utf-8") if file.is_symlink()
                            else file.read_bytes())
                    info.type = tarfile.SYMTYPE
                    info.linkname = data.decode("utf-8")
                    info.mode = 0o777
                else:
                    if not stat.S_ISREG(file.lstat().st_mode):
                        raise ValueError(f"not an ordinary file: {path}")
                    data = file.read_bytes()
                    info.size = len(data)
                if expected and digest(b"blob", data, algorithm) != expected:
                    raise ValueError(f"tracked content differs from HEAD: {path}")
                tar.addfile(info, None if info.issym() else io.BytesIO(data))
    except BaseException:
        output.unlink(missing_ok=True)
        raise


def tree_id(entries, algorithm):
    """Git tree serialization; inputs must come from actual TAR headers/data."""
    root = {}
    for path, (mode, oid) in entries.items():
        node = root
        parts = path.split("/")
        for part in parts[:-1]:
            node = node.setdefault(part, {})
            if not isinstance(node, dict):
                raise ValueError("file/directory overlap")
        if parts[-1] in node:
            raise ValueError("duplicate tree entry")
        node[parts[-1]] = (mode, oid)

    def walk(node):
        body = bytearray()
        for name, value in sorted(node.items(), key=lambda item:
                                  item[0].encode("utf-8") + (b"/" if isinstance(item[1], dict) else b"")):
            mode, oid = ("40000", walk(value)) if isinstance(value, dict) else value
            body.extend(mode.encode("ascii") + b" " + name.encode("utf-8") + b"\0" + bytes.fromhex(oid))
        return digest(b"tree", body, algorithm)

    return walk(root)


def verify(output, prefix, expected, algorithm, expected_tree, allowed_extra):
    actual = {}
    seen = set()
    with tarfile.open(output, "r:gz") as tar:
        for info in tar:
            if not info.name.startswith(prefix + "/"):
                raise ValueError(f"unexpected archive root: {info.name}")
            path = info.name[len(prefix) + 1:]
            safe_path(path)
            if path in seen:
                raise ValueError(f"duplicate TAR member: {path}")
            seen.add(path)
            if info.issym():
                mode, data = "120000", info.linkname.encode("utf-8")
            elif info.isfile():
                mode = "100755" if info.mode & 0o111 else "100644"
                with tar.extractfile(info) as stream:
                    data = stream.read()
            else:
                raise ValueError(f"unexpected TAR member type: {path}")
            if path in expected:
                actual[path] = (mode, digest(b"blob", data, algorithm))
                if actual[path] != expected[path]:
                    raise ValueError(f"TAR mode/type/blob mismatch: {path}")
            elif path not in allowed_extra:
                raise ValueError(f"unexpected nontracked member: {path}")
    if actual.keys() != expected.keys() or seen != expected.keys() | allowed_extra:
        raise ValueError("archive path set differs")
    reconstructed = tree_id(actual, algorithm)
    if reconstructed != expected_tree:
        raise ValueError(f"TAR tree mismatch: {reconstructed} != {expected_tree}")
    return {"tracked": len(actual), "generated": len(allowed_extra),
            "tree": reconstructed, "expectedTree": expected_tree,
            "executables": sorted(path for path, (mode, _) in actual.items()
                                  if mode == "100755")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--prefix", default="syncthing")
    p.add_argument("--require-generated", action="store_true")
    args = p.parse_args()
    root = args.root.resolve()
    entries = tracked(root)
    algorithm = git(root, "rev-parse", "--show-object-format").decode().strip()
    expected_tree = git(root, "rev-parse", "HEAD^{tree}").decode().strip()
    archive(root, args.output, args.prefix, entries, algorithm, args.require_generated)
    try:
        report = verify(args.output, args.prefix, entries, algorithm, expected_tree,
                        set(generated(root)))
    except BaseException:
        args.output.unlink(missing_ok=True)
        raise
    print(json.dumps(report, sort_keys=True))
    print("FINAL: source TAR tree identity PASS")


if __name__ == "__main__":
    main()
