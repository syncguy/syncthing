#!/usr/bin/env python3
"""Record Git and generated-file state without changing the checkout."""
import argparse
import datetime
import hashlib
import json
import pathlib
import subprocess


def git(*args):
    return subprocess.check_output(["git", *args])


def paths(*args):
    return [p.decode("utf-8") for p in git(*args, "-z").split(b"\0") if p]


def describe(root, name, category):
    path = root / name
    entry = {"path": name, "category": category}
    if path.is_symlink():
        entry.update(kind="symlink", target=str(path.readlink()))
    elif path.is_file():
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                size += len(chunk)
                digest.update(chunk)
        entry.update(kind="file", bytes=size, sha256=digest.hexdigest())
    else:
        entry.update(kind="not-a-regular-file")
    return entry


def snapshot(stage, output):
    root = pathlib.Path(git("rev-parse", "--show-toplevel").decode().strip()).resolve()
    if pathlib.Path.cwd().resolve() != root:
        raise RuntimeError("Run provenance collection at the repository root")
    output = output.resolve()
    if output == root or root in output.parents:
        raise RuntimeError("Provenance output must remain outside the checkout")
    output.mkdir(parents=True, exist_ok=True)

    # The compact status matches the command Go uses for Git VCS stamping.
    compact = git("status", "--porcelain").decode("utf-8").splitlines()
    detailed = git("status", "--porcelain=v1", "--untracked-files=all",
                   "--ignored=matching").decode("utf-8").splitlines()
    tracked_changes = [s for s in detailed if not s.startswith(("?? ", "!! "))]
    generated = [
        describe(root, name, category)
        for category, options in (
            ("untracked", ("--others", "--exclude-standard")),
            ("ignored", ("--others", "--ignored", "--exclude-standard")),
        )
        for name in sorted(paths("ls-files", *options))
    ]
    record = {
        "stage": stage,
        "utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "revision": git("rev-parse", "HEAD").decode().strip(),
        "tree": git("rev-parse", "HEAD^{tree}").decode().strip(),
        "gitStatusPorcelain": compact,
        "gitStatusDetailed": detailed,
        "trackedChanges": tracked_changes,
        "generatedFiles": generated,
    }
    (output / (stage + ".json")).write_text(
        json.dumps(record, ensure_ascii=True, indent=2) + "\n", encoding="utf-8")
    print(f"Build provenance: {stage}; HEAD={record['revision']}; "
          f"tracked changes={len(tracked_changes)}; generated files={len(generated)}")
    for line in compact:
        print(line)
    if tracked_changes:
        raise RuntimeError("Tracked files changed during build; see provenance report")
    if stage == "checkout" and compact:
        raise RuntimeError("Checkout is not clean; see provenance report")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=[
        "checkout", "prepared", "before-build", "compile", "after-build", "after-tests"])
    parser.add_argument("output", type=pathlib.Path)
    args = parser.parse_args()
    snapshot(args.stage, args.output)
