#!/usr/bin/env python3
"""RC2 -> RC4 -> RC2: actual same-home config and index rollback, no remote peers."""
import argparse
import importlib.util
import json
from pathlib import Path
import random
import traceback

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("rolling_lab", HERE / "rolling-r-integration.py")
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)


def run(original, modified, root, result):
    node = lab.Node(root, 0, "mod", original)
    node.configure([node], 10240)
    source = random.Random(2026122202).randbytes(512 * 1024)
    (node.data / lab.FILE).write_bytes(source)
    original_config = None
    try:
        lab.check("crossFolderBlockReuse" not in node.config.read_text(),
                  "RC2 baseline unexpectedly contains RC3/RC4-only field")
        node.start()
        node.api(f"db/scan?folder={lab.FOLDER}", "POST")
        lab.wait("RC2 baseline file and index", lambda: node.ready(source))
        node.errors()
        node.stop()
        original_config = node.config.read_bytes()
        result["rc2Before"] = "PASS"

        node.binary = modified
        node.start()
        folder = node.api(f"config/folders/{lab.FOLDER}")
        defaults = node.api("config/defaults/folder")
        lab.check(folder.get("crossFolderBlockReuse") is False,
                  "RC4 did not apply OFF to absent RC2 field")
        lab.check(defaults.get("crossFolderBlockReuse") is False,
                  "RC4 missing default OFF template")
        lab.wait("RC4 retained index", lambda: node.ready(source))
        node.api(f"config/folders/{lab.FOLDER}", "PATCH",
                 {"crossFolderBlockReuse": True})
        lab.wait("RC4 explicit ON remains available",
                 lambda: node.api(f"config/folders/{lab.FOLDER}")["crossFolderBlockReuse"] is True)
        node.errors()
        node.stop()
        result["rc4Upgrade"] = "PASS"

        # Old RC2 reads new XML, ignores unknown fields; indexed data remains intact.
        node.binary = original
        node.start()
        legacy_folder = node.api(f"config/folders/{lab.FOLDER}")
        lab.check("crossFolderBlockReuse" not in legacy_folder,
                  "RC2 unexpectedly exposes an unknown flag")
        lab.wait("RC2 downgrade retained index", lambda: node.ready(source))
        node.errors()
        node.stop()
        result["rc2Downgrade"] = "PASS"

        # Recovery with the matching pre-upgrade RC2 XML while stopped.
        lab.check(original_config is not None, "missing RC2 config backup")
        node.config.write_bytes(original_config)
        node.start()
        lab.wait("RC2 restored XML and index", lambda: node.ready(source))
        node.errors()
        result["rc2Restored"] = "PASS"
        result["sha256"] = lab.sha(source)
        result["result"] = "PASS"
    finally:
        if node.proc is not None:
            node.stop()


def main():
    parser = argparse.ArgumentParser()
    for arg in ("original", "modified", "work", "reports"):
        parser.add_argument("--" + arg, required=True, type=Path)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    report = {"result": "FAIL"}
    try:
        run(args.original.resolve(), args.modified.resolve(), args.work, report)
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], flush=True)
    finally:
        (args.reports / "rollback.json").write_text(json.dumps(report, indent=2))
        for path in args.work.glob("*.log"):
            (args.reports / path.name).write_bytes(path.read_bytes())
    print(f"FINAL: RC2 RC4 RC2 rollback {report['result']}", flush=True)
    lab.check(report["result"] == "PASS", "actual RC2/RC4 rollback failed")


if __name__ == "__main__":
    main()
