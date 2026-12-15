#!/usr/bin/env python3
"""Targeted rollback test; reuse the already accepted black-box harness."""
import argparse
import importlib.util
import json
from pathlib import Path
import random
import traceback

spec = importlib.util.spec_from_file_location(
    "rolling_integration", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

THIRD = random.Random(20261212).randbytes(2 * lab.MIB + 31)
FOURTH = b"new-shift-019-bytes" + THIRD
assert len(FOURTH) == len(THIRD) + 19

def execute(root, binaries, report):
    nodes = []
    try:
        for i in range(2):
            nodes.append(lab.Node(root, i, "mod", binaries["mod"]))
        for n in nodes:
            n.configure(nodes, 1)
            n.start()
        lab.all_connected(nodes)
        lab.phase(nodes, lab.OLD, "generation1", report)
        lab.phase(nodes, lab.NEW, "generation2", report)
        receiver = nodes[1]
        receiver.threshold(0)
        receiver.stop()
        report["before"] = receiver.snapshot(lab.NEW, expected=True, integrity=True)
        lab.check(not receiver.rows(THIRD), "unexpected third generation in existing home")
        receiver.kind, receiver.binary = "orig", binaries["orig"]
        receiver.require_rolling_metrics = False
        receiver.start()
        lab.all_connected(nodes)
        lab.wait("original opens existing file", lambda: receiver.ready(lab.NEW))
        third = lab.phase(nodes, THIRD, "unique-original-generation", report)
        lab.check(third["nodes"][0]["local"]["nonzero"] == len(third["nodes"][0]["local"]["sizes"]),
                  "modified source lacks weak")
        lab.check(third["nodes"][1]["requests"] == len(third["nodes"][1]["local"]["sizes"]),
                  "unexpected reuse for unique third generation")
        receiver.stop()
        report["originalNew"] = receiver.snapshot(THIRD, expected=False, integrity=True)
        receiver.kind, receiver.binary = "mod", binaries["mod"]
        receiver.require_rolling_metrics = True
        receiver.start()
        lab.all_connected(nodes)
        lab.wait("modified reopens unique generation", lambda: receiver.ready(THIRD))
        report["reopened"] = receiver.snapshot(THIRD, expected=False)
        lab.check(report["originalNew"]["local"]["weak"] == report["reopened"]["local"]["weak"],
                  "unexpected weak change on re-open")
        receiver.threshold(1)
        fourth = lab.phase(nodes, FOURTH, "unique-modified-generation", report)
        a = fourth["nodes"][1]
        lab.check(a["shiftedBlocks"] > 0 and a["requests"] < len(a["local"]["sizes"]),
                  "reupgraded receiver did not reuse shifted blocks")
        lab.check(a["local"]["nonzero"] == len(a["local"]["sizes"]), "weak not restored for fourth generation")
        receiver.stop()
        report["after"] = receiver.snapshot(FOURTH, expected=True, integrity=True)
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            try:
                n.stop()
            except Exception as exc:
                report.setdefault("cleanupErrors", []).append(str(exc))
        lab.check(not report.get("cleanupErrors"), "cleanup failed")

def main():
    p = argparse.ArgumentParser()
    for arg in ("original", "modified", "work", "reports"):
        p.add_argument("--" + arg, type=Path, required=True)
    args = p.parse_args()
    root = args.work.resolve()
    root.mkdir(parents=True, exist_ok=False)
    reports = args.reports.resolve()
    reports.mkdir(parents=True, exist_ok=True)
    report = {"result":"FAIL", "phases":[],
              "buildIdentity":json.loads((reports/"build-identity.json").read_text())}
    try:
        execute(root, {"orig":args.original.resolve(), "mod":args.modified.resolve()}, report)
    except Exception:
        report["result"] = "FAIL"
        report["error"] = traceback.format_exc()
        print(report["error"], flush=True)
        raise
    finally:
        (reports/"unique-rollback.json").write_text(json.dumps(report, indent=2))
        for log in root.glob("*.log"):
            (reports/("unique-"+log.name)).write_bytes(log.read_bytes())
    print("FINAL: unique rollback PASS", flush=True)

if __name__ == "__main__":
    main()
