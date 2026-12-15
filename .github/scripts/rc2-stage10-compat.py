#!/usr/bin/env python3
"""Three exact source versions, bounded real TCP, disposable databases."""
import argparse
import importlib.util
import itertools
import json
from pathlib import Path
import traceback
import xml.etree.ElementTree as ET

spec = importlib.util.spec_from_file_location(
    "rolling_lab", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)


def run_pair(root, versions, mode, binaries, report):
    nodes = []
    try:
        for i, version in enumerate(versions):
            kind = "orig" if version == "O" else "mod"
            node = lab.Node(root, i, kind, binaries[version])
            node.require_rolling_metrics = version == "R"
            nodes.append(node)
        for node in nodes:
            node.configure(nodes, mode)
            if not mode:
                tree = ET.parse(node.config)
                lab.setxml(tree.getroot().find("folder"), "blockIndexing", "false")
                tree.write(node.config, encoding="utf-8", xml_declaration=True)
        for node in nodes:
            node.start()
        lab.all_connected(nodes)
        for generation, data in (("old", lab.OLD), ("new", lab.NEW)):
            # Use the production transfer path. Historical M has different
            # diagnostic keys, so assert bytes and independent index vectors,
            # not R-only textual telemetry on M.
            phase = lab.phase(nodes, data, generation, report)
            for i, (node, version) in enumerate(zip(nodes, versions)):
                cfg = node.api(f"config/folders/{lab.FOLDER}")
                lab.check(bool(cfg["blockIndexing"]) == bool(mode), "blockIndexing mismatch")
                vector = phase["nodes"][i]["local"]
                if version == "R":
                    lab.check(vector["nonzero"] == len(vector["sizes"]), "R Adler vector incomplete")
                if version == "O":
                    lab.check(vector["nonzero"] == 0, "O retained unexpected weak field")
            if not mode:
                if versions[1] == "R":
                    lab.check(phase["nodes"][1]["offEvidence"]["status"] == "PASS", "R OFF counter evidence missing")
                lab.check(phase["nodes"][1]["finderReadBytes"] == 0, "OFF log reported Finder read")
                lab.check(phase["nodes"][1]["requests"] == len(phase["nodes"][1]["local"]["sizes"]),
                          "OFF must use normal pull on deliberately shifted fixture")
        for node in reversed(nodes):
            node.stop()
        for node in nodes:
            node.snapshot(lab.NEW, integrity=True)
            node.start()
        lab.all_connected(nodes)
        for node in nodes:
            lab.wait("restart convergence", lambda node=node: node.ready(lab.NEW))
        report["result"] = "PASS"
    finally:
        for node in reversed(nodes):
            node.stop()


def main():
    p = argparse.ArgumentParser()
    for arg in ("original", "historical", "candidate", "work", "reports"):
        p.add_argument("--" + arg, type=Path, required=True)
    args = p.parse_args()
    bins = {"O": args.original.resolve(), "M": args.historical.resolve(), "R": args.candidate.resolve()}
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    totals = []
    for versions, mode in itertools.product(itertools.product("OMR", repeat=2), (0, 1)):
        name = "".join(versions) + ("-ON" if mode else "-OFF-no-block-index")
        root = args.work / name
        root.mkdir()
        report = {"pair": versions, "mode": mode, "result": "FAIL", "phases": []}
        try:
            run_pair(root, versions, mode, bins, report)
        except Exception:
            report["result"] = "FAIL"
            report["error"] = traceback.format_exc()
            print(report["error"], flush=True)
        finally:
            (args.reports / (name + ".json")).write_text(json.dumps(report, indent=2))
            for log in root.glob("*.log"):
                (args.reports / (name + "-" + log.name)).write_bytes(log.read_bytes())
        totals.append(report)
        print(f"{name}: {report['result']}", flush=True)
    passed = sum(r["result"] == "PASS" for r in totals)
    print(f"FINAL: O/M/R pair matrix {passed}/18 PASS", flush=True)
    lab.check(passed == len(totals) == 18, "O/M/R matrix incomplete")


if __name__ == "__main__":
    main()
