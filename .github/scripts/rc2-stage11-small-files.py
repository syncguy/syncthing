#!/usr/bin/env python3
"""Bounded small-file TCP cost; fresh homes, same input and config, O/R."""
import argparse
import importlib.util
import itertools
import json
from pathlib import Path
import random
import sqlite3
import statistics
import time
import traceback

spec = importlib.util.spec_from_file_location("rolling_lab", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)
FILES = 64
SIZE = 4096


def wal(node):
    result = {"main": 0, "folder": 0}
    for p in node.home.rglob("*.db-wal"):
        try:
            result["main" if p.name == "main.db-wal" else "folder"] += p.stat().st_size
        except FileNotFoundError:
            pass
    return result


def execute(root, binary, kind, report):
    nodes = []
    try:
        nodes = [lab.Node(root, i, kind, binary) for i in range(2)]
        for n in nodes:
            n.configure(nodes, 0)
            n.start()
        src, dst = nodes
        lab.all_connected(nodes)
        for generation in (0, 1):
            expected = {f"small-{i:03}.bin": random.Random(11000+generation*FILES+i).randbytes(SIZE)
                        for i in range(FILES)}
            for name, payload in expected.items():
                (src.data/name).write_bytes(payload)
            initial = wal(dst)
            peak = dict(initial)
            start = time.monotonic_ns()
            src.api(f"db/scan?folder={lab.FOLDER}", "POST")

            def converged():
                sample = wal(dst)
                for k in peak:
                    peak[k] = max(peak[k], sample[k])
                st = dst.api(f"db/status?folder={lab.FOLDER}")
                if st["state"] != "idle" or st["needTotalItems"] or st["needBytes"]:
                    return False
                if st["localFiles"] != FILES or st["globalFiles"] != FILES:
                    return False
                # Bytes and version verification (not merely idle counters).
                for name, payload in expected.items():
                    p = dst.data/name
                    if not p.is_file() or p.read_bytes() != payload:
                        return False
                return True

            lab.wait("small files convergence", converged, timeout=60)
            elapsed = time.monotonic_ns() - start
            for name, payload in expected.items():
                info = dst.api(f"db/file?folder={lab.FOLDER}&file={name}")
                lab.check(info["local"]["version"] == info["global"]["version"] and
                          info["local"]["blocksHash"] == info["global"]["blocksHash"] and
                          info["local"]["size"] == SIZE and (dst.data/name).read_bytes() == payload,
                          "wrong small file/index: " + name)
            for n in nodes:
                n.errors()
            report["generations"].append({"generation":generation, "files":FILES, "bytes":SIZE*FILES,
                                          "elapsedNS":elapsed, "walStart":initial,
                                          "walObservedPeak":peak, "walEnd":wal(dst)})
        for n in reversed(nodes):
            n.stop()
        for n in nodes:
            for path in n.home.rglob("*.db"):
                with sqlite3.connect(path.as_uri()+"?mode=ro", uri=True) as db:
                    lab.check(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "SQLite quick_check")
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            n.stop()


def main():
    p = argparse.ArgumentParser()
    for arg in ("original", "candidate", "work", "reports"):
        p.add_argument("--"+arg, required=True, type=Path)
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    all_reports = []
    for repetition in range(3):
        for kind in (("orig", "mod") if repetition % 2 == 0 else ("mod", "orig")):
            name = f"{kind}-{repetition}"
            root = args.work/name
            root.mkdir()
            report = {"kind":kind, "repetition":repetition, "result":"FAIL", "generations":[]}
            try:
                execute(root, (args.original if kind == "orig" else args.candidate).resolve(), kind, report)
            except Exception:
                report["error"] = traceback.format_exc()
                print(report["error"], flush=True)
            finally:
                (args.reports/(name+".json")).write_text(json.dumps(report, indent=2))
                for log in root.glob("*.log"):
                    (args.reports/(name+"-"+log.name)).write_bytes(log.read_bytes())
            all_reports.append(report)
            print("SMALL_CASE", json.dumps(report), flush=True)
    lab.check(len(all_reports) == 6 and all(r["result"] == "PASS" for r in all_reports), "small file matrix failed")
    for kind, generation in itertools.product(("orig", "mod"), (0, 1)):
        samples = [r["generations"][generation]["elapsedNS"] for r in all_reports if r["kind"] == kind]
        print("SMALL_SUMMARY", json.dumps({"kind":kind, "generation":generation,
              "minNS":min(samples), "medianNS":statistics.median(samples), "maxNS":max(samples)}), flush=True)
    print("FINAL: small-file TCP 6/6 PASS", flush=True)


if __name__ == "__main__":
    main()
