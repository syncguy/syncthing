#!/usr/bin/env python3
"""Nested same-content directory replacement, ignored child, independent active Finder."""
import argparse
import importlib.util
import json
from pathlib import Path
import random
import re
import shutil
import traceback

spec = importlib.util.spec_from_file_location(
    "directory", Path(__file__).with_name("rc2-d3-directory.py"))
d3 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(d3)
lab = d3.lab

diag_spec = importlib.util.spec_from_file_location(
    "diagnostics", Path(__file__).with_name("rc2-audit053-diagnostics.py"))
diagnostics = importlib.util.module_from_spec(diag_spec)
diag_spec.loader.exec_module(diagnostics)


def run(root, binary, report):
    nodes = []
    payload = random.Random(5301).randbytes(2 * lab.MIB)
    control = b"ignored local bytes"
    try:
        for i in range(2):
            nodes.append(lab.Node(root, i, "mod", binary))
        src, dst = nodes
        src.configure(nodes, 0)
        dst.configure(nodes, 1)
        (dst.data / ".stignore").write_text("P/secret\n", encoding="utf-8")
        for name in ("P/a/x", "P/y", "P2/x"):
            path = src.data / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
        (src.data / "Q").write_bytes(lab.OLD)
        for n in nodes:
            n.start()
        lab.all_connected(nodes)
        for n in nodes:
            lab.wait(n.name + " nested initial convergence", lambda n=n:
                     all(d3.file_ready(n, name, payload) for name in ("P/a/x", "P/y", "P2/x"))
                     and d3.file_ready(n, "Q", lab.OLD)
                     and n.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
        (dst.data / "P/secret").write_bytes(control)
        dst.api(f"db/scan?folder={lab.FOLDER}", "POST")
        mark = dst.mark()
        events_endpoint = "events?events=ItemIndexResult&timeout=1"
        prior_events = dst.api(events_endpoint + "&since=0")
        since = max((event["id"] for event in prior_events), default=0)
        shutil.rmtree(src.data / "P")
        (src.data / "P").write_bytes(payload)
        (src.data / "Q").write_bytes(lab.NEW)
        src.api(f"db/scan?folder={lab.FOLDER}", "POST")
        lab.wait("new source generation", lambda:
                 d3.file_ready(src, "P", payload) and d3.file_ready(src, "Q", lab.NEW))
        lab.wait("Q converges despite ignored child", lambda: d3.file_ready(dst, "Q", lab.NEW))
        lab.wait("P deferred because of ignored child", lambda:
                 any(e.get("path") == "P" and "ignored" in e.get("error", "")
                     for e in (dst.api(f"folder/errors?folder={lab.FOLDER}")["errors"] or [])))
        lab.check((dst.data / "P").is_dir(), "ignored child did not block type replacement")
        lab.check((dst.data / "P/secret").read_bytes() == control, "ignored bytes lost")
        lab.check((dst.data / "P2/x").read_bytes() == payload, "unrelated same-content path lost")
        lab.check(not d3.intent_keys(dst), "read-only preflight left an install intent")

        def shifted():
            log = dst.since(mark)
            matches = [int(m.group(1)) for line in log.splitlines()
                       if "Rolling Adler-32 diagnostic" in line and "file=Q" in line
                       for m in [re.search(r"\bshifted=(\d+)", line)] if m]
            return sum(matches)
        actual_shifted = lab.wait("actual Finder shifted Q blocks", shifted)
        lab.check(actual_shifted > 0, "configured ON without a real Finder match")
        report["activeFinderShifted"] = actual_shifted
        report["ignoredPreflight"] = "PASS"

        def trace_records():
            rows = []
            for line in dst.since(mark).splitlines():
                if "Rolling Adler-32 positions" not in line or "file=Q " not in line:
                    continue
                row = {"folder": lab.FOLDER, "item": "Q"}
                for field in ("attemptID", "attemptEpoch", "traceStatus", "traceV1",
                              "blocks", "blockSize", "size"):
                    match = re.search(r"\b" + field + r'=("[^"]*"|\S+)', line)
                    if not match:
                        continue
                    value = match.group(1).strip('"')
                    row[field] = int(value) if field in ("attemptID", "blocks", "blockSize", "size") else value
                rows.append(row)
            return rows

        traces = lab.wait("position trace for Q", trace_records)
        events = dst.api(events_endpoint + f"&since={since}")
        receipts = [event["data"] for event in events
                    if event.get("type") == "ItemIndexResult" and event["data"].get("item") == "Q"]
        confirmed = [x for x in receipts if x.get("indexStatus") == "committed"]
        lab.check(len(confirmed) == 1, f"missing or duplicate Q receipt: {receipts}")
        width = confirmed[0]["sourcesV1"]["finderShifted"]["bytes"] // confirmed[0]["sourcesV1"]["finderShifted"]["blocks"]
        legacy = []
        for i in range(len(lab.NEW) // width):
            block = lab.NEW[i * width:(i + 1) * width]
            offset = lab.OLD.find(block)
            if offset >= 0 and offset != i * width:
                legacy.append(i)
        lab.check(len(legacy) == 15, f"independent synthetic oracle changed: {legacy}")
        attribution = diagnostics.classify(traces, receipts, diagnostics.key(confirmed[0]), legacy)
        lab.check(attribution["status"] == "PASS", f"incomplete attribution: {attribution}")
        lab.check(attribution["categories"].get("confirmed_finder", 0) == actual_shifted,
                  "Finder log and correlated trace disagree")
        lab.check(diagnostics.classify([], receipts, diagnostics.key(confirmed[0]), legacy)["status"] == "UNKNOWN",
                  "missing trace was interpreted as zero")
        report["attribution"] = attribution

        # Remove only the intentionally created ignored fixture, not a
        # product file; the ordinary retry must now finish the transition.
        (dst.data / "P/secret").unlink()
        dst.api(f"db/scan?folder={lab.FOLDER}", "POST")
        lab.wait("nested type replacement converges", lambda: d3.file_ready(dst, "P", payload), 150)
        lab.wait("no residual need", lambda: dst.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
        for child in ("P/a", "P/a/x", "P/y"):
            lab.check(d3.file_info(dst, child).get("deleted") is True, f"missing tombstone {child}")
        lab.check(not d3.intent_keys(dst), "nested replacement retained intent")
        lab.check(d3.file_ready(dst, "P2/x", payload), "unrelated same-content path changed")
        dst.stop()
        dst.start()
        lab.all_connected(nodes)
        lab.wait("restart convergence", lambda:
                 d3.file_ready(dst, "P", payload) and d3.file_ready(dst, "Q", lab.NEW)
                 and d3.file_ready(dst, "P2/x", payload)
                 and dst.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
        lab.check(not d3.intent_keys(dst), "restart retained intent")
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            n.stop()


def main():
    p = argparse.ArgumentParser()
    for name in ("binary", "work", "reports"):
        p.add_argument("--" + name, type=Path, required=True)
    args = p.parse_args()
    root, reports = args.work.resolve(), args.reports.resolve()
    root.mkdir(parents=True, exist_ok=False)
    reports.mkdir(parents=True, exist_ok=True)
    report = {"test": "Audit053NestedDirectory", "result": "FAIL"}
    try:
        run(root, args.binary.resolve(), report)
    except Exception:
        report["result"] = "FAIL"
        report["error"] = traceback.format_exc()
        print(report["error"], flush=True)
        raise
    finally:
        (reports / "nested-directory.json").write_text(json.dumps(report, indent=2))
        for log in root.glob("*.log"):
            (reports / log.name).write_bytes(log.read_bytes())
    print("FINAL: Audit053 nested directory, ignored child, active Finder, restart PASS")


if __name__ == "__main__":
    main()
