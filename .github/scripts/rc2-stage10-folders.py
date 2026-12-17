#!/usr/bin/env python3
"""Two real processes, three shared folders, bounded synthetic data."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import importlib.util
import itertools
import json
from pathlib import Path
import random
import re
import traceback
import xml.etree.ElementTree as ET

spec = importlib.util.spec_from_file_location(
    "rolling_lab", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

FOLDERS = ("A", "B", "C")
# All images fit the small CI profile; A and B have longer search bases.
SIZES = {"A": 3 * lab.MIB, "B": 2 * lab.MIB, "C": lab.MIB}
FIXTURES = {f: random.Random(20261215 + i).randbytes(SIZES[f] - 17)
            for i, f in enumerate(FOLDERS)}
PREFIX = b"rolling-shift-017"


def configure(node, nodes, copiers, limit):
    node.configure(nodes, 1)
    tree = ET.parse(node.config)
    root = tree.getroot()
    prototype = root.find("folder")
    root.remove(prototype)
    for folder in FOLDERS:
        path = node.data / folder
        path.mkdir()
        el = copy.deepcopy(prototype)
        el.set("id", folder)
        el.set("label", folder)
        el.set("path", str(path))
        lab.setxml(el, "copiers", copiers)
        root.append(el)
    lab.setxml(root.find("options"), "maxFolderConcurrency", limit)
    tree.write(node.config, encoding="utf-8", xml_declaration=True)


def run_case(root, binary, copiers, limit, report, single=False):
    nodes = []
    try:
        nodes = [lab.Node(root, i, "mod", binary) for i in range(2)]
        for n in nodes:
            configure(n, nodes, copiers, limit)
        for n in nodes:
            n.start()
        lab.all_connected(nodes)
        pids = [n.proc.pid for n in nodes]
        for n in nodes:
            opts = n.api("config/options")
            lab.check(opts["maxFolderConcurrency"] == limit, "folder concurrency setting")
            for folder in FOLDERS:
                cfg = n.api(f"config/folders/{folder}")
                lab.check(cfg["copiers"] == copiers and cfg["weakHashMinSizeMiB"] == 1,
                          "actual config mismatch")
        # Ten distinct images. With concurrency=1, seven queue behind the
        # existing A image; with concurrency=3, distribute across all folders.
        images = {f: {lab.FILE: FIXTURES[f]} for f in FOLDERS}
        if single:
            images = {"A": {f"image-{f}.bin": FIXTURES[f] for f in FOLDERS}, "B": {}, "C": {}}
        for i in range(7):
            folder = "A" if single or limit == 1 else FOLDERS[i % 3]
            images[folder][f"image-{i:02d}.bin"] = random.Random(2026121700 + i).randbytes(lab.MIB - 17)
        for generation in (0, 1):
            expected = {}
            marks = [n.mark() for n in nodes]
            for folder in FOLDERS:
                short = f"{folder}-short-generation-{generation}".encode()
                expected[folder] = {name: (PREFIX if generation else b"") + data
                                    for name, data in images[folder].items()}
                expected[folder]["short.txt"] = short
                for name, payload in expected[folder].items():
                    (nodes[0].data / folder / name).write_bytes(payload)
            # All three folders are submitted without waiting for the
            # preceding folder to converge.
            with ThreadPoolExecutor(max_workers=3) as pool:
                list(pool.map(lambda folder: nodes[0].api(f"db/scan?folder={folder}", "POST"), FOLDERS))
            for n in nodes:
                for folder in FOLDERS:
                    def ready():
                        for name, data in expected[folder].items():
                            p = n.data / folder / name
                            if not p.is_file() or p.stat().st_size != len(data) or p.read_bytes() != data:
                                return False
                            index = n.api(f"db/file?folder={folder}&file={name}")
                            if index["local"]["version"] != index["global"]["version"] or index["local"]["blocksHash"] != index["global"]["blocksHash"]:
                                return False
                        st = n.api(f"db/status?folder={folder}")
                        return st["state"] == "idle" and st["needTotalItems"] == 0 and st["needBytes"] == 0
                    lab.wait(f"{n.name} {folder} generation {generation}", ready)
                    lab.check(not n.api(f"folder/errors?folder={folder}")["errors"], "folder errors")
            log = nodes[1].since(marks[1])
            results = {}
            for folder in FOLDERS:
                # Structured logs include the folder ID as a label. Inspect
                # actual transfer logs separately for each named folder.
                short_requests = len(re.findall(r'Writing request for "short.txt" in ' + folder + r'\b', log))
                lab.check(short_requests > 0, f"{folder} ordinary file did not progress")
                result = {"shortRequests": short_requests, "images": {}}
                for name in images[folder]:
                    requests = len(re.findall(r'Writing request for "' + re.escape(name) +
                                              r'" in ' + folder + r'\b', log))
                    # Prefix insertion of 17 bytes means precisely one
                    # changed first block, all subsequent full blocks are shifted.
                    want = 1 if generation else (len(images[folder][name]) + 131071) // 131072
                    lab.check(requests == want, f"{folder}/{name}: network {requests}, expected {want}")
                    result["images"][name] = {"requests": requests, "sha256": lab.sha(expected[folder][name])}
                results[folder] = result
            lab.check(sum(len(r["images"]) for r in results.values()) == 10, "incomplete ten-image run")
            report["generations"].append(results)
            print(json.dumps(results), flush=True)
        # Existing folder, no restart. A 1/24 (4.17%) eligible remainder
        # is below 5% of the basis. A global 5% threshold skips it; 2%
        # searches and finds the single shifted position without any TCP.
        if copiers == 1 and limit == 3 and not single:
            block = 128 * 1024
            src, dst = nodes
            old = (src.data / "A" / lab.FILE).read_bytes()
            settings_results = []
            for pct, offset, want in ((5, 2 * block + 17, 1), (2, 4 * block + 17, 0)):
                opts = dst.api("config/options")
                opts.update(rollingScanMaxGiB=96, rollingMinRemainingPct=pct)
                dst.api("config/options", "PUT", opts)
                lab.wait("instance settings", lambda: dst.api("config/options")["rollingScanMaxGiB"] == 96 and
                         dst.api("config/options")["rollingMinRemainingPct"] == pct)
                data = old[offset:offset + block] + old[block:]
                mark = dst.mark()
                (src.data / "A" / lab.FILE).write_bytes(data)
                src.api("db/scan?folder=A", "POST")
                def tuned_ready():
                    file = dst.data / "A" / lab.FILE
                    if file.read_bytes() != data:
                        return False
                    index = dst.api(f"db/file?folder=A&file={lab.FILE}")
                    state = dst.api("db/status?folder=A")
                    return (index["local"]["version"] == index["global"]["version"] and
                            index["local"]["blocksHash"] == index["global"]["blocksHash"] and
                            state["state"] == "idle" and state["needTotalItems"] == 0)
                lab.wait(f"tuned {pct} percent", tuned_ready)
                log = dst.since(mark)
                requests = len(re.findall(r'Writing request for "' + re.escape(lab.FILE) + r'" in A\b', log))
                lab.check(requests == want, f"threshold {pct}: network {requests}, expected {want}")
                if pct == 2:
                    lab.wait("configured scan budget", lambda: "scanLimit=103079215104" in dst.since(mark))
                settings_results.append({"pct": pct, "scanGiB": 96, "requests": requests, "sha256": lab.sha(data)})
                old = data
            report["settings"] = settings_results
            print(json.dumps({"liveSettings": settings_results}), flush=True)
        lab.check([n.proc.pid for n in nodes] == pids, "process changed")
        lab.all_connected(nodes)
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            n.stop()


def main():
    p = argparse.ArgumentParser()
    for arg in ("binary", "work", "reports"):
        p.add_argument("--" + arg, required=True, type=Path)
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    passed = 0
    for copiers, limit in itertools.product((1, 2), (1, 3)):
        name = f"copiers-{copiers}-limit-{limit}"
        root = args.work / name
        root.mkdir()
        report = {"copiers": copiers, "limit": limit, "result": "FAIL", "generations": []}
        try:
            run_case(root, args.binary.resolve(), copiers, limit, report)
            passed += 1
        except Exception:
            report["result"] = "FAIL"
            report["error"] = traceback.format_exc()
            print(report["error"], flush=True)
        finally:
            (args.reports / (name + ".json")).write_text(json.dumps(report, indent=2))
            for log in root.glob("*.log"):
                (args.reports / (name + "-" + log.name)).write_bytes(log.read_bytes())
        print(f"{name}: {report['result']}", flush=True)
    print(f"FINAL: three-folder TCP {passed}/4 PASS", flush=True)
    lab.check(passed == 4, "three-folder matrix incomplete")
    root = args.work / "ten-one-folder"
    root.mkdir()
    report = {"copiers": 1, "limit": 3, "result": "FAIL", "generations": []}
    try:
        run_case(root, args.binary.resolve(), 1, 3, report, single=True)
    finally:
        (args.reports / "ten-one-folder.json").write_text(json.dumps(report, indent=2))
        for log in root.glob("*.log"):
            (args.reports / ("ten-one-folder-" + log.name)).write_bytes(log.read_bytes())
    print("FINAL: ten images in one folder PASS", flush=True)


if __name__ == "__main__":
    main()
