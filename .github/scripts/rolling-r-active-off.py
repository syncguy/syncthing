#!/usr/bin/env python3
"""Actual config PUT while a deterministic CI-only read gate is active."""
import argparse
import importlib.util
import json
from pathlib import Path
import re
import time
import traceback
import urllib.request

spec = importlib.util.spec_from_file_location(
    "rolling_integration", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

THIRD = b"new-prefix-000001" + lab.NEW
assert len(THIRD) == len(lab.NEW) + 17

def put_threshold(node, value):
    config = node.api(f"config/folders/{lab.FOLDER}")
    config["weakHashMinSizeMiB"] = value
    req = urllib.request.Request(
        f"http://127.0.0.1:{node.port}/rest/config/folders/{lab.FOLDER}",
        data=json.dumps(config).encode(), method="PUT",
        headers={"X-API-Key":node.key, "Content-Type":"application/json"})
    with lab.API.open(req, timeout=30) as response:
        response.read()
    lab.wait("config threshold changed", lambda:
             node.api(f"config/folders/{lab.FOLDER}")["weakHashMinSizeMiB"] == value)

def execute(root, args, gate, report):
    nodes = []
    try:
        for i, binary in enumerate((args.source, args.gated)):
            nodes.append(lab.Node(root, i, "mod", binary.resolve()))
        for n in nodes:
            n.configure(nodes, 1)
        nodes[0].start()
        lab.ENV["ST_ROLLING_QUALIFY_GATE"] = gate
        try:
            nodes[1].start()
        finally:
            lab.ENV.pop("ST_ROLLING_QUALIFY_GATE", None)
        lab.all_connected(nodes)
        src, receiver = nodes
        lab.phase(nodes, lab.OLD, "generation1", report)
        pid = receiver.proc.pid
        mark = receiver.mark()
        (src.data / lab.FILE).write_bytes(lab.NEW)
        src.api(f"db/scan?folder={lab.FOLDER}", "POST")
        expected_read = 3 if gate == "scan" else (len(lab.OLD)+(64<<10)-1)//(64<<10)+1
        wait_marker = f"QUAL_GATE_WAIT phase={gate} read={expected_read}"
        cancel_marker = f"QUAL_GATE_CANCELED phase={gate} read={expected_read} error=context canceled"
        lab.wait("active Finder gate", lambda: wait_marker in receiver.since(mark))
        before = receiver.since(mark)
        lab.check("QUAL_GATE_CANCELED" not in before and "QUAL_GATE_TIMEOUT" not in before,
                  "gate was not active before config commit")
        lab.check(not any("Synced file" in line and lab.FILE in line for line in before.splitlines()),
                  "premature successful finish")
        lab.check(lab.sha((receiver.data/lab.FILE).read_bytes()) == lab.sha(lab.OLD), "old file changed before OFF")
        report["beforeOFF"] = receiver.snapshot(lab.OLD, expected=True)
        lab.check(receiver.api(f"config/folders/{lab.FOLDER}")["weakHashMinSizeMiB"] == 1,
                  "receiver was not ON")
        started = time.monotonic()
        put_threshold(receiver, 0)
        lab.wait("folder context canceled", lambda: cancel_marker in receiver.since(mark))
        lab.wait("folder restarted", lambda: "Restarted folder" in receiver.since(mark))
        lab.wait("released search slot", lambda: "QUAL_SLOT_RELEASED count=0" in receiver.since(mark))
        report["offSeconds"] = round(time.monotonic()-started, 3)
        for n in nodes:
            lab.wait("OFF convergence", lambda n=n: n.ready(lab.NEW))
        lab.all_connected(nodes)
        for n in nodes:
            n.errors()
        log = receiver.since(mark)
        lab.check("QUAL_GATE_TIMEOUT" not in log, "gate timed out")
        lab.check(log.count(wait_marker) == log.count(cancel_marker) == log.count("QUAL_SLOT_RELEASED count=0") == 1,
                  "unexpected gate counts")
        lab.check(log.index(wait_marker) < log.index(cancel_marker) < log.index("QUAL_SLOT_RELEASED count=0") < log.index("Restarted folder"),
                  "unexpected cancellation/restart order")
        requests = len(re.findall(r'Writing request for "' + re.escape(lab.FILE) + r'" in ' + lab.FOLDER, log))
        finish = [line for line in log.splitlines() if "Synced file" in line and lab.FILE in line]
        lab.check(len(finish) == 1, f"unexpected success count {finish}")
        counters = re.search(r'blocks\.local=(\d+).*?blocks\.download=(\d+)', finish[0])
        lab.check(counters and tuple(map(int, counters.groups())) == (0,16) and requests == 16,
                  f"OFF did not perform full normal pull: {requests} {finish}")
        lab.check(not any(int(v) for v in re.findall(r'Rolling Adler-32 diagnostic \(.*?\bshifted=(\d+)', log)),
                  "unexpected shifted reuse after cancellation")
        lab.check(receiver.proc.pid == pid and receiver.proc.poll() is None, "process restarted")
        report["off"] = {"requests":requests,"finish":finish[0],"snapshot":receiver.snapshot(lab.NEW),
                         "pid":pid,"gate":gate,"read":expected_read,"sha256":lab.sha(lab.NEW)}
        # Re-enable the same folder in the same process. The one-shot gate
        # stays consumed, so a successful new shifted search proves reuse of the slot.
        put_threshold(receiver, 1)
        lab.all_connected(nodes)
        third = lab.phase(nodes, THIRD, "reenabled", report)
        n = third["nodes"][1]
        lab.check(n["shiftedBlocks"] == 15 and n["requests"] == 2, "reenabled Finder did not reuse expected blocks")
        lab.check(n["local"]["nonzero"] == 17, "new weak list incomplete")
        lab.check(receiver.proc.pid == pid and receiver.proc.poll() is None, "process restarted on re-enable")
        receiver.stop()
        report["final"] = receiver.snapshot(THIRD, expected=True, integrity=True)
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
    for arg in ("source", "gated", "work", "reports"):
        p.add_argument("--"+arg, type=Path, required=True)
    args = p.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    failed = False
    for gate in ("scan", "candidate"):
        root = args.work / gate
        root.mkdir()
        report = {"gate":gate,"result":"FAIL","phases":[]}
        try:
            execute(root, args, gate, report)
        except Exception:
            failed = True
            report["result"] = "FAIL"
            report["error"] = traceback.format_exc()
            print(report["error"], flush=True)
        finally:
            (args.reports/(gate+".json")).write_text(json.dumps(report, indent=2))
            for log in root.glob("*.log"):
                (args.reports/(gate+"-"+log.name)).write_bytes(log.read_bytes())
        print(f"active-off-{gate}: {report['result']}", flush=True)
    lab.check(not failed, "active OFF qualification failed")
    print("FINAL: active OFF 2/2 PASS", flush=True)

if __name__ == "__main__":
    main()
