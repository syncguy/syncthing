#!/usr/bin/env python3
"""CI-only exact source instrumentation and actual folder configuration OFF."""
import argparse
import importlib.util
import json
from pathlib import Path
import traceback
import urllib.request

spec = importlib.util.spec_from_file_location("folders", Path(__file__).with_name("rc2-stage10-folders.py"))
folders = importlib.util.module_from_spec(spec)
spec.loader.exec_module(folders)
lab = folders.lab

GATE = r'''package model

import (
    "context"
    "fmt"
    "os"
    "sync/atomic"
    "time"
)

var stage10Selected atomic.Pointer[sharedPullerState]
var stage10ReturnReady atomic.Pointer[sharedPullerState]

func stage10GatePhase() string { return os.Getenv("ST_RC2_OFF_PHASE") }

func stage10HoldGrant(ctx context.Context, s *sharedPullerState) {
    phase := stage10GatePhase()
    if phase == "" { return }
    if s.folder == "C" {
        fmt.Fprintln(os.Stderr, "STAGE10_C_GRANT")
    }
    if s.folder != "A" || phase == "return" { return }
    fmt.Fprintln(os.Stderr, "STAGE10_A_GRANTED")
    deadline := time.NewTimer(25*time.Second)
    defer deadline.Stop()
    tick := time.NewTicker(5*time.Millisecond)
    defer tick.Stop()
    for {
        select {
        case <-ctx.Done(): return
        case <-deadline.C:
            fmt.Fprintln(os.Stderr, "STAGE10_GATE_TIMEOUT A")
            return
        case <-tick.C:
            if _, err := os.Stat(os.Getenv("ST_RC2_RELEASE_A")); err == nil { return }
        }
    }
}

func stage10WaitCancel(ctx context.Context, phase string) {
    fmt.Fprintf(os.Stderr, "STAGE10_BOUNDARY %s\n", phase)
    timer := time.NewTimer(15*time.Second)
    defer timer.Stop()
    select {
    case <-ctx.Done():
        fmt.Fprintf(os.Stderr, "STAGE10_CANCEL %s %v\n", phase, ctx.Err())
    case <-timer.C:
        fmt.Fprintf(os.Stderr, "STAGE10_GATE_TIMEOUT %s\n", phase)
    }
}

func stage10HoldPrefix(ctx context.Context, c *rollingCoordinator, p *rollingProducer, s *sharedPullerState) {
    phase := stage10GatePhase()
    if s.folder != "B" || (phase != "waiting" && phase != "frozen" && phase != "competitor") { return }
    c.mu.Lock()
    activeA := c.active != nil && c.active.p.policy.folder == "A"
    s.mut.RLock()
    valid := s.netOwners > 0 && s.rollingOffer == p
    s.mut.RUnlock()
    c.mu.Unlock()
    if !activeA || !valid || !stage10Selected.CompareAndSwap(nil, s) { return }
    if phase == "waiting" {
        stage10WaitCancel(ctx, phase)
        return
    }
    fmt.Fprintln(os.Stderr, "STAGE10_B_PREFIX_HELD")
    deadline := time.NewTimer(15*time.Second)
    defer deadline.Stop()
    tick := time.NewTicker(5*time.Millisecond)
    defer tick.Stop()
    for {
        select {
        case <-ctx.Done(): return
        case <-deadline.C:
            fmt.Fprintln(os.Stderr, "STAGE10_GATE_TIMEOUT freeze")
            return
        case <-tick.C:
            c.mu.Lock()
            frozen := c.draining != nil && c.draining.p == p && p.mode == rollingFrozen && c.active == nil
            c.mu.Unlock()
            if frozen {
                if phase == "competitor" {
                    fmt.Fprintln(os.Stderr, "STAGE10_B_FROZEN_READY_C")
                    stage10WaitCompetitor(ctx, c, p)
                } else {
                    stage10WaitCancel(ctx, phase)
                }
                return
            }
        }
    }
}

func stage10WaitCompetitor(ctx context.Context, c *rollingCoordinator, p *rollingProducer) {
    deadline := time.NewTimer(15*time.Second)
    defer deadline.Stop()
    tick := time.NewTicker(5*time.Millisecond)
    defer tick.Stop()
    for {
        select {
        case <-ctx.Done(): return
        case <-deadline.C:
            fmt.Fprintln(os.Stderr, "STAGE10_GATE_TIMEOUT competitor")
            return
        case <-tick.C:
            c.mu.Lock()
            direct := p.mode == rollingDirect && p.reason == "ready_competitor"
            c.mu.Unlock()
            if direct {
                fmt.Fprintln(os.Stderr, "STAGE10_B_DIRECT_READY_C")
                return
            }
        }
    }
}

func stage10MarkReturn(s *sharedPullerState, count int) {
    if stage10GatePhase() == "return" && s.folder == "B" && count > 0 {
        stage10ReturnReady.CompareAndSwap(nil, s)
    }
}

func stage10HoldReturn(ctx context.Context, s *sharedPullerState) {
    if stage10ReturnReady.Load() != s || !stage10Selected.CompareAndSwap(nil, s) { return }
    s.mut.RLock()
    valid := !s.rollingActive && s.netOwners > 0 && s.rollingOffer == nil
    s.mut.RUnlock()
    if valid { stage10WaitCancel(ctx, "return") }
}

func stage10FinishLocked(s *sharedPullerState) {
    if stage10Selected.Load() == s {
        fmt.Fprintf(os.Stderr, "STAGE10_FINISH owners=%d debt=%d active=%t offer=%t error=%v\n",
            s.netOwners, s.netBytes, s.rollingActive, s.rollingOffer != nil, s.err)
    }
}
'''

def instrument():
    changes = {
        "lib/model/rollingtarget.go": [
            ('\t\tsearchReason := "granted"', '\t\tstage10HoldGrant(ctx, s)\n\t\tsearchReason := "granted"'),
            ('\t\tretireGrant()\n\t\treturnStart := time.Now()', '\t\tretireGrant()\n\t\tstage10MarkReturn(s, len(remaining))\n\t\treturnStart := time.Now()'),
            ('\t\t\tsendStart := time.Now()', '\t\t\tstage10HoldPrefix(ctx, c, p, s)\n\t\t\tsendStart := time.Now()'),
        ],
        "lib/model/folder_sendrecv.go": [
            ('\tselect {\n\tcase out <- ticket:\n\t\treturn true', '\tstage10HoldReturn(ctx, s)\n\tselect {\n\tcase out <- ticket:\n\t\treturn true'),
        ],
        "lib/model/sharedpullerstate.go": [
            ('\ts.finishQueued = true\n\treturn true', '\ts.finishQueued = true\n\tstage10FinishLocked(s)\n\treturn true'),
        ],
    }
    for path, pairs in changes.items():
        p = Path(path)
        s = p.read_text()
        for old, new in pairs:
            assert s.count(old) == 1, (path, old)
            s = s.replace(old, new)
        p.write_text(s)
    Path("lib/model/rc2_stage10_off_gate.go").write_text(GATE)


def ready(node, folder, data):
    p = node.data / folder / lab.FILE
    if not p.is_file() or p.read_bytes() != data:
        return False
    index = node.api(f"db/file?folder={folder}&file={lab.FILE}")
    state = node.api(f"db/status?folder={folder}")
    return (index["local"]["version"] == index["global"]["version"] and
            index["local"]["blocksHash"] == index["global"]["blocksHash"] and
            state["state"] == "idle" and state["needTotalItems"] == 0 and state["needBytes"] == 0)


def write(src, folder, data):
    (src.data / folder / lab.FILE).write_bytes(data)
    src.api(f"db/scan?folder={folder}", "POST")


def off(node):
    cfg = node.api("config/folders/B")
    lab.check(cfg["weakHashMinSizeMiB"] == 1, "B was not ON")
    cfg["weakHashMinSizeMiB"] = 0
    req = urllib.request.Request(f"http://127.0.0.1:{node.port}/rest/config/folders/B",
                                 data=json.dumps(cfg).encode(), method="PUT",
                                 headers={"X-API-Key": node.key, "Content-Type": "application/json"})
    with lab.API.open(req, timeout=30) as response:
        response.read()
    lab.wait("B OFF", lambda: node.api("config/folders/B")["weakHashMinSizeMiB"] == 0)


def execute(root, args, phase, report):
    nodes = []
    release = root / "release-A"
    try:
        nodes = [lab.Node(root, i, "mod", binary.resolve()) for i, binary in enumerate((args.source, args.gated))]
        for node in nodes:
            folders.configure(node, nodes, 1, 3)
        src, dst = nodes
        src.start()
        lab.ENV["ST_RC2_OFF_PHASE"] = phase
        lab.ENV["ST_RC2_RELEASE_A"] = str(release.resolve())
        try:
            dst.start()
        finally:
            lab.ENV.pop("ST_RC2_OFF_PHASE", None)
            lab.ENV.pop("ST_RC2_RELEASE_A", None)
        lab.all_connected(nodes)
        for f in folders.FOLDERS:
            write(src, f, folders.FIXTURES[f])
            for node in nodes:
                lab.wait(f"basis {f}", lambda: ready(node, f, folders.FIXTURES[f]))
        mark = dst.mark()
        pid = dst.proc.pid
        targets = {f: folders.PREFIX + folders.FIXTURES[f] for f in folders.FOLDERS}
        if phase != "return":
            write(src, "A", targets["A"])
            lab.wait("A owns Finder", lambda: "STAGE10_A_GRANTED" in dst.since(mark))
        write(src, "B", targets["B"])
        if phase in ("frozen", "competitor"):
            lab.wait("B reserved prefix", lambda: "STAGE10_B_PREFIX_HELD" in dst.since(mark))
            release.touch()
        if phase == "competitor":
            lab.wait("B frozen", lambda: "STAGE10_B_FROZEN_READY_C" in dst.since(mark))
            write(src, "C", targets["C"])
            lab.wait("ready C displaces B", lambda: "STAGE10_C_GRANT" in dst.since(mark) and
                     "STAGE10_B_DIRECT_READY_C" in dst.since(mark))
            for f in folders.FOLDERS:
                lab.wait(f"competitor convergence {f}", lambda: ready(dst, f, targets[f]))
            log = dst.since(mark)
            lab.check("STAGE10_GATE_TIMEOUT" not in log, "gate timed out")
            lab.check(log.count("STAGE10_B_FROZEN_READY_C") == log.count("STAGE10_C_GRANT") ==
                      log.count("STAGE10_B_DIRECT_READY_C") == 1, "unexpected competitor transitions")
            lab.check(log.index("STAGE10_B_FROZEN_READY_C") < log.index("STAGE10_C_GRANT"), "C did not start after B freeze")
            lab.check("STAGE10_FINISH owners=0 debt=0 active=false offer=false error=<nil>" in log, "B did not finish without debt")
            lab.check(dst.proc.pid == pid and dst.proc.poll() is None, "process restarted")
            for f in folders.FOLDERS:
                lab.check(not dst.api(f"folder/errors?folder={f}")["errors"], f"folder {f} errors")
            report.update(result="PASS", pid=pid, nextGrant="C", displaced="B")
            return
        marker = f"STAGE10_BOUNDARY {phase}"
        lab.wait("B boundary", lambda: marker in dst.since(mark))
        lab.check("STAGE10_GATE_TIMEOUT" not in dst.since(mark), "gate timed out")
        lab.check((dst.data / "B" / lab.FILE).read_bytes() == folders.FIXTURES["B"], "premature install")
        off(dst)
        cancel = f"STAGE10_CANCEL {phase} context canceled"
        finish = "STAGE10_FINISH owners=0 debt=0 active=false offer=false error="
        lab.wait("B canceled and drained", lambda: cancel in dst.since(mark) and finish in dst.since(mark))
        release.touch(exist_ok=True)
        if phase != "return":
            lab.wait("A finishes", lambda: ready(dst, "A", targets["A"]))
        lab.wait("B converges OFF", lambda: ready(dst, "B", targets["B"]))
        write(src, "C", targets["C"])
        lab.wait("C next grant", lambda: "STAGE10_C_GRANT" in dst.since(mark))
        lab.wait("C finishes", lambda: ready(dst, "C", targets["C"]))
        log = dst.since(mark)
        lab.check("STAGE10_GATE_TIMEOUT" not in log, "gate timed out")
        lab.check(log.count(marker) == log.count(cancel) == log.count(finish) == 1, "missing or duplicate ownership markers")
        lab.check(log.index(marker) < log.index(cancel) < log.index(finish) < log.index("STAGE10_C_GRANT"), "incorrect transition order")
        lab.check(dst.proc.pid == pid and dst.proc.poll() is None, "process restarted")
        for f in folders.FOLDERS:
            lab.check(not dst.api(f"folder/errors?folder={f}")["errors"], f"folder {f} errors")
        report.update(result="PASS", pid=pid, boundary=marker, cancellation=cancel,
                      finish=finish, nextGrant="C", sha256=lab.sha(targets["B"]))
    finally:
        release.touch(exist_ok=True)
        for node in reversed(nodes):
            node.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--instrument", action="store_true")
    for arg in ("source", "gated", "work", "reports"):
        p.add_argument("--" + arg, type=Path)
    args = p.parse_args()
    if args.instrument:
        instrument()
        return
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    passed = 0
    for phase in ("waiting", "frozen", "return", "competitor"):
        root = args.work / phase
        root.mkdir()
        report = {"phase": phase, "result": "FAIL"}
        try:
            execute(root, args, phase, report)
            passed += 1
        except Exception:
            report["error"] = traceback.format_exc()
            print(report["error"], flush=True)
        finally:
            (args.reports / f"{phase}.json").write_text(json.dumps(report, indent=2))
            for log in root.glob("*.log"):
                (args.reports / f"{phase}-{log.name}").write_bytes(log.read_bytes())
        print(f"OFF-{phase}: {report['result']}", flush=True)
    print(f"FINAL: ownership boundaries and ready competitor {passed}/4 PASS", flush=True)
    lab.check(passed == 4, "ownership boundary matrix incomplete")


if __name__ == "__main__":
    main()
