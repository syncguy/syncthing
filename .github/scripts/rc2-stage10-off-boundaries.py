#!/usr/bin/env python3
"""CI-only exact source instrumentation and actual folder configuration OFF."""
import argparse
import random
import xml.etree.ElementTree as ET
import importlib.util
import json
from pathlib import Path
import traceback
import time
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
    s.mut.RLock()
    owners := s.netOwners
    s.mut.RUnlock()
    fmt.Fprintf(os.Stderr, "STAGE10_%s_GRANT owners=%d\n", s.folder, owners)
    if s.folder != "A" || phase == "return" || phase == "slowprep" { return }
    fmt.Fprintln(os.Stderr, "STAGE10_A_GRANTED")
    deadline := time.NewTimer(55*time.Second)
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

func stage10HoldQueue(ctx context.Context, f *sendReceiveFolder) {
    phase := stage10GatePhase()
    if f.ID != "B" && f.ID != "C" { return }
    if phase == "competitor" || phase == "slowprep" || phase == "slowinspect" {
        fmt.Fprintf(os.Stderr, "STAGE10_%s_QUEUED\n", f.ID)
    }
    if f.ID == "B" && phase == "waiting" {
        stage10WaitCancel(ctx, phase)
    }
}

func stage10HoldInspect(ctx context.Context, f *sendReceiveFolder, name string) {
    if stage10GatePhase() != "slowinspect" || f.ID != "A" { return }
    if _, err := f.mtimefs.Lstat(name); err != nil { return }
    fmt.Fprintln(os.Stderr, "STAGE10_A_INSPECTING")
    tick := time.NewTicker(5*time.Millisecond)
    defer tick.Stop()
    timer := time.NewTimer(55*time.Second)
    defer timer.Stop()
    for {
        select {
        case <-ctx.Done(): return
        case <-timer.C:
            fmt.Fprintln(os.Stderr, "STAGE10_GATE_TIMEOUT inspect")
            return
        case <-tick.C:
            if _, err := os.Stat(os.Getenv("ST_RC2_RELEASE_A")); err == nil { return }
        }
    }
}

func stage10HoldPreparation(ctx context.Context, s *sharedPullerState) {
    if stage10GatePhase() != "preparation" || s.folder != "B" || !s.hasCurFile ||
        !stage10Selected.CompareAndSwap(nil, s) { return }
    stage10WaitCancel(ctx, "preparation")
}

// Test-only block after acquisition of the actual disk mutation permit,
// before OpenFile/truncate. No production delay or debug setting changes.
func stage10HoldOpen(s *sharedPullerState) {
    if stage10GatePhase() != "slowprep" || s.folder != "A" || !s.hasCurFile { return }
    fmt.Fprintln(os.Stderr, "STAGE10_A_PREPARING")
    deadline := time.NewTimer(55*time.Second)
    defer deadline.Stop()
    tick := time.NewTicker(5*time.Millisecond)
    defer tick.Stop()
    for {
        select {
        case <-s.workContext(context.Background()).Done(): return
        case <-deadline.C:
            fmt.Fprintln(os.Stderr, "STAGE10_GATE_TIMEOUT open")
            return
        case <-tick.C:
            if _, err := os.Stat(os.Getenv("ST_RC2_RELEASE_A")); err == nil { return }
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

RESPONSE_GATE = r'''package protocol

import (
    "fmt"
    "os"
    "time"
)

// Instrumentation only: hold a real response after the source has read
// and verified the request. Pings and other peer requests continue.
func stage10PingDuringHold() {
    gate := os.Getenv("ST_RC2_TCP_GATE")
    if gate == "" { return }
    if _, err := os.Stat(gate); err == nil {
        fmt.Fprintln(os.Stderr, "STAGE10_TCP_PING")
    }
}

func (c *rawConnection) stage10HoldResponse(req *Request) {
    gate := os.Getenv("ST_RC2_TCP_GATE")
    if gate == "" || req.Name != os.Getenv("ST_RC2_TCP_NAME") { return }
    if _, err := os.Stat(gate); err != nil { return }
    fmt.Fprintf(os.Stderr, "STAGE10_TCP_HOLD %s %s %d\n", req.Folder, req.Name, req.Offset)
    tick := time.NewTicker(25*time.Millisecond)
    defer tick.Stop()
    for {
        select {
        case <-c.closed: return
        case <-tick.C:
            if _, err := os.Stat(gate); err != nil { return }
        }
    }
}
'''

def instrument():
    changes = {
        "lib/model/rollingtarget.go": [
            ('\t\tsearchReason := "granted"', '\t\tstage10HoldGrant(ctx, s)\n\t\tsearchReason := "granted"'),
            ('\t\tdecision(searchReason, eligible)\n\t\treturnStart := time.Now()', '\t\tdecision(searchReason, eligible)\n\t\tstage10MarkReturn(s, len(remaining))\n\t\treturnStart := time.Now()'),
            ('\tprepStart := time.Now()', '\tstage10HoldPreparation(ctx, s)\n\tprepStart := time.Now()'),
        ],
        "lib/protocol/protocol.go": [
            ('time.NewTicker(PingSendInterval / 2)', 'time.NewTicker(3 * time.Second)'),
            ('if d < PingSendInterval/2 {', 'if d < 3*time.Second {'),
            ('\t\t\tc.ping()\n', '\t\t\tc.ping()\n\t\t\tstage10PingDuringHold()\n'),
            ('\tresp := &Response{\n\t\tID:   req.ID,\n\t\tData: res.Data(),', '\tc.stage10HoldResponse(req)\n\tresp := &Response{\n\t\tID:   req.ID,\n\t\tData: res.Data(),'),
        ],
        "lib/model/rollingpipeline.go": [
            ('const rollingRequestTimeout = 15 * time.Minute', 'const rollingRequestTimeout = 45 * time.Second'),
            ('\t\tif ok || !queued {\n\t\t\treturn entry, lease, ok\n\t\t}', '\t\tif ok || !queued {\n\t\t\treturn entry, lease, ok\n\t\t}\n\t\tstage10HoldQueue(ctx, f)'),
        ],
        "lib/model/folder_sendrecv.go": [
            ('\thashTemp := func() ([]protocol.BlockInfo, fs.FileInfo, error) {', '\tstage10HoldInspect(ctx, f, tempName)\n\thashTemp := func() ([]protocol.BlockInfo, fs.FileInfo, error) {'),
            ('\tselect {\n\tcase out <- ticket:\n\t\treturn true', '\tstage10HoldReturn(ctx, s)\n\tselect {\n\tcase out <- ticket:\n\t\treturn true'),
        ],
        "lib/model/sharedpullerstate.go": [
            ('\tvar writer *lockedWriterAt\n\terr = inWritableDir', '\tstage10HoldOpen(s)\n\tvar writer *lockedWriterAt\n\terr = inWritableDir'),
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
    Path("lib/protocol/rc2_stage10_tcp_gate.go").write_text(RESPONSE_GATE)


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
            if phase in ("slowprep", "slowinspect"):
                (src.data / "A" / "short.txt").write_bytes(b"small while preparation held")
            if phase == "slowinspect":
                (dst.data / "A" / (".syncthing." + lab.FILE + ".tmp")).write_bytes(targets["A"][:128*1024])
            write(src, "A", targets["A"])
            marker = {"slowprep": "STAGE10_A_PREPARING", "slowinspect": "STAGE10_A_INSPECTING"}.get(phase, "STAGE10_A_GRANTED")
            lab.wait("A holds pipeline", lambda: marker in dst.since(mark))
            if phase in ("slowprep", "slowinspect"):
                lab.wait("small file during slow preparation", lambda: file_ready(dst, "A", "short.txt", b"small while preparation held"))
        write(src, "B", targets["B"])
        if phase == "preparation":
            release.touch()
        if phase in ("competitor", "slowprep", "slowinspect"):
            lab.wait("B queued", lambda: "STAGE10_B_QUEUED" in dst.since(mark))
            write(src, "C", targets["C"])
            lab.wait("C queued", lambda: "STAGE10_C_QUEUED" in dst.since(mark))
            # Hold the actual gate beyond the historic 20-second drain limit.
            time.sleep(21)
            log = dst.since(mark)
            if phase in ("slowprep", "slowinspect"):
                lab.check("STAGE10_A_GRANT" not in log, "Finder granted before temp setup")
                lab.check(f'Writing request for "{lab.FILE}" in A' not in log, "network before temp setup")
            for f in ("B", "C"):
                lab.check(f"STAGE10_{f}_GRANT" not in log, f"{f} granted before A release")
                lab.check(f'Writing request for "{lab.FILE}" in {f}' not in log,
                          f"{f} issued a ticket while waiting")
            release.touch()
            for f in folders.FOLDERS:
                lab.wait(f"competitor convergence {f}", lambda: ready(dst, f, targets[f]))
            log = dst.since(mark)
            lab.check("STAGE10_GATE_TIMEOUT" not in log, "gate timed out")
            for f in folders.FOLDERS:
                lab.check(log.count(f"STAGE10_{f}_GRANT owners=0") == 1, f"{f} grant/ownership")
                req = f'Writing request for "{lab.FILE}" in {f}'
                expected = 0 if f == "A" and phase == "slowinspect" else 1
                lab.check(log.count(req) == expected, f"{f} incorrect network remainder")
                if expected:
                    lab.check(log.index(f"STAGE10_{f}_GRANT") < log.index(req), f"{f} early network")
                lab.check(not dst.api(f"folder/errors?folder={f}")["errors"], f"folder {f} errors")
            lab.check(dst.proc.pid == pid and dst.proc.poll() is None, "process restarted")
            report.update(result="PASS", pid=pid, grants=3, networkRequests=2 if phase == "slowinspect" else 3)
            return
        marker = f"STAGE10_BOUNDARY {phase}"
        lab.wait("B boundary", lambda: marker in dst.since(mark))
        lab.check("STAGE10_GATE_TIMEOUT" not in dst.since(mark), "gate timed out")
        lab.check((dst.data / "B" / lab.FILE).read_bytes() == folders.FIXTURES["B"], "premature install")
        off(dst)
        cancel = f"STAGE10_CANCEL {phase} context canceled"
        finish = "STAGE10_FINISH owners=0 debt=0 active=false offer=false error="
        lab.wait("B canceled and drained", lambda: cancel in dst.since(mark) and
                 (phase == "waiting" or finish in dst.since(mark)))
        release.touch(exist_ok=True)
        if phase != "return":
            lab.wait("A finishes", lambda: ready(dst, "A", targets["A"]))
        lab.wait("B converges OFF", lambda: ready(dst, "B", targets["B"]))
        write(src, "C", targets["C"])
        lab.wait("C next grant", lambda: "STAGE10_C_GRANT" in dst.since(mark))
        lab.wait("C finishes", lambda: ready(dst, "C", targets["C"]))
        log = dst.since(mark)
        lab.check("STAGE10_GATE_TIMEOUT" not in log, "gate timed out")
        lab.check(log.count(marker) == log.count(cancel) == 1, "missing or duplicate cancellation markers")
        if phase == "waiting":
            lab.check(log.count(finish) == 0, "queued B unexpectedly owned a pull state")
            lab.check(log.index(marker) < log.index(cancel) < log.index("STAGE10_C_GRANT"), "incorrect queue transition order")
        else:
            lab.check(log.count(finish) == 1, "missing or duplicate ownership marker")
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



def configure_star(node, nodes, index, single):
    folders.configure(node, nodes, 1, 3)
    tree = ET.parse(node.config)
    root = tree.getroot()
    peers = nodes[1:] if index == 0 else [nodes[0]]
    node.peers = peers
    for device in root.findall("device"):
        root.remove(device)
    for peer in [node] + peers:
        el = ET.SubElement(root, "device", id=peer.id, name=peer.name,
                           compression="never", introducer="false")
        lab.setxml(el, "address", f"tcp://127.0.0.1:{peer.bep}")
        lab.setxml(el, "numConnections", 1)
    member = "A" if single else folders.FOLDERS[index - 1] if index else None
    for folder in list(root.findall("folder")):
        f = folder.get("id")
        if (single and f != "A") or (index and f != member):
            root.remove(folder)
            continue
        folder.set("type", "receiveonly" if index == 0 else "sendonly")
        for old in folder.findall("device"):
            folder.remove(old)
        members = nodes if single and not index else [node] + peers if index else [node, nodes[folders.FOLDERS.index(f) + 1]]
        for n in members:
            ET.SubElement(folder, "device", id=n.id)
        lab.setxml(folder, "order", "alphabetic")
        if single:
            # Start the receiver's iteration after the three indices arrive.
            lab.setxml(folder, "pullerDelayS", 10)
    lab.setxml(root.find("options"), "rollingMaxActiveImages", 0)
    tree.write(node.config, encoding="utf-8", xml_declaration=True)


def file_ready(node, folder, name, data):
    p = node.data / folder / name
    if not p.is_file() or p.read_bytes() != data:
        return False
    fi = node.api(f"db/file?folder={folder}&file={name}")
    local, glob = fi.get("local") or {}, fi.get("global") or {}
    return bool(local.get("version") and local.get("version") == glob.get("version") and
                local.get("blocksHash") == glob.get("blocksHash"))


def execute_tcp(root, args, single, report):
    nodes = []
    gate_paths = [root / "hold-a", root / "hold-b"]
    names = ["image-a.bin", "image-b.bin", "image-c.bin"]
    fs = ["A"] * 3 if single else list(folders.FOLDERS)
    payloads = [random.Random(721 + i).randbytes(lab.MIB - 17) for i in range(3)]
    targets = [folders.PREFIX + data for data in payloads]
    try:
        nodes = [lab.Node(root, i, "mod", args.gated.resolve()) for i in range(4)]
        dst = nodes[0]
        for i, node in enumerate(nodes):
            configure_star(node, nodes, i, single)
        for i, node in enumerate(nodes):
            if i in (1, 2):
                lab.ENV["ST_RC2_TCP_GATE"] = str(gate_paths[i-1].resolve())
                lab.ENV["ST_RC2_TCP_NAME"] = names[i-1]
            try:
                node.start()
            finally:
                lab.ENV.pop("ST_RC2_TCP_GATE", None)
                lab.ENV.pop("ST_RC2_TCP_NAME", None)
        lab.all_connected(nodes)
        for i in range(3):
            (nodes[i+1].data / fs[i] / names[i]).write_bytes(payloads[i])
            nodes[i+1].api(f"db/scan?folder={fs[i]}", "POST")
        for i in range(3):
            lab.wait(f"initial {names[i]}", lambda i=i: file_ready(dst, fs[i], names[i], payloads[i]))
        pid = dst.proc.pid
        mark = dst.mark()
        source_marks = [nodes[i+1].mark() for i in range(3)]
        for gate in gate_paths:
            gate.touch()
        opt = dst.api("config/options")
        opt["rollingMaxActiveImages"] = 2
        dst.api("config/options", "PUT", opt)
        lab.wait("limit 2", lambda: dst.api("config/options")["rollingMaxActiveImages"] == 2)
        if single:
            (nodes[3].data / fs[2] / names[2]).write_bytes(targets[2])
            (nodes[3].data / fs[2] / "short.txt").write_bytes(b"ordinary")
        for i in (0, 1):
            (nodes[i+1].data / fs[i] / names[i]).write_bytes(targets[i])
            nodes[i+1].api(f"db/scan?folder={fs[i]}", "POST")
        if single:
            nodes[3].api(f"db/scan?folder={fs[2]}", "POST")
        for i in (0, 1):
            lab.wait(f"response {names[i]} held", lambda i=i: f"STAGE10_TCP_HOLD {fs[i]} {names[i]}" in nodes[i+1].since(source_marks[i]))
        # A and B are actual outstanding TCP requests, not a Go-channel gate.
        # Dynamic limit 2 blocks C until the same live instance restores zero.
        if not single:
            (nodes[3].data / fs[2] / names[2]).write_bytes(targets[2])
            (nodes[3].data / fs[2] / "short.txt").write_bytes(b"ordinary")
            nodes[3].api(f"db/scan?folder={fs[2]}", "POST")
        lab.wait("short bypass", lambda: file_ready(dst, fs[2], "short.txt", b"ordinary"))
        lab.check((dst.data / fs[2] / names[2]).read_bytes() == payloads[2], "C bypassed configured 2-file limit")
        opt["rollingMaxActiveImages"] = 0
        dst.api("config/options", "PUT", opt)
        lab.wait("fast C before held replies", lambda: file_ready(dst, fs[2], names[2], targets[2]))
        for i in (0, 1):
            lab.check((dst.data / fs[i] / names[i]).read_bytes() == payloads[i], "held file installed")
            lab.check(gate_paths[i].exists(), "gate unexpectedly released")
        lab.check(dst.proc.pid == pid, "receiver restarted")
        lab.check(f'Writing request for "{names[2]}" in {fs[2]}' in dst.since(mark), "fast network source not exercised")
        time.sleep(21)
        # B remains connected but withholds its block. A is physically
        # disconnected in the multiple-folder case; in the single-folder case
        # it is released normally. Receiver times out B at the instrumented
        # deadline (production is 15 minutes, not 45 seconds).
        if not single:
            nodes[1].stop()
        gate_paths[0].unlink()
        if not single:
            nodes[1].start()
        lab.wait("A independent recovery", lambda: file_ready(dst, fs[0], names[0], targets[0]), timeout=125)
        lab.wait("live peer request timeout", lambda: "rolling block request exceeded 45s" in dst.since(mark), timeout=95)
        lab.check(nodes[2].api("system/connections")["connections"][dst.id]["connected"], "B was not still connected")
        lab.check("STAGE10_TCP_PING" in nodes[2].since(source_marks[1]), "no ping while response held")
        gate_paths[1].unlink()
        lab.wait("B retry without rescan", lambda: file_ready(dst, fs[1], names[1], targets[1]), timeout=170)
        for f in set(fs):
            lab.wait(f"{f} final Need=0", lambda f=f: dst.api(f"db/status?folder={f}")["needTotalItems"] == 0 and dst.api(f"db/status?folder={f}")["needBytes"] == 0)
        lab.check(dst.proc.pid == pid, "receiver restarted")
        report.update(result="PASS", limits=[0,2,0], heldReplies=2, fastIndependent=True,
                      singleFolder=single, sha256=[lab.sha(data) for data in targets])
    finally:
        for gate in gate_paths:
            gate.unlink(missing_ok=True)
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
    for phase in ("waiting", "preparation", "return", "competitor", "slowprep", "slowinspect"):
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
    print(f"FINAL: ownership boundaries and ready competitor {passed}/6 PASS", flush=True)
    lab.check(passed == 6, "ownership boundary matrix incomplete")
    for single in (True, False):
        name = "tcp-single" if single else "tcp-multiple"
        root = args.work / name
        root.mkdir()
        report = {"result": "FAIL", "singleFolder": single}
        try:
            execute_tcp(root, args, single, report)
        finally:
            (args.reports / f"{name}.json").write_text(json.dumps(report, indent=2))
            for log in root.glob("*.log"):
                (args.reports / f"{name}-{log.name}").write_bytes(log.read_bytes())
        print(f"{name}: {report['result']}", flush=True)
    print("FINAL: independent held TCP sources 2/2 PASS", flush=True)


if __name__ == "__main__":
    main()
