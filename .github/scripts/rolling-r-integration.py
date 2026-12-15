#!/usr/bin/env python3
"""Black-box Rolling Adler-32 qualification. Only generated data and loopback."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import sqlite3
import subprocess
import time
import traceback
import urllib.request
import xml.etree.ElementTree as ET
import zlib

FOLDER = "rolling-lab"
FILE = "payload.bin"
MIB = 1024 * 1024
OLD = random.Random(20261211).randbytes(2 * MIB - 17)
NEW = b"rolling-shift-017" + OLD
assert len(NEW) == 2 * MIB
ENV = dict(os.environ, GOMAXPROCS="2", GOMEMLIMIT="256MiB",
           STNOUPGRADE="1", STNORESTART="1", STNOBROWSER="1")
API = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def check(condition, message):
    if not condition:
        raise AssertionError(message)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def wait(label, fn, timeout=75):
    until = time.monotonic() + timeout
    last = None
    while time.monotonic() < until:
        try:
            value = fn()
            if value:
                return value
        except (OSError, ValueError, sqlite3.OperationalError) as exc:
            last = repr(exc)
        time.sleep(0.15)
    raise AssertionError(f"Timeout: {label}; last={last}")

def setxml(element, key, value):
    node = element.find(key)
    if node is None:
        node = ET.SubElement(element, key)
    node.text = str(value)

def fields(raw):
    # Independent minimal protobuf decoder, restricted to BlockList/BlockInfo.
    i = 0
    def varint():
        nonlocal i
        n = 0
        for s in range(0, 70, 7):
            check(i < len(raw), "truncated protobuf varint")
            b = raw[i]
            i += 1
            n |= (b & 127) << s
            if b < 128:
                return n
        raise AssertionError("oversized protobuf varint")
    while i < len(raw):
        tag = varint()
        number, wire = tag >> 3, tag & 7
        check(number > 0, "invalid protobuf field")
        if wire == 0:
            value = varint()
        elif wire in (1, 2, 5):
            n = varint() if wire == 2 else (8 if wire == 1 else 4)
            check(i + n <= len(raw), "truncated protobuf field")
            value = raw[i:i+n]
            i += n
        else:
            raise AssertionError(f"unsupported protobuf wire type {wire}")
        yield number, value

ROLLING_METRIC_PREFIX = "syncthing_model_rolling_"
ROLLING_FAMILIES = ("decisions_total", "search_stops_total",
                    "search_bytes_total", "log_dropped_total")


def parse_rolling_metrics(raw):
    counters = {}
    start = None
    for line in raw.splitlines():
        if not line or line.startswith("#"):
            continue
        if line.startswith("process_start_time_seconds "):
            start = float(line.split()[1])
            continue
        if not line.startswith(ROLLING_METRIC_PREFIX):
            continue
        match = re.fullmatch(r'(\w+)(\{[^}]*\})?\s+(\S+)(?:\s+\S+)?', line)
        if not match:
            raise ValueError("malformed rolling counter")
        name, labels, value = match.groups()
        family = name.removeprefix(ROLLING_METRIC_PREFIX)
        if family not in ROLLING_FAMILIES:
            continue
        value = float(value)
        if not math.isfinite(value) or value < 0:
            raise ValueError("invalid rolling counter")
        key = family + (labels or "")
        if key in counters:
            raise ValueError("duplicate rolling counter")
        counters[key] = value
    required = {"decisions_total{reason=\"disabled_or_ineligible\"}",
                "search_stops_total{reason=\"not_started\"}",
                "search_bytes_total{phase=\"scan\"}",
                "search_bytes_total{phase=\"read\"}",
                "search_bytes_total{phase=\"verified\"}", "log_dropped_total"}
    if start is None or not math.isfinite(start) or start <= 0 or not required <= counters.keys():
        raise ValueError("required rolling/process metrics unavailable")
    return start, counters


def rolling_delta(before, after):
    if before is None or after is None:
        return {"status": "UNKNOWN", "reason": "required metrics unavailable"}
    if before["identity"] != after["identity"]:
        return {"status": "UNKNOWN", "reason": "process changed"}
    a, b = before["counters"], after["counters"]
    if not a.keys() <= b.keys():
        return {"status": "UNKNOWN", "reason": "counter disappeared"}
    delta = {name: value - a.get(name, 0) for name, value in b.items()}
    if any(value < 0 for value in delta.values()):
        return {"status": "UNKNOWN", "reason": "counter reset"}
    return {"status": "MEASURED", "delta": delta}


def off_evidence(measured, logged_reads=0, logged_matches=0):
    if measured["status"] != "MEASURED":
        return measured
    delta = measured["delta"]
    disabled = 'decisions_total{reason="disabled_or_ineligible"}'
    if any(value > 0 for name, value in delta.items()
           if name != disabled and name != "log_dropped_total"):
        return {"status": "FAIL", "reason": "Finder work/decision while OFF", "delta": delta}
    if delta.get("log_dropped_total", 0) or logged_reads or logged_matches:
        return {"status": "UNKNOWN", "reason": "inconsistent or lost diagnostic evidence", "delta": delta}
    if delta.get(disabled, 0) <= 0:
        return {"status": "UNKNOWN", "reason": "no disabled decision for the transfer", "delta": delta}
    return {"status": "PASS", "delta": delta}


def check_off_controls():
    # A zero-match log is not proof of zero reading. Exercise missing,
    # reset, delayed and dropped evidence independently of the real pair.
    raw = '\n'.join([
        'process_start_time_seconds 123',
        ROLLING_METRIC_PREFIX + 'decisions_total{reason="disabled_or_ineligible"} 0',
        ROLLING_METRIC_PREFIX + 'search_stops_total{reason="not_started"} 0',
        ROLLING_METRIC_PREFIX + 'search_bytes_total{phase="scan"} 0',
        ROLLING_METRIC_PREFIX + 'search_bytes_total{phase="read"} 0',
        ROLLING_METRIC_PREFIX + 'search_bytes_total{phase="verified"} 0',
        ROLLING_METRIC_PREFIX + 'log_dropped_total 0'])
    start, counters = parse_rolling_metrics(raw)
    before = {"identity": (1, start), "counters": counters}
    after = {"identity": (1, start), "counters": dict(counters)}
    after["counters"]['decisions_total{reason="disabled_or_ineligible"}'] = 1
    measured = rolling_delta(before, after)
    check(off_evidence(measured)["status"] == "PASS", "true OFF control")
    check(off_evidence(measured, logged_reads=1)["status"] == "UNKNOWN", "delayed log control")
    check(off_evidence(rolling_delta(before, None))["status"] == "UNKNOWN", "missing scrape control")
    after["counters"]['search_bytes_total{phase="read"}'] = 1
    check(off_evidence(rolling_delta(before, after))["status"] == "FAIL", "read without match control")
    after["counters"]['search_bytes_total{phase="read"}'] = 0
    after["counters"]["log_dropped_total"] = 1
    check(off_evidence(rolling_delta(before, after))["status"] == "UNKNOWN", "dropped log control")
    after["identity"] = (2, start + 1)
    check(rolling_delta(before, after)["status"] == "UNKNOWN", "process change control")
    print("AUDIT056 OFF controls: true OFF, read without match, delayed/dropped log, missing metrics, process change", flush=True)


class Node:
    def __init__(self, root, number, kind, binary):
        self.name = f"n{number}"
        self.kind = kind
        self.require_rolling_metrics = kind == "mod"
        self.binary = binary
        self.home = root / self.name / "home"
        self.data = root / self.name / "files"
        self.home.mkdir(parents=True)
        self.data.mkdir()
        self.log = root / f"{self.name}.log"
        self.port = 28380 + number
        self.bep = 29200 + number
        self.proc = None
        self.handle = None
        p = subprocess.run([str(binary), "generate", "--home", str(self.home),
                            "--no-port-probing"], env=ENV, capture_output=True,
                           text=True, timeout=30)
        self.log.write_text(p.stdout + p.stderr, encoding="utf-8")
        check(p.returncode == 0, f"{self.name}: generate failed")
        self.config = self.home / "config.xml"
        rootxml = ET.parse(self.config).getroot()
        devices = rootxml.findall("device")
        check(len(devices) == 1, f"{self.name}: unexpected generated devices")
        self.id = devices[0].get("id")
        self.key = rootxml.findtext("gui/apikey")
        check(self.id and self.key, "missing identity/API key")

    def configure(self, nodes, threshold):
        self.configured_threshold = threshold
        tree = ET.parse(self.config)
        root = tree.getroot()
        for el in root.findall("folder") + root.findall("device"):
            root.remove(el)
        peers = [n for n in nodes if abs(n.port - self.port) == 1 or n is self]
        self.peers = [n for n in peers if n is not self]
        folder = ET.SubElement(root, "folder", id=FOLDER, label=FOLDER,
                               path=str(self.data), type="sendreceive",
                               rescanIntervalS="0", fsWatcherEnabled="false")
        for n in peers:
            ET.SubElement(folder, "device", id=n.id)
            d = ET.SubElement(root, "device", id=n.id, name=n.name,
                              compression="never", introducer="false")
            setxml(d, "address", f"tcp://127.0.0.1:{n.bep}")
            setxml(d, "numConnections", 1)
        for key, value in {"copiers":1, "hashers":1, "pullerDelayS":3,
                           "disableSparseFiles":"true", "blockIndexing":"true",
                           "maxConcurrentWrites":1}.items():
            setxml(folder, key, value)
        if self.kind == "mod":
            setxml(folder, "weakHashMinSizeMiB", threshold)
        gui = root.find("gui")
        gui.set("enabled", "true")
        gui.set("tls", "false")
        setxml(gui, "address", f"127.0.0.1:{self.port}")
        opts = root.find("options")
        for el in opts.findall("listenAddress"):
            opts.remove(el)
        for key, value in {"listenAddress":f"tcp://127.0.0.1:{self.bep}",
                           "globalAnnounceEnabled":"false", "localAnnounceEnabled":"false",
                           "relaysEnabled":"false", "natEnabled":"false",
                           "startBrowser":"false", "urAccepted":-1,
                           "autoUpgradeIntervalH":0, "crashReportingEnabled":"false",
                           "reconnectionIntervalS":5, "maxFolderConcurrency":1,
                           "sendFullIndexOnUpgrade":"false"}.items():
            setxml(opts, key, value)
        tree.write(self.config, encoding="utf-8", xml_declaration=True)

    def api(self, path, method="GET", body=None):
        if self.proc is not None:
            check(self.proc.poll() is None, f"{self.name}: process exited {self.proc.returncode}")
        data = json.dumps(body).encode() if body is not None else (b"" if method != "GET" else None)
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}/rest/{path}",
                                     data=data, method=method,
                                     headers={"X-API-Key":self.key, "Content-Type":"application/json"})
        with API.open(req, timeout=3) as response:
            raw = response.read()
        return json.loads(raw) if raw else None

    def start(self):
        check(self.proc is None, f"{self.name}: already started")
        self.handle = self.log.open("ab")
        self.proc = subprocess.Popen([str(self.binary), "serve", "--home", str(self.home),
                                      "--no-browser", "--no-restart", "--no-upgrade",
                                      "--log-level", "DEBUG"],
                                     env=ENV, stdout=self.handle, stderr=subprocess.STDOUT,
                                     start_new_session=True)
        wait(f"{self.name} API", lambda: self.api("system/ping"))
        check(self.api("system/status")["myID"] == self.id, "identity changed")
        v = self.api("system/version")["version"]
        check(v == ("v2.2.0-rh" if self.kind == "mod" else "v2.2.0"), f"wrong binary {v}")

    def stop(self):
        if self.proc is None:
            return
        p = self.proc
        try:
            check(p.poll() is None, f"{self.name} stopped unexpectedly: {p.returncode}")
            self.api("system/shutdown", "POST")
            check(p.wait(timeout=20) == 0, f"{self.name}: shutdown exit {p.returncode}")
        finally:
            if p.poll() is None:
                import signal
                os.killpg(p.pid, signal.SIGKILL)
                p.wait(timeout=5)
            self.proc = None
            self.handle.close()

    def connected(self):
        conn = self.api("system/connections")["connections"]
        actual = {key for key, info in conn.items() if info["connected"]}
        return actual == {n.id for n in self.peers}

    def ready(self, data):
        path = self.data / FILE
        if not path.is_file() or path.stat().st_size != len(data) or sha(path.read_bytes()) != sha(data):
            return False
        f = self.api(f"db/file?folder={FOLDER}&file={FILE}")
        local, glob = f["local"], f["global"]
        state = self.api(f"db/status?folder={FOLDER}")
        return (local["size"] == glob["size"] == len(data) and
                local["blocksHash"] == glob["blocksHash"] and local["version"] == glob["version"] and
                not local["invalid"] and not local["deleted"] and
                state["state"] == "idle" and state["needTotalItems"] == 0 and
                state["needBytes"] == 0)

    def rows(self, data, integrity=False):
        # SQLite opens read-only. Join to the actual current FileInfo, not a stale orphan blocklist.
        result = []
        for db in self.home.rglob("*.db"):
            with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
                if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='blocklists'").fetchone():
                    continue
                if integrity:
                    check(conn.execute("PRAGMA quick_check").fetchall() == [("ok",)], f"{db}: quick_check")
                records = conn.execute("""
                    SELECT d.device_id,f.sequence,f.remote_sequence,b.blprotobuf
                    FROM files f JOIN devices d ON d.idx=f.device_idx
                    JOIN file_names n ON n.idx=f.name_idx
                    JOIN blocklists b ON b.blocklist_hash=f.blocklist_hash
                    WHERE n.name=? AND f.size=? AND f.deleted=0
                    ORDER BY d.device_id
                """, (FILE,len(data))).fetchall()
                for dev, seq, remote_seq, blob in records:
                    blocks = [dict(fields(x)) for tag,x in fields(blob) if tag == 1]
                    check(blocks, f"{self.name}: empty blocklist")
                    offset = 0
                    weak = []
                    sizes = []
                    for b in blocks:
                        size = b[2]
                        part = data[offset:offset+size]
                        check(size == len(part) and size > 0, "block geometry")
                        check(b.get(1,0) in (0,offset), "offset mismatch")
                        check(b[3].hex() == sha(part), "block SHA-256 mismatch")
                        sig = b.get(4,0)
                        check(sig == 0 or sig == zlib.adler32(part), "incorrect Adler-32")
                        weak.append(sig)
                        sizes.append(size)
                        offset += size
                    check(offset == len(data), "blocklist length")
                    result.append({"device":dev, "sequence":seq, "remoteSequence":remote_seq,
                                   "sizes":sizes, "weak":weak, "nonzero":sum(bool(x) for x in weak)})
        return result

    def snapshot(self, data, expected=None, integrity=False):
        rows = self.rows(data, integrity)
        local = [r for r in rows if r["remoteSequence"] is None]
        check(len(local) == 1, f"{self.name}: missing/ambiguous local row: {rows}")
        if expected is not None:
            check(local[0]["nonzero"] == (len(local[0]["sizes"]) if expected else 0),
                  f"{self.name}: local weak expected {expected}, got {local[0]}")
        return {"node":self.name, "local":local[0], "rows":rows}

    def rolling_metrics(self):
        if not self.require_rolling_metrics:
            return None
        try:
            if self.proc is None or self.proc.poll() is not None:
                return None
            pid = self.proc.pid
            request = urllib.request.Request(f"http://127.0.0.1:{self.port}/metrics",
                                             headers={"X-API-Key": self.key})
            with API.open(request, timeout=3) as response:
                start, counters = parse_rolling_metrics(response.read().decode("utf-8"))
            if self.proc is None or self.proc.pid != pid or self.proc.poll() is not None:
                return None
            return {"identity": (pid, start), "counters": counters}
        except (OSError, ValueError) as exc:
            print(f"{self.name}: rolling metrics unavailable: {exc}", flush=True)
            return None

    def mark(self):
        return self.log.stat().st_size

    def since(self, pos):
        with self.log.open("rb") as f:
            f.seek(pos)
            return f.read().decode("utf-8", errors="replace")

    def threshold(self, value):
        self.configured_threshold = value
        f = self.api(f"config/folders/{FOLDER}")
        f["weakHashMinSizeMiB"] = value
        self.api(f"config/folders/{FOLDER}", "PUT", f)
        wait(f"{self.name} threshold {value}", lambda:
             self.api(f"config/folders/{FOLDER}")["weakHashMinSizeMiB"] == value)

    def errors(self):
        check(not self.api(f"folder/errors?folder={FOLDER}")["errors"], f"{self.name}: folder errors")
        errors = self.api("system/error")["errors"]
        check(not errors, f"{self.name}: system errors: {errors}")

def phase(nodes, data, label, report):
    mark = [n.mark() for n in nodes]
    rolling_before = [n.rolling_metrics() for n in nodes]
    start = time.monotonic()
    src = nodes[0]
    path = src.data / FILE
    path.write_bytes(data)
    # Explicit scan: no background watcher or rescan interval.
    src.api(f"db/scan?folder={FOLDER}", "POST")
    # Observe the actual received index before local file completion. This separates
    # received weak metadata from later local enrichment even though blocklists are shared.
    pending = {}
    if label in ("generation1", "generation2"):
        def incoming():
            for i,n in enumerate(nodes[1:], 1):
                if i in pending:
                    continue
                rows = n.rows(data)
                remote = [r for r in rows if r["device"] == nodes[i-1].id and r["remoteSequence"] is not None]
                if remote and not any(r["remoteSequence"] is None for r in rows):
                    pending[i] = remote[0]
            return len(pending) == len(nodes)-1
        wait(f"{label} received index before finish", incoming)
    for n in nodes:
        wait(f"{label} {n.name} convergence", lambda n=n: n.ready(data))
    for n in nodes:
        n.errors()
        check(n.connected(), f"{n.name}: unexpected topology")
    entry = {"phase":label, "size":len(data), "sha256":sha(data),
             "seconds":round(time.monotonic()-start,3), "nodes":[]}
    for i,n in enumerate(nodes):
        s = n.snapshot(data)
        log = n.since(mark[i])
        if i:
            # The production protocol logs one 'Writing request' per real BEP request.
            req = len(re.findall(r'Writing request for "' + re.escape(FILE) + r'" in ' + FOLDER, log))
            synced = [line for line in log.splitlines() if "Synced file" in line and FILE in line]
            check(len(synced) == 1, f"{n.name}: expected one actual finish, got {synced}")
            match = re.search(r'blocks\.local=(\d+).*?blocks\.download=(\d+)', synced[0])
            check(match, f"{n.name}: missing finish counters: {synced[0]}")
            local, downloaded = map(int, match.groups())
            check(req == downloaded, f"{n.name}: requests {req} != downloaded {downloaded}")
            check(local + downloaded == len(s["local"]["sizes"]), f"{n.name}: block accounting")
            shifted = sum(int(v) for v in re.findall(r'Rolling Adler-32 diagnostic \(.*?\bshifted=(\d+)', log))
            finder_reads = sum(int(v) for v in re.findall(r'Rolling Adler-32 diagnostic \(.*?\bactualReadBytes=(\d+)', log))
            measured = rolling_delta(rolling_before[i], n.rolling_metrics())
            s["finderMetrics"] = measured
            if n.require_rolling_metrics and n.configured_threshold == 0:
                s["offEvidence"] = off_evidence(measured, finder_reads, shifted)
            elif not n.require_rolling_metrics:
                s["finderMetrics"] = {"status": "NOT TESTED", "reason": "historical or original binary; candidate counters not required"}
            # Prove that the two fixture generations share no aligned block SHA.
            blocksize = s["local"]["sizes"][0]
            if label == "generation2":
                old_aligned = {sha(OLD[j:j+blocksize]) for j in range(0,len(OLD),blocksize)}
                new_aligned = {sha(NEW[j:j+blocksize]) for j in range(0,len(NEW),blocksize)}
                check(not old_aligned & new_aligned, "fixture has native aligned reuse")
            # For this fixture every matched full block is necessarily shifted:
            # nonzero insertion, unique strong hashes, no equal aligned blocks.
            s.update({"incomingBeforeFinish":pending.get(i), "requests":req,"downloaded":downloaded,"localBlocks":local,
                      "finderMatched":shifted,"shiftedBlocks":shifted,"finderReadBytes":finder_reads,
                      "payloadBytes":downloaded * s["local"]["sizes"][0]
                          if len(set(s["local"]["sizes"])) == 1 else None,
                      "finishLog":synced[0],
                      "indexUpdatesFromPrevious":len(re.findall(
                          r'queueing IndexUpdate\(' + re.escape(nodes[i-1].id) +
                          r', ' + FOLDER + r', ', log))})
        entry["nodes"].append(s)
    report["phases"].append(entry)
    print(json.dumps(entry, ensure_ascii=False), flush=True)
    for s in entry["nodes"]:
        if "offEvidence" in s:
            check(s["offEvidence"]["status"] == "PASS", f"OFF evidence: {s['offEvidence']}")
    return entry

def all_connected(nodes):
    for n in nodes:
        wait(f"{n.name} peer topology", n.connected)

def case(root, topology, mode, binaries, report):
    nodes = []
    try:
        for i, kind in enumerate(topology):
            nodes.append(Node(root, i, kind, binaries[kind]))
        for i,n in enumerate(nodes):
            threshold = int(mode == "on" or (mode == "wire" and i == 0) or
                            (mode == "relay" and i == len(nodes)-1))
            n.configure(nodes, threshold)
        for n in nodes:
            n.start()
        all_connected(nodes)
        # Establish the first real index and initial file before the update.
        first = phase(nodes, OLD, "generation1", report)
        second = phase(nodes, NEW, "generation2", report)
        for i,n in enumerate(nodes):
            a, b = first["nodes"][i], second["nodes"][i]
            expected = n.kind == "mod"
            for s in (a,b):
                check(s["local"]["nonzero"] == (len(s["local"]["sizes"]) if expected else 0),
                      f"{n.name}: unexpected Adler count in {mode}")
            if i:
                for s in (a,b):
                    inbound = s["incomingBeforeFinish"]
                    expected_inbound = n.kind == "mod" and nodes[i-1].kind == "mod"
                    check(inbound["nonzero"] == (len(inbound["sizes"]) if expected_inbound else 0),
                          f"{n.name}: received weak before finish mismatch in {mode}")
                check(b["indexUpdatesFromPrevious"] > 0, f"{n.name}: missing actual IndexUpdate")
                should_shift = (mode == "on" or (mode == "relay" and i == len(nodes)-1)) and n.kind == "mod" and nodes[i-1].kind == "mod"
                check((b["shiftedBlocks"] > 0) == should_shift, f"{n.name}: shifted expectation")
                if should_shift:
                    check(b["shiftedBlocks"] == b["localBlocks"] == 15 and b["requests"] == 1,
                          f"{n.name}: exact 15/16 reuse expected: {b}")
                    check(b["finderReadBytes"] > 0, "missing Finder I/O evidence")
                else:
                    check(b["requests"] == len(b["local"]["sizes"]), "unexpected reuse on this fixture")
                    check(b["finderReadBytes"] == 0, "unexpected Finder I/O on OFF or unhinted input")
        # Verify persistence on disk with processes stopped, then reopen same homes.
        for n in reversed(nodes):
            n.stop()
        for i,n in enumerate(nodes):
            snapshot = n.snapshot(NEW, integrity=True)
            check(snapshot["local"]["weak"] == second["nodes"][i]["local"]["weak"], "weak lost at shutdown")
            n.start()
        all_connected(nodes)
        for i,n in enumerate(nodes):
            wait("restart convergence", lambda n=n: n.ready(NEW))
            snapshot = n.snapshot(NEW)
            check(snapshot["local"]["weak"] == second["nodes"][i]["local"]["weak"], "weak lost on restart")
        report["restart"] = "PASS"
        if mode == "on" and topology == ("mod","mod"):
            receiver = nodes[1]
            receiver.threshold(0)
            third = phase(nodes, OLD, "disable-after-use", report)
            check(third["nodes"][1]["shiftedBlocks"] == 0 and third["nodes"][1]["finderReadBytes"] == 0, "Finder active after OFF")
            check(third["nodes"][1]["requests"] == len(third["nodes"][1]["local"]["sizes"]), "OFF did not use normal pull")
            # Same config, identity, files and database; no reset or restoration.
            receiver.stop()
            before = receiver.snapshot(OLD, integrity=True)
            receiver.kind, receiver.binary = "orig", binaries["orig"]
            receiver.require_rolling_metrics = False
            receiver.start()
            all_connected(nodes)
            wait("downgrade existing file", lambda: receiver.ready(OLD))
            phase(nodes, NEW, "downgrade-sync", report)
            receiver.stop()
            old_reader = receiver.snapshot(NEW, integrity=True)
            receiver.kind, receiver.binary = "mod", binaries["mod"]
            receiver.require_rolling_metrics = True
            receiver.start()
            all_connected(nodes)
            wait("reupgrade existing file", lambda: receiver.ready(NEW))
            reopened = receiver.snapshot(NEW)
            receiver.threshold(1)
            phase(nodes, OLD, "reupgrade-sync", report)
            report["binarySwitch"] = {"before":before, "original":old_reader,
                                       "reopened":reopened, "result":"PASS"}
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            try:
                n.stop()
            except Exception as exc:
                report.setdefault("cleanupErrors", []).append(str(exc))
        check(not report.get("cleanupErrors"), f"cleanup failed: {report.get('cleanupErrors')}")

def main():
    check_off_controls()
    p = argparse.ArgumentParser()
    p.add_argument("--original", type=Path, required=True)
    p.add_argument("--modified", type=Path, required=True)
    p.add_argument("--work", type=Path, required=True)
    p.add_argument("--reports", type=Path, required=True)
    args = p.parse_args()
    binaries = {"orig":args.original.resolve(),"mod":args.modified.resolve()}
    work, reports = args.work.resolve(), args.reports.resolve()
    identity = json.loads((reports/"build-identity.json").read_text())
    check(identity["modified"]["commit"] == identity["workflowCommit"] == os.environ["GITHUB_SHA"],
          "R source identity does not match workflow SHA")
    for kind, key in (("orig","original"),("mod","modified")):
        check(sha(binaries[kind].read_bytes()) == identity[key]["sha256"], "binary identity mismatch")
    work.mkdir(parents=True, exist_ok=False)
    reports.mkdir(parents=True, exist_ok=True)
    matrix = [("orig","mod"),("mod","orig"),("mod","mod"),
              ("orig","mod","mod"),("mod","mod","orig"),("mod","mod","mod")]
    totals = []
    for topology, mode in [(t,m) for t in matrix for m in ("off","on")] + [(("mod","mod"),"wire"), (("mod","mod","mod"),"relay"), (("orig","mod","mod"),"relay")]:
        name = "-".join(topology) + "-" + mode
        root = work / name
        root.mkdir()
        report = {"scenario":name, "topology":topology,"mode":mode,"phases":[],"result":"FAIL",
                  "buildIdentity":json.loads((reports/"build-identity.json").read_text())}
        try:
            case(root, topology, mode, binaries, report)
        except Exception:
            report["result"] = "FAIL"
            report["error"] = traceback.format_exc()
            print(report["error"], flush=True)
        finally:
            for log in root.glob("*.log"):
                (reports / (name + "-" + log.name)).write_bytes(log.read_bytes())
            (reports / (name + ".json")).write_text(json.dumps(report, ensure_ascii=False, indent=2))
            totals.append(report)
        print(f"{name}: {report['result']}", flush=True)
    comparison = []
    for topology in matrix:
        prefix = "-".join(topology)
        off, on = [next(r for r in totals if r["scenario"] == prefix+"-"+mode) for mode in ("off","on")]
        if off["result"] != "PASS" or on["result"] != "PASS":
            continue
        for i in range(1,len(topology)):
            a,b = [r["phases"][1]["nodes"][i] for r in (off,on)]
            eligible = topology[i-1] == topology[i] == "mod"
            saved = a["requests"] - b["requests"]
            check(saved > 0 if eligible else saved == 0, f"{prefix}: OFF/ON network delta")
            comparison.append({"topology":prefix, "receiver":i, "off":a["requests"],
                               "on":b["requests"], "saved":saved,
                               "payloadBytesSaved":a["payloadBytes"]-b["payloadBytes"]})
    (reports/"comparison.json").write_text(json.dumps(comparison, indent=2))
    passed = sum(r["result"] == "PASS" for r in totals)
    print(f"FINAL: {passed}/{len(totals)} scenarios PASS; comparisons={len(comparison)}", flush=True)
    check(len(totals) == 15 and passed == 15 and len(comparison) == 9, "matrix incomplete or failed")

if __name__ == "__main__":
    main()
