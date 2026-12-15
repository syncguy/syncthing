#!/usr/bin/env python3
"""Real REST restore, including fail-closed runner reconciliation. Disposable CI only."""
import argparse
import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import time
import traceback
import urllib.error
import xml.etree.ElementTree as ET

spec = importlib.util.spec_from_file_location(
    "rolling_integration", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)


def encoded(value):
    return base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")


def check_restore(node, root, report):
    node.configure([node], 0)
    config = ET.parse(node.config)
    folder = config.getroot().find("folder")
    versioning = ET.SubElement(folder, "versioning", type="trashcan")
    lab.setxml(versioning, "cleanupIntervalS", 0)
    config.write(node.config, encoding="utf-8", xml_declaration=True)

    current = node.data / "image"
    archive = node.data / ".stversions" / "image"
    archive.parent.mkdir()
    current.write_bytes(b"current generation")
    archive.write_bytes(b"previous generation")
    os.utime(archive, (1700000000, 1700000000))
    endpoint = f"folder/versions?folder={lab.FOLDER}"

    def snapshot():
        return {
            "working": (lab.sha(current.read_bytes()), current.stat().st_mtime_ns),
            "archive": [(p.relative_to(archive.parent).as_posix(),
                         lab.sha(p.read_bytes()), p.stat().st_mtime_ns)
                        for p in sorted(archive.parent.rglob("*")) if p.is_file()],
        }

    def idle():
        status = node.api(f"db/status?folder={lab.FOLDER}")
        return status["state"] == "idle" and status["needTotalItems"] == 0

    node.start()
    lab.wait("initial idle", idle)
    old_version = node.api(endpoint)["image"][0]["versionTime"]
    # A real stale trashcan listing: same archive name, different version time.
    os.utime(archive, (1700000005, 1700000005))
    actual_version = node.api(endpoint)["image"][0]["versionTime"]
    lab.check(actual_version != old_version, "stale timestamp fixture not established")
    before = snapshot()
    result = node.api(endpoint, "POST", {"image": old_version})
    lab.check(isinstance(result, dict) and isinstance(result.get("image"), str)
              and result["image"], f"missing per-file REST error: {result!r}")
    lab.check(snapshot() == before, "stale REST restore changed working/archive data")
    report["staleREST"] = {"status": 200, "error": result["image"], "snapshot": before}
    print("AUDIT052 REST stale version: per-file error, unchanged working/archive", flush=True)

    # Inject only into this stopped, disposable node's existing KV table.
    # A syntactically valid intent for a missing target and missing temp is
    # deliberately unresolvable. Do not touch any production database.
    node.stop()
    main_dbs = list(node.home.rglob("main.db"))
    lab.check(len(main_dbs) == 1, f"ambiguous main database: {main_dbs}")
    main_db = main_dbs[0]
    key = "rh-install/v1/" + encoded(lab.FOLDER) + "/" + encoded("blocked")
    wanted = b"need"
    intent = {
        "Target": {"Name": "blocked", "Type": 0, "Size": len(wanted),
                   "RawBlockSize": 131072, "Blocks": [
                       {"Size": len(wanted), "Hash": base64.b64encode(
                           hashlib.sha256(wanted).digest()).decode()}]},
        "HasBasis": False, "Temp": ".syncthing.blocked.tmp",
    }
    value = json.dumps(intent).encode()
    with sqlite3.connect(main_db) as conn:
        conn.execute("INSERT INTO kv(key,value) VALUES(?,?)", (key, value))

    node.start()
    lab.wait("folder runner sees unresolved intent",
             lambda: "installation state ambiguous" in node.log.read_text(
                 encoding="utf-8", errors="replace"))
    try:
        result = node.api(endpoint, "POST", {"image": actual_version})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        lab.check(exc.code == 500 and 'reconciling installed file "blocked"' in body
                  and "installation state ambiguous" in body,
                  f"unexpected REST runner failure: {exc.code}: {body}")
        report["pendingREST"] = {"status": exc.code, "error": body}
    else:
        raise AssertionError(f"pending intent did not block valid restore: {result!r}")
    lab.check(snapshot() == before, "blocked REST restore changed working/archive")
    with sqlite3.connect(main_db.as_uri() + "?mode=ro", uri=True) as conn:
        lab.check(conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone() == (value,),
                  "ambiguous intent was changed or discarded")
    print("AUDIT052 REST pending intent: HTTP 500 from reconciliation, unchanged files", flush=True)

    # Positive control: remove only the synthetic test record with the node
    # stopped. The same valid request must then succeed through the runner.
    node.stop()
    with sqlite3.connect(main_db) as conn:
        lab.check(conn.execute("DELETE FROM kv WHERE key=?", (key,)).rowcount == 1,
                  "synthetic intent missing")
    node.start()
    lab.wait("idle after synthetic intent removal", idle)
    result = node.api(endpoint, "POST", {"image": actual_version})
    lab.check(result == {}, f"valid REST restore rejected: {result!r}")
    lab.check(current.read_bytes() == b"previous generation", "working file not restored")
    lab.check(archive.read_bytes() == b"current generation", "previous working file not archived")
    report["validREST"] = {"status": 200, "result": result, "snapshot": snapshot()}
    print("AUDIT052 REST positive control: successful swap through runner", flush=True)


def check_same_metadata_restore(root, binary, kind):
    nodes = []
    try:
        for i in range(2):
            nodes.append(lab.Node(root, i, "mod", binary))
        for node in nodes:
            node.configure(nodes, 0)
        source, peer = nodes
        config = ET.parse(source.config)
        folder = config.getroot().find("folder")
        versioning = ET.SubElement(folder, "versioning", type=kind)
        lab.setxml(versioning, "cleanupIntervalS", 0)
        config.write(source.config, encoding="utf-8", xml_declaration=True)
        current = source.data / lab.FILE
        archive = source.data / ".stversions" / "payload~20231114-221320.bin"
        archive.parent.mkdir()
        old, restored = b"current generation", b"archive generation"
        current.write_bytes(old)
        archive.write_bytes(restored)
        for path in (current, archive):
            os.chmod(path, 0o600)
            os.utime(path, (1700000000, 1700000000))
        for node in nodes:
            node.start()
        lab.all_connected(nodes)
        for node in nodes:
            lab.wait("initial indexed generation", lambda node=node: node.ready(old))
        before = source.api(f"db/file?folder={lab.FOLDER}&file={lab.FILE}")["local"]
        endpoint = f"folder/versions?folder={lab.FOLDER}"
        selected = source.api(endpoint)[lab.FILE][0]["versionTime"]
        result = source.api(endpoint, "POST", {lab.FILE: selected})
        lab.check(result == {}, f"restore failed: {result}")
        for node in nodes:
            lab.wait("restored generation reaches peer", lambda node=node: node.ready(restored))
        after = source.api(f"db/file?folder={lab.FOLDER}&file={lab.FILE}")["local"]
        lab.check(before["version"] != after["version"], "restore did not publish new version")
        lab.check(current.stat().st_mtime_ns == 1700000000000000000,
                  "same-mtime fixture not preserved")
        # Both local and remote SQLite rows must converge, not only the
        # selected global generation and local disk. Index exchange is asynchronous.
        snapshots = {}
        def all_rows_converged():
            try:
                for node in nodes:
                    snapshots[node.name] = node.snapshot(restored, integrity=True)
                return True
            except AssertionError:
                return False
        lab.wait("both devices' SQLite block lists converge", all_rows_converged)
        snapshots = list(snapshots.values())
        return {"kind": kind, "result": "PASS", "oldVersion": before["version"],
                "newVersion": after["version"], "snapshots": snapshots}
    finally:
        for node in reversed(nodes):
            node.stop()


def check_retention_without_timer(root, binary):
    nodes = []
    try:
        for i in range(2):
            nodes.append(lab.Node(root, i, "mod", binary))
        for node in nodes:
            node.configure(nodes, 0)
        source, receiver = nodes
        config = ET.parse(receiver.config)
        folder = config.getroot().find("folder")
        versioning = ET.SubElement(folder, "versioning", type="simple")
        lab.setxml(versioning, "cleanupIntervalS", 0)
        ET.SubElement(versioning, "param", key="keep", val="1")
        config.write(receiver.config, encoding="utf-8", xml_declaration=True)
        path = source.data / lab.FILE
        old = b"generation 0"
        path.write_bytes(old)
        for node in nodes:
            node.start()
        lab.all_connected(nodes)
        for node in nodes:
            lab.wait("initial retention fixture", lambda node=node: node.ready(old))
        archive = receiver.data / ".stversions"
        def retained(expected):
            files = [p for p in archive.rglob("*") if p.is_file()]
            return len(files) == 1 and files[0].read_bytes() == expected
        for i in range(1, 4):
            time.sleep(1.2)
            new = f"generation {i}".encode()
            path.write_bytes(new)
            source.api(f"db/scan?folder={lab.FOLDER}", "POST")
            for node in nodes:
                lab.wait("confirmed replacement", lambda node=node: node.ready(new))
            lab.wait("keep=1 without periodic cleanup", lambda: retained(old))
            old = new
        receiver.stop()
        receiver.start()
        lab.all_connected(nodes)
        lab.wait("receiver restart", lambda: receiver.ready(old))
        lab.check(retained(b"generation 2"), "retention changed after restart")
        return {"replacements": 3, "keep": 1, "cleanupIntervalS": 0, "restart": "PASS"}
    finally:
        for node in reversed(nodes):
            node.stop()


def main():
    parser = argparse.ArgumentParser()
    for name in ("binary", "work", "reports"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    root, reports = args.work.resolve(), args.reports.resolve()
    root.mkdir(parents=True, exist_ok=False)
    reports.mkdir(parents=True, exist_ok=True)
    report = {"test": "Audit052REST", "result": "FAIL"}
    node = None
    try:
        node = lab.Node(root, 0, "mod", args.binary.resolve())
        check_restore(node, root, report)
        node.stop()
        report["sameMetadata"] = []
        for kind in ("simple", "staggered"):
            case_root = root / kind
            case_root.mkdir()
            report["sameMetadata"].append(check_same_metadata_restore(
                case_root, args.binary.resolve(), kind))
        case_root = root / "retention"
        case_root.mkdir()
        report["retention"] = check_retention_without_timer(case_root, args.binary.resolve())
        report["result"] = "PASS"
    except Exception:
        report["error"] = traceback.format_exc()
        print(report["error"], flush=True)
        raise
    finally:
        try:
            if node is not None:
                node.stop()
        except Exception:
            report["result"] = "FAIL"
            report["cleanupError"] = traceback.format_exc()
            raise
        finally:
            (reports / "restore-rest.json").write_text(json.dumps(report, indent=2))
            for log in root.rglob("*.log"):
                target = reports / log.relative_to(root)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(log.read_bytes())
    print("FINAL: Audit052REST PASS", flush=True)


if __name__ == "__main__":
    main()
