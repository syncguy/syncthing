#!/usr/bin/env python3
"""D3.1: real TCP, real SQLite, no injected faults, Finder OFF."""
import argparse
import base64
import importlib.util
import json
from pathlib import Path
import sqlite3
import traceback

spec = importlib.util.spec_from_file_location(
    "rolling_integration", Path(__file__).with_name("rolling-r-integration.py"))
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

def file_info(node, name, which="local"):
    return node.api(f"db/file?folder={lab.FOLDER}&file={name}").get(which) or {}

def index_matches(node, name):
    local, global_ = file_info(node, name), file_info(node, name, "global")
    return bool(local and global_ and local.get("version") == global_.get("version")
                and local.get("deleted") == global_.get("deleted")
                and not local.get("invalid")
                and local.get("blocksHash") == global_.get("blocksHash"))

def file_ready(node, name, data):
    path = node.data / name
    return (path.is_file() and path.read_bytes() == data
            and index_matches(node, name))

def intent_keys(node):
    encoded = base64.urlsafe_b64encode(lab.FOLDER.encode()).decode().rstrip("=")
    prefix = "rh-install/v1/" + encoded + "/"
    keys = []
    for path in node.home.rglob("*.db"):
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2) as conn:
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name='kv'").fetchone():
                keys.extend(row[0] for row in conn.execute(
                    "SELECT key FROM kv WHERE key LIKE ?", (prefix + "%",)))
    return sorted(keys)

def TestPullDirectoryToFileIntent(root, binary, report, threshold, audit_same_content=False):
    nodes = []
    old_child = b"known child before type transition"
    old_q, new_q = b"independent Q generation one", b"independent Q generation two"
    new_p = old_child if audit_same_content else b"replacement file with distinct strong hash"
    try:
        for i in range(2):
            nodes.append(lab.Node(root, i, "mod", binary))
        for n in nodes:
            n.configure(nodes, threshold)
        src, dst = nodes
        (src.data / "P").mkdir()
        (src.data / "P/x").write_bytes(old_child)
        (src.data / "Q").write_bytes(old_q)
        for n in nodes:
            n.start()
        lab.all_connected(nodes)
        for n in nodes:
            lab.wait(n.name + " initial directory", lambda n=n:
                     (n.data / "P").is_dir() and index_matches(n, "P")
                     and file_ready(n, "P/x", old_child)
                     and file_ready(n, "Q", old_q)
                     and n.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
        lab.check(not intent_keys(dst), "initial installation left pending intent")
        report["initial"] = "PASS"
        print(f"D3.1 initial generation synchronized, Finder threshold={threshold}", flush=True)
        mark = dst.mark()
        (src.data / "P/x").unlink()
        (src.data / "P").rmdir()
        (src.data / "P").write_bytes(new_p)
        src.api(f"db/scan?folder={lab.FOLDER}", "POST")
        lab.wait("source replacement indexed", lambda:
                 file_ready(src, "P", new_p)
                 and file_info(src, "P/x").get("deleted") is True)
        def destination_result():
            if file_ready(dst, "P", new_p) and not intent_keys(dst):
                return "converged"
            if ((dst.data / "P").is_dir() and not (dst.data / "P/x").exists()
                    and file_info(dst, "P/x").get("deleted") is True
                    and intent_keys(dst)
                    and "installation state ambiguous" in dst.since(mark)):
                return "blocked"
            return None
        if audit_same_content:
            # Independent Q must advance even when the same-hash P remains pending.
            (src.data / "Q").write_bytes(new_q)
            src.api(f"db/scan?folder={lab.FOLDER}", "POST")
            lab.wait("source Q generation indexed", lambda: file_ready(src, "Q", new_q))
            lab.wait("destination Q converges", lambda: file_ready(dst, "Q", new_q))
            try:
                lab.wait("same-hash directory replacement", lambda: file_ready(dst, "P", new_p), 75)
            except Exception:
                report["childRetained"] = (dst.data / "P/x").is_file() and (dst.data / "P/x").read_bytes() == old_child
                report["need"] = dst.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"]
                report["pendingKeys"] = intent_keys(dst)
                if report["childRetained"] and report["need"] > 0 and not report["pendingKeys"]:
                    raise AssertionError("048-1: same-hash descendant retained; P remains needed despite independent Q convergence")
                raise
            lab.wait("destination need empty", lambda: dst.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
            lab.check(not intent_keys(dst), "successful transition left pending intent")
            lab.check(not (dst.data / "P/x").exists(), "old child survived replacement")
            lab.check(file_info(dst, "P/x").get("deleted") is True, "child tombstone absent")
            report["result"] = "PASS"
            return
        result = lab.wait("replacement converged or durable recovery block", destination_result, 75)
        report["transition"] = result
        # Q is a later independent generation, not an item in the failed batch.
        (src.data / "Q").write_bytes(new_q)
        src.api(f"db/scan?folder={lab.FOLDER}", "POST")
        lab.wait("source Q generation indexed", lambda: file_ready(src, "Q", new_q))
        lab.wait("destination sees new Q global", lambda:
                 file_info(dst, "Q", "global").get("version") ==
                 file_info(src, "Q").get("version"))
        if result == "blocked":
            lab.check((dst.data / "P").is_dir(), "blocked P unexpectedly changed")
            lab.check(not (dst.data / "P/x").exists(), "child deletion not completed")
            lab.check(file_info(dst, "P/x").get("deleted") is True, "child tombstone absent")
            lab.check((dst.data / "Q").read_bytes() == old_q, "Q was not blocked")
            lab.check(not index_matches(dst, "Q"), "Q unexpectedly reached target index")
            report["pendingKeys"] = intent_keys(dst)
            lab.check(report["pendingKeys"], "durable key disappeared")
            print("D3.1 REPRODUCED: child deleted, directory retained, recovery ambiguous, later Q pending", flush=True)
            raise AssertionError("D3.1: ordinary directory-to-file transition blocks unrelated later pull")
        lab.wait("destination Q converges", lambda: file_ready(dst, "Q", new_q))
        lab.wait("destination need empty", lambda:
                 dst.api(f"db/status?folder={lab.FOLDER}")["needTotalItems"] == 0)
        lab.check(not intent_keys(dst), "successful transition left pending intent")
        lab.check(not (dst.data / "P/x").exists(), "old child survived replacement")
        report["result"] = "PASS"
    finally:
        for n in reversed(nodes):
            try:
                n.stop()
            except Exception as exc:
                report.setdefault("cleanupErrors", []).append(str(exc))
        lab.check(not report.get("cleanupErrors"), "cleanup failed")

def main():
    parser = argparse.ArgumentParser()
    for name in ("binary", "work", "reports"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--threshold", type=int, choices=(0, 1), default=0)
    parser.add_argument("--audit-same-content", action="store_true")
    args = parser.parse_args()
    root, reports = args.work.resolve(), args.reports.resolve()
    root.mkdir(parents=True, exist_ok=False)
    reports.mkdir(parents=True, exist_ok=True)
    report = {"test": "TestPullDirectoryToFileIntent", "result": "FAIL", "threshold": args.threshold}
    try:
        TestPullDirectoryToFileIntent(root, args.binary.resolve(), report, args.threshold, args.audit_same_content)
    except Exception:
        report["result"] = "FAIL"
        report["error"] = traceback.format_exc()
        print(report["error"], flush=True)
        raise
    finally:
        (reports / "directory-transition.json").write_text(json.dumps(report, indent=2))
        for log in root.glob("*.log"):
            (reports / log.name).write_bytes(log.read_bytes())
    print("FINAL: TestPullDirectoryToFileIntent PASS", flush=True)

if __name__ == "__main__":
    main()
