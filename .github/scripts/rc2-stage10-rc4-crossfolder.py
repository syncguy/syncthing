#!/usr/bin/env python3
"""RC4: actual cross-folder block reuse on two isolated TCP peers."""
import argparse
import importlib.util
import json
from pathlib import Path
import random
import re
import traceback
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("rc2_threefolders", HERE / "rc2-stage10-folders.py")
three = importlib.util.module_from_spec(spec)
spec.loader.exec_module(three)
lab = three.lab

BLOCK_SIZE = 128 * 1024
DATA_SIZE = 8 * BLOCK_SIZE
CASES = (
    ("ON_ON", True, True, True, 0),
    ("ON_OFF", True, False, True, 8),
    ("OFF_ON", False, True, True, 8),
    ("OFF_OFF", False, False, True, 8),
    ("ON_ON_unindexed_donor", True, True, False, 8),
)


def configure(node, nodes, receive_on, donor_on, donor_index, receiver):
    three.configure(node, nodes, 1, 2)
    tree = ET.parse(node.config)
    root = tree.getroot()
    for folder in root.findall("folder"):
        name = folder.get("id")
        if name == "A":
            folder.set("type", "receiveonly" if receiver else "sendonly")
            lab.setxml(folder, "crossFolderBlockReuse", str(receive_on if receiver else False).lower())
        elif name == "B":
            folder.set("type", "sendonly" if receiver else "receiveonly")
            lab.setxml(folder, "crossFolderBlockReuse", str(donor_on if receiver else False).lower())
            lab.setxml(folder, "blockIndexing", str(donor_index if receiver else True).lower())
        else:
            lab.setxml(folder, "crossFolderBlockReuse", "false")
        lab.setxml(folder, "weakHashMinSizeMiB", 10240)
    tree.write(node.config, encoding="utf-8", xml_declaration=True)


def synced(node, folder, name, payload):
    path = node.data / folder / name
    if not path.is_file() or path.stat().st_size != len(payload):
        return False
    if lab.sha(path.read_bytes()) != lab.sha(payload):
        return False
    index = node.api(f"db/file?folder={folder}&file={name}")
    state = node.api(f"db/status?folder={folder}")
    return (index["local"]["version"] == index["global"]["version"]
            and index["local"]["blocksHash"] == index["global"]["blocksHash"]
            and state["state"] == "idle" and state["needTotalItems"] == 0
            and state["needBytes"] == 0)


def run_case(root, binary, case, result):
    name, receiver_on, donor_on, donor_index, expected_requests = case
    nodes = []
    try:
        nodes = [lab.Node(root, i, "mod", binary) for i in range(2)]
        source, receiver = nodes
        configure(source, nodes, receiver_on, donor_on, donor_index, False)
        configure(receiver, nodes, receiver_on, donor_on, donor_index, True)
        for node in nodes:
            node.start()
        lab.all_connected(nodes)
        for folder, expected in (("A", receiver_on), ("B", donor_on)):
            actual = receiver.api(f"config/folders/{folder}")
            lab.check(actual["crossFolderBlockReuse"] == expected,
                      f"{name}: effective cross-folder flag in {folder}")
        actual = receiver.api("config/folders/B")
        lab.check(actual["blockIndexing"] == donor_index, f"{name}: donor indexing")

        payload = random.Random(2026122201 + CASES.index(case)).randbytes(DATA_SIZE)
        donor = "rc4-donor.bin"
        target = "rc4-target.bin"

        # Index the actual on-disk donor before publishing the target.
        (receiver.data / "B" / donor).write_bytes(payload)
        receiver.api("db/scan?folder=B", "POST")
        lab.wait(f"{name}: donor indexed", lambda: synced(receiver, "B", donor, payload))
        lab.wait(f"{name}: donor propagated", lambda: synced(source, "B", donor, payload))

        mark = receiver.mark()
        (source.data / "A" / target).write_bytes(payload)
        source.api("db/scan?folder=A", "POST")
        lab.wait(f"{name}: target synchronized", lambda: synced(receiver, "A", target, payload))
        lab.wait(f"{name}: installed transfer trace",
                 lambda: "Synced file" in receiver.since(mark)
                 and "file.name=" + target in receiver.since(mark))

        log = receiver.since(mark)
        requests = len(re.findall(r'Writing request for "' + re.escape(target)
                                  + r'" in A\b', log))
        transfer = [line for line in log.splitlines()
                    if "Synced file" in line and "folder.id=A" in line
                    and "file.name=" + target in line]
        lab.check(len(transfer) == 1, f"{name}: expected one installed-file record, got {len(transfer)}")
        local = re.search(r"blocks\.local=(\d+)", transfer[0])
        network = re.search(r"blocks\.download=(\d+)", transfer[0])
        lab.check(local is not None and network is not None, f"{name}: missing transfer accounting")
        local_blocks, network_blocks = int(local.group(1)), int(network.group(1))
        lab.check(requests == expected_requests,
                  f"{name}: network requests {requests}, expected {expected_requests}")
        lab.check(network_blocks == expected_requests,
                  f"{name}: downloaded blocks {network_blocks}, expected {expected_requests}")
        lab.check(local_blocks == 8 - expected_requests,
                  f"{name}: local blocks {local_blocks}, expected {8 - expected_requests}")
        lab.check(not receiver.api("folder/errors?folder=A")["errors"],
                  f"{name}: receiver errors")
        result.update(result="PASS", requests=requests, localBlocks=local_blocks,
                      downloadedBlocks=network_blocks, sha256=lab.sha(payload))
    finally:
        for node in reversed(nodes):
            node.stop()


def main():
    parser = argparse.ArgumentParser()
    for arg in ("binary", "work", "reports"):
        parser.add_argument("--" + arg, required=True, type=Path)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    args.reports.mkdir(parents=True, exist_ok=True)
    passed = 0
    for case in CASES:
        name = case[0]
        root = args.work / name
        root.mkdir()
        result = {"name": name, "result": "FAIL"}
        try:
            run_case(root, args.binary.resolve(), case, result)
            passed += 1
        except Exception:
            result["error"] = traceback.format_exc()
            print(result["error"], flush=True)
        finally:
            (args.reports / (name + ".json")).write_text(json.dumps(result, indent=2))
            for log in root.glob("*.log"):
                (args.reports / (name + "-" + log.name)).write_bytes(log.read_bytes())
        print(f"RC4 cross-folder {name}: {result['result']}", flush=True)
    print(f"FINAL: RC4 cross-folder actual copy {passed}/{len(CASES)} PASS", flush=True)
    lab.check(passed == len(CASES), "RC4 real block-copy matrix incomplete")


if __name__ == "__main__":
    main()
