#!/usr/bin/env python3
"""Receipt/position correlation: never infer zero from missing evidence."""
import collections
import json

SOURCES = ("UNKNOWN", "temp", "nativeOrigin", "nativeOther", "zero",
           "finderSame", "finderShifted", "network")
REASONS = {
    1: "inapplicable",
    2: "reserved_before_grant",
    3: "not_admitted",
    4: "scan_prefix_no_offset",
    5: "no_offset_complete_scan",
    6: "retained_candidates_sha_rejected",
    7: "UNKNOWN",  # global cap count cannot prove a per-target cause
    8: "budget",
    9: "interrupted",
}
UNKNOWN = {"status": "UNKNOWN", "categories": {}, "positions": []}


def key(record):
    if not isinstance(record, dict):
        return None
    values = tuple(record.get(k) for k in ("folder", "item", "attemptEpoch", "attemptID"))
    if not all(isinstance(x, str) and x for x in values[:3]) or not isinstance(values[3], int):
        return None
    return values


def classify(traces, receipts, wanted_key, legacy_positions):
    # No last-wins matching, no joining by filename or ID alone.
    ts = [x for x in traces if key(x) == wanted_key]
    rs = [x for x in receipts if key(x) == wanted_key]
    if wanted_key is None or len(ts) != 1 or len(rs) != 1:
        return {**UNKNOWN, "why": "missing/duplicate correlated evidence"}
    trace, receipt = ts[0], rs[0]
    if (trace.get("traceStatus") != "captured" or
            receipt.get("indexStatus") not in ("committed", "committed_notify_failed") or
            receipt.get("recovery")):
        return {**UNKNOWN, "why": "unconfirmed or recovery-only attempt"}
    try:
        data = bytes.fromhex(trace["traceV1"])
        count, width, size = (trace[k] for k in ("blocks", "blockSize", "size"))
        if (not 0 < count <= 4096 or len(data) != count or width <= 0 or
                not (count - 1) * width < size <= count * width):
            raise ValueError("geometry")
        totals = {name: {"blocks": 0, "bytes": 0} for name in SOURCES[1:]}
        for i, code in enumerate(data):
            source = code & 15
            if not 1 <= source < len(SOURCES):
                raise ValueError("unconfirmed source")
            value = totals[SOURCES[source]]
            value["blocks"] += 1
            value["bytes"] += min(width, size - i * width)
        if totals != receipt["sourcesV1"]:
            raise ValueError("source accounting mismatch")
        if len(set(legacy_positions)) != len(legacy_positions):
            raise ValueError("duplicate Legacy target")
        rows = []
        for i in sorted(legacy_positions):
            if not 0 <= i < count:
                raise ValueError("Legacy position outside target")
            source, reason = data[i] & 15, data[i] >> 4
            if source in (1, 2, 3, 4):
                category = "already_local"
            elif source in (5, 6):
                category = "confirmed_finder" if reason == 10 else "UNKNOWN"
            else:
                category = REASONS.get(reason, "UNKNOWN")
            rows.append({"position": i, "source": SOURCES[source],
                         "reasonCode": reason, "category": category})
        counts = dict(collections.Counter(row["category"] for row in rows))
        assert sum(counts.values()) == len(legacy_positions)
        return {"status": "UNKNOWN" if counts.get("UNKNOWN", 0) else "PASS",
                "categories": counts, "positions": rows, "acceptedSources": totals}
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        return {**UNKNOWN, "why": str(exc)}


def fixtures():
    k = ("fixture", "image", "epoch-A", 17)
    trace = dict(zip(("folder", "item", "attemptEpoch", "attemptID"), k))
    # One local, one shifted, seven distinct network decisions and one
    # ambiguous cap. The receipt counts accepted positions, not reads.
    codes = [0x01, 0xa6, 0x17, 0x27, 0x37, 0x47, 0x57, 0x67, 0x87, 0x77]
    trace.update(traceStatus="captured", traceV1=bytes(codes).hex(),
                 blocks=10, blockSize=4, size=38)
    receipt = dict(zip(("folder", "item", "attemptEpoch", "attemptID"), k))
    receipt.update(indexStatus="committed", sourcesV1={
        name: {"blocks": 0, "bytes": 0} for name in SOURCES[1:]})
    receipt["sourcesV1"]["temp"] = {"blocks": 1, "bytes": 4}
    receipt["sourcesV1"]["finderShifted"] = {"blocks": 1, "bytes": 4}
    receipt["sourcesV1"]["network"] = {"blocks": 8, "bytes": 30}
    report = classify([trace], [receipt], k, list(range(10)))
    expected = {"already_local", "confirmed_finder", "inapplicable",
                "reserved_before_grant", "not_admitted", "scan_prefix_no_offset",
                "no_offset_complete_scan", "retained_candidates_sha_rejected",
                "budget", "UNKNOWN"}
    assert set(report["categories"]) == expected
    assert all(n == 1 for n in report["categories"].values())
    assert report["status"] == "UNKNOWN"
    assert classify([trace], [receipt], k, list(range(9)))["status"] == "PASS"
    for ts, rs in (([], [receipt]), ([trace], []), ([trace, trace], [receipt]),
                   ([trace], [receipt, receipt]),
                   ([trace], [{**receipt, "attemptEpoch": "epoch-B"}]),
                   ([trace], [{**receipt, "indexStatus": "commit_unconfirmed"}]),
                   ([trace], [{**receipt, "recovery": True}]),
                   ([{**trace, "traceStatus": "UNKNOWN"}], [receipt]),
                   ([{**trace, "traceV1": ""}], [receipt])):
        assert classify(ts, rs, k, [1])["status"] == "UNKNOWN"
    # Reused ID after restart must not join to the earlier process.
    newer = {**trace, "attemptEpoch": "epoch-B"}
    assert classify([trace, newer], [receipt], k, [1])["status"] == "PASS"
    assert classify([trace, newer], [receipt], ("fixture", "image", "epoch-B", 17), [1])["status"] == "UNKNOWN"
    print(json.dumps(report, sort_keys=True))
    print("FINAL: Audit053 diagnostic correlation, exclusive reasons and UNKNOWN PASS")


if __name__ == "__main__":
    fixtures()
