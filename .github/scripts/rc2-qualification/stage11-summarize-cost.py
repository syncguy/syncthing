#!/usr/bin/env python3
import csv, pathlib, os, statistics
root = pathlib.Path(os.environ["RUNNER_TEMP"]) / "stage11-cost"
rows = {}
for family, expected in (("progress",29),("native",2)):
    for kind in ("before","current"):
        for rep in (1,2,3):
            path = root / f"{family}-{kind}-{rep}.txt"
            count = 0
            pending = None
            names = set()
            for line in path.read_text().splitlines():
                parts = line.split()
                if not parts:
                    continue
                if parts[0].startswith("Benchmark"):
                    assert pending is None, (path,pending,parts)
                    pending = parts.pop(0).rsplit("-",1)[0]
                if pending is None or not parts or not parts[0].isdigit() or "ns/op" not in parts:
                    continue
                assert len(parts) % 2 == 1 and int(parts[0]) > 0, (path,parts)
                metrics = {parts[i+1]:float(parts[i]) for i in range(1,len(parts),2)}
                required = {"ns/op","B/op","allocs/op"}
                if family == "progress":
                    required |= {"mean-mutex-ns","p95-mutex-ns"}
                assert required <= metrics.keys(), (path,pending,metrics)
                assert pending not in names, (path,pending)
                names.add(pending)
                for key, val in metrics.items():
                    rows.setdefault((family,pending,kind,key),[]).append(val)
                count += 1
                pending = None
            assert pending is None and count == expected, (path,count,pending)
with (root/"summary.csv").open("w",newline="") as stream:
    w = csv.writer(stream)
    w.writerow(["family","case","revision","unit","min","median","max","samples"])
    for (family,name,kind,key), vals in sorted(rows.items()):
        assert len(vals)==3, (name,kind,key,vals)
        row=[family,name,kind,key,min(vals),statistics.median(vals),max(vals),";".join(map(str,vals))]
        w.writerow(row)
        if key in ("mean-mutex-ns","p95-mutex-ns") or family=="native":
            print("COST_SUMMARY", *row)
print("FINAL: comparable progress 29x2x3 and native 2x2x3 PASS")
