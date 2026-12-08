"""Summarize tvp_openjson output using only Python's standard library."""

import csv
import itertools
import json
import math
import pathlib
import statistics
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict

NS = {"s": "http://schemas.microsoft.com/sqlserver/2004/07/showplan"}
KEYS = ("regime", "shape", "size", "method")


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def input_operators(path):
    plan = ET.parse(path)
    operators = []
    for node in plan.findall(".//s:RelOp", NS):
        objects = [
            obj
            for child in node
            for obj in child.findall("s:Object", NS)
            if obj.get("Table") == "[@P1]" or "OPENJSON" in obj.get("Table", "")
        ]
        if not objects:
            continue
        counters = node.findall("s:RunTimeInformation/s:RunTimeCountersPerThread", NS)
        if not counters:
            raise ValueError(f"{path}: input operator lacks actual row counters")
        operators.append(
            {
                "node": node.get("NodeId"),
                "operator": node.get("PhysicalOp"),
                "object": objects[0].get("Table"),
                "estimated_rows_per_execution": float(node.get("EstimateRows")),
                "estimated_rebinds": float(node.get("EstimateRebinds", 0)),
                "estimated_rewinds": float(node.get("EstimateRewinds", 0)),
                "actual_rows_total": sum(float(c.get("ActualRows", 0)) for c in counters),
                "actual_executions": sum(float(c.get("ActualExecutions", 0)) for c in counters),
            }
        )
    if not operators:
        raise ValueError(f"{path}: no OPENJSON/TVP input operator found")
    return operators


def summarize(directory):
    environment = json.loads((directory / "environment.json").read_text(encoding="utf-8"))
    groups = defaultdict(list)
    for line in (directory / "samples.jsonl").read_text(encoding="utf-8").splitlines():
        sample = json.loads(line)
        groups[tuple(sample[key] for key in KEYS)].append(sample)
    expected = set(
        itertools.product(
            environment["regimes"],
            environment["shapes"],
            environment["sizes"],
            environment["methods"],
        )
    )
    if set(groups) != expected:
        raise ValueError("incomplete or unexpected benchmark cases")
    summaries = []
    for key, all_samples in sorted(groups.items()):
        warmups = [s for s in all_samples if s["warmup"]]
        samples = [s for s in all_samples if not s["warmup"]]
        if len(samples) != environment["samples"] or len(warmups) != environment["warmups"]:
            raise ValueError(f"{key}: incomplete samples")
        result = dict(zip(KEYS, key))
        for field in ("call_us", "encode_us", "total_us", "request_bytes"):
            values = [sample[field] for sample in samples]
            result[f"{field}_p50"] = statistics.median(values)
            result[f"{field}_p95"] = percentile(values, 0.95)
        result["request_bytes_min"] = min(sample["request_bytes"] for sample in samples)
        result["request_bytes_max"] = max(sample["request_bytes"] for sample in samples)
        for field in ("cpu_us", "elapsed_us", "logical_reads"):
            values = [sample["server"][field] for sample in samples]
            result[f"server_{field}_mean"] = statistics.mean(values)
            result[f"server_{field}_p50"] = statistics.median(values)
            result[f"server_{field}_p95"] = percentile(values, 0.95)
        filename = "-".join(map(str, key)) + ".xml"
        result["input_operators"] = input_operators(directory / filename)
        result["samples"] = len(samples)
        summaries.append(result)
    (directory / "summary.json").write_text(
        json.dumps(summaries, indent=2) + "\n", encoding="utf-8"
    )
    with (directory / "summary.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(summaries[0]))
        writer.writeheader()
        for row in summaries:
            writer.writerow(
                {
                    key: json.dumps(value) if key == "input_operators" else value
                    for key, value in row.items()
                }
            )
    print(f"Validated {len(summaries)} cases; wrote summary.json and summary.csv")


if __name__ == "__main__":
    summarize(pathlib.Path(sys.argv[1]))
