"""Run a batch and compare the CSV filter result with Kafka and MinIO."""

import csv
import json
import re
import subprocess
import time
from collections import Counter
from pathlib import Path

from build_flow import DemoFlow
from generate_data import WINDOWS_INPUT, drop, generate
from nifi_api import NiFi

TOPIC = "work-orders"
BUCKET = "work-orders-archive"


def exec_service(service, *args):
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", service, *args],
        text=True, capture_output=True, check=False, timeout=35,
    )
    if result.returncode:
        raise RuntimeError(f"{service} {args[0]} failed: {result.stderr.strip()[:900]}")
    return result.stdout


def kafka(command, *args):
    return exec_service("kafka", f"/opt/kafka/bin/kafka-{command}.sh", "--bootstrap-server", "kafka:29092", *args)


def kafka_end_offset():
    output = kafka("get-offsets", "--topic", TOPIC, "--time", "-1")
    match = re.fullmatch(rf"{TOPIC}:0:(\d+)", output.strip())
    if not match:
        raise RuntimeError(f"The demo expects exactly one Kafka partition. Received: {output.strip()}")
    return int(match[1])


def mc(*args):
    return exec_service(
        "minio", "sh", "-c",
        'export MC_HOST_demo="http://${MINIO_ROOT_USER}:${MINIO_ROOT_PASSWORD}@127.0.0.1:9000"; '
        'exec mc --config-dir /tmp/nifi-demo-mc "$@"', "sh", *args,
    )


def archives(run_id):
    output = mc("ls", "--json", "--recursive", f"demo/{BUCKET}")
    return sorted(item["key"] for item in map(json.loads, output.splitlines())
                  if item.get("type") == "file" and run_id in item["key"])


def relevant_files(path, run_id):
    return sorted(str(file) for file in path.rglob(f"*{run_id}*"))


def check_runtime(flow):
    processors = flow.processors()
    states = {name: item["component"]["state"] for name, item in processors.items()}
    if not states or any(state != "RUNNING" for state in states.values()):
        raise RuntimeError(f"Expected running NiFi processors, got {states}.")
    return states


def filter_provenance(flow, run_id):
    processor_id = flow.processors()["Keep active high-priority orders"]["id"]
    request = flow.request
    terms = {
        "ProcessorID": {"value": processor_id},
        "EventType": {"value": "ROUTE"},
        "Filename": {"value": f"work-orders-{run_id}-*.csv"},
    }
    query = request("POST", "/provenance", {"provenance": {"request": {
        "searchTerms": terms, "maxResults": 100,
    }}})["provenance"]
    path = f"/provenance/{query['id']}"
    try:
        for _ in range(15):
            if query["finished"]:
                break
            time.sleep(0.4)
            query = request("GET", path)["provenance"]
        if not query["finished"] or query["results"].get("errors"):
            raise RuntimeError(f"The NiFi provenance query did not complete: {query.get('results', {}).get('errors')}")
        events = {}
        for event in query["results"].get("provenanceEvents", []):
            event_id = event["eventId"]
            detail = request("GET", f"/provenance-events/{event_id}")["provenanceEvent"]
            if detail.get("relationship") == "matched":
                attributes = {item["name"]: item.get("value") for item in detail["attributes"]}
                events[attributes["filename"]] = {"records": int(attributes["record.count"]), "event_id": event_id}
        return events
    finally:
        request("DELETE", path)


def main():
    flow = DemoFlow(NiFi())
    check_runtime(flow)
    old_bulletins = {item["id"] for item in flow.bulletins()}
    folder = generate(Path("runs"))
    baseline = kafka_end_offset()
    drop(folder)
    print(f"Dropped {len(list(folder.glob('*.csv')))} CSV files. Run ID: {folder.name}", flush=True)
    verify_batch(flow, folder, baseline, old_bulletins)


def verify_batch(flow, folder, baseline, old_bulletins):
    expected_by_file = {}
    counts = {}
    for path in sorted(folder.glob("*.csv")):
        with path.open(newline="", encoding="utf-8") as stream:
            records = list(csv.DictReader(stream))
        selected = [row for row in records if row["status"] != "CLOSED" and row["priority"] in ("HIGH", "CRITICAL")]
        expected_by_file[path.with_suffix(".json").name] = selected
        counts[path.name] = {"in": len(records), "out": len(selected)}

    expected = [record for batch in expected_by_file.values() for record in batch]
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        failed = relevant_files(WINDOWS_INPUT.parent / "failed", folder.name)
        if failed:
            raise RuntimeError(f"NiFi wrote failed FlowFiles: {failed}; bulletins: {flow.bulletins()}")
        keys = archives(folder.name)
        end = kafka_end_offset()
        if len(keys) >= len(expected_by_file) and end >= baseline + len(expected):
            break
        time.sleep(2)
    else:
        raise RuntimeError(f"Timed out at {end - baseline} Kafka messages and {len(keys)} S3 objects. "
                           f"NiFi bulletins: {flow.bulletins()}")

    # Kafka transaction markers use offsets and are hidden from consumers.
    # Request one extra message so the comparison can detect duplicates.
    output = kafka("console-consumer", "--topic", TOPIC, "--partition", "0", "--offset", str(baseline),
                   "--command-property", "isolation.level=read_committed",
                   "--max-messages", str(len(expected) + 1), "--timeout-ms", "5000")
    messages = [line for line in output.splitlines() if line.strip()]
    actual = [json.loads(message) for message in messages]
    if not all(isinstance(record, dict) for record in actual):
        raise RuntimeError("Each Kafka message must contain a single JSON object.")
    if Counter(json.dumps(item, sort_keys=True) for item in actual) != Counter(json.dumps(item, sort_keys=True) for item in expected):
        raise RuntimeError("The consumed Kafka messages do not match the filter output.")

    actual_names = [Path(key).name for key in keys]
    if sorted(actual_names) != sorted(expected_by_file):
        raise RuntimeError(f"Unexpected archive object names: {keys}")
    for key in keys:
        if not re.match(r"^\d{4}-\d{2}-\d{2}/", key):
            raise RuntimeError(f"The archive object key is missing its UTC date prefix: {key}")
        archived = json.loads(mc("cat", f"demo/{BUCKET}/{key}"))
        if archived != expected_by_file[Path(key).name]:
            raise RuntimeError(f"{key} does not match the filtered CSV records.")

    pending = relevant_files(WINDOWS_INPUT, folder.name)
    if pending:
        raise RuntimeError(f"Input files are still pending: {pending}")
    provenance = filter_provenance(flow, folder.name)
    expected_counts = {name: totals["out"] for name, totals in counts.items() if totals["out"]}
    if {name: item["records"] for name, item in provenance.items()} != expected_counts:
        raise RuntimeError(f"QueryRecord provenance count mismatch: {provenance}, expected {expected_counts}.")
    states = check_runtime(flow)
    bulletins = flow.bulletins()
    new_errors = [item for item in bulletins if item["id"] not in old_bulletins and item["level"] == "ERROR"]
    if new_errors:
        raise RuntimeError(f"NiFi reported processor errors during the run: {new_errors}")
    evidence = {
        "run_id": folder.name, "group_id": flow.group_id, "per_file_counts": counts,
        "query_record_provenance": provenance,
        "kafka_count": len(actual), "kafka_offsets": [baseline, end], "kafka_sample": actual[:3],
        "archive_keys": keys, "processor_states": states, "bulletins": bulletins,
    }
    report = folder / "verification.json"
    report.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    for name, totals in counts.items():
        print(f"{name}: {totals['in']} CSV rows -> {totals['out']} filtered rows")
    print(f"Kafka: {len(actual)} JSON messages matched the expected records.")
    for message in messages[:3]:
        print(message)
    print(f"MinIO: {len(keys)} objects matched the expected file contents.")
    for key in keys:
        print(f"  s3://{BUCKET}/{key}")
    print(f"NiFi bulletins: {len(bulletins)} current; {len(new_errors)} new errors. Evidence: {report}")


if __name__ == "__main__":
    main()
