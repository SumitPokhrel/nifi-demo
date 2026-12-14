"""Write batches of synthetic maintenance CSVs and optionally hand them to NiFi."""

import argparse
import csv
import os
import random
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

WINDOWS_INPUT = Path("/mnt/c/nifi-demo/input")
FIELDS = (
    "order_id", "timestamp", "site", "equipment_type", "priority", "status",
    "estimated_hours", "technician_id",
)


def generate(output, files=3, rows=100, seed=42):
    if files < 1 or rows < 1:
        raise ValueError("File and row counts must be positive.")
    timestamp = datetime.now(UTC).replace(microsecond=0)
    run_id = f"{timestamp:%Y%m%dT%H%M%SZ}-{uuid4().hex[:8]}"
    folder = output / run_id
    folder.mkdir(parents=True)
    rng = random.Random(seed)
    for index in range(1, files + 1):
        name = f"work-orders-{run_id}-{index:02d}.csv"
        with (folder / name).open("x", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(FIELDS)
            for row in range(1, rows + 1):
                writer.writerow((
                    f"WO-{run_id}-{index:02d}-{row:03d}",
                    (timestamp - timedelta(minutes=rng.randrange(7 * 24 * 60))).isoformat(),
                    rng.choice(("NORTH", "SOUTH", "EAST", "WEST")),
                    rng.choice(("PUMP", "CONVEYOR", "GENERATOR", "HVAC", "COMPRESSOR")),
                    rng.choices(("LOW", "MEDIUM", "HIGH", "CRITICAL"), (30, 35, 25, 10))[0],
                    rng.choices(("OPEN", "IN_PROGRESS", "CLOSED"), (50, 25, 25))[0],
                    f"{rng.randrange(2, 49) / 4:.2f}",
                    f"TECH-{rng.randint(1, 24):03d}",
                ))
    return folder


def drop(folder, destination=WINDOWS_INPUT):
    destination.mkdir(parents=True, exist_ok=True)
    for path in sorted(folder.glob("*.csv")):
        temporary = destination / (path.name + ".part")
        shutil.copyfile(path, temporary)
        os.replace(temporary, destination / path.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("runs"))
    parser.add_argument("--files", type=int, default=3)
    parser.add_argument("--rows", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--drop", action="store_true", help="Also drop the files into the Windows input folder.")
    args = parser.parse_args()
    folder = generate(args.output, args.files, args.rows, args.seed)
    if args.drop:
        drop(folder)
    print(f"Generated {args.files} CSVs with {args.files * args.rows} rows in {folder}")
