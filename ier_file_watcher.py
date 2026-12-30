"""Watch only completed, hash-verified IER batches (no baseline writes)."""
import csv
import json
import time
from pathlib import Path
from phase2_ier.ier_generate_refresh import NAMES, digest, verify

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "ier_data"
BATCHES = ROOT / "ier_batches"

def check_batch(batch, data=DATA, batches=BATCHES):
    if batch not in (1, 2):
        raise ValueError("Batch must be 1 or 2")
    folder = batches / f"R{batch}"
    hashes = {name: digest(data / name) for name in NAMES}
    manifest = verify(folder, hashes)
    if manifest["batch_id"] != f"R{batch}" or manifest["validation"] != "passed":
        raise ValueError("Invalid batch manifest")
    if set(manifest["counts"]) != set(NAMES[1:]) or set(manifest["sha256"]) != set(NAMES[1:]):
        raise ValueError("Unexpected manifest file list")
    if manifest["period_start"] != f"2026-{batch:02d}-01" or manifest["period_end"] != ("2026-01-31" if batch == 1 else "2026-02-28"):
        raise ValueError("Unexpected batch period")
    if batch == 2:
        verify(batches / "R1", hashes)
        if manifest["previous_manifest_sha256"] != digest(batches / "R1" / "manifest.json"):
            raise ValueError("R1 manifest changed")
    elif manifest["previous_manifest_sha256"] is not None:
        raise ValueError("Unexpected previous batch")
    for name in NAMES[1:]:
        with (folder / name).open(encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            header = next(reader)
            with (data / name).open(encoding="utf-8-sig", newline="") as base:
                if header != next(csv.reader(base)):
                    raise ValueError(f"Header mismatch: {name}")
            count = sum(1 for row in reader)
        if count != manifest["counts"][name] or count <= 0:
            raise ValueError(f"Row count mismatch: {name}")
    return {"batch": batch, "manifest_hash": digest(folder / "manifest.json"),
            "counts": manifest["counts"]}

def wait_for_batch(batch, timeout=60):
    deadline = time.monotonic() + timeout
    while not (BATCHES / f"R{batch}" / "READY").is_file():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"READY marker missing for R{batch}")
        time.sleep(1)
    result = check_batch(batch)
    print("File watcher verified:", json.dumps(result))
    return result
