"""Part 1 (Anmol): Local landing zone (simulates Cloud Storage raw/quarantine/curated)."""

import hashlib
import shutil
from datetime import datetime
from pathlib import Path
import pandas as pd

SOURCE_DIR = Path("source_data")
STORAGE_DIR = Path("storage")
RAW_DIR = STORAGE_DIR / "raw"
QUARANTINE_DIR = STORAGE_DIR / "quarantine"
CURATED_DIR = STORAGE_DIR / "curated"
MANIFEST_PATH = STORAGE_DIR / "manifest.csv"


def file_checksum(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def land_files(batch_id: str = "batch_001", ingestion_date: str = "2026-12-30"):
    for d in [RAW_DIR, QUARANTINE_DIR, CURATED_DIR]:
        d.mkdir(parents=True, exist_ok=True)

    rows = []
    for src_file in sorted(SOURCE_DIR.iterdir()):
        if not src_file.is_file():
            continue
        source_name = src_file.stem
        target_dir = RAW_DIR / source_name / f"ingestion_date={ingestion_date}" / f"batch_id={batch_id}"
        target_dir.mkdir(parents=True, exist_ok=True)
        dest = target_dir / src_file.name
        shutil.copy2(src_file, dest)

        rows.append({
            "source": source_name,
            "file_name": src_file.name,
            "raw_path": str(dest),
            "batch_id": batch_id,
            "ingestion_date": ingestion_date,
            "checksum_md5": file_checksum(dest),
            "size_bytes": dest.stat().st_size,
            "ingested_at": datetime.now().isoformat(timespec="seconds"),
            "state": "LANDED",
        })

    pd.DataFrame(rows).to_csv(MANIFEST_PATH, index=False)
    print(f"Landed {len(rows)} files into '{RAW_DIR}/' and saved manifest '{MANIFEST_PATH}'.")
    return rows


if __name__ == "__main__":
    land_files()
