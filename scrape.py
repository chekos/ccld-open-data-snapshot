"""
Scrape CCLD (Community Care Licensing Division) licensing data for Alameda
County from CCLD's own statewide download, and save it as CSV files with
metadata.

Data source: the "Download Data" files on the CCLD Care Facility Search
(https://www.ccld.dss.ca.gov/carefacilitysearch/DownloadData), served by
  https://www.ccld.dss.ca.gov/transparencyapi/api/DownloadStateData?id=<file>
  - Child Care Centers:       id=ChildCareCenters
  - Family Child Care Homes:  id=CHILDCAREHOMEmorethan8 (homes licensed for
    more than 8 children; small homes are in neither CCLD bulk file)

The CHHS Open Data Portal copy of the same data (CKAN dataset
46ffcbdf-4874-4cc1-92c2-fb715e3ad014) stopped refreshing at its 2025-05-25
file; this download is current.

The output keeps the columns the CKAN feed had, so the CSVs read the same:
snake_case names, unpadded integers, and ISO "YYYY-MM-DDT00:00:00" dates. The
download carries no file date, so `file_date` is the date this scraper first
saw the current content: a scrape whose rows match the committed CSVs keeps
the committed file_date, and any change stamps today's date (UTC).

Uses only Python stdlib: urllib, json, csv, datetime, pathlib, time.
"""

import csv
import io
import json
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

RETRY_ATTEMPTS = 3
RETRY_BACKOFF = 5  # seconds; doubles on each retry

DOWNLOAD_URL = "https://www.ccld.dss.ca.gov/transparencyapi/api/DownloadStateData?id={id}"
COUNTY = "ALAMEDA"

DOWNLOADS = {
    "centers": "ChildCareCenters",
    "homes": "CHILDCAREHOMEmorethan8",
}

# Download header -> output column. The output columns are the ones the CKAN
# feed published; the download's visit, citation, and complaint columns are
# not kept.
COLUMNS = {
    "Closed Date": "closed_date",
    "County Name": "county_name",
    "Facility Address": "facility_address",
    "Facility Administrator": "facility_administrator",
    "Facility Capacity": "facility_capacity",
    "Facility City": "facility_city",
    "Facility Name": "facility_name",
    "Facility Number": "facility_number",
    "Facility State": "facility_state",
    "Facility Status": "facility_status",
    "Facility Telephone Number": "facility_telephone_number",
    "Facility Type": "facility_type",
    "Facility Zip": "facility_zip",
    "License First Date": "license_first_date",
    "Licensee": "licensee",
    "Regional Office": "regional_office",
}

# Columns written as unpadded integers, and columns written as ISO timestamps.
INTEGER_FIELDS = ("facility_number", "regional_office")
DATE_FIELDS = ("license_first_date", "closed_date")

DATA_DIR = Path(__file__).parent / "data"


def fetch_bytes(url: str) -> bytes:
    """Fetch a URL with retry logic for transient failures."""
    req = urllib.request.Request(url, headers={"User-Agent": "ccld-open-data-tracker/1.0"})
    delay = RETRY_BACKOFF
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(req, timeout=300) as resp:
                return resp.read()
        except (urllib.error.URLError, OSError) as exc:
            if attempt == RETRY_ATTEMPTS:
                raise
            print(f"  Request failed (attempt {attempt}/{RETRY_ATTEMPTS}): {exc}. Retrying in {delay}s...")
            time.sleep(delay)
            delay *= 2
    raise RuntimeError("unreachable")


def fetch_rows(download_id: str) -> list[dict]:
    """Fetch one statewide download and return its Alameda rows, normalized."""
    raw = fetch_bytes(DOWNLOAD_URL.format(id=download_id))
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
    missing = set(COLUMNS) - set(reader.fieldnames or [])
    if missing:
        raise RuntimeError(f"{download_id}: download is missing columns {sorted(missing)}")
    rows = []
    total = 0
    for record in reader:
        total += 1
        if (record.get("County Name") or "").strip().upper() != COUNTY:
            continue
        rows.append(normalize_row({out: record[src] for src, out in COLUMNS.items()}))
    print(f"  {len(rows)} Alameda rows of {total} statewide")
    return rows


def normalize_row(row: dict) -> dict:
    """Write zero-padded integers unpadded and M/D/YYYY dates as ISO timestamps.

    Values that do not match the expected shape pass through unchanged, so a
    publisher format change shows up in the diff instead of being dropped.
    """
    out = {key: (value.strip() if isinstance(value, str) else value) for key, value in row.items()}
    for field in INTEGER_FIELDS:
        value = out.get(field)
        if isinstance(value, str) and re.fullmatch(r"\d+", value):
            out[field] = str(int(value))
    for field in DATE_FIELDS:
        value = out.get(field)
        if isinstance(value, str) and value:
            try:
                parsed = datetime.strptime(value, "%m/%d/%Y")
            except ValueError:
                continue
            out[field] = parsed.strftime("%Y-%m-%dT00:00:00")
    return out


def compact_file_date(iso_date: str) -> str:
    """2026-12-11 -> 12112026, unpadded like the CKAN feed's file_date (5252025)."""
    return str(int(datetime.strptime(iso_date, "%Y-%m-%d").strftime("%m%d%Y")))


def read_committed(path: Path) -> list[dict]:
    """Rows of a committed CSV, or [] when there is none."""
    if not path.exists() or not path.read_text(encoding="utf-8").strip():
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def comparable(rows: list[dict]) -> list[dict]:
    """Rows as save_csv writes them, without file_date, for change detection."""
    return sorted(
        ({k: ("" if v is None else str(v)) for k, v in row.items() if k != "file_date"} for row in rows),
        key=lambda r: r.get("facility_number", ""),
    )


def save_csv(rows: list[dict], path: Path, sort_field: str = "facility_number") -> None:
    """Save rows to CSV sorted by sort_field, columns alphabetical."""
    columns = sorted({key for row in rows for key in row})
    rows_sorted = sorted(rows, key=lambda r: str(r.get(sort_field, "")))

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, quoting=csv.QUOTE_ALL, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows_sorted)


def load_existing(metadata_path: Path) -> dict:
    """Load existing metadata.json if it exists."""
    if metadata_path.exists():
        try:
            return json.loads(metadata_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            pass
    return {}


def main() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    metadata_path = DATA_DIR / "metadata.json"
    existing = load_existing(metadata_path)

    fetched = {}
    for table, download_id in DOWNLOADS.items():
        print(f"Fetching {download_id}...")
        fetched[table] = fetch_rows(download_id)
        if not fetched[table]:
            raise RuntimeError(f"{download_id}: no Alameda rows; refusing to overwrite data/{table}.csv")

    unchanged = all(
        comparable(rows) == comparable(read_committed(DATA_DIR / f"{table}.csv"))
        for table, rows in fetched.items()
    )
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    file_date = existing["file_date"] if unchanged and existing.get("file_date") else today
    print(f"file_date {file_date} ({'content unchanged' if unchanged else 'content changed'})")

    for table, rows in fetched.items():
        stamped = [{**row, "file_date": compact_file_date(file_date)} for row in rows]
        print(f"Saving data/{table}.csv ({len(stamped)} rows)...")
        save_csv(stamped, DATA_DIR / f"{table}.csv")

    metadata = {
        "scrape_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "centers_total": len(fetched["centers"]),
        "homes_total": len(fetched["homes"]),
        "file_date": file_date,
        "source": "CCLD Care Facility Search download (DownloadStateData)",
    }
    metadata_path.write_text(json.dumps(metadata, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("Saved data/metadata.json")

    print("\n--- Summary ---")
    for table in DOWNLOADS:
        was = existing.get(f"{table}_total")
        now = metadata[f"{table}_total"]
        print(f"{table:8}: {now}" + (f" (was {was}, change: {now - was:+d})" if was is not None else ""))


if __name__ == "__main__":
    main()
