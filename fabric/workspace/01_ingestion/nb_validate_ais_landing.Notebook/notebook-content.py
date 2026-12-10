# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa",
# META       "default_lakehouse_name": "maritime_lakehouse",
# META       "default_lakehouse_workspace_id": "aaf34403-f8a2-492f-8cce-3c9811c8cb23",
# META       "known_lakehouses": [
# META         {
# META           "id": "1e5f49e5-6dc5-4e7e-850e-f38de8204faa"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "9f78aa10-4916-b44f-4155-d408e84faffc",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

processing_date = "2024-07-15"
validation_mode = "preflight"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import base64
import hashlib
import json

from datetime import date, datetime, timezone
from pathlib import Path

import requests

parsed_date = date.fromisoformat(processing_date)

if parsed_date.year != 2024 or parsed_date.isoformat() != processing_date:
    raise ValueError("Expected a date in 2024 using YYYY-MM-DD format")

if validation_mode not in {"preflight", "postcopy"}:
    raise ValueError("Invalid validation mode")

file_name = f"ais-{processing_date}.csv.zst"

source_url = (
    "https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/"
    f"{file_name}"
)

landing_path = Path(
    f"/lakehouse/default/Files/landing/ais/"
    f"year={parsed_date:%Y}/month={parsed_date:%m}/day={parsed_date:%d}"
)

file_path = landing_path / file_name
manifest_path = landing_path / "manifest.json"

# Prevent processing against an incorrectly attached lakehouse.
context = notebookutils.runtime.context

if (
    context["defaultLakehouseName"] != "maritime_lakehouse"
    or context["defaultLakehouseWorkspaceId"] != context["currentWorkspaceId"]
):
    raise RuntimeError("Unexpected default lakehouse context")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def validate_landing():
    # Only preflight may report a missing file as a valid routing outcome.
    if not file_path.exists():
        if manifest_path.exists():
            raise RuntimeError("Manifest exists but source file is missing")

        if validation_mode == "postcopy":
            raise FileNotFoundError(file_path)

        return {
            "status": "MISSING",
            "processing_date": processing_date,
        }

    response = requests.head(
        source_url,
        timeout=30,
        allow_redirects=True,
    )
    response.raise_for_status()

    source_size = int(response.headers["Content-Length"])
    source_md5 = response.headers.get("Content-MD5")
    source_etag = response.headers.get("ETag")

    if not source_md5 or not source_etag:
        raise RuntimeError("Required source metadata is missing")

    file_size = file_path.stat().st_size

    if file_size != source_size:
        raise RuntimeError("File size validation failed")

    # Match the upstream checksum for transfer integrity, not authentication.
    checksum = hashlib.md5(usedforsecurity=False)

    with file_path.open("rb") as file:
        while chunk := file.read(8 * 1024 * 1024):
            checksum.update(chunk)

    destination_md5 = base64.b64encode(
        checksum.digest()
    ).decode("ascii")

    if destination_md5 != source_md5:
        raise RuntimeError("MD5 validation failed")

    metadata = {
        "source": "NOAA AIS",
        "source_url": source_url,
        "processing_date": processing_date,
        "file_name": file_name,
        "size_bytes": file_size,
        "content_md5": destination_md5,
        "source_etag": source_etag,
        "source_last_modified": response.headers.get("Last-Modified"),
    }

    # Reject upstream changes instead of silently replacing a validated source version.
    if manifest_path.exists():
        existing = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        for key, value in metadata.items():
            if existing.get(key) != value:
                raise RuntimeError(f"Manifest mismatch: {key}")
    else:
        metadata["validated_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        manifest_path.write_text(
            json.dumps(metadata, indent=2),
            encoding="utf-8",
        )

    return {
        "status": "VALID",
        "processing_date": processing_date,
        "size_bytes": file_size,
        "content_md5": destination_md5,
    }


result = validate_landing()

print(json.dumps(result, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
