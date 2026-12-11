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
from tempfile import TemporaryDirectory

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

landing_path = (
    f"Files/landing/ais/"
    f"year={parsed_date:%Y}/month={parsed_date:%m}/day={parsed_date:%d}"
)

file_path = f"{landing_path}/{file_name}"
manifest_path = f"{landing_path}/manifest.json"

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
    fs = notebookutils.fs

    if not fs.exists(file_path):
        if fs.exists(manifest_path):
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

    files = [
        item
        for item in fs.ls(landing_path)
        if item.name == file_name and item.isFile
    ]

    if len(files) != 1:
        raise RuntimeError("Expected exactly one AIS source file")

    file_size = files[0].size

    if file_size != source_size:
        raise RuntimeError("File size validation failed")

    checksum = hashlib.md5(usedforsecurity=False)

    # Bypass the cached Lakehouse mount.
    with TemporaryDirectory() as temp_dir:
        local_file = Path(temp_dir) / file_name

        if not fs.cp(file_path, local_file.as_uri(), False):
            raise RuntimeError("Temporary AIS file copy failed")

        if local_file.stat().st_size != source_size:
            raise RuntimeError("Temporary file size mismatch")

        with local_file.open("rb") as file:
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

    # Reject upstream changes to an already validated source version.
    if fs.exists(manifest_path):
        existing = json.loads(fs.head(manifest_path))

        for key, value in metadata.items():
            if existing.get(key) != value:
                raise RuntimeError(f"Manifest mismatch: {key}")
    else:
        metadata["validated_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        if not fs.put(
            manifest_path,
            json.dumps(metadata, indent=2),
            False,
        ):
            raise RuntimeError("Manifest write failed")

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
