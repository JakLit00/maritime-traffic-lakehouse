# Maritime Traffic Lakehouse

A Microsoft Fabric data engineering project that turns historical AIS vessel broadcasts and NOAA port boundaries into a lakehouse for analyzing observed traffic, vessel movement and port activity.

[![CI](https://github.com/JakLit00/maritime-traffic-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/JakLit00/maritime-traffic-lakehouse/actions/workflows/ci.yml?query=branch%3Amain)
[![Python 3.13](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![Fabric Runtime 2.0](https://img.shields.io/badge/Microsoft_Fabric-Runtime_2.0-107C10)](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0)
[![License MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Project at a glance

The project uses 37 consecutive UTC dates to answer three questions. Where did vessel observations concentrate? Which vessels and ports showed the most activity? How much of the source data supports reliable movement and session metrics? A five-page Power BI report presents the results alongside the data-quality checks.

| Result | Observed value |
|---|---:|
| Reporting window | 15 July–20 August 2024, 37 days |
| Source AIS rows | 364,035,198 |
| Accepted positions | 364,010,438 (99.9932%) |
| Rejected source rows | 24,760 |
| Distinct observed vessels | 54,952 |
| Active ports | 66 of 79 reference ports |
| Observed movement distance | 19.90 million nautical miles |
| Timed backfill | 33 additional days in 9 h 09 min 52 s of recorded parent wall time |
| Automated checks | 134 tests passed locally and in recorded CI at the report baseline |

## Architecture

~~~mermaid
flowchart LR
    AIS["NOAA AIS daily archive"] --> Ingest["Copy and validate AIS"]
    ENC["NOAA ENC port boundaries"] --> Snapshot["Fetch and validate port snapshot"]
    Ingest --> Landing["OneLake landing and manifests"]
    Snapshot --> Landing
    Landing --> Bronze["Bronze · source rows and lineage"]
    Bronze --> Silver["Silver · positions, movement and sessions"]
    Silver --> Gold["Gold · dimensions and analytical facts"]
    Gold --> Model["Direct Lake semantic model"]
    Model --> Report["Power BI report"]
    Backfill["Backfill pipeline"] -.-> Daily["Daily pipeline"]
    Daily -.-> Ingest
    Daily -.-> Silver
    Daily -.-> Gold
~~~

Fabric Data Factory sequences ingestion and PySpark notebooks. The schema-enabled Lakehouse stores Bronze, Silver and Gold as Delta tables in OneLake. The measured Fabric environment used Runtime 2.0, Spark 4.1.1 and Python 3.13. Local tests use Python 3.13, Java 21 and PySpark 4.1.2. Shapely provides polygon validation and spatial indexing.

## Engineering features

- **Verified ingestion.** AIS size, checksum and source metadata are checked before Bronze loading. Port files are hashed and the manifest is written after the snapshot is complete. Daily AIS batches carry stable source lineage and can reuse a matching Bronze load.
- **Deterministic event handling.** Silver validates MMSI, date and coordinates, rejects position conflicts, and resolves exact-position duplicates using a stable ranking. Movement status uses elapsed time and calculated speed.
- **Spatial matching and session reconstruction.** Shapely narrows point-in-polygon candidates. Previous-day anchors and closure evidence preserve visit and stop continuity across midnight. Gold allocates durations to the UTC dates on which they occurred.
- **Traceable reporting.** Daily Gold aggregates reconcile positions, movement, match outcomes and session counts. The model calculates weighted speeds and distinct vessel counts in the active filter context.

## Processing performance and data quality

Four days were available before the timed backfill. The backfill processed the remaining 33 days in order. All 33 child runs completed and their UTC execution intervals did not overlap. The median recorded child invocation was 16 min 10 s. The 9 h 09 min 52 s parent duration covers this 33-day execution. The capacity reading covers a broader observation window and includes other activity.

The pipeline classified 10,522 redundant duplicates and 14,238 conflicting-position rows. The accepted set contained 362,465,333 valid movement intervals, or 99.5755% of accepted positions. Acceptance measures compliance with the project’s validation rules. It does not measure receiver coverage or the accuracy of vessel transmissions. [Benchmark and validation details](docs/development-notes.md#historical-backfill-and-capacity)

## Analytics and Power BI

The Direct Lake model serves seven facts and three dimensions across **Maritime Overview**, **Vessel Activity**, **Port Intelligence**, **Vessel Track Explorer** and **Data Quality**. The report combines daily trends, port and vessel rankings, observed tracks and quality metrics. The track page uses hourly samples for one selected vessel. [Report guide and screenshots](docs/power-bi/README.md)

## Repository structure

| Path | Contents |
|---|---|
| [fabric/workspace/](fabric/workspace/) | Lakehouse, environment, notebooks, pipelines, semantic model and report definitions |
| [fabric/notebooks/validation/](fabric/notebooks/validation/) | Source feasibility notebooks |
| [config/fabric.json](config/fabric.json) | Descriptive Fabric configuration and saved pipeline defaults |
| [tests/unit/](tests/unit/) | Local Spark, notebook and definition checks |
| [docs/](docs/) | Business rules, implementation notes and report guide |

<details>
<summary>Run on Another Computer — Setup and Execution Guide</summary>

### 1. Run the local checks

Install Git, Python 3.13 and a JDK 21. Make Java available to the Spark launcher through `JAVA_HOME` and your path. An account with repository access is required while visibility is private.

~~~powershell
git clone https://github.com/JakLit00/maritime-traffic-lakehouse.git
Set-Location maritime-traffic-lakehouse
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m pytest tests/unit -v
~~~

### 2. Set up Fabric and bind the items

Use a Fabric capacity and a workspace with the permissions required for Git integration and item execution. Connect the workspace to `main` and the `fabric/workspace` directory. Review the incoming items before synchronizing. Several notebooks enforce the workspace name `maritime-traffic-dev` and Lakehouse name `maritime_lakehouse`. Gold checkpoints also use that workspace name. Use those exact names with the supplied implementation.

Verify that the Lakehouse is schema-enabled and can serve the `bronze`, `silver` and `gold` schemas. Confirm notebook Lakehouse bindings. Attach and publish `maritime_environment` with Runtime 2.0, the versioned compute settings and the Shapely environment library. Check that the Spark session uses UTC. Remap the anonymous HTTP connection for the [NOAA AIS archive](https://noaaocm.blob.core.windows.net/ais/csv2/csv2024/index.html), the Lakehouse sink, notebook and child-pipeline references, and the connection used by the backfill to invoke the daily pipeline. Git sync supplies definitions. Data, connections and permissions must be established in the target workspace. [Fabric Git integration](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/intro-to-git-integration)

### 3. Load reference data, then process dates serially

Run `pl_ingest_ports` with the intended `snapshot_date` and `batch_size` (stored default 3). Exact reproduction of the published figures requires the archived ENC snapshot dated `2026-12-08` and the original AIS inputs. Restore that snapshot with its manifest before processing if available. A fresh request to ENC gives current geometry. Label any fresh snapshot with its actual collection date and use that value consistently in subsequent runs.

Start `pl_maritime_daily` with explicit `processing_date=2024-07-15`, the chosen `snapshot_date` and `calendar_year=2024`. Verify landing and Bronze, then Silver and Gold for the day. Process July 16–18 in order to reproduce the original initial state. For the remaining interval, call `pl_maritime_backfill` with `start_date=2024-07-19`, `end_date=2024-08-20`, the same snapshot and `calendar_year=2024`. Both ends are inclusive. The saved backfill end default is August 18. Do not start overlapping daily or backfill runs.

After failure, inspect Monitoring Hub and determine which activities and Delta tables committed. Check source and snapshot identity, the previous completed day, visit and stop state and the Gold outputs before resuming the first incomplete date. A historical change can invalidate later sessions. Stop and plan a chronological rebuild of dependent dates if inputs or historical fragments changed.

### 4. Open and validate the report

Confirm that all ten Gold tables are visible. Rebind the Direct Lake expression to the target OneLake Lakehouse and verify the report binds to the imported model. Refresh the semantic model so it reflects the loaded Delta tables. Check date bounds, counts, distance and the selected vessel from the report guide. Verify Azure Maps availability and permissions in the target tenant. Clean-room cloud deployment has not been demonstrated from these instructions.

</details>

## Testing and scope

GitHub Actions runs dependency checks, Ruff lint and formatting, and pytest on Python 3.13 and Java 21. The suite exercises local Spark transformations and exported definitions. The recorded Fabric run supplies separate evidence for cloud execution.

AIS coverage is incomplete. A visit is inferred from observations inside a port boundary and may be open or lack entry and exit evidence. Stops and distances are derived from observable intervals. The reference boundaries were captured in 2026 and applied to 2024 observations. The [business rules](docs/business-logic.md#known-limitations) describe empty-session handling and rounding at grid boundaries.

## Data sources and license

AIS source data comes from NOAA Office for Coastal Management’s 2024 Nationwide AIS release via Marine Cadastre. Port delineations come from NOAA Office of Coast Survey’s ENC Direct to GIS. The project is for historical analysis and portfolio demonstration. Consult the source terms before redistributing data or map content. [NOAA AIS metadata](https://www.fisheries.noaa.gov/inport/item/73064) · [NOAA AIS usage FAQ](https://coast.noaa.gov/data/marinecadastre/ais/faq.pdf) · [NOAA ENC Direct to GIS](https://nauticalcharts.noaa.gov/learn/encdirect/) · [Port delineation service](https://encdirect.noaa.gov/arcgis/rest/services/ports_delineation/ports_delineation/MapServer)

Project code is available under the [MIT License](LICENSE). NOAA source data, Azure Maps imagery and other third-party assets remain subject to their respective terms.

## Documentation

- [Business logic and KPI definitions](docs/business-logic.md)
- [Development notes and benchmark evidence](docs/development-notes.md)
- [Power BI model and report guide](docs/power-bi/README.md)
