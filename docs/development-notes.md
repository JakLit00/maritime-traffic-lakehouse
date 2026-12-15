# Development notes

## Source investigation and architecture

The project needed one historical dataset that supported daily analysis, stateful vessel movement and enrichment with port geography. The [source feasibility notebooks](../fabric/notebooks/validation/) inspected NOAA’s daily AIS archive and the seven regional layers of the ENC port delineation service. A July 15 feasibility sample contained 9,842,280 records. Spark could read the Zstandard-compressed CSV directly, which kept decompression inside the normal ingest path. The historical workload used 37 dates from the available 2024 archive.

Fabric kept the job, storage and report close to the data. A schema-enabled Lakehouse separates source records, validated events and analytical facts in Delta. The measured trial used Fabric Runtime 2.0 with Spark 4.1.1 and Python 3.13.11. The saved environment enables the Native Execution Engine, allocates 2–9 executors dynamically and sets `spark.highConcurrency.max` to 20. Both driver and executors are configured at 8 cores and 56 GB. Shapely 2.2.0 is declared in the Environment library file. [Saved Fabric inventory](../config/fabric.json) · [Fabric Runtime 2.0](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0)

## Integrity, spatial matching and session state

AIS preflight checks the landing file against source metadata and routes a missing file to Copy Data. Post-copy validation checks bytes, MD5 and manifest consistency before Bronze. During a July 17 development run the file copy succeeded but a notebook could not immediately find the file through the mounted path. Landing and Bronze checks were switched to `notebookutils.fs`. Checksum verification streams the copied file from temporary storage. The subsequent validated run confirmed file size and checksum. The root cause of the earlier visibility issue was not established.

Ports are acquired independently. The ingestion notebook checks layer object IDs and feature counts, records per-file SHA-256 and writes the snapshot manifest last. Silver validates geometry and builds a Shapely STRtree from broadcast port reference data. Exact intersections distinguish unique, outside and ambiguous hits. Bronze and Silver use per-date or per-snapshot lineage. An earlier per-row Bronze checksum was removed after file-level integrity and deterministic source lineage proved sufficient for the ingestion contract.

Movement uses the latest accepted position from the previous day where available. Visit and stop reconstruction persists daily fragments so open sessions can carry forward and later evidence can revise Gold aggregates. A development failure involving Spark checkpoint blocks led to explicit persistence and materialization of intermediate state before dependent calculations. A historical day can only be replayed safely when inputs and dependent state agree. See [business rules and operational limits](business-logic.md#known-limitations).

## Daily processing and backfill

The reference snapshot must be ready before processing dates. The daily DAG runs Bronze after AIS validation, then prepares Silver positions, vessel attributes, movement, spatial matches and session outputs. Gold reconciles traffic, quality and downstream analytical facts. The backfill calls the same daily pipeline once per date and waits for completion before advancing. [Pipeline definitions](../fabric/workspace/05_pipelines/)

~~~mermaid
flowchart LR
    Range["Validate and initialize date range"] --> Daily["Invoke daily pipeline and wait"]
    Daily --> Outcome{"Daily result"}
    Outcome -->|Success| Advance["Advance date"]
    Advance --> Continue{"More dates?"}
    Continue -->|Yes| Daily
    Continue -->|No| Complete["Complete"]
    Outcome -->|Failure| Fail["Set failure state and fail parent"]
~~~

The saved parent has a 24-hour Until timeout and a 12-hour child invocation timeout. The export validates date order and has explicit failure handling. Successful execution is evidenced by the recorded backfill. Timeout and cancellation behavior were inspected in the definition. After interruption, check committed dates and tables before manually resuming. Each invocation has its own execution state, so independent overlapping launches must be avoided.

## Historical backfill and capacity

The first four dates, July 15–18, were already loaded. The recorded execution added July 19–August 20, inclusive. All 103 activity records succeeded, with 33 distinct completed child runs and no overlaps. The saved end-date default is August 18. The observed child coverage gives the actual end date.

| Metric | Recorded value | Measurement |
|---|---:|---|
| Parent wall time | 9 h 09 min 52 s | Recorded full 33-day parent execution |
| Median child invocation | 16 min 10 s | Exported activity-display durations |
| Mean / P95 invocation | 16 min 37 s / 21 min 30 s | Exported activity-display durations |
| Total child timestamp duration | 8 h 58 min 14 s | Sum of UTC completion minus start times |
| Accepted positions added | 324,704,952 | Final accepted count less the first four days |
| Approximate accepted throughput | 9,842 rows/s | Added accepted positions divided by parent wall time |

Early daily measurements included 45 min 32 s on the baseline and 18 min 03 s on the later tuned run. Workloads and settings differed. Optimization included session reuse, Native Execution Engine, changing the minimum executor count from one to two, avoiding redundant ingestion work and reusing valid Bronze batches. The timings are an observed before-and-after comparison across runs with different workloads. Individual optimization effects were not isolated.

The available Fabric Capacity Metrics capture shows **3.20% average utilization**, **13.92% peak utilization**, **1,252,244.8111 CU-s** (347.85 CU-h) and **zero rejected operations** in the displayed view. The utilization chart spans December 8–14 and the item table is labeled 14 days. The view includes activity beyond the backfill. These figures describe the displayed capacity window and cannot be used to calculate backfill-only cost. [Fabric Capacity Metrics compute page](https://learn.microsoft.com/en-us/fabric/enterprise/metrics-app-compute-page)

## Tests and analytical validation

The suite includes local Spark fixtures, mocked ingestion and integrity checks, notebook syntax and metadata checks, and assertions for daily pipeline routing. A local run passed 134 tests on Python 3.13, Java 21 and PySpark 4.1.2. Recorded GitHub Actions run 49348151427 passed the same 134 tests on implementation baseline `b599468`. The workflow also ran dependency checks and Ruff. [Recorded CI run](https://github.com/JakLit00/maritime-traffic-lakehouse/actions/runs/49348151427)

The final 37-day SQL checks reconciled 364,035,198 source rows into 364,010,438 accepted and 24,760 rejected. Movement statuses reconciled to accepted observations. The daily traffic, vessel and grid aggregates reconciled on the checked keys and metrics, and the checked Gold fact keys had no duplicate groups. The Power BI totals agreed with the recorded SQL comparisons for the checked figures, including visits, stops, matched observations and observed distance. This is aggregate and targeted key evidence. A row-by-row lineage check, fresh workspace deployment and report latency measurement were outside the recorded validation. [Power BI validation and interpretation](power-bi/README.md#validation-and-interpretation)
