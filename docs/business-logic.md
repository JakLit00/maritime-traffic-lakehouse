# Maritime traffic business logic

The Lakehouse measures observed vessel movement, traffic concentration and activity in reference port areas. Daily AIS position broadcasts are the source evidence. Each position represents one observation at a UTC instant. A movement interval connects two accepted observations for the same vessel. Visits and stops are sessions reconstructed from those intervals.

## Source and grain

AIS arrives in one compressed CSV per processing day. Bronze preserves source fields and records processing date, source path, checksum, ETag and load metadata. The dated port snapshot contains 79 polygons or multipolygons from seven NOAA layers in WGS 84. Each port key combines its source layer and object IDs. Matching retains the snapshot and source lineage.

## Position validation and identity

~~~mermaid
flowchart TD
    Raw["Raw AIS row"] --> Required{"Valid MMSI, UTC date and coordinates?"}
    Required -->|No| Invalid["Invalid required fields"]
    Required -->|Yes| Key["Group by MMSI and UTC timestamp"]
    Key --> Conflict{"Different coordinate pairs?"}
    Conflict -->|Yes| Rejected["Reject every row for the conflicting key"]
    Conflict -->|No| Rank["Rank by navigation completeness, hash and payload"]
    Rank --> Accepted["Accept first row"]
    Rank --> Duplicates["Count remaining rows as duplicates"]
~~~

A position requires a nine-digit MMSI, a timestamp on the processing date and finite latitude and longitude within ±90° and ±180°. Invalid optional fields become null. SOG must be nonnegative and finite, course is in `[0, 360)`, and heading is in `[0, 359]`. A valid high raw SOG can be flagged separately from movement classification. For nonconflicting rows at the same event key, the ranking favors greater completeness across SOG, course and heading, followed by ascending SHA-256 and the raw payload string.

Vessel identity is keyed by MMSI. Silver selects one daily representative row by static attribute completeness and then latest timestamp. It records conflicting attributes separately. Gold uses the latest daily representative across the available period. Filtering by vessel type uses this latest recorded classification throughout the history.

## Movement, port visits and stops

~~~mermaid
flowchart TD
    Positions["Accepted AIS positions"] --> Movement["Build intervals using the preceding position"]
    Positions --> Match["Match points to NOAA port polygons"]
    Movement --> Visit["Join valid intervals and unique same-port matches"]
    Match --> Visit
    Movement --> Stop["Find consecutive valid stationary intervals"]
    Match --> Place["Classify stationary location"]
    Stop --> Place
    Visit --> State["Consolidate daily fragments across midnight"]
    Place --> State
    State --> Serving["Allocate starts, exits and duration to Gold dates"]
~~~

Movement uses the latest preceding accepted position, including a previous-day anchor if present. The job represents the interval by its ending observation. Distance uses Haversine with mean Earth radius 6,371,008.8 m. A nautical mile is 1,852 m. Inferred speed in knots is interval distance in nautical miles multiplied by 3,600 and divided by elapsed seconds.

| Precedence | Movement status | Rule |
|---:|---|---|
| 1 | `NO_PREVIOUS_POSITION` | Previous observation is unavailable. |
| 2 | `INVALID_INTERVAL` | Elapsed time is zero or negative. |
| 3 | `TIME_GAP` | Elapsed time exceeds 1,800 seconds. |
| 4 | `EXCESSIVE_SPEED` | Inferred speed exceeds 50 knots. |
| 5 | `VALID` | Remaining intervals. Exactly 1,800 seconds or 50 knots can qualify. |

Port matching uses a Shapely spatial index followed by an exact intersection test. Boundary points are included. Multiple polygon parts of one port count once. A unique hit is `MATCHED`, no hits is `OUTSIDE_PORT`, and different ports covering the same point yield `AMBIGUOUS` with no assigned port.

| Session | Continuation and qualification |
|---|---|
| Port visit | Consecutive uniquely matched points at the same port linked by valid movement. A newly matched point can start a zero-duration visit. Qualification requires at least 300 observed seconds. An outside-to-matched valid transition supports observed entry, and the reverse supports observed exit. |
| Vessel stop | Consecutive valid intervals with positive elapsed time, both endpoint SOG values ≤0.5 knots and inferred speed ≤0.5 knots. Missing speed fails the stationary predicate. Qualification requires at least 900 observed seconds. Spatial evidence classifies the consolidated stop as `IN_PORT`, `OUTSIDE_PORT`, `AMBIGUOUS` or `MIXED`. |

Previous-day anchors carry open session identities across midnight. Closure-only fragments resolve preceding state without adding unsupported duration. Session counts belong to the start date. Observed exits use the end-evidence date. Durations split at UTC midnight, and later qualification may update earlier date aggregates. The last day can contain open sessions.

## Spatial density and sampled tracks

Density uses 0.1° angular cells in WGS 84. Gold assigns accepted observations to a grid ID, aggregates counts and speed components, and serves the cell centre. The map shows broadcast concentration and cell areas vary with latitude.

Vessel Track Explorer takes the latest accepted observation per MMSI and occupied UTC hour. Track IDs break at day boundaries, invalid intervals and longitude jumps above 180°. Points are ordered by UTC hour within each track. This yields a sampled display of observed positions with shorter fragments potentially reduced to one point.

## Gold analytical model and KPIs

| Output | Grain / business key |
|---|---|
| `dim_date` | Calendar day / date key |
| `dim_vessel` | Vessel / MMSI |
| `dim_port` | Port in the selected reference snapshot / port ID |
| `fact_daily_traffic`, `fact_data_quality` | Processing date |
| `fact_port_activity` | Processing date and port ID |
| `fact_port_visits` | Consolidated visit / visit ID |
| `fact_spatial_density` | Processing date and grid ID |
| `fact_vessel_activity` | Processing date and MMSI |
| `fact_vessel_track` | Processing date, MMSI and UTC hour |

| KPI | Calculation |
|---|---|
| AIS observations | Accepted position rows. Source rows = accepted + duplicates + conflicting rows + invalid required rows. |
| Acceptance rate | Accepted positions divided by source rows. |
| Valid movement rate | Valid movement intervals divided by accepted positions. Positions lacking a usable prior interval remain in the denominator. |
| Unique vessels, active ports | Distinct MMSIs with observed activity and distinct ports with uniquely matched observations in the current filter context. |
| Observed distance | Sum of valid Haversine interval distances. |
| Weighted average SOG | Sum of valid reported SOG readings divided by the non-null recorded SOG count. |
| Port occupancy | Allocated observed vessel-seconds inside ports divided by 3,600. Concurrent vessels contribute independently. |
| Qualified visits and stops | Sessions meeting the duration thresholds. Counts use start date and can change as a session continues. |

Distinct totals are recomputed under report filters. Summing distinct daily counts can count the same vessel or port more than once. See [model relationships and navigation](power-bi/README.md#semantic-model) for the applicable filter paths.

## Known limitations

- Receiver coverage and broadcast frequency affect counts. Observed intervals estimate great-circle displacement. Visits infer presence within geometry, stops infer stationarity and sampled tracks approximate movement. AIS alone does not establish berthing or operational port capacity.
- The December 2026 port snapshot is used with 2024 observations. Spatial matching reflects those saved boundaries, and angular grid cells have unequal areas.
- Current Silver session guards can reject a valid day that produces zero visit or stop fragments, or the following day when preceding fragments are empty. The recorded 33-day execution completed. The guard behavior still applies to other input.
- Binary floating-point cell indexing can assign an observation on an exact decimal boundary to a neighboring cell. Total observations still reconcile.
- Historical writes are separate Delta transactions. The session guards can reject changed historical fragments after an upstream table has committed. Processing and recovery require a single chronological sequence.
