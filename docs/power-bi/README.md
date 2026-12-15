# Maritime Traffic Intelligence · Power BI

The report lets readers compare observed AIS traffic, vessel activity, port activity and data quality for 15 July–20 August 2024. The semantic model uses Direct Lake over the Gold Delta tables in the Fabric Lakehouse. The repository holds the native TMDL model and PBIR report definitions. [Versioned Power BI definitions](../../fabric/workspace/07_power_bi/)

## Semantic model

Ten tables, 12 active relationships and 66 DAX measures are defined in the export. Filters flow from the one-side dimensions to facts. All facts use the date dimension, and the visit-level fact uses the visit start date. Durations shown in daily activity facts are allocated to the UTC dates on which they occurred. [Microsoft Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview)

~~~mermaid
flowchart LR
    Date["dim_date"] --> Daily["fact_daily_traffic"]
    Date --> Quality["fact_data_quality"]
    Date --> Grid["fact_spatial_density"]
    Date --> PortActivity["fact_port_activity"]
    Date --> Visits["fact_port_visits"]
    Date --> VesselActivity["fact_vessel_activity"]
    Date --> Track["fact_vessel_track"]
    Port["dim_port"] --> PortActivity
    Port --> Visits
    Vessel["dim_vessel"] --> Visits
    Vessel --> VesselActivity
    Vessel --> Track
~~~

| Measure | Interpretation |
|---|---|
| AIS Observations and Observed Distance | Sum of accepted positions and sum of valid movement distance, respectively. |
| Unique Vessels and Active Ports | Distinct MMSIs with observed activity and distinct ports with matched observations in the active context. |
| Average SOG | Ratio of reported speed sum to count of non-null readings. The track trend uses only sampled observations. |
| Qualified Port Visits and Qualified Vessel Stops | Counts of sessions meeting their observed-duration thresholds, attributed to the start date. |
| Port Occupancy Hours | Sum of observed in-port vessel-seconds divided by 3,600. Concurrent vessels contribute independently. |
| Acceptance Rate and Valid Segment Rate | Accepted positions over source rows, and valid movement intervals over accepted positions. Zero-denominator ratios can be blank. |

Distinct results and ratios are recalculated in their filter context. Date filters apply across the model. The port dimension filters port activity and visit records. The vessel dimension filters vessel activity, visit records and sampled tracks. See [business logic](../business-logic.md#gold-analytical-model-and-kpis) for grain and threshold definitions.

## Report navigation and filtering

The report has five pages with 11 visuals each, including page navigation and a date slicer. At `b599468`, all five date slicers share the `calendar_date` sync group and store slicer bounds of 15 July through 20 August 2024. Those bounds constrain the slicers. The saved revision also opens the filter pane, stores Vessel Activity matrix expansion and changes Overview map style, centre and zoom. Screenshots are recorded views of the report. Visual defaults below describe the serialized definitions.

### 1. Maritime Overview

Four cards show accepted AIS observations, unique vessels, active ports and observed distance. A heatmap shows the 10,000 grid cells ranked highest by observation count. Daily charts show traffic and spatial match outcomes, with a separate breakdown of observed vessels by type.

![Maritime Overview with traffic cards, grid heatmap and daily trends](assets/01-maritime-overview.png)

### 2. Vessel Activity

Compare distinct vessels, fleet distance, weighted average SOG and qualified stops. The distance chart ranks the top 10 MMSIs. The activity matrix shows the top 100 by the same metric. The vessel type slicer uses the latest observed classification in the model.

![Vessel Activity with distance ranking, weighted speed and MMSI matrix](assets/02-vessel-activity.png)

### 3. Port Intelligence

Review active ports, qualified visits, observed entries and occupancy hours. Azure Maps markers are sized by matched observations, the bar chart ranks top 10 ports by qualified visits, and the table lists consolidated visit records. The port slicer lets readers explore a single port or subset.

![Port Intelligence with port activity map, visit ranking and records table](assets/03-port-intelligence.png)

### 4. Vessel Track Explorer

Select a single MMSI to show sampled positions, track segments, vessel distance and weighted speed. The map uses path ID and point order to draw separate segments. A speed trend and position table use hourly samples. The distance and weighted average SOG cards use the vessel activity fact and therefore cover more than the sample. Saved single-selection and `HASONEVALUE` filters govern the analytical visuals.

![Vessel Track Explorer with an example vessel track and hourly speed](assets/04-vessel-track-explorer.png)

### 5. Data Quality

Source rows, rejected rows, acceptance rate and valid segment rate support interpretation of the dataset. Charts show rejection causes, missing navigation attributes, movement classification and spatial outcomes. The cards summarize the chosen period, and rates use the relevant populations described above.

![Data Quality with acceptance, rejection and movement status breakdowns](assets/05-data-quality.png)

## Validation and interpretation

The recorded full-range checks compared SQL and DAX totals for 26 figures. They included 364,010,438 AIS observations, 54,952 vessels, 66 active ports, 887,984 port visits and 14,480,466 sampled track points. July and August values reconciled to additive full-range totals. The saved results also include checks of selected port and vessel filter contexts. The checks do not cover every interaction, ranking tie, filter combination or report latency.

The heatmap can change with zoom and emphasizes broadcast concentration. For track paths, time gaps, changes of day and invalid intervals can break the displayed line. Separate tracks can reflect segmentation within a single trip. A visit measures observed presence in a reference geometry. Occupancy measures observed vessel-hours. [Development and validation notes](../development-notes.md#tests-and-analytical-validation)

Map screenshots are reproduced as captured with their visible Azure Maps, TomTom and OpenStreetMap notices. Microsoft product screen shot(s) reprinted with permission from Microsoft Corporation. Map content remains subject to provider terms. [Microsoft Azure Maps terms](https://www.microsoft.com/licensing/terms/productoffering/MicrosoftAzure/MCA) · [TomTom product attribution](https://download.tomtom.com/open/legal/third-party-product-terms-eula-2024-09.pdf) · [OpenStreetMap copyright](https://www.openstreetmap.org/copyright)
