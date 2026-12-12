# Real-Time Rental Asset Tracking (Microsoft Fabric)

A low-code Microsoft Fabric project that tracks a rental bike fleet: batch trip history through Dataflow Gen2, plus a streaming path through Eventstream.

Portfolio project on public sample data. Built and run on a Fabric trial capacity.

## Architecture

```
Batch:     GitHub CSV files -> Dataflow Gen2 -> bronze -> silver -> gold -> Direct Lake model -> Power BI
Streaming: Eventstream sample (Bicycles) -> Lakehouse table bronze_live_bikes
```

| Fabric item | Role |
| --- | --- |
| Dataflow Gen2 `df_rental_ingest` | Ingests and transforms the batch files |
| Eventstream `es_bike_live` | Writes live sample events to the Lakehouse |
| Lakehouse `rental_tracking` | Delta tables for both paths |
| Pipeline `pl_rental_ingest` | Runs the dataflow |
| Semantic model `sm_rental_tracking` | Direct Lake model |
| Report `rpt_rental_tracking` | Bikes by status and city, data quality counts |

## Why these tools

- **Dataflow Gen2** for batch files: low-code, readable steps, enough for this volume.
- **Eventstream** for events that arrive continuously: no-code capture and routing.
- **Pipeline** for orchestration and run history.
- **Lakehouse** as one Delta store for batch and streaming.

## Data

- Trips and stations: San Francisco Bay Area bike share, August 2015 files from [databricks/Spark-The-Definitive-Guide](https://github.com/databricks/Spark-The-Definitive-Guide/tree/master/data/bike-data). The data is read from there and not copied here.
- Live events: the Bicycles sample built into Eventstream (London docking points).

The two sources are not joined: the streaming path demonstrates the ingestion pattern.

## Tables

| Table | Contents |
| --- | --- |
| `bronze_trips`, `bronze_stations` | Source files with names and types set (354,152 trips, 70 stations) |
| `silver_trips` | One row per trip, invalid rows removed, trip date and minutes added |
| `gold_bike_status` | One row per bike: trips, minutes, last station, days idle, Active or Idle over 7 days |
| `gold_data_quality` | Source, clean, duplicate and rejected row counts |
| `bronze_live_bikes` | Live events as received |

On the loaded files all 354,152 trips passed: no duplicates, no rejected rows.

## Run it

1. Create a Lakehouse in a Fabric workspace.
2. Create a Dataflow Gen2 and add the parameter and queries from [`df_rental_ingest.pq`](df_rental_ingest.pq).
3. Set the Lakehouse as destination (replace, dynamic schema) for the five table queries. Keep staging off for the `BaseUrl` parameter, or the refresh fails.
4. Create an Eventstream with the Bicycles sample source and a Lakehouse destination. Deactivate it after testing to save capacity.
5. Add the dataflow to a Data Factory pipeline, then build the report on the gold tables.

## Limits and next steps

- The dataflow replaces tables on each run. Incremental refresh would be next.
- Only the Eventstream path is real time; the live data is not in the report yet.
- No alerting.
