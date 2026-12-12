// Dataflow Gen2 df_rental_ingest: Power Query M, one parameter and five queries.
// Create each as a separate query with the name shown above it.

// ---------- BaseUrl ----------
"https://raw.githubusercontent.com/databricks/Spark-The-Definitive-Guide/master/data/bike-data/" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]

// ---------- bronze_trips ----------
let
Source = Csv.Document(Web.Contents(BaseUrl, [RelativePath = "201508_trip_data.csv"]), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
#"Promoted headers" = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
#"Renamed columns" = Table.RenameColumns(#"Promoted headers", {{"Trip ID", "trip_id"}, {"Duration", "duration_sec"}, {"Start Date", "start_time"}, {"Start Station", "start_station"}, {"Start Terminal", "start_terminal"}, {"End Date", "end_time"}, {"End Station", "end_station"}, {"End Terminal", "end_terminal"}, {"Bike #", "bike_id"}, {"Subscriber Type", "subscriber_type"}, {"Zip Code", "zip_code"}}),
#"Changed types" = Table.TransformColumnTypes(#"Renamed columns", {{"trip_id", Int64.Type}, {"duration_sec", Int64.Type}, {"start_time", type datetime}, {"start_station", type text}, {"start_terminal", Int64.Type}, {"end_time", type datetime}, {"end_station", type text}, {"end_terminal", Int64.Type}, {"bike_id", Int64.Type}, {"subscriber_type", type text}, {"zip_code", type text}}, "en-US")
in
#"Changed types"

// ---------- bronze_stations ----------
let
Source = Csv.Document(Web.Contents(BaseUrl, [RelativePath = "201508_station_data.csv"]), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
#"Promoted headers" = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
#"Changed types" = Table.TransformColumnTypes(#"Promoted headers", {{"station_id", Int64.Type}, {"name", type text}, {"lat", type number}, {"long", type number}, {"dockcount", Int64.Type}, {"landmark", type text}, {"installation", type date}}, "en-US")
in
#"Changed types"

// ---------- silver_trips ----------
let
Source = bronze_trips,
#"Removed duplicates" = Table.Distinct(Source, {"trip_id"}),
#"Filtered rows" = Table.SelectRows(#"Removed duplicates", each [trip_id] <> null and [bike_id] <> null and [end_time] >= [start_time]),
#"Added trip date" = Table.AddColumn(#"Filtered rows", "trip_date", each DateTime.Date([start_time]), type date),
#"Added duration minutes" = Table.AddColumn(#"Added trip date", "duration_min", each Number.Round([duration_sec] / 60, 1), type number)
in
#"Added duration minutes"

// ---------- gold_bike_status ----------
let
Source = silver_trips,
#"Grouped by bike" = Table.Group(Source, {"bike_id"}, {{"total_trips", each Table.RowCount(_), Int64.Type}, {"total_minutes", each List.Sum([duration_min]), type number}, {"latest", each Table.Max(_, "end_time")}}),
#"Expanded latest trip" = Table.ExpandRecordColumn(#"Grouped by bike", "latest", {"end_time", "end_station", "end_terminal"}, {"last_seen", "last_station", "last_station_id"}),
#"Merged stations" = Table.NestedJoin(#"Expanded latest trip", {"last_station_id"}, bronze_stations, {"station_id"}, "station", JoinKind.LeftOuter),
#"Expanded station" = Table.ExpandTableColumn(#"Merged stations", "station", {"lat", "long", "landmark"}, {"latitude", "longitude", "city"}),
#"Added idle days" = Table.AddColumn(#"Expanded station", "days_idle", each Duration.Days(Date.From(List.Max(Source[end_time])) - Date.From([last_seen])), Int64.Type),
#"Added status" = Table.AddColumn(#"Added idle days", "asset_status", each if [days_idle] > 7 then "Idle over 7 days" else "Active", type text),
#"Changed types" = Table.TransformColumnTypes(#"Added status", {{"last_seen", type datetime}, {"last_station", type text}, {"last_station_id", Int64.Type}, {"latitude", type number}, {"longitude", type number}, {"city", type text}})
in
#"Changed types"

// ---------- gold_data_quality ----------
let
Raw = Table.Buffer(Table.SelectColumns(bronze_trips, {"trip_id", "bike_id", "start_time", "end_time"})),
Unique = Table.Distinct(Raw, {"trip_id"}),
Valid = Table.SelectRows(Unique, each [trip_id] <> null and [bike_id] <> null and [end_time] >= [start_time]),
Source = #table(type table [run_time = datetime, source_rows = Int64.Type, clean_rows = Int64.Type, duplicate_rows = Int64.Type, rejected_rows = Int64.Type], {{DateTime.FixedLocalNow(), Table.RowCount(Raw), Table.RowCount(Valid), Table.RowCount(Raw) - Table.RowCount(Unique), Table.RowCount(Unique) - Table.RowCount(Valid)}})
in
Source
