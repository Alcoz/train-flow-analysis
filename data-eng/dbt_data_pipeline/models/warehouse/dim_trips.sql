{#-
    Trains of day D as a traveller reads them: one row per train of
    ml_delay_features (the trains the delay prediction predicts), with the
    names and planned times of its origin and destination stops, read in the
    same GTFS version as its features. Built in the same run as
    ml_delay_features, after it.
    Written to {external_root}/dim_trips/date=YYYY-MM-DD/data_0.parquet;
    overwrite_or_ignore only replaces the partition of this run, so the run must
    only emit rows for its own date.
-#}
{{
    config(
        materialized='external',
        options={
            "partition_by": "date",
            "overwrite_or_ignore": True
        },
        tags=["ml"]
    )
}}

{%- set version_lookback = 7 %}

WITH trains AS (
    SELECT trip_id, gtfs_version
    FROM {{ ref("ml_delay_features") }}
    WHERE date = {{ run_date() }}
),

-- First and last stop of each train, with their planned times
endpoints AS (
    SELECT
        st.trip_id,
        arg_min(st.stop_id, st.stop_sequence) AS origin_stop_id,
        arg_min(st.departure_time, st.stop_sequence) AS origin_departure_time,
        arg_max(st.stop_id, st.stop_sequence) AS destination_stop_id,
        arg_max(st.arrival_time, st.stop_sequence) AS destination_arrival_time,
        t.gtfs_version
    FROM {{ source("silver", "stop_times") }} AS st
    INNER JOIN trains AS t
        ON st.trip_id = t.trip_id
        AND {{ gtfs_version("st.filename") }} = t.gtfs_version
    WHERE {{ gtfs_version("st.filename") }}
        BETWEEN {{ run_date() }} - {{ version_lookback }} AND {{ run_date() }} - 1
    GROUP BY st.trip_id, t.gtfs_version
),

stops AS (
    SELECT
        s.stop_id,
        s.stop_name,
        {{ gtfs_version("s.filename") }} AS gtfs_version
    FROM {{ source("silver", "stops") }} AS s
    WHERE {{ gtfs_version("s.filename") }}
        BETWEEN {{ run_date() }} - {{ version_lookback }} AND {{ run_date() }} - 1
)

-- GTFS times are HH:MM:SS local times from midnight of the service day and
-- can go past 24:00: added to D, they give the local date and time
SELECT
    {{ run_date() }} AS date,
    e.trip_id,
    os.stop_name AS origin_stop_name,
    ({{ run_date() }} + to_seconds(
        split_part(e.origin_departure_time, ':', 1)::INT * 3600
        + split_part(e.origin_departure_time, ':', 2)::INT * 60
        + split_part(e.origin_departure_time, ':', 3)::INT
    ))::TIMESTAMP AS departure_time,
    ds.stop_name AS destination_stop_name,
    ({{ run_date() }} + to_seconds(
        split_part(e.destination_arrival_time, ':', 1)::INT * 3600
        + split_part(e.destination_arrival_time, ':', 2)::INT * 60
        + split_part(e.destination_arrival_time, ':', 3)::INT
    ))::TIMESTAMP AS arrival_time
FROM endpoints AS e
LEFT JOIN stops AS os
    ON e.origin_stop_id = os.stop_id
    AND e.gtfs_version = os.gtfs_version
LEFT JOIN stops AS ds
    ON e.destination_stop_id = ds.stop_id
    AND e.gtfs_version = ds.gtfs_version
