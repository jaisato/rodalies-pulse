-- =============================================================================
-- Rodalies Pulse — Apache Flink 2.0 SQL Streaming Lakehouse Job
-- Reads governed Kafka KRaft topics, applies event-time watermarks & stateful
-- deduplication, and commits ACID Iceberg v2 tables via REST Catalog on S3/R2.
-- =============================================================================

SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.exec.sink.not-null-enforcer' = 'DROP';

-- 1. Source: Kafka KRaft raw trip updates
CREATE TEMPORARY TABLE kafka_trip_updates (
    event_id STRING,
    entity_id STRING,
    trip_id STRING,
    route_id STRING,
    stop_id STRING,
    arrival_delay_seconds INT,
    departure_delay_seconds INT,
    schedule_relationship STRING,
    feed_timestamp STRING,
    ingested_at STRING,
    source_mode STRING,
    event_ts AS TO_TIMESTAMP_LTZ(UNIX_TIMESTAMP(REPLACE(REPLACE(feed_timestamp, 'T', ' '), 'Z', '')), 0),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'rodalies.raw.trip_updates',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-rodalies-lakehouse',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- 2. Static GTFS Dimension Source (enriched Catalan stations & AEMET zones)
CREATE TEMPORARY TABLE gtfs_stops (
    stop_id STRING,
    stop_name STRING,
    stop_lat DOUBLE,
    stop_lon DOUBLE,
    weather_station_id STRING,
    comarca STRING
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///opt/flink/gtfs_static/stops.csv',
    'format' = 'csv',
    'csv.ignore-parse-errors' = 'true'
);

-- 3. Open Apache Iceberg REST Catalog backed by S3 / Cloudflare R2
CREATE CATALOG rodalies_iceberg WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://iceberg-rest:8181',
    'warehouse' = 's3://rodalies-lakehouse/warehouse',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = 'http://s3:9090',
    's3.path-style-access' = 'true',
    'client.region' = 'eu-central-1'
);

CREATE DATABASE IF NOT EXISTS rodalies_iceberg.flink_stream;

-- 4. Iceberg v2 Upsert Streaming Sink Table (partitioned by route_id)
CREATE TABLE IF NOT EXISTS rodalies_iceberg.flink_stream.rt_stop_arrivals (
    event_id STRING,
    trip_id STRING,
    route_id STRING,
    stop_id STRING,
    stop_name STRING,
    weather_station_id STRING,
    arrival_delay_seconds INT,
    departure_delay_seconds INT,
    schedule_relationship STRING,
    is_delayed BOOLEAN,
    is_severe_incident BOOLEAN,
    feed_timestamp STRING,
    ingested_at STRING,
    PRIMARY KEY (route_id, trip_id, stop_id, feed_timestamp) NOT ENFORCED
) PARTITIONED BY (route_id) WITH (
    'format-version' = '2',
    'write.upsert.enabled' = 'true',
    'write.parquet.compression-codec' = 'zstd'
);

-- 5. Continuous Streaming Deduplication + Static GTFS Enrichment Pipeline
INSERT INTO rodalies_iceberg.flink_stream.rt_stop_arrivals
SELECT
    d.event_id,
    TRIM(d.trip_id) AS trip_id,
    d.route_id,
    d.stop_id,
    COALESCE(s.stop_name, CONCAT('Estacio ADIF ', d.stop_id)) AS stop_name,
    COALESCE(s.weather_station_id, '0200E') AS weather_station_id,
    d.arrival_delay_seconds,
    d.departure_delay_seconds,
    d.schedule_relationship,
    d.arrival_delay_seconds > 180 AS is_delayed,
    d.arrival_delay_seconds >= 900 OR d.schedule_relationship = 'CANCELED' AS is_severe_incident,
    d.feed_timestamp,
    d.ingested_at
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(trip_id), stop_id, feed_timestamp
            ORDER BY event_ts ASC
        ) AS rn
    FROM kafka_trip_updates
) AS d
LEFT JOIN gtfs_stops AS s
    ON d.stop_id = s.stop_id
WHERE d.rn = 1;
