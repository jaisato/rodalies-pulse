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

-- 2. Open Apache Iceberg REST Catalog backed by S3 / Cloudflare R2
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

-- 3. Iceberg v2 Streaming Sink Table (partitioned by route_id)
CREATE TABLE IF NOT EXISTS rodalies_iceberg.flink_stream.rt_stop_arrivals (
    event_id STRING,
    trip_id STRING,
    route_id STRING,
    stop_id STRING,
    arrival_delay_seconds INT,
    departure_delay_seconds INT,
    schedule_relationship STRING,
    is_delayed BOOLEAN,
    is_severe_incident BOOLEAN,
    feed_timestamp STRING,
    ingested_at STRING
) PARTITIONED BY (route_id) WITH (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);

-- 4. Continuous Streaming Deduplication & Enrichment Pipeline
INSERT INTO rodalies_iceberg.flink_stream.rt_stop_arrivals
SELECT
    event_id,
    TRIM(trip_id) AS trip_id,
    route_id,
    stop_id,
    arrival_delay_seconds,
    departure_delay_seconds,
    schedule_relationship,
    arrival_delay_seconds > 180 AS is_delayed,
    arrival_delay_seconds >= 900 OR schedule_relationship = 'CANCELED' AS is_severe_incident,
    feed_timestamp,
    ingested_at
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(trip_id), stop_id, feed_timestamp
            ORDER BY event_ts ASC
        ) AS rn
    FROM kafka_trip_updates
)
WHERE rn = 1;
