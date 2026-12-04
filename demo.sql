
-- ClickHouse: Columnar Analytics & Pre-Aggregation  (live demo)
-- Big Data Analytics Course, An-Najah National University
-- Sara Oraib Hamarsheh

-- Dataset: public NYC taxi trips (sample of 3 files, ~3M trips)


-- SETUP (run in a terminal, not in the SQL client)
--
--   docker run -d --name clickhouse-demo \
--     --ulimit nofile=262144:262144 \
--     -v <local-folder>/data:/var/lib/clickhouse \
--     -v <local-folder>/sql:/sql \
--     clickhouse/clickhouse-server
--
--   docker exec -it clickhouse-demo clickhouse-client
--


-- Step 1. Peek at the raw data directly on S3 (no import needed)


-- One trip, printed one column per line
SELECT *
FROM s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/trips_0.gz',
        NOSIGN, 'TabSeparatedWithNames')
LIMIT 1
FORMAT Vertical;

-- List all columns and their inferred types (~45 columns)
DESCRIBE s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/trips_0.gz',
            NOSIGN, 'TabSeparatedWithNames');



-- Step 2. Raw table: MergeTree, only the columns we need
--   - compact types (UInt8, Float32, Enum, LowCardinality)
--   - ORDER BY sets the sort order and the sparse primary index


CREATE TABLE trips
(
    pickup_datetime  DateTime,
    dropoff_datetime DateTime,
    passenger_count  UInt8,
    trip_distance    Float32,
    fare_amount      Float32,
    tip_amount       Float32,
    total_amount     Float32,
    payment_type     Enum('CSH' = 1, 'CRE' = 2, 'NOC' = 3, 'DIS' = 4, 'UNK' = 5),
    pickup_ntaname   LowCardinality(String),
    dropoff_ntaname  LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (pickup_ntaname, pickup_datetime);


-- Step 3. Load 3 files from S3 in a single batch INSERT


INSERT INTO trips
SELECT
    pickup_datetime, dropoff_datetime, passenger_count, trip_distance,
    fare_amount, tip_amount, total_amount, payment_type,
    pickup_ntaname, dropoff_ntaname
FROM s3('https://datasets-documentation.s3.eu-west-3.amazonaws.com/nyc-taxi/trips_{0..2}.gz',
        NOSIGN, 'TabSeparatedWithNames')
SETTINGS input_format_try_infer_datetimes = 0;

-- Row count comes from part metadata, so it returns instantly
SELECT count() FROM trips;


-- Step 4. BEFORE: heavy GROUP BY on the raw table
--   Reads only 3 of the 10 columns.
--   Result on my laptop: ~0.618 s, 3.00 M rows, 27 MB read


SELECT
    toHour(pickup_datetime)     AS hour,
    pickup_ntaname              AS zone,
    count()                     AS trips,
    round(avg(fare_amount), 2)  AS avg_fare
FROM trips
GROUP BY hour, zone
ORDER BY trips DESC
LIMIT 10;

-- Step 5. Target table for pre-aggregated results
--   Stores partial states (-State), not final numbers.
--   AggregatingMergeTree merges rows with the same key in the background.


CREATE TABLE trips_by_hour
(
    day      Date,
    hour     UInt8,
    zone     LowCardinality(String),
    trips    AggregateFunction(count),
    avg_fare AggregateFunction(avg, Float64)
)
ENGINE = AggregatingMergeTree
ORDER BY (zone, day, hour);

-- Step 6. Materialized view = insert trigger
--   Runs on every new INSERT into trips and writes states to trips_by_hour.


CREATE MATERIALIZED VIEW trips_by_hour_mv
TO trips_by_hour AS
SELECT
    toDate(pickup_datetime)          AS day,
    toHour(pickup_datetime)          AS hour,
    pickup_ntaname                   AS zone,
    countState()                     AS trips,
    avgState(toFloat64(fare_amount)) AS avg_fare
FROM trips
GROUP BY day, hour, zone;


-- Step 7. Backfill
--   The view only sees rows inserted AFTER it was created,
--   so existing rows are loaded once with the same SELECT.
--   Result: 3.00 M trips -> 99,708 pre-aggregated rows (~30x smaller)


INSERT INTO trips_by_hour
SELECT
    toDate(pickup_datetime)          AS day,
    toHour(pickup_datetime)          AS hour,
    pickup_ntaname                   AS zone,
    countState()                     AS trips,
    avgState(toFloat64(fare_amount)) AS avg_fare
FROM trips
GROUP BY day, hour, zone;

-- Number of ROWS in the pre-aggregated table (not number of trips)
SELECT count() FROM trips_by_hour;

-- Step 8. AFTER: same question on the pre-aggregated table
--   -Merge finishes the stored states at read time.
--   Result on my laptop: ~0.075 s, 99.7 K rows, 4.19 MB read
--   Same top 10 as Step 4, about 8x faster.


SELECT
    hour,
    zone,
    countMerge(trips)              AS trips,
    round(avgMerge(avg_fare), 2)   AS avg_fare
FROM trips_by_hour
GROUP BY hour, zone
ORDER BY trips DESC
LIMIT 10;


-- Step 9. Live check: the view updates automatically on insert
--   Insert one fake trip into the RAW table only...

INSERT INTO trips (pickup_datetime, fare_amount, pickup_ntaname)
VALUES ('2015-07-01 14:30:00', 999, 'Demo-Zone');

-- ...and it is already in the pre-aggregated table.
-- Reads a single granule (8,192 rows) thanks to ORDER BY (zone, ...).
SELECT
    zone,
    countMerge(trips)   AS trips,
    avgMerge(avg_fare)  AS avg_fare
FROM trips_by_hour
WHERE zone = 'Demo-Zone'
GROUP BY zone;

