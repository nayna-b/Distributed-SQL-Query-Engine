-- name: top10_zones_by_revenue
SELECT pickup_zone_id, COUNT(*) AS trips, SUM(fare_amount) AS revenue
FROM trips
WHERE fare_amount > 0
GROUP BY pickup_zone_id
ORDER BY revenue DESC, pickup_zone_id
LIMIT 10;

-- name: global_aggregates
SELECT COUNT(*) AS trips, COUNT(passenger_count) AS with_passengers, SUM(fare_amount) AS fares,
       MIN(fare_amount) AS min_fare, MAX(fare_amount) AS max_fare, AVG(fare_amount) AS avg_fare
FROM trips;

-- name: null_group_keys
SELECT passenger_count, COUNT(*) AS trips, SUM(total_amount) AS total
FROM trips
GROUP BY passenger_count
ORDER BY passenger_count;

-- name: all_zones_every_partition
SELECT pickup_zone_id, COUNT(*) AS trips, SUM(fare_amount) AS revenue, SUM(tip_amount) AS tips
FROM trips
GROUP BY pickup_zone_id
ORDER BY pickup_zone_id;

-- name: multi_key_group
SELECT pickup_hour, payment_type, COUNT(*) AS trips, SUM(fare_amount + tip_amount) AS gross
FROM trips
WHERE fare_amount > 0 AND payment_type IS NOT NULL
GROUP BY pickup_hour, payment_type
ORDER BY pickup_hour, payment_type;

-- name: having_after_merge
SELECT dropoff_zone_id, COUNT(*) AS trips
FROM trips
GROUP BY dropoff_zone_id
HAVING COUNT(*) > 5000
ORDER BY trips DESC, dropoff_zone_id;

-- name: case_expression
SELECT pickup_hour,
       SUM(CASE WHEN payment_type = 1 THEN 1 ELSE 0 END) AS card_trips,
       SUM(CASE WHEN tip_amount > 0 THEN tip_amount ELSE 0 END) AS tips
FROM trips
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- name: empty_filter_global
SELECT COUNT(*) AS trips, SUM(fare_amount) AS revenue FROM trips WHERE fare_amount > 1000000;

-- name: empty_filter_grouped
SELECT pickup_zone_id, COUNT(*) AS trips FROM trips WHERE fare_amount > 1000000 GROUP BY pickup_zone_id;

-- name: row_query_top_n
SELECT trip_id, pickup_zone_id, fare_amount
FROM trips
WHERE trip_distance > 5
ORDER BY fare_amount DESC, trip_id
LIMIT 25;

-- name: borough_revenue_broadcast
-- options: joinStrategy=BROADCAST
SELECT z.borough, COUNT(*) AS trips, SUM(t.fare_amount) AS revenue
FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id
WHERE t.fare_amount > 0
GROUP BY z.borough
ORDER BY revenue DESC, z.borough;

-- name: borough_revenue_partitioned
-- options: joinStrategy=PARTITIONED
SELECT z.borough, COUNT(*) AS trips, SUM(t.fare_amount) AS revenue
FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id
WHERE t.fare_amount > 0
GROUP BY z.borough
ORDER BY revenue DESC, z.borough;

-- name: join_duplicate_keys_zone_level
-- options: joinStrategy=PARTITIONED
SELECT z.zone, z.service_zone, COUNT(*) AS trips
FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id
GROUP BY z.zone, z.service_zone
ORDER BY trips DESC, z.zone, z.service_zone
LIMIT 50;
