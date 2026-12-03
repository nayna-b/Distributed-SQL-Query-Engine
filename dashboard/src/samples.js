export const SAMPLES = [
  {
    name: 'Top 10 pickup zones by fare revenue',
    sql: `SELECT pickup_zone_id, COUNT(*) AS trips, SUM(fare_amount) AS revenue
FROM trips
WHERE fare_amount > 0
GROUP BY pickup_zone_id
ORDER BY revenue DESC, pickup_zone_id
LIMIT 10;`,
  },
  {
    name: 'Revenue by borough (join)',
    sql: `SELECT z.borough, COUNT(*) AS trips, SUM(t.fare_amount) AS revenue
FROM trips t JOIN zones z ON t.pickup_zone_id = z.zone_id
WHERE t.fare_amount > 0
GROUP BY z.borough
ORDER BY revenue DESC, z.borough;`,
  },
  {
    name: 'Tips by hour and payment type',
    sql: `SELECT pickup_hour, payment_type, COUNT(*) AS trips, SUM(tip_amount) AS tips, AVG(tip_amount) AS avg_tip
FROM trips
WHERE fare_amount > 0
GROUP BY pickup_hour, payment_type
HAVING COUNT(*) > 1000
ORDER BY pickup_hour, payment_type;`,
  },
  {
    name: 'Most expensive long trips (row query, local top-N)',
    sql: `SELECT trip_id, pickup_zone_id, trip_distance, fare_amount
FROM trips
WHERE trip_distance > 20
ORDER BY fare_amount DESC, trip_id
LIMIT 20;`,
  },
  {
    name: 'Unsupported feature (shows a clear error)',
    sql: `SELECT COUNT(DISTINCT pickup_zone_id) FROM trips;`,
  },
]
