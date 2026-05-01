-- ════════════════════════════════════════
-- 1. STATS PAR PLATEFORME
-- ════════════════════════════════════════
SELECT platform,
       COUNT(*) AS nb_trips,
       ROUND(AVG(trip_miles), 2) AS avg_miles,
       ROUND(AVG(base_passenger_fare), 2) AS avg_fare,
       ROUND(SUM(base_passenger_fare)/1e6, 2) AS revenue_million
FROM hive.nyc.trips
GROUP BY platform
ORDER BY nb_trips DESC;

-- ════════════════════════════════════════
-- 2. VOLUME PAR ANNEE
-- ════════════════════════════════════════
SELECT pickup_year,
       COUNT(*) AS nb_trips
FROM hive.nyc.trips
GROUP BY pickup_year
ORDER BY pickup_year;

-- ════════════════════════════════════════
-- 3. HEURES DE POINTE
-- ════════════════════════════════════════
SELECT pickup_hour,
       COUNT(*) AS nb_trips,
       ROUND(AVG(duration_min), 1) AS avg_duration
FROM hive.nyc.trips
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- ════════════════════════════════════════
-- 4. IMPACT COVID AVRIL 2019 VS 2020
-- ════════════════════════════════════════
SELECT pickup_year, pickup_month,
       COUNT(*) AS nb_trips,
       ROUND(AVG(base_passenger_fare), 2) AS avg_fare
FROM hive.nyc.trips
WHERE pickup_month = 4
GROUP BY 1, 2
ORDER BY 1, 2;

-- ════════════════════════════════════════
-- 5. REVENU CHAUFFEUR VS PLATEFORME
-- ════════════════════════════════════════
SELECT platform,
       ROUND(AVG(base_passenger_fare), 2) AS avg_passenger_fare,
       ROUND(AVG(driver_pay), 2) AS avg_driver_pay,
       ROUND(AVG(base_passenger_fare - driver_pay), 2) AS avg_platform_cut,
       ROUND(AVG(driver_pay / base_passenger_fare) * 100, 1) AS driver_share_pct
FROM hive.nyc.trips
WHERE driver_pay > 0
GROUP BY platform
ORDER BY driver_share_pct DESC;

-- ════════════════════════════════════════
-- 6. TOP 10 ZONES DE DEPART
-- ════════════════════════════════════════
SELECT PULocationID,
       COUNT(*) AS nb_departs,
       ROUND(AVG(base_passenger_fare), 2) AS avg_fare
FROM hive.nyc.trips
GROUP BY PULocationID
ORDER BY nb_departs DESC
LIMIT 10;

-- ════════════════════════════════════════
-- 7. VOLUME MENSUEL 2019 VS 2020
-- ════════════════════════════════════════
SELECT pickup_year, pickup_month,
       COUNT(*) AS nb_trips,
       ROUND(AVG(base_passenger_fare), 2) AS avg_fare
FROM hive.nyc.trips
GROUP BY 1, 2
ORDER BY 2, 1;
