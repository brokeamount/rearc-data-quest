-- Gold (primary implementation, Spark SQL): one table per business question.
-- gold_pyspark.py answers the same three questions with the DataFrame API.

-- Q1. US population, 2013-2018 inclusive. "stddev_sample" (n - 1) is the reported answer:
-- six years are treated as a sample of an ongoing series. "stddev_population" (n) is
-- alongside for anyone who treats them as the whole population of interest.
CREATE OR REFRESH MATERIALIZED VIEW gold_population_stats (
  CONSTRAINT all_six_years_present EXPECT (year_count = 6)
)
COMMENT 'US population mean and standard deviation, 2013-2018'
AS
SELECT
  2013 AS first_year,
  2018 AS last_year,
  COUNT(*) AS year_count,
  AVG(population) AS mean_population,
  STDDEV_SAMP(population) AS stddev_sample,
  STDDEV_POP(population) AS stddev_population
FROM silver_population
WHERE year BETWEEN 2013 AND 2018;

-- Q2. Best year per series: the largest sum of quarterly values. Q05 is the BLS annual
-- average, not a quarter, so it is excluded. Ties go to the earliest year.
-- quarters_counted shows when a winning year was not a full four quarters.
CREATE OR REFRESH MATERIALIZED VIEW gold_best_year_by_series (
  CONSTRAINT has_readable_label
    EXPECT (description IS NOT NULL AND measure IS NOT NULL AND sector IS NOT NULL)
)
COMMENT 'Per BLS series, the year with the largest sum of quarterly values'
AS
WITH yearly AS (
  SELECT series_id, year, SUM(value) AS total_value, COUNT(*) AS quarters_counted
  FROM silver_bls_productivity
  WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
  GROUP BY series_id, year
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY total_value DESC, year) AS position
  FROM yearly
)
SELECT
  r.series_id,
  CONCAT_WS(' | ', s.series_title, a.seasonal_text) AS description,
  m.measure_text AS measure,
  sec.sector_name AS sector,
  c.class_text AS worker_class,
  d.duration_text AS units,
  a.seasonal_text AS seasonal_adjustment,
  r.year AS best_year,
  r.total_value,
  r.quarters_counted
FROM ranked AS r
LEFT JOIN silver_bls_series AS s ON r.series_id = s.series_id
LEFT JOIN silver_bls_sector AS sec ON s.sector_code = sec.sector_code
LEFT JOIN silver_bls_class AS c ON s.class_code = c.class_code
LEFT JOIN silver_bls_measure AS m ON s.measure_code = m.measure_code
LEFT JOIN silver_bls_duration AS d ON s.duration_code = d.duration_code
LEFT JOIN silver_bls_seasonal AS a ON s.seasonal_code = a.seasonal_code
WHERE r.position = 1;

-- Q3. PRS30006032, first quarter of each year, with that year's population if published.
CREATE OR REFRESH MATERIALIZED VIEW gold_series_population (
  CONSTRAINT has_value EXPECT (value IS NOT NULL)
)
COMMENT 'PRS30006032 Q01 values with US population where available'
AS
SELECT o.series_id, o.year, o.period, o.value, p.population
FROM silver_bls_productivity AS o
LEFT JOIN silver_population AS p ON o.year = p.year
WHERE o.series_id = 'PRS30006032' AND o.period = 'Q01';
