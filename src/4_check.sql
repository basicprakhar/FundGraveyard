-- Recomputes every headline average from bronze, written separately from the PySpark code.
-- The run fails if a single one differs.
USE IDENTIFIER(:schema);

CREATE OR REPLACE TABLE check_averages AS
WITH filing AS (
  SELECT adsh, to_date(filed, 'yyyyMMdd') AS filed, left(accepted, 19) || adsh AS filing_order
  FROM bronze_filings
),
fund AS (
  SELECT n.seriesid AS fund_id, year(min(f.filed)) AS first_year,
         max(f.filed) >= add_months((SELECT max(filed) FROM filing), -16) AS alive
  FROM bronze_fund_names n JOIN filing f USING (adsh)
  WHERE n.seriesid IS NOT NULL
  GROUP BY n.seriesid
),
reported AS (
  SELECT n.series AS fund_id, f.filing_order, year(f.filed) AS filed_year, try_cast(n.value AS DOUBLE) AS r,
         CAST(CASE WHEN n.tag = 'AnnlRtrPct' THEN left(n.ddate, 4) ELSE right(n.tag, 4) END AS INT) AS y
  FROM bronze_numbers n JOIN filing f USING (adsh)
  WHERE n.series IS NOT NULL AND (n.tag = 'AnnlRtrPct' OR n.tag RLIKE '^AnnualReturn[12][0-9]{3}$')
),
wrong_scale AS (
  SELECT fund_id, filing_order FROM reported
  WHERE r IS NOT NULL
  GROUP BY ALL HAVING count_if(r < -1 OR r > 5) >= 0.5 * count(*)
),
good AS (
  SELECT * FROM reported LEFT ANTI JOIN wrong_scale USING (fund_id, filing_order)
  WHERE r >= -1 AND r <= 5 AND y < filed_year
),
newest AS (
  SELECT fund_id, y, max(filing_order) AS filing_order FROM good GROUP BY ALL
),
annual AS (
  SELECT fund_id, y, percentile_cont(0.5) WITHIN GROUP (ORDER BY r) AS r
  FROM good JOIN newest USING (fund_id, y, filing_order)
  GROUP BY ALL
),
-- Dated funds come from gold, because their rule is a list of names and not a calculation.
eligible AS (
  SELECT a.*, f.first_year, f.alive FROM annual a JOIN fund f USING (fund_id)
  LEFT ANTI JOIN (SELECT fund_id FROM gold_fund_life WHERE fund_type = 'DATED') d ON a.fund_id = d.fund_id
)
SELECT s.y AS start_year, e.y AS end_year, count(*) AS funds, count_if(e.alive) AS survivors,
       avg(e.r) AS return_all, avg(e.r) FILTER (WHERE e.alive) AS return_survivors
FROM eligible s JOIN eligible e ON s.fund_id = e.fund_id AND e.y >= s.y
WHERE s.first_year <= s.y AND s.y >= 2011
GROUP BY ALL;

WITH compared AS (
  SELECT c.funds <=> g.funds AND c.survivors <=> g.survivors
         AND abs(c.return_all - g.return_all) < 1e-9 AND abs(c.return_survivors - g.return_survivors) < 1e-9 AS same
  FROM (SELECT * FROM gold_survivor_gap WHERE fund_group = 'ALL' AND changed_ids_count_as = 'vanished') g
  FULL JOIN (SELECT * FROM check_averages WHERE end_year <= (SELECT max(end_year) FROM gold_survivor_gap)) c
    USING (start_year, end_year)
)
SELECT count(*) AS averages_checked,
       if(count_if(same IS NOT TRUE) = 0, 'all agree', raise_error(count_if(same IS NOT TRUE) || ' averages differ from the separate SQL query')) AS result
FROM compared;
