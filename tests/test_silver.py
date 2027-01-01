from datetime import date

from fundgraveyard import silver

FILINGS = """SELECT * FROM VALUES
  ('a12', '20120401', '2012-04-01 10:00:00.0'), ('b12', '20120401', '2012-04-01 17:00:00.0'),
  ('a13', '20130401', '2013-04-01 10:00:00.0'), ('a14', '20140401', '2014-04-01 10:00:00.0')
  AS t(adsh, filed, accepted)"""


def history(spark, values):
    names = spark.sql(f"SELECT *, 'C1' classid, 'ABCDX' ticker FROM VALUES {values} AS t(adsh, seriesid, seriesname)")
    rows = silver.name_history(silver.fund_filings(names, spark.sql(FILINGS))).orderBy("valid_from").collect()
    return [(r.fund_name, r.valid_from, r.valid_to, r.is_current) for r in rows]


def test_rename_closes_the_old_name_and_opens_the_new_one(spark):
    assert history(spark, "('a12', 'S1', 'Old Fund'), ('a13', 'S1', 'OLD FUND.'), ('a14', 'S1', 'New Fund')") == [
        ("Old Fund", date(2012, 4, 1), date(2014, 4, 1), False),
        ("New Fund", date(2014, 4, 1), None, True),
    ]


def test_a_name_that_comes_back_is_a_new_period(spark):
    assert [r[0] for r in history(spark, "('a12', 'S1', 'A'), ('a13', 'S1', 'B'), ('a14', 'S1', 'A')")] == ["A", "B", "A"]


def test_last_filing_of_the_day_decides(spark):
    assert [r[0] for r in history(spark, "('b12', 'S1', 'Late'), ('a12', 'S1', 'Early')")] == ["Late"]


def reported(spark, values):
    numbers = spark.sql(f"SELECT * FROM VALUES {values} AS t(adsh, tag, ddate, series, class, value)")
    return silver.reported_returns(numbers, spark.sql(FILINGS))


def test_both_tag_styles_and_latest_filing_wins(spark):
    df = reported(spark, """('a13', 'AnnualReturn2012', '20130401', 'S1', 'C1', '0.10'),
        ('a14', 'AnnlRtrPct', '20121231', 'S1', 'C1', '0.12'), ('a14', 'AnnlRtrPct', '20121231', 'S1', 'C2', '0.14'),
        ('a14', 'AverageAnnualReturnYear01', '20121231', 'S1', 'C1', '0.9')""")
    assert sorted((r.annual_return, r.outcome) for r in df.collect()) == [(0.10, "REPLACED"), (0.12, "USED"), (0.14, "USED")]
    assert [(r.year, round(r.annual_return, 4)) for r in silver.annual_returns(df).collect()] == [(2012, 0.13)]


def test_returns_that_cannot_be_trusted_are_held(spark):
    df = reported(spark, """('a12', 'AnnualReturn2010', '', 'S1', 'C1', '16.7'), ('a12', 'AnnualReturn2009', '', 'S1', 'C1', '0.8'),
        ('a13', 'AnnualReturn2012', '', CAST(NULL AS STRING), 'C1', '0.1'), ('a13', 'AnnualReturn2012', '', 'S2', 'C1', NULL),
        ('a13', 'AnnualReturn2013', '', 'S2', 'C1', '0.1'), ('a14', 'AnnualReturn2012', '', 'S3', 'C1', '-1.5'),
        ('missing', 'AnnualReturn2012', '', 'S4', 'C1', '0.1')""")
    assert sorted(r.outcome for r in df.collect()) == [
        "HELD_NO_FILING_DATE", "HELD_NO_FUND_ID", "HELD_NO_VALUE", "HELD_OUT_OF_RANGE", "HELD_OUT_OF_RANGE", "HELD_WRONG_SCALE", "HELD_YEAR_NOT_OVER",
    ]


def test_an_older_good_value_is_used_when_the_latest_is_held(spark):
    df = reported(spark, "('a13', 'AnnualReturn2012', '', 'S1', 'C1', '0.1'), ('a14', 'AnnualReturn2012', '', 'S1', 'C1', '10')")
    assert [r.annual_return for r in silver.annual_returns(df).collect()] == [0.1]
