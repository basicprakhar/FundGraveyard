import pytest

from fundgraveyard import gold, silver


@pytest.fixture(scope="module")
def life(spark):
    """Nine funds. The newest filing is from June 2020, so filings before March 2019 mean the fund vanished."""
    filings = spark.sql("""SELECT fund_id, fund_name, 'C' || fund_id class_id, ticker, CAST(filed AS DATE) filed, CAST(filed AS TIMESTAMP) accepted, fund_id || filed adsh FROM VALUES
        ('alive', 'Alpha Stock Fund', 'AAAAX', '2012-01-01'), ('alive', 'Alpha Stock Fund', 'AAAAX', '2020-06-01'),
        ('ended', 'Beta Bond Fund', 'BBBBX', '2012-01-01'), ('ended', 'Beta Bond Fund', 'BBBBX', '2015-01-01'),
        ('moved', 'Gamma Equity Fund', 'CCCCX', '2012-01-01'), ('moved', 'Gamma Equity Fund', 'CCCCX', '2015-01-01'),
        ('next', 'Gamma New Equity Fund', 'CCCCX', '2015-06-01'), ('next', 'Gamma New Equity Fund', 'CCCCX', '2020-06-01'),
        ('silent', 'Delta Fund', NULL, '2012-01-01'),
        ('early', 'Eta Value Fund', 'EEEEX', '2011-03-01'),
        ('old_neighbour', 'Theta Value Fund', 'EEEEX', '2011-06-01'), ('old_neighbour', 'Theta Value Fund', 'EEEEX', '2020-06-01'),
        ('reused', 'Epsilon Growth Fund', 'DDDDX', '2012-01-01'), ('dated', 'Zeta 2030 Fund', 'DDDDX', '2020-06-01')
        AS t(fund_id, fund_name, ticker, filed)""")
    terminated = spark.sql("SELECT * FROM VALUES ('ended'), ('alive') AS t(series_id)")
    ncen = spark.sql("SELECT 'n1' accession_number, 'silent' series_id, '' is_target_date, 'Y' is_money_market, '' is_etf")
    ncen_filings = spark.sql("SELECT 'n1' accession_number, '10-JAN-2019' filing_date")
    return gold.fund_life(filings, silver.name_history(filings), terminated, ncen, ncen_filings)


def test_status_and_type(life):
    assert {r.fund_id: (r.status, r.fund_type) for r in life.collect()} == {
        "alive": ("ALIVE", "STOCK"),  # listed as ended, but still filing
        "ended": ("CONFIRMED_ENDED", "BOND"),
        "moved": ("ID_CHANGED", "STOCK"),
        "next": ("ALIVE", "STOCK"),
        "silent": ("UNKNOWN", "MONEY_MARKET"),
        "reused": ("UNKNOWN", "STOCK"),  # the same ticker 8 years later is another fund
        "early": ("UNKNOWN", "STOCK"),  # both were first seen when the data began
        "old_neighbour": ("ALIVE", "STOCK"),
        "dated": ("ALIVE", "DATED"),
    }


@pytest.fixture(scope="module")
def returns(spark):
    return spark.sql("""SELECT * FROM VALUES ('alive', 2012, 0.20D), ('alive', 2013, 0.10D), ('alive', 2014, 0.10D),
        ('ended', 2012, -0.10D), ('ended', 2013, 0.00D), ('moved', 2012, 0.05D), ('next', 2014, 0.30D), ('dated', 2012, 0.9D)
        AS t(fund_id, year, annual_return)""")


def rows(df, start, group="ALL"):
    df = df.where(f"start_year = {start} AND fund_group = '{group}'").orderBy("end_year")
    return [(r.end_year, r.funds, r.survivors, round(r.growth_all, 5), round(r.growth_survivors, 5)) for r in df.collect()]


def test_gap_matches_a_calculation_by_hand(returns, life):
    # 2012: (20 - 10 + 5) / 3 = 5%. 2013: (10 + 0) / 2 = 5%. 2014: only "alive" is left, 10%.
    assert rows(gold.survivor_gap(returns, life, 2014), 2012) == [
        (2012, 3, 1, 1.05, 1.20), (2013, 2, 1, 1.1025, 1.32), (2014, 1, 1, 1.21275, 1.452),
    ]


def test_dated_funds_stay_out_of_the_headline_and_late_funds_out_of_old_cohorts(returns, life):
    gap = gold.survivor_gap(returns, life, 2014)
    assert gap.where("fund_group = 'DATED'").count() == 0  # first filed in 2020, its 2012 return is hindsight
    assert rows(gap, 2014) == [(2014, 1, 1, 1.10, 1.10)]


def test_a_changed_id_can_be_followed(returns, life):
    # "moved" continues as "next": alive, 5% in 2012 and 30% in 2014.
    assert rows(gold.survivor_gap(*gold.join_changed_ids(returns, life), 2014), 2012) == [
        (2012, 3, 2, 1.05, 1.125), (2013, 2, 1, 1.1025, 1.2375), (2014, 2, 2, 1.323, 1.485),
    ]


def test_rolling_returns_need_every_year(spark):
    df = spark.sql("SELECT * FROM VALUES ('a', 2011, 0.1D), ('a', 2012, 0.1D), ('a', 2013, 0.1D), ('b', 2011, 0.1D), ('b', 2013, 0.1D) AS t(fund_id, year, annual_return)")
    result = gold.rolling_returns(df)
    assert result.where("years = 1").count() == 5
    assert [(r.fund_id, r.end_year, round(r.annualised, 6)) for r in result.where("years = 3").collect()] == [("a", 2013, 0.1)]


def test_fund_type_from_the_name(spark):
    names = {
        "Direxion Daily Energy Bear 2X ETF": "LEVERAGED", "Equity Income Fund": "STOCK", "International Bond Fund": "BOND",
        "International Value Fund": "STOCK", "Target Retirement 2045 Fund": "DATED", "Russell 2000 Index Fund": "STOCK",
        "Short-Term Treasury ETF": "BOND", "Opportunity Fund": "UNKNOWN",
    }
    values = ", ".join(f"('{n}')" for n in names)
    df = spark.sql(f"SELECT *, '' is_target_date, '' is_money_market FROM VALUES {values} AS t(fund_name)")
    assert {r.fund_name: r.fund_type for r in df.selectExpr("fund_name", f"{gold.FUND_TYPE} AS fund_type").collect()} == names
