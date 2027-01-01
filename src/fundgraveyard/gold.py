from pyspark.sql import Window
from pyspark.sql import functions as F

from fundgraveyard.silver import clean_name

# Funds file about once a year, so 16 months of silence means the filings stopped.
ALIVE_MONTHS = 16
FIRST_YEAR = 2011
PERIODS = (1, 3, 5, 10)

# Order matters: a dated bond fund is meant to end, "equity income" is a stock fund,
# and "international" means stocks only if the name does not say bonds.
FUND_TYPE = r"""
CASE
  WHEN is_target_date = 'Y' OR fund_name RLIKE '\\b20[1-7][0-9]\\b' OR fund_name RLIKE '(?i)target (date|retirement)' THEN 'DATED'
  WHEN is_money_market = 'Y' OR fund_name RLIKE '(?i)money market|cash reserve|liquid(ity)? (fund|reserve)' THEN 'MONEY_MARKET'
  WHEN fund_name RLIKE '(?i)\\b[1-4]([.][0-9]+)?x\\b|inverse|leveraged|\\b(bull|bear)\\b|ultrapro|proshares (ultra|short)' THEN 'LEVERAGED'
  WHEN fund_name RLIKE '(?i)balanced|allocation|multi.?asset|managed risk' THEN 'MIXED'
  WHEN fund_name RLIKE '(?i)equit|stock|cap\\b|dividend|growth|s&p|russell|nasdaq|msci|real estate|reit' THEN 'STOCK'
  WHEN fund_name RLIKE '(?i)bond|municipal|muni\\b|treasur|fixed.income|high.yield|credit|duration|tax.?(free|exempt)|debt|floating.rate|government|gnma|mortgage|inflation' THEN 'BOND'
  WHEN fund_name RLIKE '(?i)\\bvalue\\b|technolog|energy|health|international|emerging markets' THEN 'STOCK'
  ELSE 'UNKNOWN'
END
"""


def successors(fund_filings, life):
    """Vanished funds whose ticker or exact name starts again under another ID within 400 days."""
    tickers = fund_filings.where("ticker RLIKE '^[A-Z]{3,6}$'").select("fund_id", F.concat(F.lit("T "), "ticker").alias("key"))
    names = fund_filings.select("fund_id", F.concat(F.lit("N "), clean_name(F.col("fund_name"))).alias("key")).distinct()
    # "International Equity Fund" belongs to many companies, so a name counts only if exactly two IDs used it.
    names = names.withColumn("n", F.count("*").over(Window.partitionBy("key"))).where("n = 2").drop("n")
    keys = tickers.distinct().union(names)
    old = keys.join(life.where("NOT is_alive"), "fund_id").select("fund_id", "key", F.col("last_filed").alias("old_last"))
    new = keys.join(life, "fund_id").select(F.col("fund_id").alias("successor_id"), "key", "first_filed", "last_filed")
    return (
        old.join(new, "key")
        .where("fund_id != successor_id AND last_filed > old_last AND abs(datediff(first_filed, old_last)) <= 400")
        # The data begins in 2011, so a fund first seen then is not new and cannot be a continuation.
        .where(F.year("first_filed") > FIRST_YEAR)
        # A ticker is stronger evidence than a name.
        .groupBy("fund_id")
        .agg(F.min(F.struct(F.col("key").startswith("N").alias("by_name"), F.expr("abs(datediff(first_filed, old_last))").alias("days"), "successor_id")).getField("successor_id").alias("successor_id"))
    )


def fund_life(fund_filings, names, terminated, ncen_funds, ncen_filings):
    """One row per fund: first and last filing, type and status."""
    life = fund_filings.groupBy("fund_id").agg(F.min("filed").alias("first_filed"), F.max("filed").alias("last_filed"))
    cutoff = fund_filings.agg(F.add_months(F.max("filed"), -ALIVE_MONTHS).alias("cutoff"))
    life = life.crossJoin(F.broadcast(cutoff)).withColumn("is_alive", F.col("last_filed") >= F.col("cutoff")).drop("cutoff")

    flags = (
        ncen_funds.join(ncen_filings.select("accession_number", "filing_date"), "accession_number")
        .groupBy(F.col("series_id").alias("fund_id"))
        .agg(F.max_by(F.struct("is_target_date", "is_money_market", "is_etf"), F.to_date("filing_date", "dd-MMM-yyyy")).alias("flags"))
        .select("fund_id", "flags.*")
    )
    ended = terminated.select(F.col("series_id").alias("fund_id")).distinct().withColumn("listed_as_ended", F.lit(True))
    return (
        life.join(names.where("is_current").select("fund_id", "fund_name"), "fund_id")
        .join(flags, "fund_id", "left")
        .join(ended, "fund_id", "left")
        .join(successors(fund_filings, life), "fund_id", "left")
        .withColumn("fund_type", F.expr(FUND_TYPE))
        .withColumn("listed_as_ended", F.coalesce("listed_as_ended", F.lit(False)))
        .withColumn(
            "status",
            F.when(F.col("is_alive"), "ALIVE")
            .when(F.col("successor_id").isNotNull(), "ID_CHANGED")
            .when(F.col("listed_as_ended"), "CONFIRMED_ENDED")
            .otherwise("UNKNOWN"),
        )
        .select("fund_id", "fund_name", "fund_type", "is_etf", "first_filed", "last_filed", "is_alive", "listed_as_ended", "successor_id", "status")
    )


def join_changed_ids(returns, life):
    """The same inputs, with each ID_CHANGED fund merged into the fund that continues it."""
    final = life.select("fund_id", F.coalesce("successor_id", "fund_id").alias("final_id"))
    for _ in range(3):  # follows up to 8 ID changes in a row
        step = final.select(F.col("fund_id").alias("final_id"), F.col("final_id").alias("next_id"))
        final = final.join(step, "final_id").select("fund_id", F.col("next_id").alias("final_id"))
    first = life.join(final, "fund_id").groupBy("final_id").agg(F.min("first_filed").alias("first_filed"))
    life = life.drop("first_filed").join(first.withColumnRenamed("final_id", "fund_id"), "fund_id")
    returns = returns.join(final, "fund_id").groupBy(F.col("final_id").alias("fund_id"), "year").agg(F.avg("annual_return").alias("annual_return"))
    return returns, life


def survivor_gap(returns, life, last_year):
    """Average return of a cohort, year by year: everyone still present, and only those alive today."""
    funds = returns.where(F.col("year").between(FIRST_YEAR, last_year)).join(
        life.select("fund_id", "fund_type", "is_alive", F.year("first_filed").alias("first_filed_year")), "fund_id"
    )
    # Funds first seen after the start year are left out: they would only bring their good history with them.
    cohort = funds.where("first_filed_year <= year").select("fund_id", F.col("year").alias("start_year"))
    # Every fund counts in its own type and, unless it is meant to end, in ALL.
    groups = funds.withColumn("fund_group", F.explode(F.when(F.col("fund_type") == "DATED", F.array("fund_type")).otherwise(F.array("fund_type", F.lit("ALL")))))
    yearly = (
        groups.join(cohort, "fund_id").where("year >= start_year")
        .groupBy("fund_group", "start_year", "year")
        .agg(
            F.count("*").alias("funds"),
            F.count_if("is_alive").alias("survivors"),
            F.avg("annual_return").alias("return_all"),
            F.avg(F.when(F.col("is_alive"), F.col("annual_return"))).alias("return_survivors"),
        )
    )
    so_far = Window.partitionBy("fund_group", "start_year").orderBy("year")
    growth = lambda c: F.exp(F.sum(F.log1p(c)).over(so_far))
    return (
        yearly.withColumn("years", F.col("year") - F.col("start_year") + 1)
        .withColumn("growth_all", growth("return_all"))
        .withColumn("growth_survivors", growth("return_survivors"))
        .withColumn("annualised_all", F.pow("growth_all", 1 / F.col("years")) - 1)
        .withColumn("annualised_survivors", F.pow("growth_survivors", 1 / F.col("years")) - 1)
        .withColumn("gap", F.col("annualised_survivors") - F.col("annualised_all"))
        .withColumnRenamed("year", "end_year")
    )


def rolling_returns(returns):
    """Each fund's own 1, 3, 5 and 10 year annualised return, only where no year is missing."""
    result = None
    for years in PERIODS:
        window = Window.partitionBy("fund_id").orderBy("year").rangeBetween(-(years - 1), 0)
        # A loss of 100% has no logarithm, so it is taken as 99.9999%.
        log_growth = F.sum(F.log(F.greatest(1 + F.col("annual_return"), F.lit(1e-6)))).over(window)
        part = (
            returns.withColumn("n", F.count("*").over(window)).withColumn("annualised", F.exp(log_growth / years) - 1)
            .where(F.col("n") == years)
            .select("fund_id", F.col("year").alias("end_year"), F.lit(years).alias("years"), "annualised")
        )
        result = part if result is None else result.union(part)
    return result


def cohort_status(fund_filings, life):
    """What happened to the funds that filed in each year."""
    return (
        fund_filings.select("fund_id", F.year("filed").alias("start_year")).distinct()
        .where(F.col("start_year") >= FIRST_YEAR)
        .join(life.select("fund_id", "fund_type", "status"), "fund_id")
        .groupBy("start_year", "fund_type", "status").agg(F.count("*").alias("funds"))
    )
