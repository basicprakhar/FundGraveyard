from pyspark.sql import Window
from pyspark.sql import functions as F


def clean_name(name):
    """Same text for names that differ only in case, punctuation or spaces."""
    return F.trim(F.regexp_replace(F.upper(name), r"[^A-Z0-9]+", " "))


def fund_filings(names, filings):
    """One row per fund, share class and filing."""
    return names.join(filings.select("adsh", "filed", "accepted"), "adsh").select(
        F.col("seriesid").alias("fund_id"),
        F.trim("seriesname").alias("fund_name"),
        F.col("classid").alias("class_id"),
        F.upper(F.trim("ticker")).alias("ticker"),
        F.to_date("filed", "yyyyMMdd").alias("filed"),
        F.to_timestamp(F.substring("accepted", 1, 19)).alias("accepted"),
        "adsh",
    ).where("fund_id IS NOT NULL")


def name_history(fund_filings):
    """SCD Type 2: one row per fund and name, with the days it was valid. valid_to is exclusive."""
    by_fund = Window.partitionBy("fund_id").orderBy("filed")
    return (
        fund_filings.groupBy("fund_id", "filed")
        # With several filings on one day, the last one decides the name.
        .agg(F.max(F.struct("accepted", "adsh", "fund_name")).getField("fund_name").alias("fund_name"))
        .withColumn("previous", F.lag(clean_name(F.col("fund_name"))).over(by_fund))
        .where(F.col("previous").isNull() | (F.col("previous") != clean_name(F.col("fund_name"))))
        .select(
            "fund_id", "fund_name",
            F.col("filed").alias("valid_from"),
            F.lead("filed").over(by_fund).alias("valid_to"),
        )
        .withColumn("is_current", F.col("valid_to").isNull())
    )


def reported_returns(numbers, filings):
    """Every yearly return as filed, marked USED, REPLACED by a later filing, or HELD_<reason>."""
    rows = (
        # The year is in the tag name until 2025 and in the date column from 2024.
        numbers.where("tag = 'AnnlRtrPct' OR tag RLIKE '^AnnualReturn[12][0-9]{3}$'")
        # A left join, because some filings in the 2020 file are missing from the list of filings.
        .join(filings.select("adsh", "filed", "accepted"), "adsh", "left")
        .select(
            F.col("series").alias("fund_id"),
            F.col("class").alias("class_id"),
            F.expr("CAST(IF(tag = 'AnnlRtrPct', left(ddate, 4), right(tag, 4)) AS INT)").alias("year"),
            F.expr("try_cast(value AS DOUBLE)").alias("annual_return"),
            F.to_date("filed", "yyyyMMdd").alias("filed"),
            "accepted", "adsh",
        )
        .withColumn("out_of_range", ~F.col("annual_return").between(-1, 5))
    )
    same_filing = Window.partitionBy("fund_id", "adsh")
    rows = rows.withColumn(
        "held",
        F.when(F.col("filed").isNull(), "HELD_NO_FILING_DATE")
        .when(F.col("fund_id").isNull(), "HELD_NO_FUND_ID")
        .when(F.col("annual_return").isNull(), "HELD_NO_VALUE")
        .when(F.col("year") >= F.year("filed"), "HELD_YEAR_NOT_OVER")
        .when(F.col("out_of_range"), "HELD_OUT_OF_RANGE")
        # 16.7 instead of 0.167: if most of the filing is wrong, the small values are too.
        .when(F.avg(F.col("out_of_range").cast("int")).over(same_filing) >= 0.5, "HELD_WRONG_SCALE"),
    )
    latest = Window.partitionBy("fund_id", "year", F.col("held").isNull()).orderBy(F.desc("accepted"), F.desc("adsh"))
    return (
        rows.withColumn("rank", F.rank().over(latest))
        .withColumn("outcome", F.coalesce("held", F.when(F.col("rank") == 1, "USED").otherwise("REPLACED")))
        .drop("held", "rank", "out_of_range", "accepted")
    )


def annual_returns(reported):
    """One return per fund and year: the median of its share classes."""
    return reported.where("outcome = 'USED'").groupBy("fund_id", "year").agg(F.median("annual_return").alias("annual_return"))
