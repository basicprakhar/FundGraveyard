# Databricks notebook source
# Cleans the filings: name history (SCD Type 2) and one return per fund and year.
from fundgraveyard import silver

dbutils.widgets.text("schema", "workspace.fundgraveyard")
schema = dbutils.widgets.get("schema")


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{schema}.{table}")
    return spark.table(f"{schema}.{table}")


filings = spark.table(f"{schema}.bronze_filings")
numbers = spark.table(f"{schema}.bronze_numbers")

# COMMAND ----------

fund_filings = save(silver.fund_filings(spark.table(f"{schema}.bronze_fund_names"), filings), "silver_fund_filings")
save(silver.name_history(fund_filings), "silver_fund_names")
reported = save(silver.reported_returns(numbers, filings), "silver_reported_returns")
save(silver.annual_returns(reported), "silver_annual_returns")

# COMMAND ----------

# Every return in the source must come out exactly once: used, replaced or held.
source = numbers.where("tag = 'AnnlRtrPct' OR tag RLIKE '^AnnualReturn[12][0-9]{3}$'").count()
assert source == reported.count(), "Returns were lost or doubled between bronze and silver"
display(reported.groupBy("outcome").count())
