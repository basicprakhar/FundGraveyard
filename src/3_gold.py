# Databricks notebook source
# Answers the question: average return of today's survivors versus every fund that existed.
import json

from pyspark.sql import functions as F

from fundgraveyard import gold

dbutils.widgets.text("schema", "workspace.fundgraveyard")
schema = dbutils.widgets.get("schema")
table = lambda name: spark.table(f"{schema}.{name}")


def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{schema}.{name}")
    return table(name)


fund_filings = table("silver_fund_filings")
returns = table("silver_annual_returns")

# COMMAND ----------

life = save(
    gold.fund_life(fund_filings, table("silver_fund_names"), table("bronze_ncen_terminated"), table("bronze_ncen_funds"), table("bronze_ncen_filings")),
    "gold_fund_life",
)
# The newest filing year has no finished returns yet.
last_year = fund_filings.agg(F.year(F.max("filed"))).first()[0] - 1

ended = gold.survivor_gap(returns, life, last_year).withColumn("changed_ids_count_as", F.lit("vanished"))
joined = gold.survivor_gap(*gold.join_changed_ids(returns, life), last_year).withColumn("changed_ids_count_as", F.lit("the same fund"))
gap = save(ended.unionByName(joined), "gold_survivor_gap")
save(gold.rolling_returns(returns), "gold_rolling_returns")
status = save(gold.cohort_status(fund_filings, life), "gold_cohort_status")

# COMMAND ----------

# The public page reads one small file, so it needs no access to the workspace.
columns = ["start_year", "end_year", "funds", "survivors", "return_all", "return_survivors", "annualised_all", "annualised_survivors", "gap"]
rows = lambda df: [r.asDict() for r in df.collect()]
page = {
    "last_year": last_year,
    "last_filing": str(fund_filings.agg(F.max("filed")).first()[0]),
    "funds": life.count(),
    "status": rows(status.where("fund_type != 'DATED'").groupBy("start_year", "status").agg(F.sum("funds").alias("funds")).orderBy("start_year", "status")),
    "gap": rows(gap.where("fund_group = 'ALL' AND changed_ids_count_as = 'vanished'").select(columns).orderBy("start_year", "end_year")),
}
path = "/Volumes/" + schema.replace(".", "/") + "/raw/page.json"
with open(path, "w") as f:
    json.dump(page, f)

display(gap.where("years IN (1, 3, 5, 10)").orderBy("fund_group", "changed_ids_count_as", "start_year", "years"))
