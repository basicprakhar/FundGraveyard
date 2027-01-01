import shutil
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pyspark.sql import functions as F

# The other files in the zips (labels, prospectus text, tag descriptions) are not needed.
TABLES = {
    "rr1": {"sub.tsv": "bronze_filings", "scn.tsv": "bronze_fund_names", "num.tsv": "bronze_numbers"},
    "ncen": {
        "SUBMISSION.tsv": "bronze_ncen_filings",
        "TERMINATED_ORGANIZATION.tsv": "bronze_ncen_terminated",
        "FUND_REPORTED_INFO.tsv": "bronze_ncen_funds",
    },
}


def unzip_one(volume, path, members):
    """Extract some members of one zip. Returns one dict per extracted file."""
    files = []
    with zipfile.ZipFile(path) as archive:
        for member, table in members.items():
            target = Path(volume, "unzipped", table, path.stem + ".tsv")
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(member) as source, open(target, "wb") as out:
                shutil.copyfileobj(source, out, 1 << 24)
            with open(target, "rb") as f:
                header = f.readline().decode().rstrip("\r\n")
                rows = sum(1 for line in f if line.strip())
            files.append({"table": table, "zip": path.name, "path": str(target), "header": header, "rows": rows})
    return files


def unzip(volume, already_loaded):
    """Extract the needed members of all new zips, several zips at a time."""
    tasks = []
    for folder, members in TABLES.items():
        for path in sorted(Path(volume, folder).glob("*.zip")):
            new = {m: t for m, t in members.items() if (t, path.name) not in already_loaded}
            if new:
                tasks.append((path, new))
    with ThreadPoolExecutor(8) as pool:
        results = pool.map(lambda task: unzip_one(volume, *task), tasks)
        return [file for files in results for file in files]


def read_tsv(spark, files):
    """Read files of one table. Spark matches CSV columns by position, so the headers must be identical."""
    headers = {f["header"] for f in files}
    if len(headers) > 1:
        raise ValueError(f"Columns changed between files of {files[0]['table']}")
    schema = ", ".join(f"`{c.lower()}` STRING" for c in headers.pop().split("\t"))
    return (
        spark.read.schema(schema)
        .option("sep", "\t").option("header", True)
        .option("quote", "").option("mode", "FAILFAST")
        .csv([f["path"] for f in files])
        .withColumn("source_file", F.concat(F.regexp_extract(F.col("_metadata.file_name"), r"^(.*)\.tsv$", 1), F.lit(".zip")))
    )


def load(spark, volume, schema):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {schema}.bronze_files (table_name STRING, source_file STRING, row_count BIGINT, loaded_at TIMESTAMP)")
    done = {(r.table_name, r.source_file) for r in spark.table(f"{schema}.bronze_files").collect()}
    new = unzip(volume, done)

    for table in sorted({f["table"] for f in new}):
        files = [f for f in new if f["table"] == table]
        names = ", ".join(f"'{f['zip']}'" for f in files)
        writer = read_tsv(spark, files).write.mode("overwrite")
        if spark.catalog.tableExists(f"{schema}.{table}"):
            # Replaces only these files, so a run that crashed halfway leaves no duplicates.
            writer = writer.option("replaceWhere", f"source_file IN ({names})")
        writer.saveAsTable(f"{schema}.{table}")

        loaded = {r.source_file: r["count"] for r in
                  spark.table(f"{schema}.{table}").where(f"source_file IN ({names})").groupBy("source_file").count().collect()}
        wrong = [f["zip"] for f in files if loaded.get(f["zip"], 0) != f["rows"]]
        if wrong:
            raise ValueError(f"{table}: row count differs from the zip for {wrong}")
        rows = ", ".join(f"('{table}', '{f['zip']}', {f['rows']}, current_timestamp())" for f in files)
        spark.sql(f"INSERT INTO {schema}.bronze_files VALUES {rows}")

    shutil.rmtree(Path(volume, "unzipped"), ignore_errors=True)
