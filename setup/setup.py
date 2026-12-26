# Databricks notebook source
# New lab helper. Use an empty dedicated catalog and the configured external location.
catalog = "banking360_catalog"
raw = "abfss://raw@yourstorageaccount.dfs.core.windows.net/"
for layer in ["bronze","silver","gold","quarantine"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{layer}")
files = [f for f in dbutils.fs.ls(raw) if f.name.lower().endswith(".csv")]
assert len(files)==15
for f in files:
    name=f.name[:-4].lower()
    assert name.isidentifier()
    dbutils.fs.mkdirs(raw+"incremental/"+name+"/")
    table=f"{catalog}.bronze.{name}"
    if not spark.catalog.tableExists(table):
        spark.read.option("header","true").csv(f.path).write.format("delta").mode("error").saveAsTable(table)
    print(name,spark.table(table).count())
