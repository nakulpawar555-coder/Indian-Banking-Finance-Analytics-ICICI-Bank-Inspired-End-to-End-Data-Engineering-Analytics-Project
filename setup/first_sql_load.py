# Databricks notebook source
# New helper for an EMPTY lab database only. Run after Gold, before the publisher.
catalog="banking360_catalog"
scope="banking360-sql-secrets"
options=dict(host="your-sql-server.database.windows.net",port="1433",database="banking360_db",user=dbutils.secrets.get(scope,"sql-username"),password=dbutils.secrets.get(scope,"sql-password"))
tables=[t.name for t in spark.catalog.listTables(catalog+".gold") if not t.isTemporary and t.tableType!="VIEW"]
assert len(tables)==18
for name in sorted(tables):
    assert name.isidentifier()
    df=spark.table(f"{catalog}.gold.{name}")
    df.write.format("sqlserver").options(**options).option("dbtable","dbo."+name).mode("errorifexists").save()
    print(name,df.count())
