# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d5ce77a3-46ba-45f1-8abf-094a9bc62768",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "5d796cf1-6164-4b0b-93d8-5514668c689c",
# META       "known_lakehouses": [
# META         {
# META           "id": "d5ce77a3-46ba-45f1-8abf-094a9bc62768"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

resource = "Condition"
load_date = "2026-12-20"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_00_common

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import glob
cfg = load_config()
base = f"/lakehouse/default/{cfg['raw_root']}/{resource}/load_date={load_date}"
runs = sorted(glob.glob(f"{base}/run_id=*"))
if not runs:
    raise FileNotFoundError(f"No raw runs under {base}")

pages = []
for path in sorted(glob.glob(f"{runs[-1]}/page_*.json")):   # latest run only
    with open(path, encoding="utf-8") as f:
        body = f.read()
    with open(path[:-5] + ".meta") as f:
        meta = json.load(f)
    pages.append((body, meta["api_url_or_params"], meta["extraction_timestamp"]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(len(pages), "pages,", round(sum(len(p[0]) for p in pages) / 1e6, 1), "MB")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

schema = "body string, api_url_or_params string, extraction_timestamp string"
df = (parse_bundles(spark.createDataFrame(pages, schema), resource)
      .withColumn("load_date", F.lit(load_date))
      .withColumn("saved_at", F.current_timestamp()))

table = f"bronze_{resource.lower()}"
writer = df.write.format("delta").partitionBy("load_date")
if spark.catalog.tableExists(table):
    writer = writer.mode("overwrite").option("replaceWhere", f"load_date = '{load_date}'")
writer.saveAsTable(table)

count = spark.table(table).where(F.col("load_date") == load_date).count()
log_event(resource, load_date, "bronze_saved", "success", count)
print(f"{table}: {count} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
