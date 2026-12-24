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

# CELL ********************

import json
from datetime import datetime, timezone
from pyspark.sql import functions as F, Window

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def load_config(path="/lakehouse/default/Files/config/config.json"):
    with open(path) as f:
        return json.load(f)

def resource_config(cfg, resource):
    return next(r for r in cfg["resources"] if r["name"] == resource)

def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def log_event(resource, load_date, step, status, rows=0, detail=""):
    row = [(utc_now(), resource, load_date, step, status, int(rows), str(detail)[:1000])]
    schema = "logged_at string, resource string, load_date string, step string, status string, rows long, detail string"
    spark.createDataFrame(row, schema).write.format("delta").mode("append").saveAsTable("meta_pipeline_log")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def parse_bundles(pages_df, resource):
    entries = pages_df.select(
        "api_url_or_params", "extraction_timestamp",
        F.explode(F.from_json(F.get_json_object("body", "$.entry"), "array<string>")).alias("entry"))
    res = entries.select(
        F.get_json_object("entry", "$.resource").alias("resource_json"),
        "api_url_or_params", "extraction_timestamp")
    return (res.where(F.get_json_object("resource_json", "$.resourceType") == resource)
        .select(
            F.get_json_object("resource_json", "$.id").alias("resource_id"),
            F.get_json_object("resource_json", "$.meta.versionId").alias("version_id"),
            F.to_timestamp(F.get_json_object("resource_json", "$.meta.lastUpdated")).alias("last_updated"),
            "resource_json", "api_url_or_params",
            F.to_timestamp("extraction_timestamp").alias("extraction_timestamp")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def to_silver(bronze_df, columns):
    selected = []
    for name, spec in columns.items():
        col = F.get_json_object("resource_json", spec["path"])
        kind = spec.get("type", "string")
        if kind == "ref":
            col = F.element_at(F.split(col, "/"), -1)
        elif kind == "string":
            col = F.trim(col)
        else:
            col = col.cast(kind)
        selected.append(col.alias(name))
    latest = Window.partitionBy("resource_id").orderBy(
        F.col("last_updated").desc_nulls_last(), F.col("extraction_timestamp").desc())
    df = (bronze_df.where(F.col("resource_id").isNotNull())
          .withColumn("_rn", F.row_number().over(latest)).where("_rn = 1")
          .select("resource_id", "version_id", "last_updated", "api_url_or_params",
                  "extraction_timestamp", *selected))
    tracked = [F.coalesce(F.col(c).cast("string"), F.lit("~null~")) for c in columns]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *tracked), 256))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def scd2_changes(incoming, current):
    cur = current.select("resource_id", F.col("row_hash").alias("cur_hash"),
                         F.col("last_updated").alias("cur_updated"))
    return (incoming.join(cur, "resource_id", "left")
            .where(F.col("cur_hash").isNull() |
                   ((F.col("cur_hash") != F.col("row_hash")) &
                    (F.col("last_updated") >= F.col("cur_updated"))))
            .drop("cur_hash", "cur_updated"))

def as_new_versions(changes):
    return (changes
            .withColumn("valid_from", F.coalesce("last_updated", "extraction_timestamp"))
            .withColumn("valid_to", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            .withColumn("saved_at", F.current_timestamp()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
