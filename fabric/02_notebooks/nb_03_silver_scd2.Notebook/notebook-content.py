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

from delta.tables import DeltaTable
cfg = load_config()
bronze = spark.table(f"bronze_{resource.lower()}").where(F.col("load_date") == load_date)
incoming = to_silver(bronze, resource_config(cfg, resource)["columns"])
table = f"lh_silver.silver_{resource.lower()}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if not spark.catalog.tableExists(table):
    # first load: every record is a current version
    as_new_versions(incoming).write.format("delta").saveAsTable(table)
    changed = spark.table(table).count()
else:
    current = spark.table(table).where("is_current")
    staging = f"lh_silver.stg_{resource.lower()}"
    scd2_changes(incoming, current).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(staging)
    changes = spark.table(staging)
    changed = changes.count()
    if changed:
        new_rows = as_new_versions(changes)
        # step 1: close the old version
        (DeltaTable.forName(spark, table).alias("t")
            .merge(new_rows.alias("s"), "t.resource_id = s.resource_id AND t.is_current = true")
            .whenMatchedUpdate(set={"is_current": "false", "valid_to": "s.valid_from"})
            .execute())
        # step 2: insert the new version
        new_rows.write.format("delta").mode("append").saveAsTable(table)

log_event(resource, load_date, "silver_scd2", "success", changed)
print(f"{table}: {changed} new versions, {spark.table(table).count()} total rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for t in ["patient", "encounter", "observation", "condition"]:
    print(t, spark.table(f"lh_silver.silver_{t}").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
