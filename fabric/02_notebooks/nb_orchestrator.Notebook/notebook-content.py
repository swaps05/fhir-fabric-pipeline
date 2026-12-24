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

cfg = load_config()
for r in cfg["resources"]:
    for nb in ["nb_01_ingest_raw", "nb_02_bronze", "nb_03_silver_scd2"]:
        print(f"{r['name']} -> {nb}")
        notebookutils.notebook.run(nb, 3600, {"resource": r["name"], "load_date": load_date})
print(f"Done: {load_date}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
