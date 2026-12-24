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

import os, time, requests
from datetime import date, timedelta
from urllib.parse import urlencode

def get_with_retry(url, cfg):
    for attempt in range(cfg["max_retries"]):
        try:
            r = requests.get(url, headers={"Accept": "application/fhir+json"}, timeout=cfg["timeout_seconds"])
            r.raise_for_status()
            r.json()  # fail on a half-received response
            return r.text
        except (requests.RequestException, ValueError):
            if attempt == cfg["max_retries"] - 1:
                raise
            time.sleep(2 ** attempt * 2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cfg = load_config()
next_day = (date.fromisoformat(load_date) + timedelta(days=1)).isoformat()
params = [("_lastUpdated", f"ge{load_date}T00:00:00Z"), ("_lastUpdated", f"lt{next_day}T00:00:00Z"),
          ("_sort", "_lastUpdated"), ("_count", cfg["page_size"])]
url = f"{cfg['base_url']}/{resource}?{urlencode(params)}"
run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
out_dir = f"/lakehouse/default/{cfg['raw_root']}/{resource}/load_date={load_date}/run_id={run_id}"
os.makedirs(out_dir, exist_ok=True)

page = total = 0
try:
    while url and page < cfg["max_pages_per_resource"]:
        called_at = utc_now()
        body = get_with_retry(url, cfg)
        page += 1
        bundle = json.loads(body)
        with open(f"{out_dir}/page_{page:04d}.json", "w", encoding="utf-8") as f:
            f.write(body)
        with open(f"{out_dir}/page_{page:04d}.meta", "w") as f:
            json.dump({"api_url_or_params": url, "extraction_timestamp": called_at}, f)
        n = len(bundle.get("entry", []))
        total += n
        log_event(resource, load_date, "api_call", "success", n, url)
        url = next((l["url"] for l in bundle.get("link", []) if l["relation"] == "next"), None)
    log_event(resource, load_date, "raw_saved", "truncated_at_page_cap" if url else "complete", total, out_dir)
except Exception as e:
    log_event(resource, load_date, "raw_saved", "failed", total, e)
    raise

print(f"{resource} {load_date}: {page} pages, {total} records")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
