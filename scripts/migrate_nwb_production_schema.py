"""
Recreate u19_nwb_production tables via DataJoint.
Run this after manually dropping the tables.
"""

import json
import datajoint as dj

# Bypass env-var overrides — use ct5868 credentials from config file
with open("dj_local_conf.json") as _f:
    _conf = json.load(_f)
dj.config["database.host"] = _conf["database.host"]
dj.config["database.user"] = _conf["database.user"]
dj.config["database.password"] = _conf["database.password"]
dj.config["database.port"] = _conf["database.port"]
dj.config["custom"] = _conf["custom"]

s = _conf["custom"]["database.prefix"] + "nwb_production"
dj.conn(reset=True)
print(f"Connected as: {dj.config['database.user']}")
print(f"Schema:       {s}\n")

print("Declaring NWB production tables with DataJoint...")
from u19_pipeline import nwb_production

print("✓ Done\n")

print("=== Tables now in schema ===")
for table_name in nwb_production.schema.list_tables():
    print(f"  {table_name}")

print("\n=== #nwb_export_status ===")
for r in nwb_production.NwbExportStatus.fetch(as_dict=True, order_by="status_id"):
    print(" ", r)
