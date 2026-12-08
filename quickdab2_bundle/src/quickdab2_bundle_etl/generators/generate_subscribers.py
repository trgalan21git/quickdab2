# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # pl837 – Synthetic 837 subscriber generator
# MAGIC Writes one CSV file per run into the pl837 landing volume so Auto Loader picks it up.
# MAGIC Set `bad_record_pct` above 0 to inject malformed values that land in `_rescued_data`.

# COMMAND ----------

import csv
import io
import random
import re
import string
from datetime import date, datetime, timedelta

# COMMAND ----------

# Default schema = the dev personal schema (current user's short name, same rule the bundle uses).
# _user = spark.sql("SELECT current_user()").first()[0]
# _short_name = re.sub(r"[^a-zA-Z0-9]", "_", _user.split("@")[0]).lower()

dbutils.widgets.text("catalog", "quickdab2_dev")
dbutils.widgets.text("schema", "sch837")

dbutils.widgets.text("volume", "landing_837")
dbutils.widgets.text("num_records", "9")
dbutils.widgets.text("bad_record_pct", "0")   # e.g. 5 = ~5% malformed rows
dbutils.widgets.text("seed", "")              # blank = random each run

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
num_records = int(dbutils.widgets.get("num_records"))
bad_record_pct = float(dbutils.widgets.get("bad_record_pct"))
seed = dbutils.widgets.get("seed")

landing_dir = f"/Volumes/{catalog}/{schema}/{volume}/subscriber"

# COMMAND ----------

COLUMNS = [
    "subscriber_id", "payer_id", "member_id", "group_number", "plan_name",
    "relationship_code", "last_name", "first_name", "middle_initial", "birth_date",
    "gender_code", "address_line1", "city", "state", "zip_code",
    "coverage_effective_date", "coverage_end_date", "cdc_ts",
]

PAYERS = ["84980", "87726", "60054", "62308", "39026"]
PLANS = ["BlueChoice PPO", "Blue Advantage HMO", "Choice Plus PPO", "Open Access Plus", "Gold HMO"]
# X12 individual relationship codes: 18 self, 01 spouse, 19 child, G8 other
RELATIONSHIPS = ["18"] * 7 + ["01", "19", "G8"]
LAST_NAMES = ["Garza", "Nguyen", "Smith", "Hernandez", "Johnson", "Tran", "Martinez",
              "Williams", "Lopez", "Brown", "Patel", "Davis", "Rodriguez", "Wilson"]
FIRST_F = ["Maria", "Linh", "Sarah", "Ana", "Jessica", "Priya", "Emily", "Rosa"]
FIRST_M = ["Jose", "Minh", "James", "Carlos", "Michael", "Raj", "David", "Luis"]
STREETS = ["Avenue P", "Broadway Ave", "Seawall Blvd", "Postoffice St", "Harborside Dr",
           "Stewart Rd", "FM 646", "Gulf Fwy", "Main St", "Texas Ave"]
CITIES = [("Galveston", "77550"), ("Galveston", "77551"), ("Texas City", "77590"),
          ("League City", "77573"), ("Dickinson", "77539"), ("La Marque", "77568"),
          ("Friendswood", "77546"), ("Houston", "77058")]


def random_date(start: date, end: date, rng: random.Random) -> date:
    return start + timedelta(days=rng.randint(0, (end - start).days))


def make_record(seq: int, cdc_ts: datetime, rng: random.Random) -> dict:
    gender = rng.choice(["F", "M", "F", "M", "U"])
    first = rng.choice(FIRST_F if gender == "F" else FIRST_M if gender == "M" else FIRST_F + FIRST_M)
    city, zip_code = rng.choice(CITIES)
    eff = date(rng.choice([2024, 2025, 2026]), rng.randint(1, 12), 1)
    # ~15% of members have a termed coverage; the rest are open-ended (blank end date)
    end = ""
    if rng.random() < 0.15:
        end = (eff + timedelta(days=rng.randint(90, 600))).isoformat()
    return {
        "subscriber_id": f"SUB-{seq}",
        "payer_id": rng.choice(PAYERS),
        "member_id": "".join(rng.choices(string.ascii_uppercase, k=3)) + f"{rng.randint(0, 999_999_999):09d}",
        "group_number": f"TX{rng.randint(0, 9_999_999):07d}",
        "plan_name": rng.choice(PLANS),
        "relationship_code": rng.choice(RELATIONSHIPS),
        "last_name": rng.choice(LAST_NAMES),
        "first_name": first,
        "middle_initial": rng.choice(string.ascii_uppercase) if rng.random() < 0.8 else "",
        "birth_date": random_date(date(1940, 1, 1), date(2024, 12, 31), rng).isoformat(),
        "gender_code": gender,
        "address_line1": f"{rng.randint(100, 9999)} {rng.choice(STREETS)}",
        "city": city,
        "state": "TX",
        "zip_code": zip_code,
        "coverage_effective_date": eff.isoformat(),
        "coverage_end_date": end,
        "cdc_ts": cdc_ts.strftime("%Y-%m-%d %H:%M:%S"),
    }


def corrupt(rec: dict, rng: random.Random) -> dict:
    """Break a typed field so Auto Loader can't cast it and moves the raw value to _rescued_data."""
    field, bad = rng.choice([
        ("birth_date", "1978-13-45"),
        ("birth_date", "04/12/1978"),
        ("coverage_effective_date", "not-a-date"),
        ("cdc_ts", "2026-10-01T25:61:00"),
    ])
    rec[field] = bad
    return rec


def build_csv(n: int, start_seq: int, bad_pct: float, rng: random.Random) -> tuple[str, int]:
    now = datetime.now().replace(microsecond=0)
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=COLUMNS, lineterminator="\n")
    writer.writeheader()
    bad_count = 0
    for i in range(n):
        rec = make_record(start_seq + i, now, rng)
        if rng.random() * 100 < bad_pct:
            rec = corrupt(rec, rng)
            bad_count += 1
        writer.writerow(rec)
    return buf.getvalue(), bad_count

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}`")
dbutils.fs.mkdirs(landing_dir)

rng = random.Random(int(seed)) if seed else random.Random()

# Continue subscriber_id numbering from earlier runs so IDs stay unique across files.
existing = [f for f in dbutils.fs.ls(landing_dir) if f.name.endswith(".csv")]
start_seq = 1001 + sum(int(re.search(r"_n(\d+)", f.name).group(1)) for f in existing if re.search(r"_n(\d+)", f.name))

content, bad_count = build_csv(num_records, start_seq, bad_record_pct, rng)
file_name = f"subscriber_{datetime.now():%Y%m%d_%H%M%S}_n{num_records}.csv"
file_path = f"{landing_dir}/{file_name}"

with open(file_path, "w") as f:
    f.write(content)

print(f"Wrote {num_records} rows ({bad_count} malformed) -> {file_path}")
print(f"subscriber_id range: SUB-{start_seq} .. SUB-{start_seq + num_records - 1}")

# COMMAND ----------

# dbutils.widgets.removeAll()