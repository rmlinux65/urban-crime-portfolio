import os
import time
import datetime as dt
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

# Cap initial backfill so Neon free-tier storage stays lean
DEFAULT_START_DATE = "2024-01-01"
PAGE_SIZE = 5000
MAX_PAGES_PER_RUN = 10  # Safety cap (up to 50k rows/city per run); raise once verified

CITIES = [
    {
        "city_id": 1,
        "name": "Dallas",
        "source_name": "dallas_crime",
        "url": "https://www.dallasopendata.com/resource/qv6i-rri7.json",
        "date_field": "date1",
        "cadence": "Weekly (daily feed)",
    },
    {
        "city_id": 2,
        "name": "Chicago",
        "source_name": "chicago_crime",
        "url": "https://data.cityofchicago.org/resource/ijzp-q8t2.json",
        "date_field": "date",
        "cadence": "Weekly (7-day lag)",
    },
]


def classify_offense(desc):
    text = (desc or "").upper()
    if any(k in text for k in ("HOMICIDE", "MURDER", "ASSAULT", "BATTERY", "ROBBERY", "RAPE", "SEXUAL", "KIDNAP")):
        return "Violent"
    if any(k in text for k in ("BURGLARY", "THEFT", "LARCENY", "MOTOR VEHICLE", "AUTO", "ARSON", "VANDALISM", "CRIMINAL DAMAGE")):
        return "Property"
    if any(k in text for k in ("NARCOTIC", "DRUG", "WEAPON", "PROSTITUTION", "GAMBLING", "LIQUOR")):
        return "Society"
    return "Other"


def fetch_socrata_page(url, date_field, start_iso, offset):
    where_clause = f"{date_field} >= '{start_iso}T00:00:00'"
    params = {
        "$where": where_clause,
        "$order": f"{date_field} ASC",
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }
    resp = requests.get(url, params=params, timeout=60)
    resp.raise_for_status()
    return resp.json()


def get_or_create_offense(cur, cache, city_id, native_code, native_desc):
    code = (native_code or "UNKNOWN")[:50]
    desc = (native_desc or "UNKNOWN")[:255]
    key = (city_id, code, desc)
    if key in cache:
        return cache[key]

    tier1 = classify_offense(desc)
    tier2 = desc[:60].title()
    cur.execute(
        """
        INSERT INTO dim_offense_map (city_id, native_code, native_desc, tier_1_category, tier_2_subcat)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (city_id, native_code, native_desc) DO UPDATE
            SET tier_1_category = EXCLUDED.tier_1_category
        RETURNING offense_map_id;
        """,
        (city_id, code, desc, tier1, tier2),
    )
    offense_id = cur.fetchone()[0]
    cache[key] = offense_id
    return offense_id


def parse_row(city_name, rec):
    if city_name == "Dallas":
        inc_id = rec.get("incidentnum")
        raw_date = rec.get("date1", "")
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None
        raw_time = rec.get("time1", "")
        inc_hour = int(raw_time[:2]) if len(raw_time) >= 2 and raw_time[:2].isdigit() else None
        if inc_hour is not None and not (0 <= inc_hour <= 23):
            inc_hour = None
        code = rec.get("signal") or rec.get("nibrs_code")
        desc = rec.get("offincident") or rec.get("nibrs_crime")
        loc = rec.get("premise")
        lat, lon = None, None
        arrest, domestic = None, None
    else:  # Chicago
        inc_id = str(rec.get("id")) if rec.get("id") is not None else None
        raw_date = rec.get("date", "")
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None
        inc_hour = int(raw_date[11:13]) if len(raw_date) >= 13 and raw_date[11:13].isdigit() else None
        code = rec.get("iucr")
        desc = rec.get("primary_type")
        loc = rec.get("location_description")
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        arrest = rec.get("arrest")
        domestic = rec.get("domestic")

    return inc_id, inc_date, inc_hour, code, desc, loc, lat, lon, arrest, domestic


with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        offense_cache = {}
        cur.execute("SELECT offense_map_id, city_id, native_code, native_desc FROM dim_offense_map;")
        for oid, cid, code, desc in cur.fetchall():
            offense_cache[(cid, code, desc)] = oid

        for cfg in CITIES:
            city_id = cfg["city_id"]
            city_name = cfg["name"]

            cur.execute(
                "SELECT MAX(incident_date) FROM fact_crime_incidents WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]
            start_iso = DEFAULT_START_DATE if last_date is None else (last_date - dt.timedelta(days=14)).isoformat()

            print(f"Fetching {city_name} crime incidents from {start_iso}...")
            city_upserted = 0

            for page in range(MAX_PAGES_PER_RUN):
                offset = page * PAGE_SIZE
                records = fetch_socrata_page(cfg["url"], cfg["date_field"], start_iso, offset)
                if not records:
                    break

                batch = []
                for rec in records:
                    inc_id, inc_date, inc_hour, code, desc, loc, lat, lon, arrest, domestic = parse_row(city_name, rec)
                    if not inc_id or not inc_date or inc_date < "2014-01-01" or inc_date > "2026-12-31":
                        continue
                    offense_id = get_or_create_offense(cur, offense_cache, city_id, code, desc)
                    batch.append((
                        city_id,
                        str(inc_id)[:100],
                        inc_date,
                        inc_hour,
                        offense_id,
                        (loc or "")[:150] or None,
                        lat,
                        lon,
                        arrest,
                        domestic,
                    ))

                if batch:
                    cur.executemany(
                        """
                        INSERT INTO fact_crime_incidents (
                            city_id, native_incident_id, incident_date, incident_hour,
                            offense_map_id, location_type, latitude, longitude,
                            arrest_flag, domestic_flag
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (city_id, native_incident_id) DO UPDATE SET
                            incident_date  = EXCLUDED.incident_date,
                            incident_hour  = EXCLUDED.incident_hour,
                            offense_map_id = EXCLUDED.offense_map_id,
                            location_type  = EXCLUDED.location_type,
                            arrest_flag    = EXCLUDED.arrest_flag,
                            domestic_flag  = EXCLUDED.domestic_flag,
                            loaded_at_utc  = NOW();
                        """,
                        batch,
                    )
                    conn.commit()
                    city_upserted += len(batch)

                print(f"  Page {page + 1}: processed {len(records)} raw rows ({city_upserted} upserted so far).")
                if len(records) < PAGE_SIZE:
                    break
                time.sleep(1)

            cur.execute(
                "SELECT COUNT(*), MAX(incident_date) FROM fact_crime_incidents WHERE city_id = %s;",
                (city_id,),
            )
            city_total, city_max_date = cur.fetchone()
            cur.execute(
                """
                INSERT INTO etl_metadata (
                    source_name, last_etl_run_utc, max_incident_date,
                    expected_cadence, row_count, status, notes
                ) VALUES (%s, NOW(), %s, %s, %s, 'SUCCESS', %s)
                ON CONFLICT (source_name) DO UPDATE SET
                    last_etl_run_utc  = EXCLUDED.last_etl_run_utc,
                    max_incident_date = EXCLUDED.max_incident_date,
                    row_count         = EXCLUDED.row_count,
                    status            = EXCLUDED.status,
                    notes             = EXCLUDED.notes;
                """,
                (
                    cfg["source_name"],
                    city_max_date,
                    cfg["cadence"],
                    city_total,
                    f"Socrata incremental load ({city_upserted} upserted this run)",
                ),
            )
            conn.commit()
            print(f"Finished {city_name}: {city_total} total rows (through {city_max_date}).")
