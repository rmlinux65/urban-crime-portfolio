# ==============================================================================
# SECTION 1: IMPORTS & ENVIRONMENT SETUP
# Reason: Load standard Python tools, HTTP/database libraries, and secrets.
# Outcome: The script can talk to the internet (APIs), Postgres (Neon), and
#          safely read your DATABASE_URL without hardcoding your password.
# ==============================================================================
import os                      # Lets Python read operating system environment variables (like DATABASE_URL)
import time                    # Gives us time.sleep() to pause between API calls so we don't get rate-limited
import datetime as dt          # Date math (e.g., subtracting 14 days from the last loaded date); aliased as 'dt' for brevity
import requests                # HTTP library used to send GET requests to Socrata open-data APIs
import psycopg                 # PostgreSQL driver used to connect to Neon and run SQL commands
from dotenv import load_dotenv # Helper that reads a local .env file into environment variables when testing on your PC

# Load variables from .env (does nothing in GitHub Actions, where secrets are already injected into the environment)
load_dotenv()

# Pull the Neon connection string; using [...] crashes immediately with a clear error if the secret is missing
DATABASE_URL = os.environ["DATABASE_URL"]


# ==============================================================================
# SECTION 2: GLOBAL CONFIGURATION & CITY REGISTRY
# Reason: Centralize tunable knobs and city-specific API differences in one place.
# Outcome: Adding a city or adjusting batch sizes only requires editing here,
#          not hunting through the main ETL loop below.
# ==============================================================================
# Starting date used only the VERY first time a live city table is empty
DEFAULT_START_DATE = "2024-01-01"

# Number of records requested per Socrata API call (Socrata's sweet spot for speed vs. timeouts)
PAGE_SIZE = 5000

# Safety cap per run: 10 pages * 5,000 rows = max 50,000 raw rows per city per run
# Reason: Prevents GitHub Actions timeouts and avoids accidentally filling Neon's 1 GB free tier
MAX_PAGES_PER_RUN = 10

# List of dictionaries describing each city's unique Socrata endpoint and schema metadata
CITIES = [
    {
        "city_id": 1,                                                       # Matches dim_city.city_id in Neon
        "name": "Dallas",                                                   # Human-readable label used in logs and parse_row()
        "source_name": "dallas_crime",                                      # Primary key written into etl_metadata
        "url": "https://www.dallasopendata.com/resource/qv6i-rri7.json",    # Dallas PD Incidents Socrata JSON endpoint
        "date_field": "date1",                                              # Column name Dallas uses for the incident date
        "cadence": "Weekly (daily feed)",                                   # Informational note stored in etl_metadata
        "default_start": DEFAULT_START_DATE,                                # Start at 2024-01-01 on first load
    },
    {
        "city_id": 2,
        "name": "Chicago",
        "source_name": "chicago_crime",
        "url": "https://data.cityofchicago.org/resource/ijzp-q8t2.json",
        "date_field": "date",
        "cadence": "Weekly (7-day lag)",
        "default_start": DEFAULT_START_DATE,
    },
    {
        "city_id": 3,
        "name": "New York",
        "source_name": "nyc_crime",
        "url": "https://data.cityofnewyork.us/resource/5uac-w243.json",
        "date_field": "cmplnt_fr_dt",
        "cadence": "Quarterly (YTD manual upload)",
        "default_start": DEFAULT_START_DATE,
    },
    {
        "city_id": 4,
        "name": "Los Angeles",
        "source_name": "la_crime",
        "url": "https://data.lacity.org/resource/2nrs-mtv8.json",
        "date_field": "date_occ",
        "cadence": "Static 2020-2024 baseline",
        "default_start": "2020-01-01",                                      # Override: LA dataset is a locked 2020-2024 baseline
    },
]


# ==============================================================================
# SECTION 3: HELPER FUNCTIONS (TRANSFORM & EXTRACT)
# Reason: Keep each job isolated, readable, and reusable.
# Outcome: The main loop stays clean while each function handles one specific task.
# ==============================================================================

def classify_offense(desc):
    """
    Reason: Every city names crimes differently. This maps free-text descriptions
            into 4 standardized Power BI categories (Violent, Property, Society, Other).
    Outcome: Returns a single string label for dim_offense_map.tier_1_category.
    """
    # Convert None to "" so .upper() never crashes, then uppercase for case-insensitive matching
    text = (desc or "").upper()

    # Check if any violent-crime keyword appears anywhere in the description
    if any(k in text for k in ("HOMICIDE", "MURDER", "ASSAULT", "BATTERY", "ROBBERY", "RAPE", "SEXUAL", "KIDNAP")):
        return "Violent"

    # Check property-crime keywords next
    if any(k in text for k in ("BURGLARY", "THEFT", "LARCENY", "MOTOR VEHICLE", "AUTO", "ARSON", "VANDALISM", "CRIMINAL DAMAGE")):
        return "Property"

    # Check society/regulatory keywords
    if any(k in text for k in ("NARCOTIC", "DRUG", "WEAPON", "PROSTITUTION", "GAMBLING", "LIQUOR")):
        return "Society"

    # Fallback bucket so no row is ever left uncategorized
    return "Other"


def fetch_socrata_page(url, date_field, start_iso, offset):
    """
    Reason: Download one page (up to 5,000 rows) of crime records starting from start_iso.
    Outcome: Returns a Python list of dictionaries (one dict per JSON record from the API).
    """
    # SoQL (Socrata Query Language) filter: only pull rows on or after our incremental start date
    where_clause = f"{date_field} >= '{start_iso}T00:00:00'"

    # Build URL query parameters for filtering, deterministic sorting, and pagination
    params = {
        "$where": where_clause,          # Server-side date filter
        "$order": f"{date_field} ASC",   # Sort oldest-to-newest so pagination never skips or duplicates rows
        "$limit": PAGE_SIZE,             # Max rows to return in this request
        "$offset": offset,               # Number of rows to skip (0, 5000, 10000, ...)
    }

    # Send HTTP GET request; timeout=60 prevents the script from hanging forever if a city portal stalls
    resp = requests.get(url, params=params, timeout=60)

    # Immediately raise an exception on HTTP errors (404, 429, 500, etc.) instead of parsing broken JSON
    resp.raise_for_status()

    # Decode the JSON response body into a Python list of dicts
    return resp.json()


def get_or_create_offense(cur, cache, city_id, native_code, native_desc):
    """
    Reason: Maintain a normalized dimension table (dim_offense_map) without hitting
            Postgres on every single incident row (which would be very slow).
    Outcome: Returns the integer offense_map_id foreign key for fact_crime_incidents.
    """
    # Guard against NULLs and truncate strings to match VARCHAR(50) and VARCHAR(255) column limits
    code = (native_code or "UNKNOWN")[:50]
    desc = (native_desc or "UNKNOWN")[:255]

    # Unique natural key for this city's offense combination
    key = (city_id, code, desc)

    # FAST PATH: If we already saw this offense during this run, return its ID straight from RAM
    if key in cache:
        return cache[key]

    # SLOW PATH (only once per new offense): Classify it and insert it into Neon
    tier1 = classify_offense(desc)
    tier2 = desc[:60].title()  # Clean Title Case subcategory capped at 60 characters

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

    # Grab the generated (or existing) primary key returned by Postgres
    offense_id = cur.fetchone()[0]

    # Store it in the in-memory cache so future rows with the same offense skip the DB query
    cache[key] = offense_id
    return offense_id


def parse_row(city_name, rec):
    """
    Reason: Each city uses different JSON field names and time formats. This normalizes
            all four schemas into one uniform 10-field tuple.
    Outcome: Returns (inc_id, inc_date, inc_hour, code, desc, loc, lat, lon, arrest, domestic).
    """
    if city_name == "Dallas":
        inc_id = rec.get("incidentnum")                                         # Unique incident number
        raw_date = rec.get("date1", "")                                         # e.g., "2024-01-02T00:00:00.000"
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None               # Slice "YYYY-MM-DD"
        raw_time = rec.get("time1", "")                                         # e.g., "14:35"
        inc_hour = int(raw_time[:2]) if len(raw_time) >= 2 and raw_time[:2].isdigit() else None
        if inc_hour is not None and not (0 <= inc_hour <= 23):                  # Guard against bad hour values like 24 or 99
            inc_hour = None
        code = rec.get("signal") or rec.get("nibrs_code")                       # Fallback to NIBRS code if signal is empty
        desc = rec.get("offincident") or rec.get("nibrs_crime")                 # Fallback to NIBRS crime description
        loc = rec.get("premise")                                                # Location type (e.g., "APARTMENT")
        lat, lon = None, None                                                   # Not parsed here for Dallas
        arrest, domestic = None, None                                           # Not provided in Dallas summary feed

    elif city_name == "Chicago":
        inc_id = str(rec.get("id")) if rec.get("id") is not None else None      # Cast numeric ID to string for consistency
        raw_date = rec.get("date", "")                                          # e.g., "2024-05-13T18:45:00.000"
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None
        inc_hour = int(raw_date[11:13]) if len(raw_date) >= 13 and raw_date[11:13].isdigit() else None
        code = rec.get("iucr")                                                  # Illinois Uniform Crime Reporting code
        desc = rec.get("primary_type")                                          # e.g., "THEFT", "BATTERY"
        loc = rec.get("location_description")
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        arrest = rec.get("arrest")                                              # Boolean true/false
        domestic = rec.get("domestic")                                          # Boolean true/false

    elif city_name == "New York":
        inc_id = rec.get("cmplnt_num")                                          # NYPD complaint number
        raw_date = rec.get("cmplnt_fr_dt", "")
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None
        raw_time = rec.get("cmplnt_fr_tm", "")                                  # e.g., "09:15:00"
        inc_hour = int(raw_time[:2]) if len(raw_time) >= 2 and raw_time[:2].isdigit() else None
        if inc_hour is not None and not (0 <= inc_hour <= 23):
            inc_hour = None
        code = rec.get("ky_cd")                                                 # 3-digit NYPD offense classification code
        desc = rec.get("ofns_desc")
        loc = rec.get("prem_typ_desc")
        lat = rec.get("latitude")
        lon = rec.get("longitude")
        arrest, domestic = None, None

    else:  # Los Angeles
        inc_id = rec.get("dr_no")                                               # LAPD Division of Records Number
        raw_date = rec.get("date_occ", "")
        inc_date = raw_date[:10] if len(raw_date) >= 10 else None
        raw_time = str(rec.get("time_occ", "")).zfill(4)                        # Pad e.g. "930" -> "0930" so [:2] is "09"
        inc_hour = int(raw_time[:2]) if len(raw_time) >= 2 and raw_time[:2].isdigit() else None
        if inc_hour is not None and not (0 <= inc_hour <= 23):
            inc_hour = None
        code = rec.get("crm_cd")
        desc = rec.get("crm_cd_desc")
        loc = rec.get("premis_desc")
        lat = rec.get("lat")
        lon = rec.get("lon")
        arrest, domestic = None, None

    return inc_id, inc_date, inc_hour, code, desc, loc, lat, lon, arrest, domestic


# ==============================================================================
# SECTION 4: MAIN ETL EXECUTION LOOP
# Reason: Connect to Neon once, warm the cache, loop through each city,
#         page through Socrata, upsert into fact_crime_incidents, and log status.
# Outcome: Fresh crime incidents are saved cleanly with zero duplicates and
#          updated row counts/dates recorded in etl_metadata.
# ==============================================================================
# 'with' context manager guarantees the Postgres connection closes cleanly even if an error occurs
with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        # Step 4a: Pre-load existing offense mappings from Neon into a Python dict (RAM)
        # Reason: Avoids re-querying thousands of known offense codes on every run
        offense_cache = {}
        cur.execute("SELECT offense_map_id, city_id, native_code, native_desc FROM dim_offense_map;")
        for oid, cid, code, desc in cur.fetchall():
            offense_cache[(cid, code, desc)] = oid

        # Step 4b: Process each city one at a time
        for cfg in CITIES:
            city_id = cfg["city_id"]
            city_name = cfg["name"]

            # Incremental watermark: ask Neon for the newest incident date we already have for this city
            cur.execute(
                "SELECT MAX(incident_date) FROM fact_crime_incidents WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]

            # If empty, use default_start. Otherwise rewind 14 days to catch late-reported/updated records.
            start_iso = cfg["default_start"] if last_date is None else (last_date - dt.timedelta(days=14)).isoformat()

            print(f"Fetching {city_name} crime incidents from {start_iso}...")
            city_upserted = 0

            # Step 4c: Page through Socrata up to MAX_PAGES_PER_RUN
            for page in range(MAX_PAGES_PER_RUN):
                offset = page * PAGE_SIZE
                records = fetch_socrata_page(cfg["url"], cfg["date_field"], start_iso, offset)

                # Stop early if the API returned zero records (we reached the end of available data)
                if not records:
                    break

                # Collect valid transformed rows into a list so we can bulk-insert them in one DB round-trip
                batch = []
                for rec in records:
                    inc_id, inc_date, inc_hour, code, desc, loc, lat, lon, arrest, domestic = parse_row(city_name, rec)

                    # Data quality guard: skip records missing an ID/date or outside dim_date's 2014-2026 range
                    # (Without this, a typo like "1900-01-01" would break the foreign key to dim_date)
                    if not inc_id or not inc_date or inc_date < "2014-01-01" or inc_date > "2026-12-31":
                        continue

                    # Look up (or create) the foreign key in dim_offense_map
                    offense_id = get_or_create_offense(cur, offense_cache, city_id, code, desc)

                    # Append clean tuple matching the exact column order of the INSERT statement below
                    batch.append((
                        city_id,
                        str(inc_id)[:100],          # Cap at VARCHAR(100)
                        inc_date,
                        inc_hour,
                        offense_id,
                        (loc or "")[:150] or None,  # Cap at VARCHAR(150); store empty string as SQL NULL
                        lat,
                        lon,
                        arrest,
                        domestic,
                    ))

                # Step 4d: Bulk upsert the batch into fact_crime_incidents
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
                    # Commit after every page so progress is permanently saved even if a later page times out
                    conn.commit()
                    city_upserted += len(batch)

                print(f"  Page {page + 1}: processed {len(records)} raw rows ({city_upserted} upserted so far).")

                # If the API returned fewer than PAGE_SIZE rows, there are no more pages left to fetch
                if len(records) < PAGE_SIZE:
                    break

                # Polite 1-second pause between pages to avoid tripping Socrata throttling
                time.sleep(1)

            # Step 4e: Update the audit table (etl_metadata) with true table totals and freshness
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
