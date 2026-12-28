# ==============================================================================
# SECTION 1: IMPORTS & ENVIRONMENT SETUP
# Reason: Load standard utilities, HTTP/database libraries, and secrets.
# Outcome: Enables API requests, PostgreSQL (Neon) connections, weekly call
#          aggregation, and secure reading of DATABASE_URL without hardcoding it.
# ==============================================================================
import os                          # Reads operating system environment variables (e.g., DATABASE_URL)
import datetime as dt              # Date parsing and arithmetic (e.g., computing ISO Monday week starts)
from collections import defaultdict  # Dictionary that auto-initializes missing keys to 0 for counting calls
import requests                    # HTTP library used to query LA Open Data's Socrata API
import psycopg                     # PostgreSQL driver used to connect to Neon and execute SQL
from dotenv import load_dotenv     # Loads variables from a local .env file during local testing

# Loads variables from .env (no-op in GitHub Actions, where secrets are already injected into the environment)
load_dotenv()

# Pulls the Neon connection string; using [...] fails fast with a clear error if the secret is missing
DATABASE_URL = os.environ["DATABASE_URL"]


# ==============================================================================
# SECTION 2: GLOBAL CONFIGURATION
# Reason: Centralizes the LA Calls for Service endpoint and pagination limits.
# Outcome: Keeps batch sizes and initial start date easy to adjust in one place.
# ==============================================================================
# LA Calls for Service (2024-Present) Socrata JSON endpoint
LA_CFS_URL = "https://data.lacity.org/resource/xjgu-z4ju.json"

# Starting date used only on the initial load when LA has no rows in fact_response_times yet
DEFAULT_START_DATE = "2024-01-01"

# Records requested per Socrata API call
PAGE_SIZE = 5000

# Safety cap per run: 6 pages * 5,000 rows = up to 30,000 dispatched calls per weekly run
MAX_PAGES_PER_RUN = 25


# ==============================================================================
# SECTION 3: HELPER FUNCTIONS
# Reason: Isolate reusable date math, LA Socrata ingestion, and metadata seeding.
# Outcome: Main execution block stays concise and easy to read.
# ==============================================================================

def iso_week_start(date_str):
    """
    Reason: fact_response_times stores data at weekly granularity anchored on Monday.
    Outcome: Returns the ISO Monday date string (YYYY-MM-DD) for any input YYYY-MM-DD date.
    """
    d = dt.date.fromisoformat(date_str[:10])      # Parse just the YYYY-MM-DD portion into a date object
    monday = d - dt.timedelta(days=d.weekday())   # weekday() is 0 for Monday ... 6 for Sunday; subtract to reach Monday
    return monday.isoformat()                     # Convert back to YYYY-MM-DD string for SQL inserts and grouping


def load_la_calls_for_service(cur, conn):
    """
    Reason: Pulls LAPD Calls for Service from Socrata and aggregates them into
            weekly call volume by priority level.
    Outcome: Upserts weekly rows into fact_response_times for city_id=4 and
             updates the la_911_calls row in etl_metadata.
    """
    city_id = 4  # Los Angeles in dim_city

    # Incremental watermark: check the latest week_start already stored for LA
    cur.execute(
        "SELECT MAX(week_start) FROM fact_response_times WHERE city_id = %s;",
        (city_id,),
    )
    last_week = cur.fetchone()[0]

    # If empty, start at DEFAULT_START_DATE; otherwise rewind 14 days to capture late/updated dispatches
    start_iso = DEFAULT_START_DATE if last_week is None else (last_week - dt.timedelta(days=14)).isoformat()

    print(f"Fetching LA Calls for Service (xjgu-z4ju) from {start_iso}...")

    # In-memory counter keyed by (week_start, priority_label) -> integer call count
    buckets = defaultdict(int)
    max_date_seen = None  # Tracks newest valid dispatch_date seen in this run
    total_fetched = 0     # Tracks total raw API rows processed across pages

    # Page through Socrata up to MAX_PAGES_PER_RUN
    for page in range(MAX_PAGES_PER_RUN):
        params = {
            "$where": f"dispatch_date >= '{start_iso}T00:00:00'",  # Server-side date filter
            "$order": "dispatch_date ASC",                          # Sort oldest-to-newest for stable pagination
            "$limit": PAGE_SIZE,                                    # Max rows per request
            "$offset": page * PAGE_SIZE,                            # Rows to skip (0, 5000, 10000, ...)
        }
        try:
            # Timeout after 60s so a slow portal does not hang the workflow
            resp = requests.get(LA_CFS_URL, params=params, timeout=60)
            resp.raise_for_status()
            records = resp.json()
        except requests.exceptions.RequestException as exc:
            # Log a warning and stop paging rather than crashing the entire weekly workflow
            print(f"  Warning: LA Calls for Service request failed on page {page + 1}: {exc}")
            break

        # Stop early when no more records are returned
        if not records:
            break

        # Transform and aggregate each raw call into its weekly priority bucket
        for rec in records:
            raw_date = rec.get("dispatch_date")
            if not raw_date or len(raw_date) < 10:
                continue  # Skip rows missing a usable date

            d_str = raw_date[:10]
            # Data quality guard: keep dates within dim_date's 2014-2026 range
            if d_str < "2014-01-01" or d_str > "2026-12-31":
                continue

            if max_date_seen is None or d_str > max_date_seen:
                max_date_seen = d_str

            week_start = iso_week_start(d_str)

            # Prefer call_type_code, fall back to priority, then "Dispatched" if both are missing
            priority_raw = str(rec.get("call_type_code") or rec.get("priority") or "Dispatched").strip()
            # Format numeric codes as "Priority X" and truncate text labels to 40 chars
            priority_label = f"Priority {priority_raw}" if priority_raw.isdigit() else priority_raw[:40]

            # Increment the weekly call count for this (week_start, priority_label) pair
            buckets[(week_start, priority_label)] += 1

        total_fetched += len(records)
        print(f"  Page {page + 1}: processed {len(records)} LA calls ({total_fetched} total).")

        # Fewer than PAGE_SIZE rows indicates the end of the dataset
        if len(records) < PAGE_SIZE:
            break

    # Convert aggregated buckets dict into tuples matching fact_response_times column order
    # avg_response_minutes and missing_timestamp_pct are None because this feed only tracks volume
    rows = [
        (city_id, wk, prio, None, vol, None)
        for (wk, prio), vol in buckets.items()
    ]

    # Bulk upsert aggregated weekly rows into Neon
    if rows:
        cur.executemany(
            """
            INSERT INTO fact_response_times (
                city_id, week_start, priority_level,
                avg_response_minutes, call_volume, missing_timestamp_pct
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (city_id, week_start, priority_level) DO UPDATE SET
                call_volume   = EXCLUDED.call_volume,
                loaded_at_utc = NOW();
            """,
            rows,
        )
        conn.commit()

    # Query true table totals and latest week_start for etl_metadata
    cur.execute(
        "SELECT COUNT(*), MAX(week_start) FROM fact_response_times WHERE city_id = %s;",
        (city_id,),
    )
    total_rows, max_wk = cur.fetchone()
    status = "SUCCESS" if total_rows > 0 else "SKIPPED"

    # Update etl_metadata with LA's current freshness and status
    cur.execute(
        """
        INSERT INTO etl_metadata (
            source_name, last_etl_run_utc, max_incident_date,
            expected_cadence, row_count, status, notes
        ) VALUES (
            'la_911_calls', NOW(), %s,
            'Weekly (Socrata CFS)', %s, %s,
            'LAPD Calls for Service (xjgu-z4ju) aggregated weekly by priority; volume feed'
        )
        ON CONFLICT (source_name) DO UPDATE SET
            last_etl_run_utc  = EXCLUDED.last_etl_run_utc,
            max_incident_date = EXCLUDED.max_incident_date,
            row_count         = EXCLUDED.row_count,
            status            = EXCLUDED.status,
            notes             = EXCLUDED.notes;
        """,
        (max_wk, total_rows, status),
    )
    conn.commit()
    print(f"Finished LA Calls for Service: {total_rows} weekly rows (through {max_wk}).")


def register_external_911_sources(cur, conn):
    """
    Reason: Track cities whose 911 response-time reports are published as separate
            PDF/Excel/web summaries rather than a single Socrata API.
    Outcome: Upserts PENDING placeholder rows in etl_metadata with source URLs and
             known data-quality caveats so BI dashboards can surface them transparently.
    """
    external_sources = [
        (
            "nyc_911_response",
            "Weekly summary report",
            "PENDING",
            "Source: nyc.gov/site/911reporting (weekly avg minutes by Critical/Serious/Non-Critical)",
        ),
        (
            "dallas_911_response",
            "Daily Patrol report",
            "PENDING",
            "Source: dallaspolice.net/resource/crime-reports (daily response times by priority)",
        ),
        (
            "chicago_911_response",
            "Aggregate CAD report",
            "PENDING",
            "Source: Chicago OPSA / 911 CAD (~30% missing arrival timestamps in 2026 caveat)",
        ),
    ]
    for source_name, cadence, status, notes in external_sources:
        cur.execute(
            """
            INSERT INTO etl_metadata (
                source_name, last_etl_run_utc, max_incident_date,
                expected_cadence, row_count, status, notes
            ) VALUES (%s, NOW(), NULL, %s, 0, %s, %s)
            ON CONFLICT (source_name) DO UPDATE SET
                last_etl_run_utc = EXCLUDED.last_etl_run_utc,
                notes            = EXCLUDED.notes;
            """,
            (source_name, cadence, status, notes),
        )
    conn.commit()
    print("Registered metadata entries for NYC, Dallas, and Chicago 911 response-time reports.")


# ==============================================================================
# SECTION 4: MAIN EXECUTION
# Reason: Open one Neon connection and run both 911 ingestion/registration steps.
# Outcome: Context manager guarantees the connection closes cleanly when done.
# ==============================================================================
with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        load_la_calls_for_service(cur, conn)
        register_external_911_sources(cur, conn)
