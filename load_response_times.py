import os
import datetime as dt
from collections import defaultdict
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

# LA Calls for Service (2024-Present) on LA Open Data (Socrata)
LA_CFS_URL = "https://data.lacity.org/resource/xjgu-z4ju.json"
DEFAULT_START_DATE = "2024-01-01"
PAGE_SIZE = 5000
MAX_PAGES_PER_RUN = 6  # Up to 30,000 calls per weekly run


def iso_week_start(date_str):
    """Return the ISO Monday YYYY-MM-DD for any YYYY-MM-DD date string."""
    d = dt.date.fromisoformat(date_str[:10])
    monday = d - dt.timedelta(days=d.weekday())
    return monday.isoformat()


def load_la_calls_for_service(cur, conn):
    city_id = 4
    cur.execute(
        "SELECT MAX(week_start) FROM fact_response_times WHERE city_id = %s;",
        (city_id,),
    )
    last_week = cur.fetchone()[0]
    start_iso = DEFAULT_START_DATE if last_week is None else (last_week - dt.timedelta(days=14)).isoformat()

    print(f"Fetching LA Calls for Service (xjgu-z4ju) from {start_iso}...")
    # Aggregate calls by (week_start, priority_level)
    buckets = defaultdict(int)
    max_date_seen = None
    total_fetched = 0

    for page in range(MAX_PAGES_PER_RUN):
        params = {
            "$where": f"dispatch_date >= '{start_iso}T00:00:00'",
            "$order": "dispatch_date ASC",
            "$limit": PAGE_SIZE,
            "$offset": page * PAGE_SIZE,
        }
        try:
            resp = requests.get(LA_CFS_URL, params=params, timeout=60)
            resp.raise_for_status()
            records = resp.json()
        except requests.exceptions.RequestException as exc:
            print(f"  Warning: LA Calls for Service request failed on page {page + 1}: {exc}")
            break

        if not records:
            break

        for rec in records:
            raw_date = rec.get("dispatch_date")
            if not raw_date or len(raw_date) < 10:
                continue
            d_str = raw_date[:10]
            if d_str < "2014-01-01" or d_str > "2026-12-31":
                continue

            if max_date_seen is None or d_str > max_date_seen:
                max_date_seen = d_str

            week_start = iso_week_start(d_str)
            priority_raw = str(rec.get("call_type_code") or rec.get("priority") or "Dispatched").strip()
            priority_label = f"Priority {priority_raw}" if priority_raw.isdigit() else priority_raw[:40]
            buckets[(week_start, priority_label)] += 1

        total_fetched += len(records)
        print(f"  Page {page + 1}: processed {len(records)} LA calls ({total_fetched} total).")
        if len(records) < PAGE_SIZE:
            break

    rows = [
        (city_id, wk, prio, None, vol, None)
        for (wk, prio), vol in buckets.items()
    ]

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

    cur.execute(
        "SELECT COUNT(*), MAX(week_start) FROM fact_response_times WHERE city_id = %s;",
        (city_id,),
    )
    total_rows, max_wk = cur.fetchone()
    status = "SUCCESS" if total_rows > 0 else "SKIPPED"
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
    """Register metadata placeholders for cities publishing PDF/Excel/web CAD summaries."""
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


with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        load_la_calls_for_service(cur, conn)
        register_external_911_sources(cur, conn)
