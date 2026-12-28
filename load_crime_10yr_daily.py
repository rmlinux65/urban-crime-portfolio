# ==============================================================================
# SECTION 1: IMPORTS & ENVIRONMENT SETUP
# Reason: Load standard utilities, HTTP client, Postgres driver, and .env loader.
# Outcome: Connects securely to Neon using DATABASE_URL from environment/secrets.
# ==============================================================================
import os
import time
import calendar
import datetime as dt
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]


# ==============================================================================
# SECTION 2: 10-YEAR CONFIGURATION (DALLAS & CHICAGO ONLY)
# Reason: Only Dallas (qv6i-rri7) and Chicago (ijzp-q8t2) provide a single live
#         API covering 2016-01-01 through the present.
# Outcome: Produces a clean, apples-to-apples 10-year daily dataset in ~32k rows.
# ==============================================================================
START_DATE = "2016-01-01"
END_DATE = "2026-12-31"
PAGE_SIZE = 5000
MAX_RETRIES = 4

CITIES = [
    {
        "city_id": 1,
        "name": "Dallas",
        "source_name": "dallas_crime_10yr_daily",
        "url": "https://www.dallasopendata.com/resource/qv6i-rri7.json",
        "date_field": "date1",
        "desc_field": "offincident",
        "has_flags": False,
        "use_ymd_cols": True,   # Dallas has native year1, month1, day1 columns
        "chunk_by": "month",    # Smaller monthly windows prevent Socrata 90s timeouts
        "cadence": "Weekly (daily feed)",
    },
    {
        "city_id": 2,
        "name": "Chicago",
        "source_name": "chicago_crime_10yr_daily",
        "url": "https://data.cityofchicago.org/resource/ijzp-q8t2.json",
        "date_field": "date",
        "desc_field": "primary_type",
        "has_flags": True,
        "use_ymd_cols": False,
        "chunk_by": "year",
        "cadence": "Weekly (7-day lag)",
    },
]


# ==============================================================================
# SECTION 3: HELPER FUNCTIONS
# Reason: Standardize offense text into 4 categories and query Socrata in
#         bounded chunks with retry logic to handle slow portal responses.
# Outcome: Fast, timeout-resistant daily counts per (incident_date, tier_1_category).
# ==============================================================================
def classify_offense(desc):
    text = (desc or "").upper()
    if any(k in text for k in ("HOMICIDE", "MURDER", "ASSAULT", "BATTERY", "ROBBERY", "RAPE", "SEXUAL", "KIDNAP")):
        return "Violent"
    if any(k in text for k in ("BURGLARY", "THEFT", "LARCENY", "MOTOR VEHICLE", "AUTO", "ARSON", "VANDALISM", "CRIMINAL DAMAGE")):
        return "Property"
    if any(k in text for k in ("NARCOTIC", "DRUG", "WEAPON", "PROSTITUTION", "GAMBLING", "LIQUOR")):
        return "Society"
    return "Other"


def get_with_retry(url, params, label):
    """Executes an HTTP GET with retry and backoff for timeouts and 5xx errors."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=120)
            if resp.ok:
                return resp.json()
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
                wait = attempt * 5
                print(f"  HTTP {resp.status_code} on {label}. Retrying in {wait}s ({attempt}/{MAX_RETRIES})...")
                time.sleep(wait)
                continue
            print(f"  ERROR {resp.status_code} from {label}: {resp.text[:1000]}")
            resp.raise_for_status()
        except requests.exceptions.RequestException as exc:
            if attempt >= MAX_RETRIES:
                raise
            wait = attempt * 5
            print(f"  Request error on {label}: {exc}. Retrying in {wait}s ({attempt}/{MAX_RETRIES})...")
            time.sleep(wait)


def fetch_daily_aggregates_window(cfg, win_start, win_end):
    """
    Reason: Pulls pre-aggregated (date, offense_description, count) rows for a
            bounded date window (month or year). Uses native year1/month1/day1
            for Dallas to avoid Socrata date_trunc_ymd() 400 errors.
    Outcome: Returns a dict keyed by (incident_date, tier_1_category) with summed counts.
    """
    df = cfg["date_field"]
    of = cfg["desc_field"]
    use_ymd = cfg.get("use_ymd_cols", False)

    if use_ymd:
        select_expr = f"year1, month1, day1, {of} AS offense_desc, count(*) AS cnt"
        group_expr = f"year1, month1, day1, {of}"
        order_expr = "year1 ASC, month1 ASC, day1 ASC"
        # Filter directly on date1 using ISO date prefix (works for both text & timestamp)
        where_expr = f"{df} >= '{win_start}T00:00:00' AND {df} <= '{win_end}T23:59:59'"
    elif cfg["has_flags"]:
        select_expr = (
            f"date_trunc_ymd({df}) AS inc_date, "
            f"{of} AS offense_desc, "
            f"count(*) AS cnt, "
            f"sum(case(arrest=true, 1, true, 0)) AS arrest_cnt, "
            f"sum(case(domestic=true, 1, true, 0)) AS domestic_cnt"
        )
        group_expr = f"date_trunc_ymd({df}), {of}"
        order_expr = f"date_trunc_ymd({df}) ASC"
        where_expr = f"{df} >= '{win_start}T00:00:00' AND {df} <= '{win_end}T23:59:59'"
    else:
        select_expr = f"date_trunc_ymd({df}) AS inc_date, {of} AS offense_desc, count(*) AS cnt"
        group_expr = f"date_trunc_ymd({df}), {of}"
        order_expr = f"date_trunc_ymd({df}) ASC"
        where_expr = f"{df} >= '{win_start}T00:00:00' AND {df} <= '{win_end}T23:59:59'"

    daily_totals = {}
    offset = 0

    while True:
        params = {
            "$select": select_expr,
            "$where": where_expr,
            "$group": group_expr,
            "$order": order_expr,
            "$limit": PAGE_SIZE,
            "$offset": offset,
        }
        label = f"{cfg['name']} [{win_start}..{win_end}] offset {offset}"
        rows = get_with_retry(cfg["url"], params, label)

        if not rows:
            break

        for r in rows:
            if use_ymd:
                y, m, d = r.get("year1"), r.get("month1"), r.get("day1")
                if not (y and m and d):
                    continue
                try:
                    inc_date = f"{int(float(y)):04d}-{int(float(m)):02d}-{int(float(d)):02d}"
                except ValueError:
                    continue
            else:
                raw_date = r.get("inc_date", "")
                inc_date = raw_date[:10] if len(raw_date) >= 10 else None

            if not inc_date or inc_date < START_DATE or inc_date > END_DATE:
                continue

            tier1 = classify_offense(r.get("offense_desc"))
            cnt = int(float(r.get("cnt", 0) or 0))
            arrest_cnt = int(float(r.get("arrest_cnt", 0) or 0)) if cfg["has_flags"] else 0
            domestic_cnt = int(float(r.get("domestic_cnt", 0) or 0)) if cfg["has_flags"] else 0

            key = (inc_date, tier1)
            if key not in daily_totals:
                daily_totals[key] = [0, 0, 0]
            daily_totals[key][0] += cnt
            daily_totals[key][1] += arrest_cnt
            daily_totals[key][2] += domestic_cnt

        print(f"  {cfg['name']} [{win_start}..{win_end}]: fetched {len(rows)} grouped rows (offset {offset})")
        if len(rows) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
        time.sleep(0.25)

    return daily_totals


def iter_windows(start_iso, end_iso, mode="year"):
    """Yields (YYYY-MM-DD, YYYY-MM-DD) chunks capped at one month or one year."""
    s = dt.date.fromisoformat(start_iso)
    e = dt.date.fromisoformat(end_iso)
    if mode == "month":
        cur = dt.date(s.year, s.month, 1)
        while cur <= e:
            last_day = calendar.monthrange(cur.year, cur.month)[1]
            ws = max(s, cur).isoformat()
            we = min(e, dt.date(cur.year, cur.month, last_day)).isoformat()
            yield ws, we
            if cur.month == 12:
                cur = dt.date(cur.year + 1, 1, 1)
            else:
                cur = dt.date(cur.year, cur.month + 1, 1)
    else:
        for year in range(s.year, e.year + 1):
            ws = max(s, dt.date(year, 1, 1)).isoformat()
            we = min(e, dt.date(year, 12, 31)).isoformat()
            yield ws, we


# ==============================================================================
# SECTION 4: LOAD INTO NEON & UPDATE METADATA
# Reason: Idempotently upsert daily aggregates chunk-by-chunk and commit after
#         each chunk so nothing is lost on transient network errors.
# Outcome: fact_crime_daily holds a complete 10-year Dallas vs. Chicago baseline.
# ==============================================================================
with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        for cfg in CITIES:
            city_id = cfg["city_id"]

            cur.execute(
                "SELECT MAX(incident_date) FROM fact_crime_daily WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]
            start_iso = START_DATE if last_date is None else max(
                START_DATE,
                (last_date - dt.timedelta(days=14)).isoformat(),
            )

            chunk_mode = cfg.get("chunk_by", "year")
            print(f"Loading 10-year daily aggregates for {cfg['name']} ({chunk_mode}-chunked) from {start_iso} to {END_DATE}...")

            for ws, we in iter_windows(start_iso, END_DATE, mode=chunk_mode):
                daily_totals = fetch_daily_aggregates_window(cfg, ws, we)
                batch = [
                    (city_id, inc_date, tier1, vals[0], vals[1], vals[2])
                    for (inc_date, tier1), vals in sorted(daily_totals.items())
                ]

                if batch:
                    cur.executemany(
                        """
                        INSERT INTO fact_crime_daily (
                            city_id, incident_date, tier_1_category,
                            incident_count, arrest_count, domestic_count
                        ) VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (city_id, incident_date, tier_1_category) DO UPDATE SET
                            incident_count = EXCLUDED.incident_count,
                            arrest_count   = EXCLUDED.arrest_count,
                            domestic_count = EXCLUDED.domestic_count,
                            loaded_at_utc  = NOW();
                        """,
                        batch,
                    )
                    conn.commit()
                    print(f"  Committed {len(batch)} daily summary rows for {cfg['name']} ({ws}..{we}).")

            cur.execute(
                "SELECT COUNT(*), MAX(incident_date) FROM fact_crime_daily WHERE city_id = %s;",
                (city_id,),
            )
            city_rows, city_max = cur.fetchone()

            if city_rows == 0:
                sample = get_with_retry(cfg["url"], {"$limit": 1}, f"{cfg['name']} diagnostic sample")
                print(f"  DIAGNOSTIC: {cfg['name']} returned 0 rows! Sample record: {sample}")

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
                    city_max,
                    cfg["cadence"],
                    city_rows,
                    f"10-year daily Socrata SoQL aggregate (2016-01-01 to present, {chunk_mode}-chunked)",
                ),
            )
            conn.commit()
            print(f"Finished {cfg['name']}: {city_rows} daily summary rows (through {city_max}).")
