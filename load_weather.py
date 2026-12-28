# ==============================================================================
# SECTION 1: IMPORTS & ENVIRONMENT SETUP
# Reason: Load standard Python utilities, HTTP/database libraries, and secrets.
# Outcome: Enables API requests to Open-Meteo, retry pauses, date chunking,
#          PostgreSQL (Neon) connections, and secure reading of DATABASE_URL.
# ==============================================================================
import os                      # Reads operating system environment variables (e.g., DATABASE_URL)
import time                    # Provides time.sleep() for polite pauses and retry backoff delays
import datetime as dt          # Date math (e.g., 5-day lag cutoff and 2-year chunk boundaries); aliased as 'dt'
import requests                # HTTP library used to query the Open-Meteo Historical Weather API
import psycopg                 # PostgreSQL driver used to connect to Neon and execute SQL statements
from dotenv import load_dotenv # Loads variables from a local .env file during local testing

# Loads variables from .env (no-op in GitHub Actions, where secrets are already injected into the environment)
load_dotenv()

# Pulls the Neon connection string; using [...] fails fast with a clear error if the secret is missing
DATABASE_URL = os.environ["DATABASE_URL"]


# ==============================================================================
# SECTION 2: GLOBAL CONFIGURATION
# Reason: Centralizes the Open-Meteo endpoint and historical date window.
# Outcome: Keeps API parameters consistent across all cities and prevents
#          pulling incomplete "today" records from the archive endpoint.
# ==============================================================================
# Open-Meteo Historical Weather Archive API (free, no API key required)
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# Archive data has roughly a 5-day lag; stop 5 days before today for complete daily records
END_DATE = dt.date.today() - dt.timedelta(days=5)

# Starting date used only on the initial load when a city has no rows in fact_weather_daily yet
DEFAULT_START_DATE = dt.date(2014, 1, 1)


# ==============================================================================
# SECTION 3: HELPER FUNCTIONS (EXTRACT & DATE CHUNKING)
# Reason: Isolate HTTP retry logic and date-range splitting into reusable units.
# Outcome: Prevents 60s read timeouts and HTTP 429 rate-limit failures on large
#          historical pulls while keeping the main loop readable.
# ==============================================================================

def fetch_chunk(lat, lon, timezone, start_str, end_str, max_retries=4):
    """
    Reason: Downloads daily weather metrics for one city over a bounded date window
            with automatic backoff retries on HTTP 429 or transient network errors.
    Outcome: Returns the 'daily' dictionary from Open-Meteo JSON (parallel arrays
             of dates and weather values), or raises RuntimeError if retries exhaust.
    """
    # Query parameters specifying coordinates, date window, metrics, units, and local timezone
    params = {
        "latitude": float(lat),            # Cast Decimal from Postgres to float for URL serialization
        "longitude": float(lon),           # Cast Decimal from Postgres to float for URL serialization
        "start_date": start_str,           # Chunk start date (YYYY-MM-DD)
        "end_date": end_str,               # Chunk end date (YYYY-MM-DD)
        "daily": [                         # Daily weather metrics requested from Open-Meteo
            "temperature_2m_max",
            "temperature_2m_min",
            "temperature_2m_mean",
            "apparent_temperature_max",
            "precipitation_sum",
            "snowfall_sum",
            "wind_speed_10m_max",
            "cloud_cover_mean",
        ],
        "temperature_unit": "fahrenheit",  # Match US reporting units stored in fact_weather_daily
        "wind_speed_unit": "mph",          # Match wind_avg_mph column units
        "precipitation_unit": "inch",      # Match precip_in / snow_in column units
        "timezone": timezone,              # Align daily boundaries with the city's local timezone
    }

    # Retry loop to handle free-tier throttling (429) and transient timeouts/connection resets
    for attempt in range(1, max_retries + 1):
        try:
            # 45s timeout prevents a stalled response from hanging the workflow indefinitely
            resp = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=45)

            # Handle rate limiting explicitly with linear backoff (10s, 20s, 30s, 40s)
            if resp.status_code == 429:
                wait_sec = 10 * attempt
                print(f"    Rate limited (429). Waiting {wait_sec}s (retry {attempt}/{max_retries})...")
                time.sleep(wait_sec)
                continue

            # Raise immediately on other HTTP error codes (400, 404, 500, etc.)
            resp.raise_for_status()

            # Return only the 'daily' object containing parallel lists of metric values
            return resp.json().get("daily", {})

        except requests.exceptions.RequestException as exc:
            # Catch timeouts and connection errors with shorter backoff (5s, 10s, 15s, 20s)
            wait_sec = 5 * attempt
            print(f"    Request error ({exc}). Waiting {wait_sec}s (retry {attempt}/{max_retries})...")
            time.sleep(wait_sec)

    # Fail loudly if all retry attempts were exhausted so GitHub Actions flags the run
    raise RuntimeError(f"Open-Meteo failed for {start_str} to {end_str} after {max_retries} retries.")


def date_chunks(start_date, end_date, chunk_days=730):
    """
    Reason: Requesting 13 years in one HTTP call can trigger Open-Meteo read timeouts.
            Splitting into ~2-year (730-day) windows keeps each request fast and reliable.
    Outcome: Yields (start_iso, end_iso) string pairs covering start_date through end_date.
    """
    cur_start = start_date
    while cur_start <= end_date:
        # Cap the end of the current chunk at end_date so it never overshoots
        cur_end = min(cur_start + dt.timedelta(days=chunk_days - 1), end_date)
        yield cur_start.isoformat(), cur_end.isoformat()
        # Advance to the day after cur_end so consecutive chunks never overlap or skip a day
        cur_start = cur_end + dt.timedelta(days=1)


# ==============================================================================
# SECTION 4: MAIN ETL EXECUTION LOOP
# Reason: Connects to Neon once, reads city coordinates from dim_city, fetches
#         only missing/recent weather chunks, upserts them, and logs audit metadata.
# Outcome: fact_weather_daily stays current across all 4 cities with no duplicates,
#          and etl_metadata records true row counts and the latest weather date.
# ==============================================================================
# Context manager ensures the Postgres connection closes cleanly even if an exception occurs
with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        # Step 4a: Load city coordinates and timezones directly from dim_city
        # Reason: Keeps city metadata in one source of truth (the database) instead of hardcoding it
        cur.execute(
            "SELECT city_id, city_name, weather_lat, weather_lon, timezone FROM dim_city ORDER BY city_id;"
        )
        cities = cur.fetchall()

        total_upserted = 0  # Tracks total rows written during this run across all cities

        # Step 4b: Process each city sequentially
        for idx, (city_id, city_name, lat, lon, tz) in enumerate(cities):
            # Incremental watermark: find the newest weather date already stored for this city
            cur.execute(
                "SELECT MAX(date_key) FROM fact_weather_daily WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]

            # If empty, start from DEFAULT_START_DATE; otherwise rewind 7 days to refresh recent archive updates
            start_date = DEFAULT_START_DATE if last_date is None else last_date - dt.timedelta(days=7)

            # Skip API calls completely if the city is already caught up past END_DATE
            if start_date > END_DATE:
                print(f"{city_name} is already up to date through {last_date}. Skipping.")
                continue

            print(f"Fetching Open-Meteo weather for {city_name} ({start_date} to {END_DATE})...")
            city_rows = 0  # Tracks rows written for this specific city

            # Step 4c: Fetch and commit data in ~2-year chunks
            for chunk_start, chunk_end in date_chunks(start_date, END_DATE):
                print(f"  Chunk {chunk_start} -> {chunk_end}")
                daily = fetch_chunk(lat, lon, tz, chunk_start, chunk_end)
                dates = daily.get("time", [])

                # Zip Open-Meteo's parallel arrays into row tuples matching fact_weather_daily column order
                rows = []
                for i, d_str in enumerate(dates):
                    rows.append((
                        city_id,
                        d_str,
                        daily["temperature_2m_max"][i],
                        daily["temperature_2m_min"][i],
                        daily["temperature_2m_mean"][i],
                        daily["apparent_temperature_max"][i],
                        daily["precipitation_sum"][i],
                        daily["snowfall_sum"][i],
                        daily["wind_speed_10m_max"][i],
                        daily["cloud_cover_mean"][i],
                    ))

                # Step 4d: Bulk upsert the chunk; ON CONFLICT updates existing dates in place
                cur.executemany(
                    """
                    INSERT INTO fact_weather_daily (
                        city_id, date_key, temp_max_f, temp_min_f, temp_avg_f,
                        feels_like_max, precip_in, snow_in, wind_avg_mph, cloud_cover_pct
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (city_id, date_key) DO UPDATE SET
                        temp_max_f      = EXCLUDED.temp_max_f,
                        temp_min_f      = EXCLUDED.temp_min_f,
                        temp_avg_f      = EXCLUDED.temp_avg_f,
                        feels_like_max  = EXCLUDED.feels_like_max,
                        precip_in       = EXCLUDED.precip_in,
                        snow_in         = EXCLUDED.snow_in,
                        wind_avg_mph    = EXCLUDED.wind_avg_mph,
                        cloud_cover_pct = EXCLUDED.cloud_cover_pct,
                        loaded_at_utc   = NOW();
                    """,
                    rows,
                )
                # Commit after every chunk so completed work is preserved if a later chunk fails
                conn.commit()
                city_rows += len(rows)
                total_upserted += len(rows)

                # Short pause between chunks to avoid tripping Open-Meteo rate limits
                time.sleep(1.5)

            print(f"  Committed {city_rows} rows for {city_name}.")

        # Step 4e: Update etl_metadata with true table totals and latest weather date
        cur.execute("SELECT COUNT(*), MAX(date_key) FROM fact_weather_daily;")
        total_rows, max_date_loaded = cur.fetchone()

        cur.execute(
            """
            INSERT INTO etl_metadata (
                source_name, last_etl_run_utc, max_incident_date,
                expected_cadence, row_count, status, notes
            ) VALUES (
                'open_meteo_weather', NOW(), %s,
                'Weekly (~5-day lag)', %s, 'SUCCESS',
                'Daily weather for Dallas, Chicago, NYC, LA via Open-Meteo Archive API'
            )
            ON CONFLICT (source_name) DO UPDATE SET
                last_etl_run_utc  = EXCLUDED.last_etl_run_utc,
                max_incident_date = EXCLUDED.max_incident_date,
                row_count         = EXCLUDED.row_count,
                status            = EXCLUDED.status,
                notes             = EXCLUDED.notes;
            """,
            (max_date_loaded, total_rows),
        )
    conn.commit()

print(f"Done. Upserted {total_upserted} rows this run. Table total: {total_rows} rows (through {max_date_loaded}).")
