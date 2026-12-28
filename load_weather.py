import os
import time
import datetime as dt
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
END_DATE = (dt.date.today() - dt.timedelta(days=5)).isoformat()
DEFAULT_START_DATE = "2014-01-01"


def fetch_city_weather(lat, lon, timezone, start_date, end_date, max_retries=4):
    params = {
        "latitude": float(lat),
        "longitude": float(lon),
        "start_date": start_date,
        "end_date": end_date,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "temperature_2m_mean",
            "apparent_temperature_max",
            "precipitation_sum",
            "snowfall_sum",
            "wind_speed_10m_max",
            "cloud_cover_mean",
        ],
        "temperature_unit": "fahrenheit",
        "wind_speed_unit": "mph",
        "precipitation_unit": "inch",
        "timezone": timezone,
    }
    for attempt in range(1, max_retries + 1):
        resp = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=60)
        if resp.status_code == 429:
            wait_sec = 10 * attempt
            print(f"  Rate limited (429). Waiting {wait_sec}s before retry {attempt}/{max_retries}...")
            time.sleep(wait_sec)
            continue
        resp.raise_for_status()
        return resp.json().get("daily", {})

    raise RuntimeError(f"Open-Meteo returned 429 after {max_retries} retries.")


with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT city_id, city_name, weather_lat, weather_lon, timezone FROM dim_city ORDER BY city_id;"
        )
        cities = cur.fetchall()

        total_upserted = 0

        for idx, (city_id, city_name, lat, lon, tz) in enumerate(cities):
            # Only fetch missing/recent days instead of re-downloading all 13 years
            cur.execute(
                "SELECT MAX(date_key) FROM fact_weather_daily WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]

            if last_date is None:
                start_date = DEFAULT_START_DATE
            else:
                start_date = (last_date - dt.timedelta(days=7)).isoformat()

            if start_date > END_DATE:
                print(f"{city_name} is already up to date through {last_date}. Skipping.")
                continue

            print(f"Fetching Open-Meteo weather for {city_name} ({start_date} to {END_DATE})...")
            daily = fetch_city_weather(lat, lon, tz, start_date, END_DATE)
            dates = daily.get("time", [])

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
            conn.commit()
            total_upserted += len(rows)
            print(f"  Committed {len(rows)} rows for {city_name}.")

            # Be polite to Open-Meteo between cities
            if idx < len(cities) - 1:
                time.sleep(3)

        # Record true table totals and max date in etl_metadata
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
