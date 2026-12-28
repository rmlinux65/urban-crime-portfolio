import os
import time
import datetime as dt
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
END_DATE = dt.date.today() - dt.timedelta(days=5)
DEFAULT_START_DATE = dt.date(2014, 1, 1)


def fetch_chunk(lat, lon, timezone, start_str, end_str, max_retries=4):
    params = {
        "latitude": float(lat),
        "longitude": float(lon),
        "start_date": start_str,
        "end_date": end_str,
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
        try:
            resp = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=45)
            if resp.status_code == 429:
                wait_sec = 10 * attempt
                print(f"    Rate limited (429). Waiting {wait_sec}s (retry {attempt}/{max_retries})...")
                time.sleep(wait_sec)
                continue
            resp.raise_for_status()
            return resp.json().get("daily", {})
        except requests.exceptions.RequestException as exc:
            wait_sec = 5 * attempt
            print(f"    Request error ({exc}). Waiting {wait_sec}s (retry {attempt}/{max_retries})...")
            time.sleep(wait_sec)

    raise RuntimeError(f"Open-Meteo failed for {start_str} to {end_str} after {max_retries} retries.")


def date_chunks(start_date, end_date, chunk_days=730):
    cur_start = start_date
    while cur_start <= end_date:
        cur_end = min(cur_start + dt.timedelta(days=chunk_days - 1), end_date)
        yield cur_start.isoformat(), cur_end.isoformat()
        cur_start = cur_end + dt.timedelta(days=1)


with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT city_id, city_name, weather_lat, weather_lon, timezone FROM dim_city ORDER BY city_id;"
        )
        cities = cur.fetchall()

        total_upserted = 0

        for idx, (city_id, city_name, lat, lon, tz) in enumerate(cities):
            cur.execute(
                "SELECT MAX(date_key) FROM fact_weather_daily WHERE city_id = %s;",
                (city_id,),
            )
            last_date = cur.fetchone()[0]

            start_date = DEFAULT_START_DATE if last_date is None else last_date - dt.timedelta(days=7)

            if start_date > END_DATE:
                print(f"{city_name} is already up to date through {last_date}. Skipping.")
                continue

            print(f"Fetching Open-Meteo weather for {city_name} ({start_date} to {END_DATE})...")
            city_rows = 0

            for chunk_start, chunk_end in date_chunks(start_date, END_DATE):
                print(f"  Chunk {chunk_start} -> {chunk_end}")
                daily = fetch_chunk(lat, lon, tz, chunk_start, chunk_end)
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
                city_rows += len(rows)
                total_upserted += len(rows)
                time.sleep(1.5)

            print(f"  Committed {city_rows} rows for {city_name}.")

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
