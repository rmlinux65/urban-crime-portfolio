import os
import datetime as dt
import requests
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
# Historical archive has ~5-day lag; stop 5 days before today for complete days
END_DATE = (dt.date.today() - dt.timedelta(days=5)).isoformat()
START_DATE = "2014-01-01"


def fetch_city_weather(lat, lon, timezone, start_date, end_date):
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
    resp = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=60)
    resp.raise_for_status()
    return resp.json().get("daily", {})


with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT city_id, city_name, weather_lat, weather_lon, timezone FROM dim_city ORDER BY city_id;"
        )
        cities = cur.fetchall()

        total_rows = 0
        max_date_loaded = None

        for city_id, city_name, lat, lon, tz in cities:
            print(f"Fetching Open-Meteo weather for {city_name} ({START_DATE} to {END_DATE})...")
            daily = fetch_city_weather(lat, lon, tz, START_DATE, END_DATE)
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
            total_rows += len(rows)
            if dates and (max_date_loaded is None or dates[-1] > max_date_loaded):
                max_date_loaded = dates[-1]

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

print(f"Loaded {total_rows} weather rows across {len(cities)} cities (through {max_date_loaded}).")
