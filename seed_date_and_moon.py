import os
import ephem
import pandas as pd
import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ["DATABASE_URL"]

def build_date_rows(start="2014-01-01", end="2026-12-31"):
    dates = pd.date_range(start, end, freq="D")
    rows = []
    for d in dates:
        # ISO Monday start of week
        week_start = (d - pd.Timedelta(days=d.weekday())).date()
        dow = d.weekday() + 1  # 1=Mon .. 7=Sun
        rows.append((
            d.date(),
            d.year,
            (d.month - 1) // 3 + 1,
            d.month,
            d.strftime("%B"),
            week_start,
            dow,
            d.strftime("%A"),
            dow >= 6,
            False,  # is_holiday (can enrich later)
        ))
    return rows

def build_moon_rows(start="2014-01-01", end="2026-12-31"):
    dates = pd.date_range(start, end, freq="D")
    rows = []
    for d in dates:
        edate = ephem.Date(d.strftime("%Y/%m/%d 00:00:00"))
        moon = ephem.Moon(edate)
        pnm = ephem.previous_new_moon(edate)
        nnm = ephem.next_new_moon(edate)
        lunation = (edate - pnm) / (nnm - pnm)  # 0.0=New, 0.5=Full

        if lunation < 0.0625 or lunation >= 0.9375:
            phase = "New Moon"
        elif lunation < 0.1875:
            phase = "Waxing Crescent"
        elif lunation < 0.3125:
            phase = "First Quarter"
        elif lunation < 0.4375:
            phase = "Waxing Gibbous"
        elif lunation < 0.5625:
            phase = "Full Moon"
        elif lunation < 0.6875:
            phase = "Waning Gibbous"
        elif lunation < 0.8125:
            phase = "Last Quarter"
        else:
            phase = "Waning Crescent"

        rows.append((
            d.date(),
            round(float(moon.phase), 2),
            round(float(lunation), 4),
            phase,
            abs(lunation - 0.5) <= 0.035,
        ))
    return rows

date_rows = build_date_rows()
moon_rows = build_moon_rows()

with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO dim_date (
                date_key, year, quarter, month, month_name,
                week_start, day_of_week, day_name, is_weekend, is_holiday
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO NOTHING;
            """,
            date_rows,
        )
        cur.executemany(
            """
            INSERT INTO dim_moon (
                date_key, illumination_pct, lunation_cycle,
                phase_name, is_full_moon_window
            ) VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO UPDATE SET
                illumination_pct = EXCLUDED.illumination_pct,
                lunation_cycle = EXCLUDED.lunation_cycle,
                phase_name = EXCLUDED.phase_name,
                is_full_moon_window = EXCLUDED.is_full_moon_window;
            """,
            moon_rows,
        )
        cur.execute(
            """
            INSERT INTO etl_metadata (
                source_name, last_etl_run_utc, max_incident_date,
                expected_cadence, row_count, status, notes
            ) VALUES (
                'dim_date_and_moon', NOW(), '2026-12-31',
                'Static (2014-2026)', %s, 'SUCCESS', 'Generated locally via ephem'
            )
            ON CONFLICT (source_name) DO UPDATE SET
                last_etl_run_utc = EXCLUDED.last_etl_run_utc,
                row_count = EXCLUDED.row_count,
                status = EXCLUDED.status;
            """,
            (len(moon_rows),),
        )
    conn.commit()

print(f"Loaded {len(date_rows)} dim_date rows and {len(moon_rows)} dim_moon rows.")
