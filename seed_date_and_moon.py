# ==============================================================================
# SECTION 1: IMPORTS & ENVIRONMENT SETUP
# Reason: Load standard date utilities, astronomical math library, database
#         driver, and environment-variable loader.
# Outcome: Enables deterministic moon-phase calculation, PostgreSQL (Neon)
#          connections, and secure reading of DATABASE_URL without hardcoding it.
# ==============================================================================
import os                      # Reads operating system environment variables (e.g., DATABASE_URL)
import datetime as dt          # Date generation and ISO week arithmetic; aliased as 'dt' for brevity
import ephem                   # Astronomy library used to compute exact lunar illumination and phase cycle
import psycopg                 # PostgreSQL driver used to connect to Neon and execute SQL statements
from dotenv import load_dotenv # Loads variables from a local .env file during local testing

# Loads variables from .env (no-op in GitHub Actions, where secrets are already injected into the environment)
load_dotenv()

# Pulls the Neon connection string; using [...] fails fast with a clear error if the secret is missing
DATABASE_URL = os.environ["DATABASE_URL"]


# ==============================================================================
# SECTION 2: GLOBAL CONFIGURATION
# Reason: Define the fixed calendar span shared across all dimension and fact tables.
# Outcome: Produces 4,748 consecutive calendar days (2014-01-01 through 2026-12-31),
#          matching the foreign-key range enforced by the crime, weather, and 911 scripts.
# ==============================================================================
START_DATE = dt.date(2014, 1, 1)    # Inclusive start date for dim_date and dim_moon
END_DATE   = dt.date(2026, 12, 31)  # Inclusive end date for dim_date and dim_moon


# ==============================================================================
# SECTION 3: HELPER FUNCTION (MOON PHASE CALCULATION)
# Reason: Translate continuous lunar geometry (0.0 to 1.0 lunation cycle) into
#         discrete, human-readable phase labels and a full-moon window flag.
# Outcome: Returns (illumination_pct, lunation_cycle, phase_name, is_full_moon_window)
#          for a given calendar date.
# ==============================================================================
def compute_moon(d):
    """
    Reason: Calculates deterministic lunar metrics at solar noon UTC for date 'd'.
    Outcome: Returns a 4-tuple ready to insert into dim_moon.
    """
    # Evaluate the moon at 12:00 UTC so the value represents the middle of the calendar day
    obs_date = ephem.Date(dt.datetime(d.year, d.month, d.day, 12, 0, 0))
    moon = ephem.Moon(obs_date)

    # ephem.Moon.phase is illumination percentage from 0.0 (New) to 100.0 (Full)
    illumination_pct = round(float(moon.phase), 2)

    # Compute position in the ~29.53-day synodic cycle: 0.0 = New Moon, 0.5 = Full Moon, 1.0 = next New Moon
    prev_new = ephem.previous_new_moon(obs_date)
    next_new = ephem.next_new_moon(obs_date)
    lunation_cycle = round(float((obs_date - prev_new) / (next_new - prev_new)), 4)

    # Map the 0.0-1.0 cycle into 8 standard lunar phase names
    if lunation_cycle < 0.0625 or lunation_cycle >= 0.9375:
        phase_name = "New Moon"
    elif lunation_cycle < 0.1875:
        phase_name = "Waxing Crescent"
    elif lunation_cycle < 0.3125:
        phase_name = "First Quarter"
    elif lunation_cycle < 0.4375:
        phase_name = "Waxing Gibbous"
    elif lunation_cycle < 0.5625:
        phase_name = "Full Moon"
    elif lunation_cycle < 0.6875:
        phase_name = "Waning Gibbous"
    elif lunation_cycle < 0.8125:
        phase_name = "Last Quarter"
    else:
        phase_name = "Waning Crescent"

    # Flag days immediately surrounding peak Full Moon (~+/- 1.5 days around 0.5 cycle)
    is_full_moon_window = abs(lunation_cycle - 0.5) <= 0.05

    return illumination_pct, lunation_cycle, phase_name, is_full_moon_window


# ==============================================================================
# SECTION 4: BUILD DIMENSION ROWS IN MEMORY
# Reason: Generate all date and moon rows locally before opening a database transaction.
# Outcome: Populates two aligned lists (date_rows and moon_rows) with 4,748 tuples each;
#          nothing is written to disk.
# ==============================================================================
date_rows = []
moon_rows = []

cur_date = START_DATE
while cur_date <= END_DATE:
    # ISO Monday anchored week_start (matches fact_response_times weekly grouping)
    week_start = cur_date - dt.timedelta(days=cur_date.weekday())

    # ISO weekday: Monday = 1 ... Sunday = 7
    day_of_week = cur_date.isoweekday()

    # Boolean weekend flag required by dim_date.is_weekend (NOT NULL)
    is_weekend = day_of_week >= 6

    # Calendar quarter: 1 (Jan-Mar), 2 (Apr-Jun), 3 (Jul-Sep), 4 (Oct-Dec)
    quarter = (cur_date.month - 1) // 3 + 1

    # Append tuple matching dim_date column order
    date_rows.append((
        cur_date.isoformat(),            # date_key (PK)
        cur_date.year,                   # year
        quarter,                         # quarter (1-4)
        cur_date.month,                  # month (1-12)
        cur_date.strftime("%B"),         # month_name (e.g., "January")
        week_start.isoformat(),          # week_start (ISO Monday)
        day_of_week,                     # day_of_week (1=Mon .. 7=Sun)
        cur_date.strftime("%A"),         # day_name (e.g., "Monday")
        is_weekend,                      # is_weekend (boolean, NOT NULL)
    ))

    # Compute corresponding moon metrics for the same date_key
    illum_pct, lun_cycle, phase_name, is_full_window = compute_moon(cur_date)

    # Append tuple matching dim_moon column order
    moon_rows.append((
        cur_date.isoformat(),            # date_key (PK & FK to dim_date)
        illum_pct,                       # illumination_pct (0.00-100.00)
        lun_cycle,                       # lunation_cycle (0.0000-1.0000)
        phase_name,                      # phase_name (8 standard phases)
        is_full_window,                  # is_full_moon_window (boolean)
    ))

    # Advance by one calendar day
    cur_date += dt.timedelta(days=1)


# ==============================================================================
# SECTION 5: LOAD INTO NEON & LOG METADATA
# Reason: Persist both static dimensions idempotently and record the run in etl_metadata.
# Outcome: dim_date and dim_moon each hold 4,748 rows with no duplicates on reruns,
#          and etl_metadata marks dim_date_and_moon as SUCCESS.
# ==============================================================================
# Context manager ensures the Postgres connection closes cleanly even if an exception occurs
with psycopg.connect(DATABASE_URL) as conn:
    with conn.cursor() as cur:
        # Upsert dim_date first so dim_moon's foreign key to date_key is satisfied
        cur.executemany(
            """
            INSERT INTO dim_date (
                date_key, year, quarter, month, month_name,
                week_start, day_of_week, day_name, is_weekend
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO UPDATE SET
                year        = EXCLUDED.year,
                quarter     = EXCLUDED.quarter,
                month       = EXCLUDED.month,
                month_name  = EXCLUDED.month_name,
                week_start  = EXCLUDED.week_start,
                day_of_week = EXCLUDED.day_of_week,
                day_name    = EXCLUDED.day_name,
                is_weekend  = EXCLUDED.is_weekend;
            """,
            date_rows,
        )

        # Upsert dim_moon rows keyed on date_key
        cur.executemany(
            """
            INSERT INTO dim_moon (
                date_key, illumination_pct, lunation_cycle,
                phase_name, is_full_moon_window
            ) VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO UPDATE SET
                illumination_pct    = EXCLUDED.illumination_pct,
                lunation_cycle      = EXCLUDED.lunation_cycle,
                phase_name          = EXCLUDED.phase_name,
                is_full_moon_window = EXCLUDED.is_full_moon_window;
            """,
            moon_rows,
        )

        # Record row count, coverage date, and status in etl_metadata
        cur.execute(
            """
            INSERT INTO etl_metadata (
                source_name, last_etl_run_utc, max_incident_date,
                expected_cadence, row_count, status, notes
            ) VALUES (
                'dim_date_and_moon', NOW(), %s,
                'Static (2014-2026)', %s, 'SUCCESS',
                'Deterministic calendar and ephem lunar phases (2014-01-01 to 2026-12-31)'
            )
            ON CONFLICT (source_name) DO UPDATE SET
                last_etl_run_utc  = EXCLUDED.last_etl_run_utc,
                max_incident_date = EXCLUDED.max_incident_date,
                row_count         = EXCLUDED.row_count,
                status            = EXCLUDED.status,
                notes             = EXCLUDED.notes;
            """,
            (END_DATE.isoformat(), len(date_rows)),
        )

    # Commit all three writes atomically as a single transaction
    conn.commit()

print(f"Loaded {len(date_rows)} dim_date rows and {len(moon_rows)} dim_moon rows.")
