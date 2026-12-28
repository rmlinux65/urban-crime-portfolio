# Urban Crime Portfolio — 10-Year Dallas vs. Chicago Daily Baseline

Automated weekly ETL pipeline powering a clean, apples-to-apples **10-year daily analytics baseline (`2016-01-01` to present)** comparing **Dallas, TX** and **Chicago, IL**, enriched with daily historical weather and lunar phase data in **Neon PostgreSQL**.

## Architecture Overview

To stay well within Neon's free-tier storage limits while preserving a full 10-year daily history, raw incident tables and partial 911 feeds were retired in favor of **server-side Socrata SoQL daily aggregations** (`fact_crime_daily`).

* **Active Scripts**
  * `seed_date_and_moon.py` — Seeds static calendar (`dim_date`) and lunar ephemeris (`dim_moon`) dimensions (2014–2026) using `ephem`.
  * `load_weather.py` — Incrementally syncs daily historical weather (`fact_weather_daily`) from the Open-Meteo Archive API (~5-day lag).
  * `load_crime_10yr_daily.py` — Pulls server-side aggregated daily offense counts (`fact_crime_daily`) from Socrata using native `year1, month1, day1` columns for Dallas (`qv6i-rri7`, month-chunked with retries) and `date_trunc_ymd()` for Chicago (`ijzp-q8t2`, year-chunked).
* **Automation**
  * `.github/workflows/weekly_etl.yml` — Runs every Monday at **6:17 AM `America/Chicago`** (plus manual `workflow_dispatch`).
* **Database Schema (Neon PostgreSQL)**
  * Dimensions: `dim_city`, `dim_date`, `dim_moon`
  * Facts: `fact_crime_daily`, `fact_weather_daily`
  * Ops/Tracking: `etl_metadata`
  * Analytical View (Power BI): `vw_crime_10yr_daily` (read via least-privilege `portfolio_reader` role)

## Data Sources
* **Dallas Police Incidents:** Socrata API (`qv6i-rri7`)
* **Chicago Crime Data:** Socrata API (`ijzp-q8t2`)
* **Historical Weather:** Open-Meteo Archive API
* **Moon Phases:** Deterministic calculation via Python `ephem`
