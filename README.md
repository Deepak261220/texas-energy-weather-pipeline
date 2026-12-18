# Texas Energy and Weather Pipeline

Daily Texas electricity demand vs weather analytics, built as an Azure
medallion pipeline: ingestion to ADLS Gen2 Bronze, PySpark cleaning and
data quality in Databricks Silver, Gold KPI Delta tables, and a dashboard.

Author: Dharma Cheemakurthi - github.com/Deepak261220

## Synthetic data note

The sample file in `data/sample/texas_energy_weather.csv` is synthetic
data generated for this portfolio project. It is not real ERCOT or NOAA
data, and the numbers below describe only this sample. In a real
deployment the sources would be ERCOT load and generation reports and
NOAA weather observations, landed on a schedule by Azure Data Factory.

## Architecture

```
ERCOT load / NOAA weather (real sources, future)
        |
        v
Azure Data Factory (or Python ingestion job)
  - scheduled copy / API pull, raw files landed as-is
        |
        v
ADLS Gen2 Bronze  (abfss://bronze@<storage-account>.dfs.core.windows.net/)
  - raw CSV/JSON, partitioned by ingest date, never edited
        |
        v
Databricks PySpark - notebooks/01_bronze_to_silver.py
  - type casting, date parsing, dedupe on (date, ercot_zone)
  - DQ filters: valid date, temp -20 to 130F, humidity 0-100,
    demand > 0, wind >= 0, non-empty zone
  - derived: year_month, temp_band, net_demand_mw, wind_share_pct
        |
        v
ADLS Gen2 Silver Delta  (abfss://silver@<storage-account>.dfs.core.windows.net/)
        |
        v
Databricks PySpark - notebooks/02_silver_to_gold.py  +  sql/gold_kpis.sql
  - Gold KPI Delta tables: demand by zone, by month, by temp band,
    peak days, demand-temperature correlation
        |
        v
ADLS Gen2 Gold Delta -> Power BI / dashboard.html
```

The same logic runs locally with no cloud account:
`src/run_pipeline.py` (pure Python + pandas) mirrors the Bronze to
Silver to Gold steps and writes the Gold tables to `output/`.

## Schema

Sample input (`data/sample/texas_energy_weather.csv`), one row per day:

| Column | Type | Description |
|---|---|---|
| date | date | Observation date (yyyy-MM-dd) |
| avg_temp_f | double | Average temperature, Fahrenheit |
| humidity_pct | double | Average relative humidity, percent |
| demand_mw | double | Electricity demand, megawatts |
| wind_generation_mw | double | Wind generation, megawatts |
| ercot_zone | string | ERCOT zone: Central, Houston, North, South, West |

Silver adds: `year_month`, `temp_band` (Below 50F, 50-65F, 65-80F,
80-95F, 95F+), `net_demand_mw` (demand minus wind), `wind_share_pct`
(wind as a percent of demand).

Note on granularity: the sample is daily and zone level, so there is no
city or hour column. Demand by city/hour is therefore reported as
demand by ERCOT zone and by month/temp band here; `sql/gold_kpis.sql`
includes the hourly variant to use once hourly ERCOT load data is
ingested.

## KPIs

- Demand vs temperature: Pearson correlation between `demand_mw` and
  `avg_temp_f`, plus average demand by temperature band (heating and
  cooling load shape).
- Peak load: maximum demand day, and the top 10 peak days with zone,
  temperature, wind, and net demand.
- Demand by zone: average and peak demand, average temperature, wind
  generation, and wind share per ERCOT zone.
- Demand by month: seasonal pattern of demand, temperature, humidity,
  and wind share.
- Wind contribution: average wind share of demand and average net
  demand (demand minus wind).

## How to run

Local run (Python 3 + pandas):

```bash
cd texas-energy-weather-pipeline
python3 src/run_pipeline.py
```

Optional arguments: `--input <csv>` and `--output-dir <dir>`.
Outputs land in `output/`:

- `silver_energy_weather.csv` - cleaned Silver rows
- `gold_demand_by_zone.csv`
- `gold_demand_by_month.csv`
- `gold_demand_by_temp_band.csv` - the demand vs temperature view
- `gold_peak_days.csv` - top 10 peak load days
- `summary.json` - DQ report and headline KPIs

Open `dashboard.html` in a browser for the self-contained dashboard
(no external assets, built from the actual Gold outputs).

Cloud run: create ADLS Gen2 containers `bronze`, `silver`, `gold`,
land the sample (or real ERCOT/NOAA extracts via ADF) in Bronze, set
`<storage-account>` in the two notebooks, and run
`notebooks/01_bronze_to_silver.py` then
`notebooks/02_silver_to_gold.py` on Databricks. `sql/gold_kpis.sql`
reproduces the Gold KPIs in Databricks SQL / Spark SQL.

## Verified results (actual local run)

Run on 2026-12-18 with `python3 src/run_pipeline.py` on the synthetic
sample. Notebooks pass `python3 -m py_compile`.

- Bronze rows: 180 - Silver rows: 180 - rejected by DQ: 0
- Date range: 2025-01-01 to 2025-06-29
- Zones: Central, Houston, North, South, West
- Average demand: 34,763.8 MW
- Peak demand: 49,533 MW on 2025-06-05 (North zone, 93.6F)
- Minimum demand: 30,005 MW
- Average temperature: 67.4F - average humidity: 58.5%
- Average wind generation: 14,783.3 MW - average wind share: 42.51%
- Average net demand: 19,980.6 MW
- Correlation demand vs temperature: 0.5589
- Correlation demand vs humidity: 0.0597
- Correlation demand vs wind generation: 0.7628

Demand by zone (average MW): West 35,499.0 (44 days), Houston
35,424.4 (32), Central 34,682.9 (47), North 34,158.8 (28, but holds
the single peak day), South 33,634.9 (29).

Demand by month (average MW): 2025-01 34,252.2, 2025-02 32,670.7,
2025-03 32,180.2, 2025-04 32,275.4, 2025-05 36,616.7, 2025-06
40,687.2 - demand climbs into summer as average temperature rises
from 50.2F in January to 84.9F in June.

Demand by temperature band (average MW): Below 50F 36,036.9 (18 days,
heating bump), 50-65F 32,360.6 (62), 65-80F 32,641.8 (58), 80-95F
40,696.2 (42, cooling load). No 95F+ days in this sample.

Reading: in this synthetic sample, hot days drive the highest load,
mild spring days the lowest, and humidity has almost no linear
relationship with demand (0.0597) while temperature does (0.5589).

## Project layout

```
texas-energy-weather-pipeline/
  README.md
  dashboard.html
  data/sample/texas_energy_weather.csv
  src/run_pipeline.py
  notebooks/01_bronze_to_silver.py
  notebooks/02_silver_to_gold.py
  sql/gold_kpis.sql
  output/            (generated by the local run)
```

## Future work

- Ingest real ERCOT hourly load by weather zone and NOAA station
  weather via Azure Data Factory on a daily schedule.
- Add demand by zone and hour once hourly data lands.
- Forecast next-day peak demand from temperature with a simple
  regression or gradient boosting model in Databricks.
- Publish Gold tables to Power BI with row-level refresh alerts for
  peak-load days.
