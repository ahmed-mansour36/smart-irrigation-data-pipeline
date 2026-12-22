![Smart Irrigation Data Pipeline](docs/banner.png)

# Smart Irrigation Data Pipeline

![AWS Glue](https://img.shields.io/badge/AWS_Glue-FF9900?style=flat-square)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=flat-square)
![Amazon S3](https://img.shields.io/badge/Amazon_S3-569A31?style=flat-square)
![Amazon Athena](https://img.shields.io/badge/Amazon_Athena-232F3E?style=flat-square)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat-square)
![Parquet](https://img.shields.io/badge/Parquet-50ABF1?style=flat-square)
![pandas](https://img.shields.io/badge/pandas-150458?style=flat-square)

Kafr El-Sheikh grows rice in summer and wheat in winter, on a patchwork of small fields, and the two decisions that matter there, when to irrigate and how much, are made without soil, weather and crop stage in one place. This project builds that view on AWS. Five source datasets land in S3, nine Glue jobs in PySpark carry them through the processed layer and build the curated datasets on top, and job 04 puts the weather of that day, the water available, the soil composition and the growth stage on every field-day, ready to query in Athena or to train on.

[Architecture](#architecture) · [Layers](#layers) · [The Glue jobs](#the-glue-jobs) · [Evidence from AWS](#evidence-from-aws) · [Data quality](#data-quality) · [What is in this repository](#what-is-in-this-repository) · [How to reproduce](#how-to-reproduce) · [Author](#author)

## At a glance

- **Soil** · 67,363 pixels from ISRIC SoilGrids, one row per pixel
- **Weather** · 1,826 days of NASA POWER data, 2021 to 2025
- **Crops** · 2 crops, 4 growth stages each, coefficients from FAO crop water data
- **Calendar** · 2 seasons of 2025: wheat 1 January to 20 May, rice 1 May to 7 September
- **Water** · 365 simulated days, seeded at 42
- **Storage** · 3 S3 layers: raw, processed, curated
- **Compute** · 10 AWS Glue jobs in PySpark: nine scripts in `glue/`, plus a `crop_calendar` job that only appears in the console
- **Curated** · three intermediate tables on the irrigation branch, and the ML-ready dataset at the end of the field branch
- **Output** · 7,100,070 rows in the final ML-ready dataset
- **Evidence** · the Glue run history, the bucket and an Athena query, in the screenshots under [Evidence from AWS](#evidence-from-aws)

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source data"]
        A["NASA POWER<br/>daily weather"]
        B["ISRIC SoilGrids<br/>clay, sand, silt"]
        C["FAO coefficients<br/>Rice and Wheat"]
        D["Crop calendar<br/>planting and harvest"]
        E["Water simulation<br/>365 days"]
    end
    SRC --> RAW[("S3 raw")]
    RAW --> J05["05 water<br/>raw to processed"]
    J05 --> PROC[("S3 processed")]
    PROC --> J01["01 field_information"]
    PROC --> J03["03 crop_stage_dimension"]
    J01 --> J02["02 field_daily_operations"]
    J02 --> J04["04 final_ml_ready"]
    J03 --> J04
    PROC --> J05B["05b water spine<br/>+ forward fill"]
    J05B --> FILL[("S3 processed<br/>water_availability_filled")]
    PROC --> J06["06 weather + water"]
    J06 --> J07["07 + crop calendar"]
    J07 --> J08["08 + crop stages"]
    J08 --> CI[("S3 curated<br/>curated_irrigation")]
    J04 --> CUR[("S3 curated<br/>final_ml_ready_dataset")]
    CUR --> AT["Amazon Athena"]
```

Every job reads and writes Parquet in the same bucket, `s3://smart-irrigation-data-11`, apart from job 05, which reads the raw CSV. The bucket name is hard-coded in each of them.

## Layers

| Layer | Prefix | What is in it |
|---|---|---|
| raw | `s3://smart-irrigation-data-11/raw/` | the five source datasets as they were collected: `weather/` one CSV per year, `soil/` 67,363 pixels, `crop/` 8 stage rows, `crop_calendar/` 2 seasons, `water_availability/` 365 days |
| processed | `s3://smart-irrigation-data-11/processed/` | the Parquet tables the jobs read and write: `soil`, `weather`, `crop`, `crop_calendar` and `water_availability`, then the derived tables `field_information`, `field_daily_operations` partitioned by season, `crop_stage_dimension` and `water_availability_filled` |
| curated | `s3://smart-irrigation-data-11/curated/` | two routes that stand side by side. `curated_weather_water/`, `curated_weather_water_crop/` and `curated_irrigation/` are the irrigation branch; `final_ml_ready_dataset/` is one row per field per day, partitioned by season, with weather, water, soil and growth stage joined in |

## The Glue jobs

Every job in the chain is PySpark on AWS Glue, reads and writes Parquet in `s3://smart-irrigation-data-11`, and adds `processing_date`, `source_system` and `etl_job_name` to its output so a row can be traced back to the run that produced it.

Nine of them have their script in `glue/`, and they are described below in the order they run, which is not the order of their file numbers. The tenth, `smart-irrigation-crop_calendar-etl`, has eight successful runs in the console and no script in this repository, so what it does beyond its name is not documented here. Job 02 reads `processed/crop_calendar/`, the prefix that job is named after.

They form two branches. 05 loads the water and 05b fills the gaps in its dates, then 06, 07 and 08 build the irrigation table from the weather and the water. 01, 02 and 03 build the field tables, and 04 joins those with the processed weather, water and soil into the ML-ready dataset. 04 does not read the output of 08, so the two curated results stand side by side rather than one feeding the other.

### 05. water_availability, raw to processed

The load step, and the only one here that starts at `raw/`. Reads the water simulation CSV, casts `date` to a date and `available_water_liters` to a long, drops rows with a null in any of the three columns and keeps one row per date. Then it validates business rules: the volume must be above zero, the date must be real, and `water_status` must be one of Surplus, Shortage or Normal. What survives is written to `processed/water_availability/`.

### 01. field_information

Reads the soil table and turns every distinct latitude and longitude into a field: `field_id` numbered from `F000001` in coordinate order, an `area_ha` between 3 and 20 hectares seeded at 42, and a `crop_name` of Rice or Wheat seeded at 10. The fields are derived from the real soil pixels, not invented, so there is one field per soil coordinate and the coordinates carry through to every later table.

### 02. field_daily_operations

Joins each field to the calendar row for its crop and explodes `sequence(planting_date, harvest_date)` into one row per field per day, then writes the result partitioned by season. This is the grain of the field branch: field by day.

### 05b. water date spine and forward fill

The water table has a row per day of 2025 and the field-day table has a date range of its own, and this job makes the water cover every day of that range. It reads `min(date)` and `max(date)` from `processed/field_daily_operations/`, builds a spine between them with `sequence()`, left joins the water onto it, and carries the last known reading forward with `last(available_water_liters, ignorenulls=True)` over a window ordered by date. Every row is labelled in `water_data_source` as `actual` or `forward_filled`, so a filled day can be told from a measured one. It writes `processed/water_availability_filled/`, needs job 02 to have run, and nothing in this repository reads its output yet (see [Data quality](#data-quality)).

### 03. crop_stage_dimension

Builds the stage table the daily rows are matched against: `start_day` and `end_day` for each growth stage, with no overlap and no gap.

The obvious way to write this, `duration_days` as the end day, gives stages of 0 to 30, then 30 to 60, and day 30 of a season lands in two stages at once. The job avoids that with a cumulative window and `lag()`:

1. `stage_order` fixes the order of the stages as Initial, Development, Mid-Season, Late-Season, rather than trusting the order the rows arrive in.
2. `end_day` is a running total of `duration_days` over that order: `sum(duration_days) over (partition by crop, season order by stage_order rows between unbounded preceding and current row)`.
3. `start_day` is `coalesce(lag(end_day) over the same partition + 1, 1)`, so the first stage starts at 1 and every later stage starts the day after the one before it ended.

The result, straight from the two crop rows in `data/crop/kafr_el_sheikh_crops.csv`:

| Crop | Season | Stage | Days | Window | kc | mm/day |
|---|---|---|---|---|---|---|
| Rice | Summer | Initial | 30 | 1 to 30 | 1.05 | 6.5 |
| Rice | Summer | Development | 30 | 31 to 60 | 1.20 | 9.0 |
| Rice | Summer | Mid-Season | 45 | 61 to 105 | 1.40 | 11.2 |
| Rice | Summer | Late-Season | 25 | 106 to 130 | 0.95 | 7.0 |
| Wheat | Winter | Initial | 25 | 1 to 25 | 0.40 | 2.1 |
| Wheat | Winter | Development | 35 | 26 to 60 | 0.75 | 4.5 |
| Wheat | Winter | Mid-Season | 50 | 61 to 110 | 1.15 | 6.8 |
| Wheat | Winter | Late-Season | 30 | 111 to 140 | 0.45 | 2.8 |

Rice adds up to 130 days, which is exactly the 130 days between 1 May and 7 September in the calendar. Wheat adds up to 140, which is the 140 days between 1 January and 20 May. Both crops now fit their seasons end to end, so every day of a season falls in one stage.

### 06. weather and water

The first curated step: a left join of the water table onto the weather table on `date`. Only the three business columns are taken from water, so the two sets of metadata columns do not collide. One row per day, with the water that was available on it.

### 07. crop calendar

The temporal join. Each day is matched to every crop whose season covers it, with `col("ww.date").between(col("cc.planting_date"), col("cc.harvest_date"))` rather than an equality on a key, so a day inside a season carries that crop and its planting date, and a day outside every season keeps its row with nulls. Because the wheat and rice seasons overlap for 1 to 20 May (see [Data quality](#data-quality)), those 20 days produce one row per crop. That is the join doing its job, not duplicated data.

### 08. irrigation stages

Computes `days_since_planting` as `datediff(date, planting_date)` and joins the stage dimension on crop, season and `days_since_planting between start_day and end_day`, so every day carries its growth stage, its kc coefficient and its water requirement in both mm and m3 per hectare. Its own log line calls the result ready for soil integration.

### 04. final_ml_ready_dataset

Takes the field-day grain and left joins weather on `date`, water availability on `date`, soil on `latitude` and `longitude`, and the stage dimension on crop, season and `days_since_planting between start_day and end_day`. Here `days_since_planting` is `datediff(date, planting_date) + 1`, so the first day of the season is day 1 and it lines up with the stage windows above. The result is written to the curated layer partitioned by season. Left joins throughout, so a day with no weather or no stage keeps its row instead of disappearing. The curated dataset is 7,100,070 rows.

This job builds its dataset from the processed tables, not from `curated/curated_irrigation/`, which is why the soil join lives here: the irrigation branch stops short of soil and this one carries it.

## Evidence from AWS

Screenshots from the account the pipeline runs in: the Glue jobs and their run history, the bucket with its three layers, and one Athena query over the curated table.

### Glue runs

| Job | Runs shown | Latest run | Duration | Capacity |
|---|---|---|---|---|
| `smart-irrigation-field-information-etl` | 2, both succeeded | succeeded | 1m 17s | 10 DPUs, G.1X, Glue 6.0 |
| `smart-irrigation-crop_calendar-etl` | 8, all succeeded | succeeded | 1m 23s | 10 DPUs, G.1X, Glue 6.0 |
| `smart-irrigation-crop-stage-dimension-etl` | 3, two succeeded and one failed | succeeded | 1m 1s | 10 DPUs, G.1X, Glue 6.0 |
| `smart-irrigation-final-ml-ready-etl` | 8, all succeeded | succeeded | 1m 54s | 10 DPUs, G.1X, Glue 6.0 |

![Glue job smart-irrigation-final-ml-ready-etl, eight runs all succeeded](docs/01-glue-final-ml-ready-job-runs.jpg)

*`smart-irrigation-final-ml-ready-etl`: eight runs, all succeeded, the latest in 1m 54s on 10 DPUs at G.1X with Glue 6.0.*

![Glue job smart-irrigation-field-information-etl, two runs both succeeded](docs/02-glue-field-information-job-runs.jpg)

*`smart-irrigation-field-information-etl`: two runs, both succeeded, the latest in 1m 17s.*

![Glue job smart-irrigation-crop-stage-dimension-etl, three runs including one failed](docs/03-glue-crop-stage-dimension-job-runs.jpg)

*`smart-irrigation-crop-stage-dimension-etl`: three runs, two succeeded and the earliest failed after 55 seconds.*

![Glue job smart-irrigation-crop_calendar-etl, eight runs all succeeded](docs/04-glue-crop-calendar-job-runs.jpg)

*`smart-irrigation-crop_calendar-etl`: eight runs, all succeeded, the latest in 1m 23s. The script for this one is not in the repository.*

### S3 layers

![S3 bucket smart-irrigation-data-11 with curated, processed and raw folders](docs/05-s3-bucket-curated-processed-raw.jpg)

*The bucket `smart-irrigation-data-11` at its root: `curated/`, `processed/` and `raw/`.*

![S3 raw prefix with five source folders](docs/06-s3-raw-five-source-folders.jpg)

*Inside `raw/`: `crop_calendar/`, `crop/`, `soil/`, `water availability/` and `weather/`, the five source datasets.*

### Athena

![Athena query editor running a select against the curated table](docs/07-athena-query-completed.jpg)

*Athena, database `smart_irrigation_curated_db`, table `final_ml_ready_dataset`, partitioned. `SELECT * FROM final_ml_ready_dataset ORDER BY date DESC LIMIT 100` completed in 1.138 seconds and scanned 6.08 MB.*

![Athena results grid for the curated table](docs/08-athena-results-curated-table.jpg)

*The first rows of that query: 100 returned, Rice fields on 2025-09-07, the last day of the rice season, with temperature 27.56, humidity 68.35, rainfall 10.04 and wind speed 2.21.*

## Data quality

Four things in this data are worth knowing before you use it.

**6,949 of the 67,363 soil rows come back with clay, sand and silt all at zero.** That is 10.3% of the table. The nodata mask in `ingestion/02_build_soil_from_raster.py` only drops pixels that return `-9999`, so a pixel that is zero in all three rasters passes it and becomes a row. A pixel with no clay, no sand and no silt is not a soil measurement, and the rows are in the published CSV as they came out of the rasters. They are not filtered today, and they matter twice over: job 1 builds a field from every distinct coordinate in the soil table, so these pixels become fields, and job 4 joins the zeros onto those fields rather than nulls.

The fix is small, and it belongs in the raster step so the CSV is clean at the source: add the zero test to `valid_mask` in `ingestion/02_build_soil_from_raster.py`, dropping pixels where all three fractions are zero, which leaves 60,414 rows. Filtering the table instead works too, but then the field count has to be rebuilt, because the fields are derived from the coordinates that are left.

**The wheat season now ends on 20 May.** The four wheat stages add up to 140 days (25 + 35 + 50 + 30), and the calendar had wheat running from 1 January to 15 April, which is 105 days, so the last 35 days of the wheat dimension could never be matched and a wheat field never reached Late-Season. The stage durations are the FAO values, so the calendar is the half that moved: the harvest date is now `2025-05-20`, which is day 140 counting 1 January as day 1. The change is in `ingestion/04_build_crop_calendar.py` and `data/crop_calendar/crop_calendar.csv`. Rice is untouched, 130 stage days against 130 calendar days.

Wheat, 1 January to 20 May, now overlaps rice, 1 May to 7 September, for 1 to 20 May, so the temporal join in job 07 returns one row per crop for those 20 days. That is the join working as intended, not duplicated data.

**The irrigation branch counted the planting day as day zero.** Job 08 computed `days_since_planting` as `datediff(date, planting_date)`, while the stage dimension starts at `start_day` 1, so the planting day matched no stage and every crop-season carried a leading row with a null stage. It now adds 1, as job 04 does, so the planting day is day 1: the 130 day rice season runs 1 to 130 against stages that run 1 to 130, and the 140 day wheat season runs 1 to 140 against stages that run 1 to 140.

**The forward-filled water table has no consumer.** Job 05b writes `processed/water_availability_filled/`, and no job in this repository reads it: job 06 still joins `processed/water_availability/`, the table as the load step wrote it. The fill is correct in itself and would give every day of the season a water value, but until a job reads that prefix the curated chain is built on the unfilled table.

The screenshots under [Evidence from AWS](#evidence-from-aws) were taken before both corrections above: the runs they show wrote the old 15 April harvest and the day-zero count. Nothing was re-run on AWS, and the scripts and the data here carry both fixes.

## What is in this repository

| Path | What it is |
|---|---|
| `ingestion/01_fetch_weather_nasa_power.py` | Pulls 2021 to 2025 of daily weather for 31.1107 N, 30.9388 E from the NASA POWER API: T2M, RH2M, PRECTOTCORR, WS2M, ALLSKY_SFC_SW_DWN |
| `ingestion/02_build_soil_from_raster.py` | Reads the clipped SoilGrids clay, sand and silt rasters with rasterio, reprojects to EPSG:4326 with pyproj, and writes one row per pixel |
| `ingestion/03_build_crop_reference.py` | The crop coefficient table: Rice and Wheat, four stages each, from FAO crop water data |
| `ingestion/04_build_crop_calendar.py` | Planting and harvest dates for the two 2025 seasons |
| `ingestion/05_simulate_water_availability.py` | 365 days of simulated water volume, seeded at 42, with a Shortage, Normal or Surplus status |
| `glue/01_field_information.py` | Glue job 1: fields from soil coordinates |
| `glue/02_field_daily_operations.py` | Glue job 2: one row per field per day |
| `glue/03_crop_stage_dimension.py` | Glue job 3: stage windows with `start_day` and `end_day` |
| `glue/04_final_ml_ready_dataset.py` | Glue job 4: the curated dataset |
| `glue/05_water_availability_raw_to_processed.py` | Glue job 5: the water CSV into `processed/`, with casting, null and duplicate handling and business-rule checks |
| `glue/05b_water_date_spine_forward_fill.py` | Glue job 5b: a full date spine for the water table, with the gaps forward filled |
| `glue/06_curated_weather_water.py` | Glue job 6: weather joined to water on date |
| `glue/07_curated_weather_water_crop.py` | Glue job 7: the crop calendar attached with a temporal join |
| `glue/08_curated_irrigation.py` | Glue job 8: the growth stage attached to every day |
| `data/weather/` | Five CSVs, 2021 to 2025, 1,826 daily rows |
| `data/soil/kafr_el_sheikh_soil.csv` | 67,363 pixels with latitude, longitude and the three fractions |
| `data/crop/kafr_el_sheikh_crops.csv` | 8 rows, 2 crops by 4 stages |
| `data/crop_calendar/crop_calendar.csv` | 2 rows, one per season |
| `data/water_availability/kafr_el_sheikh_water_availability.csv` | 365 rows, one per day of 2025 |
| `docs/banner.png` | The header image at the top of this page |
| `docs/01-glue-final-ml-ready-job-runs.jpg` | Glue console: the final_ml_ready job, eight runs |
| `docs/02-glue-field-information-job-runs.jpg` | Glue console: the field_information job, two runs |
| `docs/03-glue-crop-stage-dimension-job-runs.jpg` | Glue console: the crop_stage_dimension job, three runs including one failed |
| `docs/04-glue-crop-calendar-job-runs.jpg` | Glue console: the crop_calendar job, eight runs |
| `docs/05-s3-bucket-curated-processed-raw.jpg` | S3 console: the bucket root and its three layer folders |
| `docs/06-s3-raw-five-source-folders.jpg` | S3 console: the five source folders inside `raw/` |
| `docs/07-athena-query-completed.jpg` | Athena: the query editor, the curated table and a completed run |
| `docs/08-athena-results-curated-table.jpg` | Athena: the results grid for that query |

Not in this repository yet:

- **The Athena queries as files.** One query is in the screenshot above, but there are no `.sql` files here.
- **The `crop_calendar` Glue job.** It is in the console with eight runs and has no script in this repository.
- **The clipped SoilGrids rasters.** `clay_clipped.tif`, `sand_clipped.tif` and `silt_clipped.tif` are the input to the soil step and are not in the repository, so `ingestion/02_build_soil_from_raster.py` cannot run as it stands.
- **The raw to processed loads, three of which block jobs.** Job 05 is the only load script here, and it covers the water. The rest are missing, and they are not cosmetic:
  - **Weather blocks jobs 04 and 06.** Both read `processed/weather/` expecting `date`, `temperature`, `humidity`, `rainfall`, `wind_speed` and `solar_radiation`. The raw file carries `YEAR, DOY, T2M, RH2M, PRECTOTCORR, WS2M, ALLSKY_SFC_SW_DWN` and no date column at all, so a script has to rename the NASA POWER parameters and build `date` from `YEAR` and `DOY`.
  - **Crop blocks job 03.** It selects `water_requirement_m3_ha_day`, and `data/crop/kafr_el_sheikh_crops.csv` has six columns without it, so a script has to compute that column.
  - **Calendar blocks job 02.** `sequence()` needs date or timestamp columns and the CSV carries the two dates as text, so a cast belongs in that load as well.
  - **Soil is the easy one.** `data/soil/` already has exactly the columns job 01 reads, so that load is a straight CSV to Parquet with nothing to compute.

  Running the pipeline from a clone therefore stops at job 02, at job 03, and at jobs 04 and 06, until those three scripts are added. The jobs that ran in the console had them, which is why the curated table the Athena query reads exists at all.

## How to reproduce

What you need:

- An AWS account, and an S3 bucket. The bucket name `smart-irrigation-data-11` is hard-coded in every Glue job, so either create it under that name or edit the paths.
- A Glue role with `AWSGlueServiceRole` attached and read and write on the bucket.
- Python 3.9 or later with `pandas`, `requests` and `numpy` for the ingestion scripts, plus `rasterio` and `pyproj` for the soil step.
- The three clipped SoilGrids rasters in the working directory before you run the soil step.

Then:

1. Create the bucket with `raw/`, `processed/` and `curated/` prefixes.
2. Run the five scripts in `ingestion/` in order. Each writes its CSV next to where you run it, and each file states what it reads and writes in its module docstring.
3. Upload the CSVs to `s3://smart-irrigation-data-11/raw/` under the five dataset prefixes.
4. Load the raw CSVs into `processed/` as Parquet. Job 05 does this for the water. For the weather, soil, crop and calendar there is no load script in this repository, and nothing downstream runs until those tables are there.
5. Run the Glue jobs. For the irrigation branch, `glue/05_water_availability_raw_to_processed.py` first, then `05b` (which also needs job 02 to have run), then `06`, `07` and `08` in that order. For the field branch, `01`, `02` and `03` (job 02 needs job 01 and `processed/crop_calendar/`), then `04`, which needs 02, 03 and the processed weather, water and soil tables.
6. Point Athena at the curated prefix. In the console that is database `smart_irrigation_curated_db` and table `final_ml_ready_dataset`, partitioned by season; the query in the screenshots above returns 100 rows in about a second. The query files themselves are not in this repository.

## Author

**Ahmed Mansour**
