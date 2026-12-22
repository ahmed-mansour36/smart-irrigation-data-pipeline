"""Load script 00d: the five NASA POWER CSVs into the processed layer.

Reads   s3://smart-irrigation-data-11/raw/weather/ (one CSV per year, 2021-2025)
Writes  s3://smart-irrigation-data-11/processed/weather/ (parquet)

Builds date from YEAR and DOY, renames the five NASA POWER parameter codes to
business names, and drops the rows where NASA POWER wrote its -999 marker.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    lpad,
    lit,
    to_date,
)

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the raw NASA POWER CSVs, one file per year, as a single dataset
input_path = "s3://smart-irrigation-data-11/raw/weather/"
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

# 3. Rename the NASA POWER parameter codes to business names and build a real date
df_transformed = (
    df.withColumn(
        "date",
        to_date(concat_ws("-", col("YEAR"), lpad(col("DOY"), 3, "0")), "yyyy-DDD"),
    )
    .withColumnRenamed("T2M", "temperature")
    .withColumnRenamed("RH2M", "humidity")
    .withColumnRenamed("PRECTOTCORR", "rainfall")
    .withColumnRenamed("WS2M", "wind_speed")
    .withColumnRenamed("ALLSKY_SFC_SW_DWN", "solar_radiation")
    .drop("YEAR", "DOY")
)

# 4. NASA POWER fills missing observations with -999, so drop those rows
#    before they reach the joins, and keep one row per day
measure_columns = [
    "temperature",
    "humidity",
    "rainfall",
    "wind_speed",
    "solar_radiation",
]

df_clean = df_transformed.dropna(subset=["date"] + measure_columns)

for name in measure_columns:
    df_clean = df_clean.filter(col(name) > -900)

df_clean = df_clean.dropDuplicates(["date"])

# 5. Metadata
job_name = "smart-irrigation-weather-etl"
df_meta = (
    df_clean.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("NASA_POWER"))
    .withColumn("etl_job_name", lit(job_name))
)

# 6. Write to the processed layer
output_path = "s3://smart-irrigation-data-11/processed/weather/"
df_meta.write.mode("overwrite").parquet(output_path)

# 7. Logs
print("--- Weather Processed Sample ---")
df_meta.show(5, truncate=False)
print(f"Rows Processed : {df_meta.count()}")
print("Weather ETL Completed Successfully")
