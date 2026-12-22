"""Glue job 4 of 4: the curated, machine-learning-ready dataset.

Reads   s3://smart-irrigation-data-11/processed/field_daily_operations/, weather/,
        water_availability/, soil/ and crop_stage_dimension/ (parquet)
Writes  s3://smart-irrigation-data-11/curated/final_ml_ready_dataset/ (parquet),
        partitioned by season
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    current_timestamp,
    datediff,
    lit,
    broadcast,
)

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read Source Tables
field_daily_path = "s3://smart-irrigation-data-11/processed/field_daily_operations/"
weather_path = "s3://smart-irrigation-data-11/processed/weather/"
water_path = "s3://smart-irrigation-data-11/processed/water_availability/"
soil_path = "s3://smart-irrigation-data-11/processed/soil/"
crop_stage_path = "s3://smart-irrigation-data-11/processed/crop_stage_dimension/"

df_daily = spark.read.parquet(field_daily_path).alias("daily")
df_weather = spark.read.parquet(weather_path).alias("weather")
df_water = broadcast(
    spark.read.parquet(water_path).select(
        "date",
        "available_water_liters",
        "water_status",
    )
).alias("water")

df_soil = (
    spark.read.parquet(soil_path)
    .select(
        "latitude",
        "longitude",
        "clay_pct",
        "sand_pct",
        "silt_pct",
    )
    .alias("soil")
)

df_stages = (
    spark.read.parquet(crop_stage_path)
    .select(
        "crop_name",
        "season",
        "growth_stage",
        "start_day",
        "end_day",
        "kc_coefficient",
        "water_requirement_mm_day",
        "water_requirement_m3_ha_day",
    )
    .alias("stages")
)

# 3. Join Weather
df_step1 = df_daily.join(
    df_weather,
    col("daily.date") == col("weather.date"),
    "left",
)

# 4. Join Water
df_step2 = df_step1.join(
    df_water,
    col("daily.date") == col("water.date"),
    "left",
)

# 5. Join Soil
df_step3 = df_step2.join(
    df_soil,
    (col("daily.latitude") == col("soil.latitude"))
    & (col("daily.longitude") == col("soil.longitude")),
    "left",
)

# 6. Days Since Planting
df_step4 = df_step3.withColumn(
    "days_since_planting",
    datediff(col("daily.date"), col("daily.planting_date")) + 1
)

# 7. Join Crop Stage Dimension
df_master = df_step4.join(
    df_stages,
    (col("daily.crop_name") == col("stages.crop_name"))
    & (col("daily.season") == col("stages.season"))
    & (
        col("days_since_planting").between(
            col("stages.start_day"),
            col("stages.end_day"),
        )
    ),
    "left",
)

# 8. Final Dataset
df_final = df_master.select(
    col("daily.field_id"),
    col("daily.date"),
    col("daily.crop_name"),
    col("daily.season"),
    col("daily.latitude"),
    col("daily.longitude"),
    col("daily.area_ha"),

    # Weather
    col("weather.temperature"),
    col("weather.humidity"),
    col("weather.rainfall"),
    col("weather.wind_speed"),
    col("weather.solar_radiation"),

    # Water
    col("water.available_water_liters"),
    col("water.water_status"),

    # Soil
    col("soil.clay_pct"),
    col("soil.sand_pct"),
    col("soil.silt_pct"),

    # Crop Stage
    col("days_since_planting"),
    col("stages.growth_stage"),
    col("stages.kc_coefficient"),
    col("stages.water_requirement_mm_day"),
    col("stages.water_requirement_m3_ha_day"),
)

# 9. Metadata
job_name = "smart-irrigation-final-ml-ready-etl"

df_final = (
    df_final.withColumn("processing_date", current_timestamp())
    .withColumn(
        "source_system",
        lit("SMART_IRRIGATION_ENTERPRISE_GOLD"),
    )
    .withColumn("etl_job_name", lit(job_name))
)

# 10. Write Curated Layer
output_path = "s3://smart-irrigation-data-11/curated/final_ml_ready_dataset/"

df_final.write.mode("overwrite").partitionBy("season").parquet(output_path)

# 11. Logs
print("========== FINAL ML READY DATASET ==========")
df_final.show(10, truncate=False)

print(f"Total Rows : {df_final.count()}")

print("Job Completed Successfully")
