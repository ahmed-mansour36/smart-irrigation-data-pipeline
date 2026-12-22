"""Glue job 7: the crop calendar attached to the weather and water table.

Reads   s3://smart-irrigation-data-11/curated/curated_weather_water/ and
        s3://smart-irrigation-data-11/processed/crop_calendar/ (parquet)
Writes  s3://smart-irrigation-data-11/curated/curated_weather_water_crop/ (parquet)

The join is temporal, date between planting_date and harvest_date, so a day that
falls inside two seasons carries one row per crop.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read intermediate and processed tables with aliases
curated_weather_water_path = (
    "s3://smart-irrigation-data-11/curated/curated_weather_water/"
)
crop_calendar_path = "s3://smart-irrigation-data-11/processed/crop_calendar/"

df_weather_water = spark.read.parquet(curated_weather_water_path).alias("ww")

df_crop_calendar = spark.read.parquet(crop_calendar_path).alias("cc")

# 3. Business columns only on the crop calendar, keeping the alias
df_crop_business = (
    df_crop_calendar.select("crop_name", "season", "planting_date", "harvest_date")
    .alias("cc")
)

# 4. Step 2: temporal join using aliases and .between()
df_curated_base = df_weather_water.join(
    df_crop_business,
    col("ww.date").between(col("cc.planting_date"), col("cc.harvest_date")),
    "left",
)

# 5. Metadata for this intermediate step
job_name = "smart-irrigation-curated-weather-water-crop-etl"
df_meta = (
    df_curated_base.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("CURATED_WEATHER_WATER_CROP_STEP"))
    .withColumn("etl_job_name", lit(job_name))
)

# 6. Write to the curated layer, intermediate dataset
output_path = "s3://smart-irrigation-data-11/curated/curated_weather_water_crop/"
df_meta.write.mode("overwrite").parquet(output_path)

# 7. Logs and preview
print("--- Curated Weather, Water & Crop Preview ---")
df_meta.show(5, truncate=False)

print(f"Weather & Water Rows : {df_weather_water.count()}")
print(f"Crop Calendar Rows   : {df_crop_calendar.count()}")
print(f"Merged Result Rows   : {df_meta.count()}")
print("Curated Weather, Water & Crop Step Completed Successfully!")
