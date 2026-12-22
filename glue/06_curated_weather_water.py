"""Glue job 6: the first curated step, weather joined to water.

Reads   s3://smart-irrigation-data-11/processed/weather/ and
        s3://smart-irrigation-data-11/processed/water_availability_filled/ (parquet)
Writes  s3://smart-irrigation-data-11/curated/curated_weather_water/ (parquet)
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read Processed Tables
weather_path = "s3://smart-irrigation-data-11/processed/weather/"
water_path = "s3://smart-irrigation-data-11/processed/water_availability_filled/"

df_weather = spark.read.parquet(weather_path)
df_water = spark.read.parquet(water_path)

# 3. Step 1: left join water availability onto weather on 'date'.
# Selecting only the business columns avoids duplicate source_system / etl_job_name.
df_curated_base = df_weather.join(
    df_water.select("date", "available_water_liters", "water_status"),
    on="date",
    how="left",
)

# 4. Standard metadata injection
job_name = "smart-irrigation-curated-weather-water-etl"
df_meta = (
    df_curated_base.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("CURATED_WEATHER_WATER_STEP"))
    .withColumn("etl_job_name", lit(job_name))
)

# 5. Write to the curated layer, intermediate dataset
output_path = "s3://smart-irrigation-data-11/curated/curated_weather_water/"
df_meta.write.mode("overwrite").parquet(output_path)

# 6. Logs and preview
print("--- Curated Weather & Water Preview ---")
df_meta.show(5, truncate=False)

print(f"Weather Rows   : {df_weather.count()}")
print(f"Water Rows     : {df_water.count()}")
print(f"Merged Rows    : {df_meta.count()}")
print("Curated Weather & Water Step Completed Successfully!")
