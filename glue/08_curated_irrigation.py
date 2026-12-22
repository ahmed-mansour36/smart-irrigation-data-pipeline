"""Glue job 8: the growth stage attached to every day, ready for soil.

Reads   s3://smart-irrigation-data-11/curated/curated_weather_water_crop/ and
        s3://smart-irrigation-data-11/processed/crop_stage_dimension/ (parquet)
Writes  s3://smart-irrigation-data-11/curated/curated_irrigation/ (parquet)

days_since_planting is datediff(date, planting_date) + 1, so the planting day is
day 1 and the last day of the season is the season's length in days; the stage is
the row whose start_day and end_day bracket it.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, datediff, lit

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the intermediate curated table and the dimension table, with aliases
curated_weather_water_crop_path = (
    "s3://smart-irrigation-data-11/curated/curated_weather_water_crop/"
)
crop_stage_dim_path = (
    "s3://smart-irrigation-data-11/processed/crop_stage_dimension/"
)

df_wwc = spark.read.parquet(curated_weather_water_crop_path)
df_dim = spark.read.parquet(crop_stage_dim_path).alias("dim")

# 3. Compute days_since_planting and apply the alias 'wwd'
df_with_days = df_wwc.withColumn(
    "days_since_planting", datediff(col("date"), col("planting_date")) + 1
).alias("wwd")

# 4. Select only the business columns from the dimension
df_dim_business = df_dim.select(
    "crop_name",
    "season",
    "growth_stage",
    "start_day",
    "end_day",
    "kc_coefficient",
    "water_requirement_mm_day",
    "water_requirement_m3_ha_day",
).alias("dim")

# 5. Final join with the crop stage dimension on composite keys and BETWEEN
df_joined = df_with_days.join(
    df_dim_business,
    (col("wwd.crop_name") == col("dim.crop_name"))
    & (col("wwd.season") == col("dim.season"))
    & col("wwd.days_since_planting").between(
        col("dim.start_day"), col("dim.end_day")
    ),
    "left",
)

# 6. Select columns explicitly through the correct alias
final_columns = [col(f"wwd.{c}") for c in df_with_days.columns] + [
    col("dim.growth_stage"),
    col("dim.kc_coefficient"),
    col("dim.water_requirement_mm_day"),
    col("dim.water_requirement_m3_ha_day"),
]

df_cleaned = df_joined.select(final_columns)

# 7. Standard metadata injection
job_name = "smart-irrigation-curated-irrigation-etl"
df_meta = (
    df_cleaned.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("SMART_IRRIGATION_CURATED"))
    .withColumn("etl_job_name", lit(job_name))
)

# 8. Write to the curated layer, irrigation dataset
output_path = "s3://smart-irrigation-data-11/curated/curated_irrigation/"
df_meta.write.mode("overwrite").parquet(output_path)

# 9. Logs and preview
print("--- Curated Irrigation (Final ML-Ready Schema) Preview ---")
df_meta.show(5, truncate=False)

print(f"Previous Rows      : {df_with_days.count()}")
print(f"Merged Fact Rows   : {df_meta.count()}")
print(
    "Curated Irrigation Step Completed Successfully! Ready for Soil Integration."
)
