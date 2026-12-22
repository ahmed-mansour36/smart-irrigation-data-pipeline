"""Glue job 3 of 4: the crop stage dimension, with stages that never overlap.

Reads   s3://smart-irrigation-data-11/processed/crop/ (parquet)
Writes  s3://smart-irrigation-data-11/processed/crop_stage_dimension/ (parquet)

end_day is the running total of duration_days over the stages in order, and
start_day is the previous stage's end_day plus one, so Initial is 1-30 and
Development is 31-60 rather than 0-30 and 30-60.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, coalesce, current_timestamp, lag, lit, sum as spark_sum, when
from pyspark.sql.window import Window

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read Processed Crops Table
crops_path = "s3://smart-irrigation-data-11/processed/crop/"
df_crops = spark.read.parquet(crops_path).alias("c")

# 3. Add explicit stage_order to enforce correct chronological sorting
df_ordered = df_crops.withColumn(
    "stage_order",
    when(col("growth_stage") == "Initial", 1)
    .when(col("growth_stage") == "Development", 2)
    .when(col("growth_stage") == "Mid-Season", 3)
    .when(col("growth_stage") == "Late-Season", 4)
    .otherwise(5),
)

# 4. Calculate Cumulative Sum for End Day using Window Function
window_spec = (
    Window.partitionBy("crop_name", "season")
    .orderBy("stage_order")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)

df_with_cumulative = df_ordered.withColumn(
    "end_day", spark_sum("duration_days").over(window_spec)
)

# 5. Calculate start_day cleanly using lag() to avoid any Overlap (e.g., 0-30, then 31-60)
previous_end_window = Window.partitionBy("crop_name", "season").orderBy(
    "stage_order"
)

df_dimension_raw = df_with_cumulative.withColumn(
    "start_day",
    coalesce(
        lag("end_day").over(previous_end_window) + 1, lit(1)
    ),
)

# 6. Select final columns and drop auxiliary helper column (stage_order)
df_dimension = df_dimension_raw.select(
    "crop_name",
    "season",
    "growth_stage",
    "start_day",
    "end_day",
    "kc_coefficient",
    "water_requirement_mm_day",
    "water_requirement_m3_ha_day",
)

# 7. Add Metadata and Write to S3 Processed/Dimension Layer
job_name = "smart-irrigation-crop-stage-dimension-etl"
df_meta = (
    df_dimension.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("FAO_CROP_WATER_DATA"))
    .withColumn("etl_job_name", lit(job_name))
)

output_path = "s3://smart-irrigation-data-11/processed/crop_stage_dimension/"
df_meta.write.mode("overwrite").parquet(output_path)

# 8. Logs & Preview
print("--- Crop Stage Dimension Preview (Zero Overlap) ---")
df_meta.orderBy("crop_name", "start_day").show(10, truncate=False)
print("Crop Stage Dimension ETL Completed Successfully!")
