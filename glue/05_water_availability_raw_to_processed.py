"""Glue job 5: the water availability CSV into the processed layer.

Reads   s3://smart-irrigation-data-11/raw/water availability/ (CSV)
Writes  s3://smart-irrigation-data-11/processed/water_availability/ (parquet)

Casts the date and the volume, drops rows with nulls and duplicate dates, and
keeps only rows with a positive volume, a real date and a known water_status.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit, to_date

# 1. Initialize GlueContext and Spark Session
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Extract: read directly from S3 raw for the water data
input_path = "s3://smart-irrigation-data-11/raw/water availability/"
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

# 3. Transform: cast the date and the numeric columns
df_transformed = (
    df.withColumn("date", to_date(col("date"), "yyyy-MM-dd"))
    .withColumn(
        "available_water_liters", col("available_water_liters").cast("long")
    )
    .withColumn("water_status", col("water_status").cast("string"))
)

# 4. Handle nulls and duplicates
df_clean = df_transformed.dropna(
    subset=["date", "available_water_liters", "water_status"]
).dropDuplicates(["date"])

# 5. Validate business rules: quantity above zero, valid date, known status
df_validated = df_clean.filter(
    (col("available_water_liters") > 0)
    & (col("date").isNotNull())
    & (col("water_status").isin(["Surplus", "Shortage", "Normal"]))
)

# 6. Metadata columns
job_name = "smart-irrigation-water-availability-etl"
df_meta = (
    df_validated.withColumn("processing_date", current_timestamp())
    .withColumn(
        "source_system", lit("WATER_AVAILABILITY_SIMULATION")
    )
    .withColumn("etl_job_name", lit(job_name))
)

# 7. Write to S3, no partitioning for a small table
output_path = "s3://smart-irrigation-data-11/processed/water_availability/"
df_meta.write.mode("overwrite").parquet(output_path)

# 8. Spark native show, safe for production logs
print("--- Water Availability DataFrame Sample ---")
df_meta.show(5, truncate=False)

print(f"Rows Read      : {df.count()}")
print(f"Rows Processed : {df_meta.count()}")
print("Water Availability ETL Completed Successfully")
