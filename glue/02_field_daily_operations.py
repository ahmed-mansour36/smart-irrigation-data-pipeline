"""Glue job 2 of 4: one row per field per day, from planting to harvest.

Reads   s3://smart-irrigation-data-11/processed/field_information/ and
        s3://smart-irrigation-data-11/processed/crop_calendar/ (parquet)
Writes  s3://smart-irrigation-data-11/processed/field_daily_operations/ (parquet),
        partitioned by season

Joins each field to the calendar of its crop and explodes a date sequence from
planting_date to harvest_date.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    explode,
    sequence,
    current_timestamp,
    lit,
)

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read datasets
field_path = "s3://smart-irrigation-data-11/processed/field_information/"
calendar_path = "s3://smart-irrigation-data-11/processed/crop_calendar/"

df_fields = spark.read.parquet(field_path)
df_calendar = spark.read.parquet(calendar_path)

# 3. Join each field with its crop calendar
df = df_fields.join(
    df_calendar,
    on=["crop_name"],
    how="inner"
)

# 4. Generate one row per day for each field
df_daily = (
    df.withColumn(
        "date",
        explode(
            sequence(
                col("planting_date"),
                col("harvest_date")
            )
        )
    )
)

# 5. Select required columns
df_daily = df_daily.select(
    "field_id",
    "crop_name",
    "planting_date",
    "harvest_date",
    "season",
    "date",
    "latitude",
    "longitude",
    "area_ha"
)

# 6. Metadata
df_daily = (
    df_daily
    .withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("FIELD_DAILY_SIMULATION"))
    .withColumn("etl_job_name", lit("smart-irrigation-field-daily-etl"))
)

# 7. Write
output_path = "s3://smart-irrigation-data-11/processed/field_daily_operations/"

df_daily.write.mode("overwrite").partitionBy("season").parquet(output_path)

# 8. Preview
df_daily.show(10, truncate=False)

print(f"Rows Generated : {df_daily.count()}")
print("Field Daily Operations ETL Completed Successfully.")
