"""Glue job 5b: a full date spine for the water table, with the gaps filled.

Reads   s3://smart-irrigation-data-11/processed/field_daily_operations/ (for the
        first and last date of the project) and
        s3://smart-irrigation-data-11/processed/water_availability/ (parquet)
Writes  s3://smart-irrigation-data-11/processed/water_availability_filled/ (parquet)

Every day between those two dates gets a row; a day with no water reading takes
the last one before it, and water_data_source says whether the row is actual or
forward_filled.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql.functions import (
    col,
    datediff,
    explode,
    last,
    lit,
    min,
    max,
    sequence,
    expr,
    when,
)

# 1. Initialize Glue Context & Spark Session
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the field daily table as the source of the project-wide date range
field_daily_path = "s3://smart-irrigation-data-11/processed/field_daily_operations/"
df_daily = spark.read.parquet(field_daily_path)

date_bounds = df_daily.select(
    min("date").alias("min_date"),
    max("date").alias("max_date")
).collect()[0]

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]

# 3. Build the full date spine covering every day of the project
df_spine = spark.range(1).select(
    explode(sequence(lit(min_date), lit(max_date), expr("INTERVAL 1 DAY"))).alias("date")
)

# 4. Read the sparse water table
water_path = "s3://smart-irrigation-data-11/processed/water_availability/"
df_water_sparse = spark.read.parquet(water_path)

# 5. Mark rows that came from the source rather than from the fill
df_water_marked = df_water_sparse.withColumn(
    "water_data_source", lit("actual")
)

# 6. Join the full date spine against the water table
df_full_spine = df_spine.join(df_water_marked, on="date", how="left")

# 7. Window ordered by date, unbounded preceding to current row
window_spec = Window.orderBy("date").rowsBetween(Window.unboundedPreceding, Window.currentRow)

# 8. Forward fill the gaps
df_water_filled = df_full_spine \
    .withColumn(
        "available_water_liters",
        last("available_water_liters", ignorenulls=True).over(window_spec)
    ) \
    .withColumn(
        "water_status",
        last("water_status", ignorenulls=True).over(window_spec)
    ) \
    .withColumn(
        "water_data_source",
        when(col("water_data_source").isNull(), lit("forward_filled")).otherwise(col("water_data_source"))
    )

# 9. Write the completed table to the processed layer
output_water_path = "s3://smart-irrigation-data-11/processed/water_availability_filled/"
df_water_filled.write.mode("overwrite").parquet(output_water_path)

print("Water date spine and forward fill completed successfully")
