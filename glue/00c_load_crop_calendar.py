"""Load script 00c: the crop calendar into the processed layer.

Reads   s3://smart-irrigation-data-11/raw/crop_calendar/ (CSV)
Writes  s3://smart-irrigation-data-11/processed/crop_calendar/ (parquet)

Casts planting_date and harvest_date to real dates, which is what job 02 needs
for sequence(), and keeps only rows where the harvest falls after the planting.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit, to_date

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the raw crop calendar
input_path = "s3://smart-irrigation-data-11/raw/crop_calendar/"
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

# 3. Cast the planting and harvest dates. The CSV carries them as text, and
#    job 02 passes them straight into sequence(), which needs a real date.
df_transformed = (
    df.withColumn("planting_date", to_date(col("planting_date"), "yyyy-MM-dd"))
    .withColumn("harvest_date", to_date(col("harvest_date"), "yyyy-MM-dd"))
)

# 4. Validate: both dates present, harvest after planting
df_validated = df_transformed.dropna(
    subset=["crop_name", "season", "planting_date", "harvest_date"]
).filter(col("harvest_date") > col("planting_date"))

# 5. Metadata
job_name = "smart-irrigation-crop-calendar-etl"
df_meta = (
    df_validated.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("FAO_CROP_CALENDAR"))
    .withColumn("etl_job_name", lit(job_name))
)

# 6. Write to the processed layer
output_path = "s3://smart-irrigation-data-11/processed/crop_calendar/"
df_meta.write.mode("overwrite").parquet(output_path)

# 7. Logs
print("--- Crop Calendar Processed Sample ---")
df_meta.show(truncate=False)
print(f"Rows Processed : {df_meta.count()}")
print("Crop Calendar ETL Completed Successfully")
