"""Load script 00b: the crop reference into the processed layer.

Reads   s3://smart-irrigation-data-11/raw/crop/ (CSV)
Writes  s3://smart-irrigation-data-11/processed/crop/ (parquet)

Derives water_requirement_m3_ha_day from water_requirement_mm_day, at ten cubic
metres per millimetre per hectare, which is the column job 03 selects.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the raw crop reference table
input_path = "s3://smart-irrigation-data-11/raw/crop/"
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

# 3. Derive the volumetric water requirement.
#    One millimetre of water over one hectare is 10 cubic metres,
#    so m3/ha/day is the mm/day figure multiplied by ten.
df_transformed = df.withColumn(
    "water_requirement_m3_ha_day",
    (col("water_requirement_mm_day") * 10).cast("decimal(10,2)"),
)

# 4. Business rule validation
df_validated = df_transformed.dropna(
    subset=[
        "crop_name",
        "season",
        "growth_stage",
        "duration_days",
        "kc_coefficient",
        "water_requirement_mm_day",
        "water_requirement_m3_ha_day",
    ]
).filter(
    (col("duration_days") > 0) & (col("kc_coefficient") > 0)
)

# 5. Metadata
job_name = "smart-irrigation-crop-etl"
df_meta = (
    df_validated.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("FAO_CROP_WATER_DATA"))
    .withColumn("etl_job_name", lit(job_name))
)

# 6. Write to the processed layer
output_path = "s3://smart-irrigation-data-11/processed/crop/"
df_meta.write.mode("overwrite").parquet(output_path)

# 7. Logs
print("--- Crop Reference Processed Sample ---")
df_meta.show(10, truncate=False)
print(f"Rows Processed : {df_meta.count()}")
print("Crop Reference ETL Completed Successfully")
