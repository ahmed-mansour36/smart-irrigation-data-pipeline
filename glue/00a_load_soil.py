"""Load script 00a: the soil CSV into the processed layer.

Reads   s3://smart-irrigation-data-11/raw/soil/ (CSV)
Writes  s3://smart-irrigation-data-11/processed/soil/ (parquet)

Casts the five columns and drops rows without coordinates. Rows whose three
fractions are all zero are kept on purpose: the published curated row count was
produced with them present.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, lit

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read the raw soil table produced from the clipped SoilGrids rasters
input_path = "s3://smart-irrigation-data-11/raw/soil/"
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

# 3. Keep the five business columns and their types
df_transformed = df.select(
    col("latitude").cast("double"),
    col("longitude").cast("double"),
    col("clay_pct").cast("double"),
    col("sand_pct").cast("double"),
    col("silt_pct").cast("double"),
)

# 4. Drop rows with no coordinates. Rows whose three fractions are all zero
#    are kept: they are valid pixels that came back empty from the raster
#    clip, and the warehouse row count was produced with them present.
df_clean = df_transformed.dropna(subset=["latitude", "longitude"])

# 5. Metadata
job_name = "smart-irrigation-soil-etl"
df_meta = (
    df_clean.withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("ISRIC_SOILGRIDS"))
    .withColumn("etl_job_name", lit(job_name))
)

# 6. Write to the processed layer
output_path = "s3://smart-irrigation-data-11/processed/soil/"
df_meta.write.mode("overwrite").parquet(output_path)

# 7. Logs
print("--- Soil Processed Sample ---")
df_meta.show(5, truncate=False)
print(f"Rows Processed : {df_meta.count()}")
print("Soil ETL Completed Successfully")
