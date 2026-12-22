"""Glue job 1 of 4: one field per unique soil pixel.

Reads   s3://smart-irrigation-data-11/processed/soil/ (parquet)
Writes  s3://smart-irrigation-data-11/processed/field_information/ (parquet)

Turns each distinct latitude and longitude into a field_id of the form F000001,
gives it an area between 3 and 20 hectares seeded at 42, and assigns it Rice or
Wheat seeded at 10.
"""
import sys
from awsglue.context import GlueContext
from pyspark.context import SparkContext
from pyspark.sql.functions import col, current_timestamp, format_string, lit, rand, row_number, when
from pyspark.sql.window import Window

# 1. Initialize Glue Context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# 2. Read Processed Soil Dataset (to get real latitude and longitude)
soil_path = "s3://smart-irrigation-data-11/processed/soil/"
df_soil = spark.read.parquet(soil_path)

# 3. Generate field_id, area_ha, and logical crop_name based on real coordinates
window_spec = Window.orderBy("latitude", "longitude")

df_fields = (
    df_soil.select("latitude", "longitude")
    .dropDuplicates(["latitude", "longitude"])
    .withColumn("field_id_num", row_number().over(window_spec))
    .withColumn("field_id", format_string("F%06d", col("field_id_num")))
    .withColumn("area_ha", (rand(seed=42) * 17.0 + 3.0).cast("decimal(10,2)"))
    .withColumn("crop_random", rand(seed=10))
    .withColumn(
        "crop_name",
        when(col("crop_random") > 0.5, "Rice").otherwise("Wheat"),
    )
    .drop("field_id_num", "crop_random")
)

# 4. Add Metadata
job_name = "smart-irrigation-field-information-etl"

df_fields = (
    df_fields
    .withColumn("processing_date", current_timestamp())
    .withColumn("source_system", lit("DERIVED_FROM_SOIL_DATA"))
    .withColumn("etl_job_name", lit(job_name))
)

# 5. Save to Processed Layer as field_information
output_field_path = "s3://smart-irrigation-data-11/processed/field_information/"
df_fields.write.mode("overwrite").parquet(output_field_path)

# 6. Preview
print(
    "--- Field Information Generated Successfully from Real Soil Data (Rice & Wheat Only) ---"
)
df_fields.show(10, truncate=False)
