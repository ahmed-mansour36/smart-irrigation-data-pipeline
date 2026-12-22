"""Build one row per soil pixel from the clipped SoilGrids rasters.

Reads   clay_clipped.tif, sand_clipped.tif and silt_clipped.tif from the working
        directory: ISRIC SoilGrids clay, sand and silt clipped to Kafr El-Sheikh.
        The rasters are not in this repository.
Writes  kafr_el_sheikh_soil.csv: latitude, longitude, clay_pct, sand_pct and silt_pct,
        one row per pixel that passes the -9999 nodata mask, coordinates reprojected
        to EPSG:4326, the SoilGrids 0-1000 values divided by 10.
S3      this file is the raw soil layer, s3://smart-irrigation-data-11/raw/soil/
"""
import numpy as np
import pandas as pd
import rasterio

# 1. Open clipped rasters
with rasterio.open("clay_clipped.tif") as clay_src, \
     rasterio.open("sand_clipped.tif") as sand_src, \
     rasterio.open("silt_clipped.tif") as silt_src:

    clay = clay_src.read(1)
    sand = sand_src.read(1)
    silt = silt_src.read(1)

    transform = clay_src.transform
    raster_crs = clay_src.crs

    # 2. Create valid pixel mask
    nodata = -9999

    valid_mask = (
        (clay != nodata) &
        (sand != nodata) &
        (silt != nodata)
    )

    # 3. Get pixel coordinates
    rows, cols = np.where(valid_mask)

    xs, ys = rasterio.transform.xy(
        transform,
        rows,
        cols,
        offset="center"
    )

    # 4. Convert coordinates to Latitude/Longitude
    from pyproj import Transformer

    transformer = Transformer.from_crs(
        raster_crs,
        "EPSG:4326",
        always_xy=True
    )

    longitudes, latitudes = transformer.transform(xs, ys)

    # 5. Create DataFrame
    df = pd.DataFrame({
        "latitude": latitudes,
        "longitude": longitudes,
        "clay_pct": clay[valid_mask] / 10.0,
        "sand_pct": sand[valid_mask] / 10.0,
        "silt_pct": silt[valid_mask] / 10.0
    })

# 6. Save CSV
output_file = "kafr_el_sheikh_soil.csv"

df.to_csv(output_file, index=False)

print("Dataset created successfully!")
print("Total records:", len(df))
print("\nFirst 5 records:")
print(df.head())

print("\nSummary:")
print(df.describe())

print("\nSaved:", output_file)