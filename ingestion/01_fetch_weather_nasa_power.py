"""Fetch five years of daily weather for Kafr El-Sheikh from the NASA POWER API.

Reads   the NASA POWER daily point API, community AG, at 31.1107 N, 30.9388 E:
        T2M, RH2M, PRECTOTCORR, WS2M and ALLSKY_SFC_SW_DWN, one request per year,
        2021 through 2025.
Writes  kafr_el_sheikh_weather_<year>.csv in the working directory, one row per day.
S3      these files are the raw weather layer, s3://smart-irrigation-data-11/raw/weather/
"""
import io
import pandas as pd
import requests

# Kafr El-Sheikh coordinates
lat, lon = 31.1107, 30.9388

years = range(2021, 2026)

for year in years:

    start_date = f"{year}0101"
    end_date = f"{year}1231"

    url = (
        "https://power.larc.nasa.gov/api/temporal/daily/point?"
        "parameters=T2M,RH2M,PRECTOTCORR,WS2M,ALLSKY_SFC_SW_DWN"
        f"&community=AG&longitude={lon}&latitude={lat}"
        f"&start={start_date}&end={end_date}&format=CSV"
    )

    response = requests.get(url, timeout=60)
    response.raise_for_status()

    lines = response.text.splitlines()

    # Find the actual CSV header
    data_start = next(
        i for i, line in enumerate(lines)
        if line.strip().startswith("YEAR,")
    )

    # Extract CSV data only
    clean_csv = "\n".join(lines[data_start:])

    df = pd.read_csv(io.StringIO(clean_csv))

    file_name = f"kafr_el_sheikh_weather_{year}.csv"

    df.to_csv(file_name, index=False)

    print(f"Saved: {file_name} | Rows: {len(df)}")