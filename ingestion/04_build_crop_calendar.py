"""Planting and harvest dates for the two growing seasons of 2025.

Reads   nothing: the dates are written out in this file.
Writes  crop_calendar.csv: Wheat 2025-01-01 to 2025-05-20, which is 140 days and
        the sum of the four wheat stage durations; Rice 2025-05-01 to 2025-09-07,
        which is planting plus 129 days, 130 days inclusive.
S3      this file is the raw calendar layer, s3://smart-irrigation-data-11/raw/crop_calendar/
"""
import pandas as pd
from datetime import datetime, timedelta

# Wheat (حسب المصدر)
wheat_planting = datetime(2025, 1, 1)
wheat_harvest = datetime(2025, 5, 20)

# Rice (130 يوم حسب FAO)
rice_planting = datetime(2025, 5, 1)
rice_harvest = rice_planting + timedelta(days=129)  # Day 1 -> Day 130

data = [
    {
        "crop_name": "Wheat",
        "season": "Winter",
        "planting_date": wheat_planting.strftime("%Y-%m-%d"),
        "harvest_date": wheat_harvest.strftime("%Y-%m-%d"),
    },
    {
        "crop_name": "Rice",
        "season": "Summer",
        "planting_date": rice_planting.strftime("%Y-%m-%d"),
        "harvest_date": rice_harvest.strftime("%Y-%m-%d"),
    },
]

df = pd.DataFrame(data)

df.to_csv("crop_calendar.csv", index=False)

print(df)