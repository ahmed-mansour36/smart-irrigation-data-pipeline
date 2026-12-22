"""Simulate a year of daily water availability for the governorate.

Reads   nothing: the volumes are drawn here with numpy seed 42.
Writes  kafr_el_sheikh_water_availability.csv: 365 days from 2025-01-01, a daily
        volume between 800,000 and 1,800,000 litres, and a water_status of Shortage
        below 1,000,000 litres, Normal up to 1,500,000 and Surplus above that.
S3      this file is the raw water layer, s3://smart-irrigation-data-11/raw/water_availability/
"""
import numpy as np
import pandas as pd

# توليد بيانات يومية لسنة كاملة (365 يوم)
dates = pd.date_range(start="2025-01-01", periods=365, freq="D")

# محاكاة كمية المياه المتاحة باللتر (تتراوح بين 800,000 و 1,800,000 لتر يومياً)
np.random.seed(42)  # لضمان ثبات الأرقام العشوائية
water_available_liters = np.random.randint(800000, 1800000, size=365)

# تحديد حالة الوفرة المائية بناءً على الكمية
scenarios = []
for amount in water_available_liters:
  if amount < 1000000:
    scenarios.append("Shortage")
  elif amount <= 1500000:
    scenarios.append("Normal")
  else:
    scenarios.append("Surplus")

df_water = pd.DataFrame({
    "date": dates,
    "available_water_liters": water_available_liters,
    "water_status": scenarios,
})

output_file = "kafr_el_sheikh_water_availability.csv"
df_water.to_csv(output_file, index=False)

print(f"🎉 تم إنشاء ملف محاكاة توفر المياه: {output_file}")
print(df_water.head())