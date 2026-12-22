"""Crop coefficients and daily water requirement for the two crops in the governorate.

Reads   nothing: the FAO crop water values are written out in this file.
Writes  kafr_el_sheikh_crops.csv: Rice (Summer) and Wheat (Winter), four growth
        stages each, with duration_days, kc_coefficient and water_requirement_mm_day.
S3      this file is the raw crop layer, s3://smart-irrigation-data-11/raw/crop/
"""
import pandas as pd

# بيانات المحاصيل لمحافظة كفر الشيخ (مستندة لمعايير FAO ومرجع الكفاءة المائية)
crop_data = [
    {
        "crop_name": "Rice",
        "season": "Summer",
        "growth_stage": "Initial",
        "duration_days": 30,
        "kc_coefficient": 1.05,
        "water_requirement_mm_day": 6.5,
    },
    {
        "crop_name": "Rice",
        "season": "Summer",
        "growth_stage": "Development",
        "duration_days": 30,
        "kc_coefficient": 1.20,
        "water_requirement_mm_day": 9.0,
    },
    {
        "crop_name": "Rice",
        "season": "Summer",
        "growth_stage": "Mid-Season",
        "duration_days": 45,
        "kc_coefficient": 1.40,
        "water_requirement_mm_day": 11.2,
    },
    {
        "crop_name": "Rice",
        "season": "Summer",
        "growth_stage": "Late-Season",
        "duration_days": 25,
        "kc_coefficient": 0.95,
        "water_requirement_mm_day": 7.0,
    },
    {
        "crop_name": "Wheat",
        "season": "Winter",
        "growth_stage": "Initial",
        "duration_days": 25,
        "kc_coefficient": 0.40,
        "water_requirement_mm_day": 2.1,
    },
    {
        "crop_name": "Wheat",
        "season": "Winter",
        "growth_stage": "Development",
        "duration_days": 35,
        "kc_coefficient": 0.75,
        "water_requirement_mm_day": 4.5,
    },
    {
        "crop_name": "Wheat",
        "season": "Winter",
        "growth_stage": "Mid-Season",
        "duration_days": 50,
        "kc_coefficient": 1.15,
        "water_requirement_mm_day": 6.8,
    },
    {
        "crop_name": "Wheat",
        "season": "Winter",
        "growth_stage": "Late-Season",
        "duration_days": 30,
        "kc_coefficient": 0.45,
        "water_requirement_mm_day": 2.8,
    },
]

# تحويل البيانات إلى DataFrame وحفظها لملف CSV
df_crops = pd.DataFrame(crop_data)
output_file = "kafr_el_sheikh_crops.csv"
df_crops.to_csv(output_file, index=False)

print(f"🎉 تم إنشاء ملف المحاصيل بنجاح: {output_file}")
print(df_crops)