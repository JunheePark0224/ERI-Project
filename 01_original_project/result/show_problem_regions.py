# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext

# ------------------------------------------------------------
# Spark setup
# ------------------------------------------------------------
sc = SparkContext(appName="FindProblemRegionsMinimal")

log4j = sc._jvm.org.apache.log4j
log4j.LogManager.getRootLogger().setLevel(log4j.Level.ERROR)

# ------------------------------------------------------------
# Dataset paths & target region_keys
# ------------------------------------------------------------
BASE = "hdfs:///user/training/elderly/curated"

DATASETS = {
    "busstop_count_region_month_long":
        BASE + "/busstop_count_region_month_long",
    "doctor_specialty_month_long":
        BASE + "/doctor_specialty_month_long",
    "elderly_single_person_household_ratio_month_long":
        BASE + "/elderly_single_person_household_ratio_month_long",
    "hospital_beds_wardtype_month_long":
        BASE + "/hospital_beds_wardtype_month_long",
    "housing_rent_price_index_month_long":
        BASE + "/housing_rent_price_index_month_long",
    "medical_provider_type_facilitycount_month_long":
        BASE + "/medical_provider_type_facilitycount_month_long",
    "social_welfare_facility_count_area_month_long":
        BASE + "/social_welfare_facility_count_area_month_long",
    "subwaystation_count_region_month_long":
        BASE + "/subwaystation_count_region_month_long",
}

TARGETS = [
    u"부산_진구",
    u"인천_남구",
    u"인천_원미구"
]

# ------------------------------------------------------------
# Extract region_key from first column
# ------------------------------------------------------------
def get_key(line):
    first = line.split(",")[0]
    return first.decode("utf-8") if isinstance(line, str) else first

# ------------------------------------------------------------
# Scan each curated dataset for problematic regions
# ------------------------------------------------------------
print("\n=== Problem Region Summary ===\n")

for name, path in DATASETS.items():
    rdd = sc.textFile(path)
    keys = rdd.map(get_key)

    found = []
    for t in TARGETS:
        cnt = keys.filter(lambda k: k == t).count()
        if cnt > 0:
            found.append((t, cnt))

    if not found:
        continue

    print("Dataset:", name)
    for region, cnt in found:
        try:
            region_print = region.encode("utf-8")
        except:
            region_print = region
        print("  - %s rows: %d" % (region_print, cnt))

print("\n=== END ===\n")

sc.stop()
