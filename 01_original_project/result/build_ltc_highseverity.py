# -*- coding: utf-8 -*-
from __future__ import print_function

from pyspark import SparkContext
import os

# ------------------------------------------------------------
# Region normalization & filters
#   - Only 5 metro cities (same rule as ERI)
# ------------------------------------------------------------

SIDO_MAP = {
    # Full names
    u"서울특별시": u"서울",
    u"부산광역시": u"부산",
    u"대구광역시": u"대구",
    u"광주광역시": u"광주",
    u"인천광역시": u"인천",

    # Short names (after 2023-07)
    u"서울": u"서울",
    u"부산": u"부산",
    u"대구": u"대구",
    u"광주": u"광주",
    u"인천": u"인천",
}

TARGET_SIDOS = set(SIDO_MAP.values())

# Age groups (65+ only)
AGE_65PLUS = set([
    u"65-69세",
    u"70-74세",
    u"75-79세",
    u"80-84세",
    u"85세이상"
])

# Special case: 2019-02 files with codes 65/70/75/80/85
AGE_201902_MAP = {
    u"65": u"65-69세",
    u"70": u"70-74세",
    u"75": u"75-79세",
    u"80": u"80-84세",
    u"85": u"85세이상",
}

# ------------------------------------------------------------
# Extract (year, month) from file path
# ------------------------------------------------------------

def extract_year_month_from_path(path):
    base = os.path.basename(path)
    if u"." in base:
        base = base.split(u".", 1)[0]
    tokens = base.split(u"_")
    try:
        year = int(tokens[-2])
        month = int(tokens[-1])
    except Exception:
        return None, None
    return year, month

# ------------------------------------------------------------
# Robust split for CSV / TSV, trim BOM/quotes
# ------------------------------------------------------------

def smart_split(line):
    if line and line[0] == u"\ufeff":
        line = line[1:]

    if u"\t" in line and line.count(u"\t") >= 5:
        parts = line.split(u"\t")
    else:
        parts = line.split(u",")

    return [p.strip().strip(u'"') for p in parts]

# ------------------------------------------------------------
# Normalize age group to 65+ buckets
# ------------------------------------------------------------

def normalize_age_group(raw_age, year, month):
    age = raw_age.strip()

    # Already in desired 65+ groups
    if age in AGE_65PLUS:
        return age

    # Special format for 2019-02
    if year == 2019 and month == 2:
        if age in AGE_201902_MAP:
            return AGE_201902_MAP[age]

    # Otherwise ignore
    return None

# ------------------------------------------------------------
# Parse one LTC file → list of ((region,year,month), (app, g1, g2, g3))
# ------------------------------------------------------------

def parse_ltc_file(file_pair):
    path, content = file_pair
    year, month = extract_year_month_from_path(path)
    if year is None or month is None:
        return []

    lines = content.splitlines()
    results = []

    for line in lines:
        line = line.strip()
        if not line:
            continue

        # Skip header
        if line.startswith(u"시도") or line.startswith(u'"시도"'):
            continue

        parts = smart_split(line)
        if len(parts) < 9:
            continue

        sido_full    = parts[0]
        sigungu_name = parts[1]
        raw_age      = parts[4]   # age column (format varies by year)

        # 1) Filter to target metros (normalize full/short names)
        sido_short = SIDO_MAP.get(sido_full, None)
        if not sido_short:
            continue

        # 2) Exclude "군" regions
        if sigungu_name.endswith(u"군"):
            continue

        # 3) Exclude Incheon "남구" (problematic region)
        if sido_short == u"인천" and sigungu_name == u"남구":
            continue

        # 4) Keep only 65+ groups
        age_group = normalize_age_group(raw_age, year, month)
        if age_group is None:
            continue

        region_key = u"%s_%s" % (sido_short, sigungu_name)

        def to_float_safe(x):
            x = x.strip()
            if x == u"":
                return 0.0
            try:
                return float(x)
            except:
                return 0.0

        applicants = to_float_safe(parts[5])  # total applicants
        grade1     = to_float_safe(parts[6])  # grade 1
        grade2     = to_float_safe(parts[7])  # grade 2
        grade3     = to_float_safe(parts[8])  # grade 3

        key = (region_key, year, month)
        val = (applicants, grade1, grade2, grade3)
        results.append((key, val))

    return results

# ------------------------------------------------------------
# Build (region,year,month) panel with high-severity ratio
# ------------------------------------------------------------

def compute_high_severity_ratio(sc, input_glob, out_path):
    files_rdd = sc.wholeTextFiles(input_glob)
    parsed = files_rdd.flatMap(parse_ltc_file)

    def seq(acc, v):
        return (acc[0] + v[0],
                acc[1] + v[1],
                acc[2] + v[2],
                acc[3] + v[3])

    def comb(a, b):
        return (a[0] + b[0],
                a[1] + b[1],
                a[2] + b[2],
                a[3] + b[3])

    zero = (0.0, 0.0, 0.0, 0.0)
    agg = parsed.aggregateByKey(zero, seq, comb)

    def to_ratio(record):
        (region_key, year, month), (app, g1, g2, g3) = record
        if app > 0:
            ratio = (g1 + g2 + g3) / float(app)
        else:
            ratio = None
        return (region_key, year, month, ratio)

    ratio_rdd = agg.map(to_ratio).filter(lambda t: t[3] is not None)

    def fmt(rec):
        region_key, year, month, ratio = rec
        return u"%s,%d,%02d,%.6f" % (region_key, year, month, ratio)

    ratio_rdd.map(fmt).coalesce(1).saveAsTextFile(out_path)

# ------------------------------------------------------------
# main
# ------------------------------------------------------------

def main():
    sc = SparkContext(appName="ElderlyProject_LTC_HighSeverity")

    log4j = sc._jvm.org.apache.log4j
    log4j.LogManager.getRootLogger().setLevel(log4j.Level.ERROR)

    input_glob = u"hdfs:///user/training/elderly/validation/ltc_grade_assessment_month_*"
    out_path   = u"hdfs:///user/training/elderly/validation/ltc_highseverity_month_long"

    compute_high_severity_ratio(sc, input_glob, out_path)

    print("Done.")
    sc.stop()

if __name__ == "__main__":
    main()
