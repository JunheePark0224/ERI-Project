# -*- coding: utf-8 -*-
# Version 1.60 - elderly_single_person_household_ratio_month_long
from __future__ import print_function

import re
from pyspark import SparkContext


# Years in source (2015–2024) and target subset (2019–2024)
ALL_YEARS = list(range(2015, 2025))
TARGET_YEARS = list(range(2019, 2025))

# Metric labels (kept as-is from original data)
METRIC_RATIO = u"독거노인가구비율(A÷B×100) (%)"
METRIC_A = u"65세 이상 1인가구(A) (가구)"


def parse_numeric_tokens(line_numeric_part):
    """Extract ordered numeric tokens from the numeric part of a CSV line."""
    pattern = re.compile(
        r"\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?",
        re.UNICODE
    )
    return pattern.findall(line_numeric_part)


def parse_int_from_str(s):
    """Convert a thousand-separated or float-like string to int."""
    if s is None:
        return None
    s = s.strip().replace(",", "")
    if s == "" or s in (u"-", u".."):
        return None
    try:
        return int(float(s))
    except Exception:
        return None


def parse_float_from_str(s):
    """Convert a numeric string to float."""
    if s is None:
        return None
    s = s.strip().replace(",", "")
    if s == "" or s in (u"-", u".."):
        return None
    try:
        return float(s)
    except Exception:
        return None


def explode_elderly_line(line):
    """
    Convert one wide-format row into multiple monthly records:
    (region_key, year, month, metric_name, value)
    """
    # Skip header rows
    if line.startswith(u"행정구역별"):
        return []

    # Safely split first three columns, rest is numeric
    cols = line.split(",", 3)
    if len(cols) < 4:
        return []

    area_raw = cols[0].strip()
    sido_short = cols[1].strip()
    sigungu_name = cols[2].strip()
    numeric_part = cols[3]

    # Exclude national / province-only rows (no 군/구)
    if sido_short == u"" or sigungu_name == u"":
        return []

    region_key = u"%s_%s" % (sido_short, sigungu_name)

    # Extract numeric tokens for 2015–2024, 3 metrics per year
    nums = parse_numeric_tokens(numeric_part)

    # Expect 10 years × 3 metrics = 30 values
    if len(nums) < len(ALL_YEARS) * 3:
        return []

    results = []

    # Use only 2019–2024 from the 2015–2024 block
    for year_idx, year in enumerate(ALL_YEARS):
        if year not in TARGET_YEARS:
            continue

        base = year_idx * 3
        ratio_str = nums[base]       # ratio
        a_str = nums[base + 1]       # elderly single-person households (A)
        # B (total households) is ignored

        # 1) Ratio
        ratio_val = parse_float_from_str(ratio_str)
        if ratio_val is not None:
            for month in range(1, 13):
                results.append((
                    region_key,
                    year,
                    month,
                    METRIC_RATIO,
                    ratio_val
                ))

        # 2) Elderly single-person households (A)
        a_val = parse_int_from_str(a_str)
        if a_val is not None:
            for month in range(1, 13):
                results.append((
                    region_key,
                    year,
                    month,
                    METRIC_A,
                    a_val
                ))

    return results


def main():
    sc = SparkContext(appName="ElderlyProject_ElderlySinglePersonHousehold_1.60")

    in_path = (
        "hdfs:///user/training/elderly/raw/socioecon/"
        "elderly_single_person_household_ratio_year_2015_2024.csv"
    )
    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "elderly_single_person_household_ratio_month_long"
    )

    lines = sc.textFile(in_path)

    # Wide (year-level) → long (month-level) transformation
    elderly_month_long = lines.flatMap(explode_elderly_line)

    # Output CSV format: region_key,year,month,metric_name,value
    (
        elderly_month_long
        .map(lambda t: u"%s,%d,%02d,%s,%s" % (
            t[0],  # region_key
            t[1],  # year
            t[2],  # month (2-digit)
            t[3],  # metric_name
            t[4]   # value
        ))
        .saveAsTextFile(out_path)
    )

    sc.stop()


if __name__ == "__main__":
    main()

