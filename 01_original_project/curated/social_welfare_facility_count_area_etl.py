# -*- coding: utf-8 -*-
from __future__ import print_function

import re
from pyspark import SparkContext
from pyspark.sql import SQLContext


def parse_number_safe(v):
    """
    Safely parse a numeric string
    Returns int or None.
    """
    if v is None:
        return None

    v = v.strip()
    if v == "" or v == ".":
        return None

    v = v.replace(",", "")

    try:
        f = float(v)
        return int(f)
    except Exception:
        return None


def explode_social_welfare_line(line, meta):
    """
    Convert one wide-format row into yearly values expanded to monthly:
    (region_key, year, month, facility_group, value)
    """
    parts = line.split(",")

    if len(parts) < meta["min_len"]:
        return []

    sido_short = parts[1].strip()
    sigungu_name = parts[2].strip()
    facility_group = parts[3].strip()
    indicator_type = parts[4].strip()

    # Keep only facility count rows
    if u"시설수" not in indicator_type:
        return []

    if sido_short == u"" or sigungu_name == u"":
        return []

    if facility_group not in meta["keep_facility_groups"]:
        return []

    region_key = u"%s_%s" % (sido_short, sigungu_name)

    rows = []
    for (idx, year) in meta["year_indices"]:
        if idx >= len(parts):
            continue

        value = parse_number_safe(parts[idx])
        if value is None:
            continue

        # Expand yearly value to 12 identical monthly records
        for month in range(1, 13):
            rows.append((
                region_key,
                year,
                month,
                facility_group,
                value
            ))

    return rows


def main(sc):
    sqlContext = SQLContext(sc)

    in_path = (
        "hdfs:///user/training/elderly/raw/medical/"
        "social_welfare_facility_count_area_year_2005_2024.csv"
    )
    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "social_welfare_facility_count_area_month_long"
    )

    raw_rdd = sc.textFile(in_path)

    header = raw_rdd.first()
    data_rdd = raw_rdd.filter(lambda line: line != header)

    header_cols = header.split(",")
    year_indices = []
    for idx, col in enumerate(header_cols):
        col_clean = col.strip().replace('"', "").replace("'", "")
        m = re.search(r"(\d{4})", col_clean)
        if not m:
            continue

        year_val = int(m.group(1))
        if 2019 <= year_val <= 2024:
            year_indices.append((idx, year_val))

    keep_facility_groups = set([
        u"계",
        u"지방자치단체",
        u"사회복지법인"
    ])

    min_len = max(idx for (idx, _) in year_indices) + 1 if year_indices else 0

    meta = {
        "year_indices": year_indices,
        "keep_facility_groups": keep_facility_groups,
        "min_len": min_len
    }

    welfare_month_long = data_rdd.flatMap(
        lambda line: explode_social_welfare_line(line, meta)
    )

    (
        welfare_month_long
        .map(lambda t: u"%s,%d,%02d,%s,%d" % (
            t[0],  # region_key
            t[1],  # year
            t[2],  # month
            t[3],  # facility_group
            t[4]   # value
        ))
        .saveAsTextFile(out_path)
    )


if __name__ == "__main__":
    sc = SparkContext(
        appName="ElderlyProject_SocialWelfareFacility_FacilityCount_1.31"
    )
    main(sc)
