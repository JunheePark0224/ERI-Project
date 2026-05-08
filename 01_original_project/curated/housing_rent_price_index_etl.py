# -*- coding: utf-8 -*-
from __future__ import print_function

import re
from pyspark import SparkContext


def parse_float_safe(v):
    """
    Safely parse a float
    Returns float or None.
    """
    if v is None:
        return None

    s = v.strip()
    if s == "" or s in (u"-", u".."):
        return None

    # Remove quotes and thousand separators
    s = s.replace(u'"', u'').replace(u",", u"")

    try:
        return float(s)
    except Exception:
        return None


def split_with_fallback(line):
    """
    Split by tab if present; otherwise split by comma.
    """
    if u"\t" in line:
        return line.split(u"\t")
    else:
        return line.split(u",")


def explode_housing_rent_line(line, meta):
    """
    Convert one wide-format row into monthly long-format records:
    (region_key, year, month, metric_name, value)
    """
    parts = split_with_fallback(line.rstrip(u"\n"))

    if len(parts) < meta["min_len"]:
        return []

    housing_type = parts[0].strip()   # 주택유형별
    sido_short = parts[2].strip()
    sigungu_name = parts[3].strip()
    metric_name = parts[4].strip()    # 항목

    # Filter by housing type and metric
    if housing_type != u"종합":
        return []
    if metric_name != u"월세가격":
        return []

    # Exclude rows without full region info
    if sido_short == u"" or sigungu_name == u"":
        return []

    region_key = u"%s_%s" % (sido_short, sigungu_name)

    rows = []
    for (idx, year, month) in meta["ym_indices"]:
        if idx >= len(parts):
            continue

        raw_val = parts[idx]
        value = parse_float_safe(raw_val)
        if value is None:
            continue

        rows.append((
            region_key,   # t[0]
            year,         # t[1]
            month,        # t[2]
            metric_name,  # t[3]  (always '월세가격')
            value         # t[4]
        ))

    return rows


def main(sc):
    in_path = (
        "hdfs:///user/training/elderly/raw/socioecon/"
        "housing_rent_price_index_month_2016_2024.csv"
    )
    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "housing_rent_price_index_month_long"
    )

    lines = sc.textFile(in_path)

    header = lines.first()
    data_rdd = lines.filter(lambda l: l != header)

    header_cols = split_with_fallback(header)

    # Build (col_idx, year, month) for 2019–2024 monthly columns
    ym_indices = []
    # 0–5: housing_type, region fields, metric, unit
    for idx in range(6, len(header_cols)):
        token = header_cols[idx].strip()
        # e.g., "2019.01 월", "2020.12 월"
        m = re.search(r"(\d{4})\.(\d{2})", token)
        if not m:
            continue

        year_val = int(m.group(1))
        month_val = int(m.group(2))

        if 2019 <= year_val <= 2024:
            ym_indices.append((idx, year_val, month_val))

    min_len = max(idx for (idx, _, _) in ym_indices) + 1 if ym_indices else 0

    meta = {
        "ym_indices": ym_indices,
        "min_len": min_len
    }


    rent_long = data_rdd.flatMap(lambda line: explode_housing_rent_line(line, meta))

    (
        rent_long
        .map(lambda t: u"%s,%d,%02d,%s,%s" % (
            t[0],          # region_key
            t[1],          # year
            t[2],          # month (2 digits)
            t[3],          # metric_name ('월세가격')
            unicode(t[4])  # value (float → string)
        ))
        .saveAsTextFile(out_path)
    )


if __name__ == "__main__":
    sc = SparkContext(appName="ElderlyProject_HousingRentPriceIndex_1.10")
    main(sc)
