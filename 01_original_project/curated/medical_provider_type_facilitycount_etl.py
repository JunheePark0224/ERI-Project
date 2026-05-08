# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext
import re

# Quarter → month mapping
QUARTER2MONTHS = {
    1: [1, 2, 3],
    2: [4, 5, 6],
    3: [7, 8, 9],
    4: [10, 11, 12]
}

# Provider types to keep for ERI
ALLOWED_PROVIDER_TYPES = set([
    u'계',
    u'상급종합병원',
    u'종합병원',
    u'병원',
    u'요양병원',
    u'정신병원',
    u'의원',
    u'치과의원',
    u'한방병원',
    u'한의원',
    u'약국'
])


def detect_delimiter(header_line):
    """Detect delimiter (tab vs comma) from header line."""
    return u'\t' if u'\t' in header_line else u','


def parse_header_meta(header_line, delimiter):
    """
    Build mapping: col_index → (year, quarter) for 2019–2024.
    """
    cols = header_line.strip().split(delimiter)
    meta = {}
    pattern = re.compile(r'(\d{4})\.(\d)/4')  # e.g. 2019.1/4

    for idx, col_name in enumerate(cols):
        col_name = col_name.strip()
        m = pattern.match(col_name)
        if not m:
            continue

        year = int(m.group(1))
        quarter = int(m.group(2))

        if 2019 <= year <= 2024 and quarter in (1, 2, 3, 4):
            meta[idx] = (year, quarter)

    return meta


def safe_parse_float(raw):
    """Safely parse a numeric string to float; return None if invalid."""
    if raw is None:
        return None
    s = raw.strip()
    if s == "" or s in [u"-", u".."]:
        return None
    s = s.replace(",", "")
    try:
        return float(s)
    except:
        return None


def explode_medical_provider_line(line, header_meta, delimiter):
    """
    Convert one wide-format row into monthly long-format records:
    (region_key, year, month, provider_type, value)
    """
    parts = line.strip().split(delimiter)

    if len(parts) < 7:
        return []

    
    if parts[0].strip() == u'시군구별':
        return []

    sido_short = parts[1].strip()
    sigungu_name = parts[2].strip()
    provider_type = parts[3].strip()
    item = parts[4].strip()
    unit = parts[5].strip()

    if sido_short == "" or sigungu_name == "":
        return []

    # Filter provider types
    if provider_type not in ALLOWED_PROVIDER_TYPES:
        return []

 
    if item != u'요양기관 현황[개]' or unit != u'개':
        return []

    region_key = u"%s_%s" % (sido_short, sigungu_name)

    results = []

    # Iterate over quarter columns
    for col_idx, (year, quarter) in header_meta.items():
        if col_idx >= len(parts):
            continue

        raw_value = parts[col_idx]
        value = safe_parse_float(raw_value)
        if value is None:
            continue

        months = QUARTER2MONTHS.get(quarter, [])
        for m in months:
            results.append((region_key, year, m, provider_type, value))

    return results


if __name__ == "__main__":
    sc = SparkContext(
        appName="medical_provider_type_facilitycount_quarter_to_month_long_2019_2024"
    )

    in_path = (
        "hdfs:///user/training/elderly/raw/medical/"
        "medical_provider_type_facilitycount_quarter_2009_2025.csv"
    )
    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "medical_provider_type_facilitycount_month_long"
    )

    lines = sc.textFile(in_path)

    header = lines.first()
    delimiter = detect_delimiter(header)

    header_meta = parse_header_meta(header, delimiter)


    body_rdd = lines.filter(lambda l: l != header)

    # Wide (quarter) → long (month) transformation
    medical_provider_month_long = body_rdd.flatMap(
        lambda line: explode_medical_provider_line(line, header_meta, delimiter)
    )

    # Output format: region_key,year,month,provider_type,value
    (
        medical_provider_month_long
        .map(lambda t: u"%s,%d,%02d,%s,%d" % (
            t[0],       # region_key
            t[1],       # year
            t[2],       # month (2-digit)
            t[3],       # provider_type
            int(t[4])   # value
        ))
        .saveAsTextFile(out_path)
    )

    sc.stop()
