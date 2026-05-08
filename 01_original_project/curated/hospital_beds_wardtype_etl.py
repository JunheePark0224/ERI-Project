# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext
from pyspark.sql import SQLContext

# Quarter → month mapping
QUARTER2MONTHS = {
    1: [1, 2, 3],
    2: [4, 5, 6],
    3: [7, 8, 9],
    4: [10, 11, 12]
}

# Allowed (ward_group, ward_detail, indicator_type) triples
ALLOWED_COMBINATIONS = set([
    (u"계",         u"소계", u"병상수 (개)"),
    (u"일반입원실", u"소계", u"병상수 (개)"),
    (u"정신과개방", u"소계", u"병상수 (개)"),
    (u"정신과폐쇄", u"소계", u"병상수 (개)"),
    (u"중환자실",   u"소계", u"병상수 (개)"),
    (u"격리병실",   u"소계", u"병상수 (개)"),
    (u"무균치료실", u"소계", u"병상수 (개)"),
    (u"임종실",     u"소계", u"병상수 (개)")
])


def explode_hospital_line(line, meta):
    """
    Convert one wide-format row into multiple monthly records:
    (region_key, year, month, ward_group, ward_detail, indicator_type, value)
    """
    cols = line.split(",")

    if len(cols) < 3:
        return []

    city = cols[0].strip()
    gu = cols[1].strip()
    region_key = u"%s_%s" % (city, gu)

    results = []

    for idx in range(2, len(cols)):
        # Skip columns not in metadata
        if idx not in meta:
            continue

        v_str = cols[idx].strip()
        if v_str in ("", "-", ".."):
            continue

        v_clean = v_str.replace(",", "")
        try:
            value = int(v_clean)
        except:
            continue

        (year, quarter, ward_group, ward_detail, indicator_type) = meta[idx]

        # Expand quarter to three monthly records
        months = QUARTER2MONTHS.get(quarter, [])
        for m in months:
            results.append(
                (region_key, year, m, ward_group, ward_detail, indicator_type, value)
            )

    return results


def main():
    """ETL: quarterly ward-type bed counts → monthly long-format panel."""
    sc = SparkContext(appName="Hospital_Beds_WardType_Month_ETL")
    sqlContext = SQLContext(sc)

    in_path = (
        "hdfs:///user/training/elderly/raw/medical/"
        "hospital_beds_wardtype_quarter_2019_2024.csv"
    )
    lines = sc.textFile(in_path)

    # First 4 rows: year/quarter, ward group, ward detail, metric type
    headers = lines.take(4)
    header_yq       = headers[0].split(",")
    header_group    = headers[1].split(",")
    header_roomtype = headers[2].split(",")
    header_metric   = headers[3].split(",")

    # col_idx → (year, quarter, ward_group, ward_detail, indicator_type)
    meta = {}

    for idx in range(2, len(header_yq)):
        yq_token = header_yq[idx].strip()
        ward_group = header_group[idx].strip() if idx < len(header_group) else u""
        ward_detail = header_roomtype[idx].strip() if idx < len(header_roomtype) else u""
        indicator_type = header_metric[idx].strip() if idx < len(header_metric) else u""

        if "." not in yq_token or "/4" not in yq_token:
            continue

        try:
            year_part, q_part = yq_token.split(".")
            year = int(year_part)
            quarter = int(q_part.split("/")[0])
        except:
            continue

        if (ward_group, ward_detail, indicator_type) not in ALLOWED_COMBINATIONS:
            continue

        meta[idx] = (year, quarter, ward_group, ward_detail, indicator_type)

    meta_bc = sc.broadcast(meta)

    data = (
        lines
        .zipWithIndex()
        .filter(lambda x: x[1] >= 4)
        .map(lambda x: x[0])
    )

    # Wide (quarter) → long (month) transformation
    hospital_month_long = data.flatMap(
        lambda line: explode_hospital_line(line, meta_bc.value)
    )

    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "hospital_beds_wardtype_month_long"
    )

    # Output: region_key,year,month,ward_group,ward_detail,indicator_type,value
    (
        hospital_month_long
        .map(lambda t: u"%s,%d,%02d,%s,%s,%s,%d" % (
            t[0],  # region_key
            t[1],  # year
            t[2],  # month
            t[3],  # ward_group
            t[4],  # ward_detail
            t[5],  # indicator_type
            t[6]   # value
        ))
        .saveAsTextFile(out_path)
    )

    sc.stop()


if __name__ == "__main__":
    main()
