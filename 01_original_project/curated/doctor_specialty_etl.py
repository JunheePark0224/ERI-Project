# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext
from pyspark.sql import SQLContext

# Quarter → month mapping (Q1..Q4 → 3 months each)
QUARTER2MONTHS = {
    1: [1, 2, 3],
    2: [4, 5, 6],
    3: [7, 8, 9],
    4: [10, 11, 12]
}

# Years to keep (2019–2024)
ALLOWED_YEARS = set([2019, 2020, 2021, 2022, 2023, 2024])

# Specialties to keep
ALLOWED_SPECIALTIES = set([
    u"계",
    u"내과",
    u"신경과",
    u"정신건강의학과",
    u"정형외과",
    u"재활의학과",
    u"가정의학과",
    u"응급의학과"
])


def explode_doctor_line(line, meta):
    """
    Convert one wide-format row into multiple
    (region_key, year, month, specialty, value) rows.
    """
    cols = line.split(",")

    # Need at least city, gu, and some value columns
    if len(cols) < 3:
        return []

    city = cols[0].strip()
    gu = cols[1].strip()

    region_key = u"%s_%s" % (city, gu)
    results = []

    # Loop over all value columns
    for idx in range(2, len(cols)):

        # Skip columns not mapped in metadata
        if idx not in meta:
            continue

        raw_val = cols[idx].strip()

        # Skip missing placeholders
        if raw_val in ("", "-", ".."):
            continue

        try:
            value = int(raw_val)
        except:
            continue

        (year, quarter, specialty) = meta[idx]

        # Expand quarter to 3 monthly records
        months = QUARTER2MONTHS.get(quarter, [])
        for m in months:
            results.append((region_key, year, m, specialty, value))

    return results


def main():
    """ETL: quarterly doctor counts → monthly long-format panel."""
    sc = SparkContext(appName="Doctor_Specialty_Month_ETL")
    sqlContext = SQLContext(sc)

    # Load raw CSV file
    in_path = "hdfs:///user/training/elderly/raw/medical/doctor_specialty_quarter_2016_2024.csv"
    lines = sc.textFile(in_path)

    # Read the first two header rows
    headers = lines.take(2)
    header_q = headers[0].split(",")     # quarter info
    header_spec = headers[1].split(",")  # specialty names

    # Build metadata: col_idx → (year, quarter, specialty)
    meta = {}

    for idx in range(2, len(header_q)):
        quarter_token = header_q[idx].strip()
        specialty = header_spec[idx].strip()

        # Expect format like "2019.1/4"
        if "." not in quarter_token or "/4" not in quarter_token:
            continue

        try:
            year_part, q_part = quarter_token.split(".")
            year = int(year_part)
            quarter = int(q_part.split("/")[0])
        except:
            continue

        # Filter by year and specialty
        if year not in ALLOWED_YEARS:
            continue

        if specialty not in ALLOWED_SPECIALTIES:
            continue

        meta[idx] = (year, quarter, specialty)

    # Broadcast metadata
    meta_bc = sc.broadcast(meta)

    # Skip the first two header rows
    data = (
        lines
        .zipWithIndex()
        .filter(lambda x: x[1] >= 2)
        .map(lambda x: x[0])
    )

    # Wide (quarterly) → long (monthly) transformation
    doctor_month_long = data.flatMap(
        lambda line: explode_doctor_line(line, meta_bc.value)
    )

    # Save as text file: region_key,year,month,specialty,value
    out_path = "hdfs:///user/training/elderly/curated/doctor_specialty_month_long"

    (
        doctor_month_long
        .map(lambda t: u"%s,%d,%02d,%s,%d" % t)
        .saveAsTextFile(out_path)
    )

    sc.stop()


if __name__ == "__main__":
    main()
