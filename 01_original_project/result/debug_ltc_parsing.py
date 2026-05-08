# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext
import os

# Extract (year, month) from file path
def extract_year_month(path):
    base = os.path.basename(path)
    if u"." in base:
        base = base.split(u".", 1)[0]
    tokens = base.split(u"_")
    try:
        return int(tokens[-2]), int(tokens[-1])
    except:
        return None, None

# Robust split for CSV/TSV, trim BOM/quotes
def smart_split(line):
    if line.startswith(u"\ufeff"):
        line = line[1:]

    if u"\t" in line:
        parts = line.split(u"\t")
    else:
        parts = line.split(u",")

    return [p.strip().strip(u'"') for p in parts]

# Inspect one file and count how many rows are kept/dropped by filters
def inspect(file_pair):
    path, content = file_pair
    year, month = extract_year_month(path)

    total = 0
    kept = 0
    dropped_header = 0
    dropped_sido = 0
    dropped_gun = 0
    dropped_age = 0
    dropped_short = 0

    lines = content.splitlines()

    for ln in lines:
        # ensure unicode
        if not isinstance(ln, unicode):
            ln = ln.decode("utf-8")

        ln = ln.strip()
        if not ln:
            continue

        total += 1

        parts = smart_split(ln)
        if len(parts) < 9:
            dropped_short += 1
            continue

        sido_full = parts[0]
        sigungu   = parts[1]
        age       = parts[4]

        # Header rows
        if sido_full in [u"시도", u"SIDO", u"sido"]:
            dropped_header += 1
            continue

        # Only 5 metro cities
        if sido_full not in [u"서울특별시", u"부산광역시", u"대구광역시", u"광주광역시", u"인천광역시"]:
            dropped_sido += 1
            continue

        # Exclude "군"
        if sigungu.endswith(u"군"):
            dropped_gun += 1
            continue

        # Exclude <65 and total/aggregate rows
        if age == u"65세미만":
            dropped_age += 1
            continue
        if u"계" in age or u"전체" in age:
            dropped_age += 1
            continue

        kept += 1

    return (year, month, total, kept,
            dropped_header, dropped_sido, dropped_gun, dropped_age, dropped_short)

def main():
    sc = SparkContext(appName="Debug_LTC_Parsing_Safe")

    files = sc.wholeTextFiles(
        "hdfs:///user/training/elderly/validation/ltc_grade_assessment_month_*"
    )

    results = files.map(inspect).collect()

    print(u"year,month | total | kept | header | sido | gun | age | short")

    for r in sorted(results):
        y, m, total, kept, h, s, g, a, short = r
        print(u"%d,%02d | %d | %d | %d | %d | %d | %d | %d" %
              (y, m, total, kept, h, s, g, a, short))

    print("\nDone")

if __name__ == "__main__":
    main()
