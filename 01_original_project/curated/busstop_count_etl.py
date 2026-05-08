# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext

# Years and months for panel expansion
YEARS = range(2019, 2025)
MONTHS = range(1, 13)


def load_busan(sc):
    """Load Busan bus stop list and extract valid (region_key, 1) pairs."""
    path = "hdfs:///user/training/elderly/raw/transport/busstop/busstop_list_busan.csv"
    rdd = sc.textFile(path)

    def mapper(line):
        line = line.strip()
        if not line or line.startswith(u"arsno"):
            return None

        parts = line.split(u"\t") if u"\t" in line else line.split(u",")
        if len(parts) < 7:
            return None

        sigungu = parts[6].strip()
        # Keep only district-level rows (exclude 군)
        if not sigungu.endswith(u"구"):
            return None

        region_key = u"부산_%s" % sigungu
        return (region_key, 1)

    return rdd.map(mapper).filter(lambda x: x)


def load_seoul(sc):
    """Load Seoul bus stop list and extract (region_key, 1)."""
    path = "hdfs:///user/training/elderly/raw/transport/busstop/busstop_list_seoul.csv"
    rdd = sc.textFile(path)

    def mapper(line):
        line = line.strip()
        if not line or line.startswith(u"NODE_ID"):
            return None

        parts = line.split(u"\t") if u"\t" in line else line.split(u",")
        if len(parts) < 7:
            return None

        sigungu = parts[6].strip()
        if not sigungu.endswith(u"구"):
            return None

        region_key = u"서울_%s" % sigungu
        return (region_key, 1)

    return rdd.map(mapper).filter(lambda x: x)


def load_daegu(sc):
    """Load Daegu bus stop list and extract (region_key, 1)."""
    path = "hdfs:///user/training/elderly/raw/transport/busstop/busstop_list_daegu.csv"
    rdd = sc.textFile(path)

    def mapper(line):
        line = line.strip()
        if not line or line.startswith(u"정류소명"):
            return None

        parts = line.split(u"\t") if u"\t" in line else line.split(u",")
        if len(parts) < 4:
            return None

        sigungu = parts[3].strip()
        if not sigungu.endswith(u"구"):
            return None

        region_key = u"대구_%s" % sigungu
        return (region_key, 1)

    return rdd.map(mapper).filter(lambda x: x)


def load_incheon(sc):
    """Load Incheon bus stop list and extract (region_key, 1)."""
    path = "hdfs:///user/training/elderly/raw/transport/busstop/busstop_list_incheon.csv"
    rdd = sc.textFile(path)

    def mapper(line):
        line = line.strip()
        if not line or line.startswith(u"기준일자"):
            return None

        parts = line.split(u"\t") if u"\t" in line else line.split(u",")
        if len(parts) < 5:
            return None

        sigungu = parts[4].strip()
        if not sigungu.endswith(u"구"):
            return None

        region_key = u"인천_%s" % sigungu
        return (region_key, 1)

    return rdd.map(mapper).filter(lambda x: x)


def load_gwangju(sc):
    """
    Load Gwangju summary file.
    File already provides aggregated counts per district.
    """
    path = "hdfs:///user/training/elderly/raw/transport/busstop/busstop_summary_gwangju.csv"
    rdd = sc.textFile(path)

    lines = rdd.collect()
    if not lines:
        return sc.parallelize([])

    header = lines[0].strip()
    header_cols = header.split(u"\t") if u"\t" in header else header.split(u",")

    # Find the row containing "정류소 총계"
    summary_line = next((l.strip() for l in lines[1:] if u"정류소 총계" in l), None)
    if not summary_line:
        return sc.parallelize([])

    summary_cols = summary_line.split(u"\t") if u"\t" in summary_line else summary_line.split(u",")

    # Align column lengths
    n = min(len(header_cols), len(summary_cols))
    header_cols = header_cols[:n]
    summary_cols = summary_cols[:n]

    target_districts = (u"동구", u"서구", u"남구", u"북구", u"광산구")
    records = []

    for idx, col_name in enumerate(header_cols):
        name = col_name.strip()
        if name in target_districts:
            raw = summary_cols[idx].strip()
            try:
                count = int(raw.replace(u",", u""))
                records.append((u"광주_%s" % name, count))
            except:
                pass

    return sc.parallelize(records)


def expand_to_panel(count_rdd):
    """Expand (region_key, count) into full year–month panel."""
    def explode(rec):
        region_key, count = rec
        return [
            (region_key, y, m, u"busstop_count", count)
            for y in YEARS for m in MONTHS
        ]

    return count_rdd.flatMap(explode)


def main():
    sc = SparkContext(appName="ElderlyProject_Busstop_Count_Region_Month_Long")

    # Load by city
    rdd_busan = load_busan(sc)
    rdd_seoul = load_seoul(sc)
    rdd_daegu = load_daegu(sc)
    rdd_incheon = load_incheon(sc)
    rdd_gwangju = load_gwangju(sc)  # Already aggregated

    # Reduce city-level counts (Busan, Seoul, Daegu, Incheon)
    rdd_bsdi = rdd_busan.union(rdd_seoul).union(rdd_daegu).union(rdd_incheon)
    rdd_bsdi_count = rdd_bsdi.reduceByKey(lambda a, b: a + b)

    # Combine with Gwangju summary counts
    all_region_count = rdd_bsdi_count.union(rdd_gwangju)

    # Expand to monthly panel
    panel_rdd = expand_to_panel(all_region_count)

    out_path = "hdfs:///user/training/elderly/curated/busstop_count_region_month_long"

    panel_rdd.map(
        lambda t: u"%s,%d,%02d,%s,%d" % (t[0], t[1], t[2], t[3], t[4])
    ).saveAsTextFile(out_path)

    sc.stop()


if __name__ == "__main__":
    main()
