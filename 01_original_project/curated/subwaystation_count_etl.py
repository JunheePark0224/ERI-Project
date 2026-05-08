# -*- coding: utf-8 -*-
from __future__ import print_function

from pyspark import SparkContext

# Panel range: 2019–2024, months 1–12
YEARS = range(2019, 2025)
MONTHS = range(1, 13)


def load_subway_city(sc, city_token, sido_short, header_prefix):
    """
    Load one city's subway station list and return (region_key, 1) per row.
    """
    path = (
        "hdfs:///user/training/elderly/raw/transport/subway/"
        "subwaystation_list_%s.csv" % city_token
    )

    rdd = sc.textFile(path)

    def mapper(line):
        line = line.strip()
        if not line:
            return None

        # Skip header
        if line.startswith(header_prefix):
            return None

        # Support both tab and comma separated files
        parts = line.split(u"\t") if u"\t" in line else line.split(u",")

        if len(parts) < 2:
            return None

        # Assume last column is district name (구)
        sigungu_name = parts[-1].strip()

        if sigungu_name == u"" or not sigungu_name.endswith(u"구"):
            return None

        region_key = u"%s_%s" % (sido_short, sigungu_name)
        return (region_key, 1)

    return rdd.map(mapper).filter(lambda x: x is not None)


def expand_to_panel(count_rdd):
    """
    Expand (region_key, count) into full year–month panel:
    (region_key, year, month, 'subwaystation_count', count)
    """
    def explode(rec):
        region_key, cnt = rec
        out = []
        for y in YEARS:
            for m in MONTHS:
                out.append((
                    region_key,
                    y,
                    m,
                    u"subwaystation_count",
                    cnt
                ))
        return out

    return count_rdd.flatMap(explode)


def main():
    sc = SparkContext(appName="ElderlyProject_SubwayStation_Count_Region_Month_Long")

    rdd_busan = load_subway_city(
        sc,
        city_token="busan",
        sido_short=u"부산",
        header_prefix=u"철도운영기관명"
    )

    rdd_daegu = load_subway_city(
        sc,
        city_token="daegu",
        sido_short=u"대구",
        header_prefix=u"철도운영기관명"
    )

    rdd_gwangju = load_subway_city(
        sc,
        city_token="gwangju",
        sido_short=u"광주",
        header_prefix=u"철도운영기관명"
    )

    rdd_incheon = load_subway_city(
        sc,
        city_token="incheon",
        sido_short=u"인천",
        header_prefix=u"선명"
    )

    rdd_seoul = load_subway_city(
        sc,
        city_token="seoul",
        sido_short=u"서울",
        header_prefix=u"역사_ID"
    )

    # Aggregate station counts by region
    rdd_all = (
        rdd_busan
        .union(rdd_daegu)
        .union(rdd_gwangju)
        .union(rdd_incheon)
        .union(rdd_seoul)
    )

    region_subway_count = rdd_all.reduceByKey(lambda a, b: a + b)

    # Expand to 2019–2024 monthly panel
    panel_rdd = expand_to_panel(region_subway_count)

    out_path = (
        "hdfs:///user/training/elderly/curated/"
        "subwaystation_count_region_month_long"
    )

    (
        panel_rdd
        .map(lambda t: u"%s,%d,%02d,%s,%d" % (
            t[0],  # region_key
            t[1],  # year
            t[2],  # month
            t[3],  # indicator_type = 'subwaystation_count'
            t[4]   # value = subwaystation_count
        ))
        .saveAsTextFile(out_path)
    )

    sc.stop()


if __name__ == "__main__":
    main()
