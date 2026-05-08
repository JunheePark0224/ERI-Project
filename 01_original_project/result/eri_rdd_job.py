# -*- coding: utf-8 -*-
from __future__ import print_function

from pyspark import SparkContext

# ------------------------------------------------------------
# Region rules
# ------------------------------------------------------------

# Regions to exclude entirely from ERI
BAD_REGIONS = [
    u"인천_원미구",
    u"인천_남구"
]

# Merge some region_keys into another key (e.g., 부산_진구 → 부산_부산진구)
REGION_MERGE_MAP = {
    u"부산_진구": u"부산_부산진구"
}

# ------------------------------------------------------------
# Dataset loaders
# Common output:
#   (region_key, year, month, indicator_name, value)
# ------------------------------------------------------------

def load_doctor(sc):
    path = u"hdfs:///user/training/elderly/curated/doctor_specialty_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            specialty_name = parts[3].strip()
            doctor_count = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = u"doctor_%s" % specialty_name
        return (region_key, year, month, indicator_name, doctor_count)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_hospital(sc):
    path = u"hdfs:///user/training/elderly/curated/hospital_beds_wardtype_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 7:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            ward_group = parts[3].strip()
            ward_detail = parts[4].strip()
            indicator_type = parts[5].strip()
            value = float(parts[6].strip())
        except Exception:
            return None

        indicator_name = u"beds_%s_%s" % (ward_group, ward_detail)
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_provider(sc):
    path = u"hdfs:///user/training/elderly/curated/medical_provider_type_facilitycount_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            provider_type = parts[3].strip()
            value = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = u"provider_%s" % provider_type
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_welfare(sc):
    path = u"hdfs:///user/training/elderly/curated/social_welfare_facility_count_area_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            facility_group = parts[3].strip()
            value = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = u"welfare_%s" % facility_group
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_elderly(sc):
    path = u"hdfs:///user/training/elderly/curated/elderly_single_person_household_ratio_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            metric_name = parts[3].strip()
            value = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = u"elderly_%s" % metric_name
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_housing(sc):
    # Assumes only "total / monthly rent price index" left after curation
    path = u"hdfs:///user/training/elderly/curated/housing_rent_price_index_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 4:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            value = float(parts[3].strip())
        except Exception:
            return None

        indicator_name = u"housing_rent_price_index"
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_bus(sc):
    path = u"hdfs:///user/training/elderly/curated/busstop_count_region_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            indicator_type = parts[3].strip()
            value = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = indicator_type  # 'busstop_count'
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


def load_subway(sc):
    path = u"hdfs:///user/training/elderly/curated/subwaystation_count_region_month_long"
    rdd = sc.textFile(path)

    def parse(line):
        line = line.strip()
        if not line:
            return None
        parts = line.split(u",")

        if len(parts) < 5:
            return None

        try:
            region_key = parts[0].strip()
            year = int(parts[1].strip())
            month = int(parts[2].strip())
            indicator_type = parts[3].strip()
            value = float(parts[4].strip())
        except Exception:
            return None

        indicator_name = indicator_type  # 'subwaystation_count'
        return (region_key, year, month, indicator_name, value)

    return rdd.map(parse).filter(lambda x: x is not None)


# ------------------------------------------------------------
# Min / Max by indicator
# ------------------------------------------------------------

def compute_min_max_by_indicator(all_rdd):
    # all_rdd: (region_key, year, month, indicator_name, value)
    kv = all_rdd.map(lambda t: (t[3], t[4]))

    def create_comb(v):
        return (v, v)  # (min, max)

    def merge_val(acc, v):
        cur_min, cur_max = acc
        return (min(cur_min, v), max(cur_max, v))

    def merge_comb(a, b):
        return (min(a[0], b[0]), max(a[1], b[1]))

    minmax_rdd = kv.combineByKey(create_comb, merge_val, merge_comb)
    return dict(minmax_rdd.collect())


# ------------------------------------------------------------
# Attach risk_value using normalization + direction
# ------------------------------------------------------------

def attach_risk(all_rdd, bc_minmax):
    # all_rdd: (region_key, year, month, indicator_name, value)
    # output: ((region_key, year, month), risk_value)
    def mapper(rec):
        region_key, year, month, indicator_name, value = rec

        stats = bc_minmax.value.get(indicator_name, None)
        if stats is None:
            norm = 0.0
        else:
            vmin, vmax = stats
            denom = vmax - vmin
            if denom <= 0:
                norm = 0.0
            else:
                norm = (value - vmin) / float(denom)

        # Direction rules:
        #  - elderly_*, housing_rent_price_index: higher → more risk
        #  - others (doctor, beds, provider, welfare, bus, subway): higher → more protection
        if (indicator_name.startswith(u"elderly_") or
                indicator_name == u"housing_rent_price_index"):
            risk_value = norm
        else:
            risk_value = 1.0 - norm

        return ((region_key, year, month), risk_value)

    return all_rdd.map(mapper)


# ------------------------------------------------------------
# Compute ERI per (region_key, year, month)
# ------------------------------------------------------------

def compute_eri(risk_rdd):
    # risk_rdd: ((region_key, year, month), risk_value)
    # output: (region_key, year, month, eri_score) in [0, 100]
    def seq_func(acc, v):
        s, c = acc
        return (s + v, c + 1)

    def comb_func(a, b):
        return (a[0] + b[0], a[1] + b[1])

    zero = (0.0, 0)
    agg = risk_rdd.aggregateByKey(zero, seq_func, comb_func)

    def to_eri(record):
        key, (s, c) = record
        region_key, year, month = key
        if c > 0:
            eri_raw = s / float(c)
        else:
            eri_raw = 0.0
        eri_score = eri_raw * 100.0
        return (region_key, year, month, eri_score)

    return agg.map(to_eri)


# ------------------------------------------------------------
# Main ERI pipeline
# ------------------------------------------------------------

def main():
    sc = SparkContext(appName="ElderlyProject_ERI_RDD_Final")

    log4j = sc._jvm.org.apache.log4j
    log4j.LogManager.getRootLogger().setLevel(log4j.Level.ERROR)

    # 1) Load curated RDDs
    doctor_rdd   = load_doctor(sc)
    hospital_rdd = load_hospital(sc)
    provider_rdd = load_provider(sc)
    welfare_rdd  = load_welfare(sc)
    elderly_rdd  = load_elderly(sc)
    housing_rdd  = load_housing(sc)
    bus_rdd      = load_bus(sc)
    subway_rdd   = load_subway(sc)

    # 2) Union all indicators
    all_indicators_raw = sc.union([
        doctor_rdd,
        hospital_rdd,
        provider_rdd,
        welfare_rdd,
        elderly_rdd,
        housing_rdd,
        bus_rdd,
        subway_rdd
    ])

    # Region normalization:
    #  - merge some region_keys
    #  - drop BAD_REGIONS
    def fix_region(rec):
        region_key, year, month, indicator_name, value = rec
        fixed_region = REGION_MERGE_MAP.get(region_key, region_key)
        return (fixed_region, year, month, indicator_name, value)

    all_indicators_fixed = all_indicators_raw.map(fix_region)

    all_indicators = all_indicators_fixed.filter(
        lambda t: t[0] not in BAD_REGIONS
    ).cache()

    # 3) Min/max per indicator
    minmax_dict = compute_min_max_by_indicator(all_indicators)
    bc_minmax = sc.broadcast(minmax_dict)

    # 4) Attach risk values
    risk_rdd = attach_risk(all_indicators, bc_minmax)

    # 5) Compute ERI
    eri_rdd = compute_eri(risk_rdd)

    # 6) Save to HDFS
    out_path = u"hdfs:///user/training/elderly/panel/eri_month_long"

    def fmt(rec):
        region_key, year, month, eri_score = rec
        return u"%s,%d,%02d,%.6f" % (region_key, year, month, eri_score)

    eri_rdd.map(fmt).saveAsTextFile(out_path)

    sc.stop()


if __name__ == "__main__":
    main()
