# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark import SparkContext
import math

# HDFS paths
ERI_PATH = u"hdfs:///user/training/elderly/panel/eri_month_long"
LTC_PATH = u"hdfs:///user/training/elderly/panel/ltc_highseverity_month_long"
MATCHED_OUT_PATH      = u"hdfs:///user/training/elderly/panel/eri_ltc_validation_panel"
MONTHLY_CORR_OUT_PATH = u"hdfs:///user/training/elderly/panel/eri_ltc_monthly_corr"

# Parse ERI: region_key, year, month, eri_score
def parse_eri(line):
    parts = line.strip().split(u",")
    if len(parts) < 4: return None
    try:
        return ((parts[0], int(parts[1]), int(parts[2])), float(parts[3]))
    except:
        return None

# Parse LTC: region_key, year, month, ratio
def parse_ltc(line):
    parts = line.strip().split(u",")
    if len(parts) < 4: return None
    try:
        return ((parts[0], int(parts[1]), int(parts[2])), float(parts[3]))
    except:
        return None

# Pearson correlation for an (x,y) RDD
def compute_corr_from_pairs(pairs_rdd):
    def seq(acc, v):
        n, sx, sy, sx2, sy2, sxy = acc
        x, y = v
        return (n+1, sx+x, sy+y, sx2+x*x, sy2+y*y, sxy+x*y)

    def comb(a, b):
        return tuple(a[i] + b[i] for i in range(6))

    n, sx, sy, sx2, sy2, sxy = pairs_rdd.aggregate((0,0,0,0,0,0), seq, comb)
    if n <= 1: return float('nan')

    num = sxy - (sx*sy)/n
    dx = sx2 - (sx*sx)/n
    dy = sy2 - (sy*sy)/n
    if dx <= 0 or dy <= 0: return float('nan')
    return num / math.sqrt(dx*dy)

# Main process
def main():
    sc = SparkContext(appName="ERI_LTC_Validation")
    sc._jvm.org.apache.log4j.LogManager.getRootLogger().setLevel(
        sc._jvm.org.apache.log4j.Level.ERROR
    )

    eri = sc.textFile(ERI_PATH).map(parse_eri).filter(lambda x: x)
    ltc = sc.textFile(LTC_PATH).map(parse_ltc).filter(lambda x: x)

    # Match by (region,year,month)
    matched = eri.join(ltc).map(lambda kv: (kv[0], kv[1]))

    # Overall correlation
    pairs = matched.map(lambda kv: kv[1])
    overall_corr = compute_corr_from_pairs(pairs)

    # Monthly cross-sectional correlation
    by_month = matched.map(lambda kv: ((kv[0][1], kv[0][2]), kv[1]))

    def corr_month(values):
        vals = list(values)
        if len(vals) <= 1: return float('nan')
        n = sx = sy = sx2 = sy2 = sxy = 0.0
        for x,y in vals:
            n += 1; sx += x; sy += y; sx2 += x*x; sy2 += y*y; sxy += x*y
        num = sxy - (sx*sy)/n
        dx  = sx2 - (sx*sx)/n
        dy  = sy2 - (sy*sy)/n
        if dx <= 0 or dy <= 0: return float('nan')
        return num / math.sqrt(dx*dy)

    monthly_corr = by_month.groupByKey().mapValues(corr_month)

    # Save matched panel
    matched.map(
        lambda r: u"%s,%d,%02d,%.6f,%.6f" %
        (r[0][0], r[0][1], r[0][2], r[1][0], r[1][1])
    ).coalesce(1).saveAsTextFile(MATCHED_OUT_PATH)

    # Save monthly correlations
    monthly_corr.map(
        lambda r: u"%d,%02d,%.6f" % (r[0][0], r[0][1], r[1])
    ).coalesce(1).saveAsTextFile(MONTHLY_CORR_OUT_PATH)

    sc.stop()

if __name__ == "__main__":
    main()
