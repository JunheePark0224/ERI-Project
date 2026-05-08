from pyspark import SparkContext

# ------------------------------------------------------------
# List distinct region_keys from ERI panel
# ------------------------------------------------------------
sc = SparkContext(appName="CheckRegions")

path = "hdfs:///user/training/elderly/panel/eri_month_long"

regions_rdd = (
    sc.textFile(path)
      .map(lambda line: line.split(",")[0])
      .distinct()
)

regions = regions_rdd.take(200)  # avoid full collect

for r in sorted(regions):
    try:
        print(r.encode("utf-8"))
    except:
        print("[ENCODE ERROR]", r)

print("\nTotal Regions:", len(regions))

sc.stop()
