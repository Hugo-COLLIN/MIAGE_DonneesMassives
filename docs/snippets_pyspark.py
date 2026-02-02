# === TRANSFORMATIONS COURANTES ===

# Filtrer les lignes
filtered = rdd.filter(lambda x: x['status'] == 404)

# Mapper (transformation)
mapped = rdd.map(lambda x: (x['url'], 1))

# Réduire par clé (agrégation)
counts = rdd.reduceByKey(lambda a, b: a + b)

# Top N éléments
top_n = rdd.takeOrdered(10, key=lambda x: -x[1])

# Grouper par clé
grouped = rdd.groupByKey()

# Joindre deux RDD
joined = rdd1.join(rdd2)

# === FENÊTRES TEMPORELLES (STREAMING) ===
from pyspark.sql.functions import window

windowed = df.groupBy(
    window(col("timestamp"), "5 minutes", "1 minute"),
    col("status")
).count()

# === WATERMARK (éviter les données tardives) ===
with_watermark = df.withWatermark("event_time", "10 minutes")

# === AGRÉGATIONS ===
from pyspark.sql.functions import count, avg, sum, max, min

aggregated = df.groupBy("category").agg(
    count("*").alias("total"),
    avg("response_time").alias("avg_time"),
    max("size").alias("max_size")
)
