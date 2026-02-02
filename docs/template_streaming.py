# template_streaming.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, col, window, count, current_timestamp

spark = SparkSession.builder.appName("Streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# TODO: Adapter l'hôte du générateur
lines = spark.readStream \
    .format("socket") \
    .option("host", "GENERATOR_HOST") \
    .option("port", 9998) \
    .load()

# TODO: Adapter le parsing selon le format
log_pattern = r'PATTERN_A_DEFINIR'

parsed_logs = lines.select(
    regexp_extract(col("value"), log_pattern, 1).alias("field1"),
    regexp_extract(col("value"), log_pattern, 2).alias("field2"),
    current_timestamp().alias("event_time")
)

# TODO: Implémenter la logique streaming (filtres, fenêtres, agrégations)

query = parsed_logs.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
