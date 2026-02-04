from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, col, window, count, current_timestamp
from pyspark.sql.types import TimestampType

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("StreamingErrorDetection") \
    .getOrCreate()


# Lire le flux depuis le générateur
lines = spark.readStream \
    .format("socket") \
    .option("host", "generateur") \
    .option("port", 9998) \
    .load()

# Parser le csv avec une regex
log_pattern = r'like'

parsed_logs = lines.select(
    regexp_extract(col("like"), log_pattern, 1).alias("action"),
    current_timestamp().alias("event_time")
)

# Grouper par fenêtres de 2 minutes et compter les erreurs
error_counts = errors \
    .groupBy(
        window(col("event_time"), "2 minutes"),
        col("status")
    ) \
    .agg(count("*").alias("error_count"))

# Afficher les résultats
query = error_counts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

query.awaitTermination()
