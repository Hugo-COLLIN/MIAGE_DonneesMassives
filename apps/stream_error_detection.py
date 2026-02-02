from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, col, window, count, current_timestamp
from pyspark.sql.types import TimestampType

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("StreamingErrorDetection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Lire le flux depuis le générateur
lines = spark.readStream \
    .format("socket") \
    .option("host", "data-generator") \
    .option("port", 9998) \
    .load()

# Parser les logs avec regex
log_pattern = r'(\d+\.\d+\.\d+\.\d+) - - \[(.*?)\] "(.*?) (.*?) HTTP.*" (\d+) (\d+)'

parsed_logs = lines.select(
    regexp_extract(col("value"), log_pattern, 1).alias("ip"),
    regexp_extract(col("value"), log_pattern, 5).cast("int").alias("status"),
    current_timestamp().alias("event_time")
)

# Filtrer uniquement les erreurs 404 et 500
errors = parsed_logs.filter(
    (col("status") == 404) | (col("status") == 500)
)

# Grouper par fenêtres de 5 minutes et compter les erreurs
error_counts = errors \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("status")
    ) \
    .agg(count("*").alias("error_count"))

# Détecter les pics (plus de 3 erreurs sur 5 minutes)
alerts = error_counts.filter(col("error_count") > 3)

# Afficher les résultats
query = alerts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("\n" + "="*60)
print("SURVEILLANCE DES ERREURS EN TEMPS RÉEL")
print("Seuil d'alerte: > 3 erreurs sur 5 minutes")
print("="*60 + "\n")

query.awaitTermination()
