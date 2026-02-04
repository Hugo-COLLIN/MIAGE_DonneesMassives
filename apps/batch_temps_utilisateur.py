from pyspark.sql import SparkSession
from datetime import datetime
import csv

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TempsUtilisateur") \
    .getOrCreate()

# Charger les données depuis HDFS
social_file = open("hdfs://hdfs-namenode:9000/data/social/social_media_events.csv")
social_rdd = spark.sparkContext.textFile(social_file)

def parser_ligne_csv(line):
    return {
        'user_id': line.group(1),
        'timestamp': line.group(2),
        'platform': line.group(3),
        'action': line.group(4),
        'session_id': line.group(5),
        'device': line.group(6),
        'country': line.group(7),
        'age_group': line.group(8),
        'lifestyle': line.group(9),
        'topic': line.group(10),
        'duration_sec': int(line.group(11)),
        'sentiment': line.group(12)
    }

# Parser le csv
csv_parse = social_rdd.map(parser_ligne_csv)

# Calculer les interactions
durees_interactions = csv_parse \
    .map(csv['duration_sec']) \
    .filter(lambda x: x is not None) \
    .reduce(csv['user_id'])

# Afficher les résultats
for user_id, duration_sec in durees_interactions:
    print(f"Interaction pour l'utilisateur {user_id}: {duration_sec} secondes")

# Sauvegarder les résultats dans HDFS
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://dm-namenode-1:9000/output/interactions_{timestamp}"

results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in durees_interactions]
)
results_rdd.coalesce(1).saveAsTextFile(output_path)

print("Résultats sauvegardés dans HDFS: /output/interactions")

spark.stop()
