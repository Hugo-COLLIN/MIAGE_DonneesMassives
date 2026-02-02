from pyspark.sql import SparkSession
from datetime import datetime
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS
log_file = "hdfs://hdfs-namenode:9000/data/logs/server_web.log"
logs_rdd = spark.sparkContext.textFile(log_file)

# Pattern regex pour parser les logs
log_pattern = r'(\d+\.\d+\.\d+\.\d+) - - \[(.*?)\] "(.*?) (.*?) HTTP.*" (\d+) (\d+)'

def parse_log_line(line):
    match = re.match(log_pattern, line)
    if match:
        return {
            'ip': match.group(1),
            'timestamp': match.group(2),
            'method': match.group(3),
            'url': match.group(4),
            'status': int(match.group(5)),
            'size': int(match.group(6))
        }
    return None

# Parser les logs
parsed_logs = logs_rdd.map(parse_log_line).filter(lambda x: x is not None)

# Extraire les IDs de produits des URLs
def extract_product_id(log):
    url = log['url']
    # Rechercher pattern: ?id=XXXX
    match = re.search(r'\?id=(\d+)', url)
    if match and '/products/' in url:
        return (match.group(1), 1)
    return None

# Compter les produits les plus consultés
product_counts = parsed_logs \
    .map(extract_product_id) \
    .filter(lambda x: x is not None) \
    .reduceByKey(lambda a, b: a + b) \
    .takeOrdered(10, key=lambda x: -x[1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://tpavanc-namenode-1:9000/output/top_products_{timestamp}"


# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile(output_path)

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()
