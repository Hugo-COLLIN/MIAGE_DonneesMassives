# template_batch.py
from pyspark.sql import SparkSession
from datetime import datetime
import re

spark = SparkSession.builder.appName("AnalyseBatch").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# TODO: Adapter le chemin HDFS selon l'énoncé
log_file = "hdfs://NAMENODE:9000/path/to/logs.log"
logs_rdd = spark.sparkContext.textFile(log_file)

# TODO: Adapter le pattern selon le format des logs
log_pattern = r'PATTERN_A_DEFINIR'

def parse_log_line(line):
    # TODO: Adapter selon les champs demandés
    pass

parsed_logs = logs_rdd.map(parse_log_line).filter(lambda x: x is not None)

# TODO: Implémenter l'analyse demandée
# Exemples: top N, comptages, agrégations...

# Timestamp pour éviter les conflits
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://NAMENODE:9000/output/results_{timestamp}"

# TODO: Sauvegarder les résultats
spark.stop()
